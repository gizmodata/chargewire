// Client::SetWaitCheck: a say in how long the client's calls wait for the server. While a
// call waits for an answer to begin or for more of a result stream, the check is asked
// every so often with how long the server has sent nothing; "" waits on, anything else
// ends the call with Error client_wait_abandoned. A statement that takes many checks'
// time is never cut while the check says to wait. Against a server started in the test
// process whose engine can take its time before an answer and between two batches, and
// against a port that takes connections and answers nothing.
#include <gtest/gtest.h>

#include <arrow/api.h>
#include <boost/asio.hpp>
#include <boost/json.hpp>
#include <atomic>
#include <chrono>
#include <future>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "chargewire/client.hpp"
#include "chargewire/server.hpp"

namespace {

namespace json = boost::json;
using std::chrono::milliseconds;

using chargewire::Error;
using chargewire::ErrorCode;
using chargewire::Principal;

std::shared_ptr<arrow::RecordBatch> OneRow(int64_t value) {
  arrow::Int64Builder builder;
  EXPECT_TRUE(builder.Append(value).ok());
  std::shared_ptr<arrow::Array> values;
  EXPECT_TRUE(builder.Finish(&values).ok());
  return arrow::RecordBatch::Make(arrow::schema({arrow::field("v", arrow::int64())}), 1, {values});
}

// Two batches of a row each, the second after a pause.
class PausedBatches : public arrow::RecordBatchReader {
 public:
  explicit PausedBatches(milliseconds pause) : pause_(pause) {}
  std::shared_ptr<arrow::Schema> schema() const override { return OneRow(0)->schema(); }
  arrow::Status ReadNext(std::shared_ptr<arrow::RecordBatch>* out) override {
    out->reset();
    if (sent_ == 1) std::this_thread::sleep_for(pause_);
    if (sent_ < 2) *out = OneRow(sent_++);
    return arrow::Status::OK();
  }

 private:
  milliseconds pause_;
  int64_t sent_ = 0;
};

class SlowSession : public chargewire::EngineSession {
 public:
  chargewire::StatementOutcome Execute(std::string_view sql, const json::value&) override {
    // "think N": a row after N ms. "pause N": a row, N ms, another row.
    const milliseconds time(std::stoi(std::string(sql.substr(sql.find(' ') + 1))));
    if (sql.starts_with("think ")) {
      std::this_thread::sleep_for(time);
      return {.rows = arrow::RecordBatchReader::Make({OneRow(7)}).ValueOrDie()};
    }
    if (sql.starts_with("pause ")) return {.rows = std::make_shared<PausedBatches>(time)};
    throw Error(ErrorCode::kSqlError, "unknown statement: " + std::string(sql));
  }
};

class SlowEngine : public chargewire::Backend {
 public:
  chargewire::ServerIdentity Identity() override { return {"wait-check-test", "0"}; }
  std::unique_ptr<chargewire::EngineSession> OpenSession(const Principal&, const std::string&, const json::object&) override {
    return std::make_unique<SlowSession>();
  }
};

class AnyPassword : public chargewire::Authenticator {
 public:
  Principal AuthenticatePassword(std::string_view username, std::string_view) override {
    return Principal{.name = std::string(username), .role = "admin"};
  }
  json::array GrantTypes() override { return {"password"}; }
};

class WaitCheck : public ::testing::Test {
 protected:
  void SetUp() override {
    chargewire::ServerOptions options;
    options.host = "127.0.0.1";
    server_ = std::make_unique<chargewire::Server>(options, std::make_shared<SlowEngine>(), std::make_shared<AnyPassword>());
    server_->Start();
    client_ = std::make_unique<chargewire::client::Client>(
        chargewire::client::ConnectOptions{.host = "127.0.0.1", .port = server_->port()});
    client_->SignInWithPassword(/*username=*/"alice", /*password=*/"x");
    session_ = client_->CreateSession();
  }
  void TearDown() override {
    session_.reset();
    client_.reset();
    server_->Stop();
  }
  static int64_t Rows(chargewire::client::ExecuteResult& result) {
    int64_t rows = 0;
    while (auto batch = result.reader->Next()) rows += batch->num_rows();
    return rows;
  }
  std::unique_ptr<chargewire::Server> server_;
  std::unique_ptr<chargewire::client::Client> client_;
  std::shared_ptr<chargewire::client::Session> session_;
};

TEST_F(WaitCheck, AStatementThatTakesManyChecksIsWaitedForWhileTheCheckSaysSo) {
  std::atomic<int> asked{0};
  std::atomic<int64_t> longest{0};
  client_->SetWaitCheck(milliseconds(50), [&](milliseconds waited) {
    asked++;
    if (waited.count() > longest.load()) longest = waited.count();
    return std::string();
  });
  auto result = session_->Execute("think 800");
  ASSERT_TRUE(result.HasRows());
  EXPECT_EQ(Rows(result), 1);
  EXPECT_GE(asked.load(), 5);
  // The wait it was told of grew with the wait: it counts from when the server last sent
  // anything, not from the last check.
  EXPECT_GE(longest.load(), 400);
  // Between two batches too.
  asked = 0;
  auto paused = session_->Execute("pause 600");
  ASSERT_TRUE(paused.HasRows());
  EXPECT_EQ(Rows(paused), 2);
  EXPECT_GE(asked.load(), 5);
}

TEST_F(WaitCheck, ACheckThatSaysWhyNotEndsTheCallWithItsWords) {
  client_->SetWaitCheck(milliseconds(50), [](milliseconds waited) {
    return waited >= milliseconds(300) ? std::string("the server stopped answering elsewhere") : std::string();
  });
  const auto started = std::chrono::steady_clock::now();
  try {
    auto result = session_->Execute("think 5000");
    FAIL() << "the statement was waited for";
  } catch (const chargewire::client::Error& e) {
    EXPECT_EQ(e.code(), "client_wait_abandoned") << e.what();
    EXPECT_EQ(e.detail(), "the server stopped answering elsewhere");
    EXPECT_TRUE(e.IsTransport());
  }
  EXPECT_LT(std::chrono::steady_clock::now() - started, milliseconds(2000));
  // The client goes on with a new connection, and without the check it waits again.
  client_->SetWaitCheck(milliseconds(0), nullptr);
  auto session = client_->CreateSession();
  auto result = session->Execute("think 500");
  ASSERT_TRUE(result.HasRows());
  EXPECT_EQ(Rows(result), 1);
}

TEST_F(WaitCheck, AResultStreamThatStopsInTheMiddleIsGivenUpToo) {
  auto result = session_->Execute("pause 5000");
  ASSERT_TRUE(result.HasRows());
  // Set while the stream is open, from another thread, as a canceller would.
  std::thread([&] {
    client_->SetWaitCheck(milliseconds(50), [](milliseconds waited) {
      return waited >= milliseconds(300) ? std::string("nobody wants these rows any more") : std::string();
    });
  }).join();
  const auto started = std::chrono::steady_clock::now();
  int64_t rows = 0;
  try {
    while (auto batch = result.reader->Next()) rows += batch->num_rows();
    FAIL() << "the stream was read to its end";
  } catch (const chargewire::client::Error& e) {
    EXPECT_EQ(e.code(), "client_wait_abandoned") << e.what();
    EXPECT_EQ(e.detail(), "nobody wants these rows any more");
  }
  EXPECT_LE(rows, 1);
  EXPECT_LT(std::chrono::steady_clock::now() - started, milliseconds(2000));
}

// A client's first request asks the server which spelling of the protocol it speaks. A
// server that takes the connection and never answers (a process stopped where it stands:
// the kernel goes on taking connections and bytes for it) is given up there as anywhere.
TEST(WaitCheckOfANewClient, TheFirstRequestIsGivenUpToo) {
  namespace net = boost::asio;
  net::io_context io;
  // Listening, never accepting: connections complete in the backlog and nothing reads them.
  net::ip::tcp::acceptor silent(io, net::ip::tcp::endpoint(net::ip::address_v4::loopback(), 0));
  silent.listen();
  chargewire::client::Client client(
      chargewire::client::ConnectOptions{.host = "127.0.0.1", .port = silent.local_endpoint().port()});
  client.SetAccessToken("a-token");
  client.SetWaitCheck(milliseconds(50), [](milliseconds waited) {
    return waited >= milliseconds(300) ? std::string("nobody answers there") : std::string();
  });
  auto call = std::async(std::launch::async, [&]() -> std::string {
    try {
      auto session = client.CreateSession();
      return "a session";
    } catch (const chargewire::client::Error& e) {
      return e.code() + ": " + e.detail();
    }
  });
  const bool ended = call.wait_for(std::chrono::seconds(5)) == std::future_status::ready;
  EXPECT_TRUE(ended) << "the client still waits for the silent server";
  // Closing the port ends a call that still waits (its connection is reset).
  silent.close();
  EXPECT_EQ(call.get(), "client_wait_abandoned: nobody answers there");
}

}  // namespace
