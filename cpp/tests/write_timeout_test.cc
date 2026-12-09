// ServerOptions::write_timeout: how long a client may take none of a response before the
// server drops it. A reader that stops for longer loses its stream (and the unretained
// statement behind it is cancelled, reason "client"); a reader that is slow but keeps
// taking rows keeps its stream however long the whole result takes. Against a server
// started in the test process whose engine hands out one large result.
#include <gtest/gtest.h>

#include <arrow/api.h>
#include <boost/asio.hpp>
#include <boost/json.hpp>
#include <chrono>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "chargewire/client.hpp"
#include "chargewire/server.hpp"

namespace {

namespace json = boost::json;

using chargewire::Error;
using chargewire::ErrorCode;
using chargewire::Principal;

constexpr int64_t kBatchRows = 131072;  // 1 MiB of int64 a batch

// `batches` batches of 1 MiB each: far more than the sockets and the client hold between
// the server and a reader that has stopped.
std::shared_ptr<arrow::RecordBatchReader> Megabytes(int batches) {
  auto schema = arrow::schema({arrow::field("v", arrow::int64())});
  arrow::Int64Builder builder;
  EXPECT_TRUE(builder.Reserve(kBatchRows).ok());
  for (int64_t i = 0; i < kBatchRows; i++) builder.UnsafeAppend(i);
  std::shared_ptr<arrow::Array> values;
  EXPECT_TRUE(builder.Finish(&values).ok());
  auto batch = arrow::RecordBatch::Make(schema, kBatchRows, {values});
  return arrow::RecordBatchReader::Make(std::vector<std::shared_ptr<arrow::RecordBatch>>(static_cast<std::size_t>(batches), batch))
      .ValueOrDie();
}

class BigSession : public chargewire::EngineSession {
 public:
  chargewire::StatementOutcome Execute(std::string_view sql, const json::value&) override {
    if (sql.starts_with("megabytes ")) return {.rows = Megabytes(std::stoi(std::string(sql.substr(10))))};
    throw Error(ErrorCode::kSqlError, "unknown statement: " + std::string(sql));
  }
};

class BigEngine : public chargewire::Backend {
 public:
  chargewire::ServerIdentity Identity() override { return {"write-timeout-test", "0"}; }
  std::unique_ptr<chargewire::EngineSession> OpenSession(const Principal&, const std::string&, const json::object&) override {
    return std::make_unique<BigSession>();
  }
};

class AnyPassword : public chargewire::Authenticator {
 public:
  Principal AuthenticatePassword(std::string_view username, std::string_view) override {
    return Principal{.name = std::string(username), .role = "admin"};
  }
  json::array GrantTypes() override { return {"password"}; }
};

class WriteTimeout : public ::testing::Test {
 protected:
  static constexpr auto kTimeout = std::chrono::milliseconds(500);
  void SetUp() override {
    chargewire::ServerOptions options;
    options.host = "127.0.0.1";
    options.write_timeout = kTimeout;
    server_ = std::make_unique<chargewire::Server>(options, std::make_shared<BigEngine>(), std::make_shared<AnyPassword>());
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
  std::unique_ptr<chargewire::Server> server_;
  std::unique_ptr<chargewire::client::Client> client_;
  std::shared_ptr<chargewire::client::Session> session_;
};

TEST_F(WriteTimeout, AReaderThatTakesNothingForLongerIsDropped) {
  auto result = session_->Execute("megabytes 256");
  ASSERT_TRUE(result.HasRows());
  ASSERT_NE(result.reader->Next(), nullptr);
  // Nothing is taken for four times the limit: the server's writes stand still, and it
  // gives the reader up.
  std::this_thread::sleep_for(4 * kTimeout);
  int64_t batches = 1;
  try {
    while (result.reader->Next()) batches++;
    FAIL() << "all " << batches << " batches arrived after a pause of four write timeouts";
  } catch (const chargewire::client::Error& e) {
    // The stream ended without its end; its statement says why (spec §6.5: an unretained
    // result that was not read to the end is cancelled).
    EXPECT_EQ(e.code(), "statement_cancelled") << e.what();
    EXPECT_LT(batches, 256);
  }
  // The session is as usable as after any abandoned result.
  auto again = session_->Execute("megabytes 2");
  ASSERT_TRUE(again.HasRows());
  int64_t rows = 0;
  while (auto batch = again.reader->Next()) rows += batch->num_rows();
  EXPECT_EQ(rows, 2 * kBatchRows);
}

TEST_F(WriteTimeout, ASlowReaderThatKeepsTakingRowsIsNot) {
  // A batch every 100 ms: the result takes six times the limit to read, and no pause in it
  // comes near the limit. The limit counts from the last bytes the client took, not from
  // when a write began.
  auto result = session_->Execute("megabytes 30");
  ASSERT_TRUE(result.HasRows());
  const auto started = std::chrono::steady_clock::now();
  int64_t rows = 0;
  while (auto batch = result.reader->Next()) {
    rows += batch->num_rows();
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }
  EXPECT_EQ(rows, 30 * kBatchRows);
  EXPECT_GT(std::chrono::steady_clock::now() - started, 5 * kTimeout);
}

TEST_F(WriteTimeout, AWriteThatTakesLongerThanTheLimitGoesOnWhileItsBytesAreTaken) {
  // A reader of 24 KiB every 20 ms (1.2 MiB/s) behind a small receive buffer: once the
  // server's send buffer is full, each of its writes of a megabyte takes most of a second,
  // longer than the limit, and bytes of it are taken all the while. The whole result
  // arrives. (A limit counted from the start of each write dropped this reader.)
  namespace net = boost::asio;
  net::io_context io;
  net::ip::tcp::socket socket(io);
  socket.open(net::ip::tcp::v4());
  socket.set_option(net::socket_base::receive_buffer_size(64 * 1024));
  socket.connect(net::ip::tcp::endpoint(net::ip::make_address("127.0.0.1"), server_->port()));
  const std::string body = R"({"sql":"megabytes 8"})";
  const std::string request = "POST /chargewire/v1/sessions/" + session_->id() + "/statements HTTP/1.1\r\n"
                              "Host: 127.0.0.1\r\nAuthorization: Bearer " + client_->access_token() + "\r\n"
                              "Accept: application/vnd.apache.arrow.stream\r\nContent-Type: application/json\r\n"
                              "Connection: close\r\nContent-Length: " + std::to_string(body.size()) + "\r\n\r\n" + body;
  net::write(socket, net::buffer(request));
  std::string tail;  // the last bytes read: a complete chunked body ends with its last chunk
  std::size_t total = 0;
  std::vector<char> piece(24 * 1024);
  const auto started = std::chrono::steady_clock::now();
  for (;;) {
    boost::system::error_code ec;
    const std::size_t got = socket.read_some(net::buffer(piece), ec);
    total += got;
    tail.append(piece.data(), got);
    if (tail.size() > 16) tail.erase(0, tail.size() - 16);
    if (ec) break;
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  }
  EXPECT_GT(total, std::size_t{8} * 1024 * 1024) << "the stream was cut after " << total << " bytes";
  EXPECT_TRUE(tail.ends_with("\r\n0\r\n\r\n")) << "the body did not end with its last chunk";
  EXPECT_GT(std::chrono::steady_clock::now() - started, 6 * kTimeout);
}

}  // namespace
