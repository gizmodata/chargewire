// Partitions held by other servers (spec §6.2, capability result_locations): a
// coordinator whose engine hands two partitions of a result to a worker under the
// coordinator's own ids (Chargewire-Serve-As, over the worker's listener for it), a
// client that follows the locations and reads each partition where it is with the same
// token, and the alias registry the listeners share. Two servers in the test process:
// the coordinator (a public listener) and the worker (a cluster listener that takes
// Serve-As); one engine class serves both.
#include <gtest/gtest.h>

#include <arrow/api.h>
#include <boost/asio.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>
#include <boost/json.hpp>
#include <algorithm>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

#include "chargewire/client.hpp"
#include "chargewire/server.hpp"
#include "auth.hpp"
#include "sessions.hpp"

namespace {

namespace beast = boost::beast;
namespace http = beast::http;
namespace json = boost::json;
namespace net = boost::asio;

using chargewire::Error;
using chargewire::ErrorCode;
using chargewire::Principal;

std::shared_ptr<arrow::RecordBatchReader> Rows(int64_t from, int64_t count) {
  auto schema = arrow::schema({arrow::field("v", arrow::int64())});
  arrow::Int64Builder builder;
  for (int64_t i = 0; i < count; i++) EXPECT_TRUE(builder.Append(from + i).ok());
  std::shared_ptr<arrow::Array> values;
  EXPECT_TRUE(builder.Finish(&values).ok());
  return arrow::RecordBatchReader::Make({arrow::RecordBatch::Make(schema, count, {values})}).ValueOrDie();
}

// What the coordinator's engine needs to hand partitions out: where the worker is, and a
// way to submit there as the principal.
struct Lab {
  std::string worker_url;  // http://127.0.0.1:<port>/chargewire
  uint16_t worker_port = 0;
  std::mutex mutex;
  std::vector<bool> told;  // every SetResultLocations value the coordinator's engine saw
  bool misbehave = false;  // hand partitions out even when not told
  int released = 0;        // on_release calls
};

class LabSession : public chargewire::EngineSession {
 public:
  LabSession(std::shared_ptr<Lab> lab, Principal principal, std::string session_id)
      : lab_(std::move(lab)), principal_(std::move(principal)), session_id_(std::move(session_id)) {}
  void SetStatementId(std::string_view id) override { statement_id_ = std::string(id); }
  void SetResultLocations(bool remote) override {
    remote_ = remote;
    std::lock_guard lock(lab_->mutex);
    lab_->told.push_back(remote);
  }
  chargewire::StatementOutcome Execute(std::string_view sql, const json::value&) override {
    if (sql.starts_with("part ")) return {.rows = Rows(10 * std::stoll(std::string(sql.substr(5))), 3)};
    if (sql == "remote") {
      bool hand_out = remote_;
      {
        std::lock_guard lock(lab_->mutex);
        hand_out = hand_out || lab_->misbehave;
      }
      if (!hand_out) return {.rows = Rows(1, 3)};
      // Two partitions on the worker, under this statement's ids, as the principal, in a
      // worker session of this statement's own, closed when the statement is let go.
      if (!worker_) {
        worker_ = std::make_unique<chargewire::client::Client>(
            chargewire::client::ConnectOptions{.host = "127.0.0.1", .port = lab_->worker_port});
        worker_->SignInWithPassword(/*username=*/principal_.name, /*password=*/"x");
      }
      std::shared_ptr<chargewire::client::Session> held = worker_->CreateSession();
      for (int partition : {1, 2}) {
        chargewire::client::StatementOptions options;
        options.retain_result = true;
        options.serve_as = session_id_ + "/" + statement_id_ + "/" + std::to_string(partition);
        auto document = held->Submit("part " + std::to_string(partition), /*wait_s=*/5, options);
        if (document.state != "succeeded") throw Error(ErrorCode::kInternalError, "the worker's part is " + document.state);
      }
      auto lab = lab_;
      return {.rows = Rows(1, 3),
              .remote_partitions = {lab_->worker_url, lab_->worker_url},
              .on_release = [held, lab] {
                std::lock_guard lock(lab->mutex);
                lab->released += 1;
                held->Close();
              }};
    }
    throw Error(ErrorCode::kSqlError, "unknown statement: " + std::string(sql));
  }

 private:
  std::shared_ptr<Lab> lab_;
  Principal principal_;
  std::string session_id_;
  std::string statement_id_;
  bool remote_ = false;
  std::unique_ptr<chargewire::client::Client> worker_;
};

class LabEngine : public chargewire::Backend {
 public:
  explicit LabEngine(std::shared_ptr<Lab> lab) : lab_(std::move(lab)) {}
  chargewire::ServerIdentity Identity() override { return {"result-locations-test", "0"}; }
  chargewire::BackendCapabilities Capabilities() override { return {.result_locations = true}; }
  std::unique_ptr<chargewire::EngineSession> OpenSession(const Principal& principal, const std::string& session_id,
                                                      const json::object&) override {
    return std::make_unique<LabSession>(lab_, principal, session_id);
  }

 private:
  std::shared_ptr<Lab> lab_;
};

class AnyPassword : public chargewire::Authenticator {
 public:
  // The password stands for the token's other claims (a scope, catalog rules): it is the
  // principal's authority key.
  Principal AuthenticatePassword(std::string_view username, std::string_view password) override {
    return Principal{.name = std::string(username), .role = "admin", .authority_key = std::string(password)};
  }
  json::array GrantTypes() override { return {"password"}; }
};

struct Answer {
  int status;
  std::string body;
};

class ResultLocations : public ::testing::Test {
 protected:
  void SetUp() override {
    auto engine = std::make_shared<LabEngine>(lab_);
    auto authenticator = std::make_shared<AnyPassword>();
    auto aliases = std::make_shared<chargewire::detail::AliasRegistry>();
    // One token service for both, as two listeners of one process have: the client's
    // token is good at the worker too.
    auto tokens = std::make_shared<chargewire::detail::TokenStore>(std::chrono::hours(1));
    chargewire::ServerOptions worker;
    worker.host = "127.0.0.1";
    worker.serve_as_aliases = true;
    worker.aliases = aliases;
    worker_ = std::make_unique<chargewire::Server>(worker, engine, authenticator, tokens);
    worker_->Start();
    lab_->worker_port = worker_->port();
    lab_->worker_url = "http://127.0.0.1:" + std::to_string(worker_->port()) + "/chargewire";
    chargewire::ServerOptions coordinator;
    coordinator.host = "127.0.0.1";
    coordinator.aliases = aliases;  // shared, as two listeners of one process share it
    coordinator_ = std::make_unique<chargewire::Server>(coordinator, engine, authenticator, tokens);
    coordinator_->Start();
    client_ = std::make_unique<chargewire::client::Client>(
        chargewire::client::ConnectOptions{.host = "127.0.0.1", .port = coordinator_->port()});
    client_->SignInWithPassword(/*username=*/"alice", /*password=*/"x");
    session_ = client_->CreateSession();
  }
  void TearDown() override {
    session_.reset();
    client_.reset();
    coordinator_->Stop();
    worker_->Stop();
  }
  std::vector<int64_t> Values(chargewire::client::ResultReader& reader) {
    std::vector<int64_t> out;
    for (auto batch = reader.Next(); batch; batch = reader.Next()) {
      const auto& column = static_cast<const arrow::Int64Array&>(*batch->column(0));
      for (int64_t i = 0; i < column.length(); i++) out.push_back(column.Value(i));
    }
    std::sort(out.begin(), out.end());
    return out;
  }
  std::vector<bool> Told() {
    std::lock_guard lock(lab_->mutex);
    return lab_->told;
  }
  // A raw request to a server, as the client's own calls would not make it.
  Answer Send(uint16_t port, http::verb method, const std::string& target, const std::string& token,
              const std::vector<std::pair<std::string, std::string>>& headers = {}, const std::string& body = {}) {
    net::io_context io;
    beast::tcp_stream stream(io);
    stream.connect(net::ip::tcp::endpoint(net::ip::make_address("127.0.0.1"), port));
    http::request<http::string_body> request{method, target, 11};
    request.set(http::field::host, "127.0.0.1");
    if (!token.empty()) request.set(http::field::authorization, "Bearer " + token);
    for (const auto& [name, value] : headers) request.insert(name, value);
    if (!body.empty()) {
      request.set(http::field::content_type, "application/json");
      request.body() = body;
    }
    request.prepare_payload();
    http::write(stream, request);
    beast::flat_buffer buffer;
    http::response<http::string_body> response;
    http::read(stream, buffer, response);
    beast::error_code ec;
    stream.socket().shutdown(net::ip::tcp::socket::shutdown_both, ec);
    return {static_cast<int>(response.result_int()), response.body()};
  }
  std::string TokenFor(uint16_t port, const std::string& username, const std::string& password = "x") {
    const Answer answer = Send(port, http::verb::post, "/chargewire/v1/auth/token", "", {},
                               json::serialize(json::object{{"grant_type", "password"},
                                                            {"username", username},
                                                            {"password", password}}));
    EXPECT_EQ(answer.status, 200) << answer.body;
    return std::string(json::parse(answer.body).at("access_token").as_string());
  }

  std::shared_ptr<Lab> lab_ = std::make_shared<Lab>();
  std::unique_ptr<chargewire::Server> worker_;
  std::unique_ptr<chargewire::Server> coordinator_;
  std::unique_ptr<chargewire::client::Client> client_;
  std::unique_ptr<chargewire::client::Session> session_;
};

TEST_F(ResultLocations, AClientThatFollowsLocationsReadsEachPartitionWhereItIs) {
  chargewire::client::StatementOptions options;
  options.follow_locations = true;
  auto result = session_->Execute("remote", options);
  ASSERT_TRUE(result.HasRows());
  EXPECT_EQ(Values(*result.reader), (std::vector<int64_t>{1, 2, 3, 10, 11, 12, 20, 21, 22}));
  EXPECT_EQ(Told(), (std::vector<bool>{true, false})) << "told for the run, untold after";
  // The document says where each partition is.
  auto document = session_->Status(result.statement_id);
  ASSERT_EQ(document.partitions.size(), 3u);
  EXPECT_EQ(document.partitions[0].location, "");
  EXPECT_EQ(document.partitions[1].location, lab_->worker_url);
  EXPECT_EQ(document.partitions[2].location, lab_->worker_url);
  EXPECT_EQ(document.partitions[0].rows, 3);
}

TEST_F(ResultLocations, AClientThatDoesNotAskGetsItsResultHere) {
  auto result = session_->Execute("remote");
  ASSERT_TRUE(result.HasRows());
  EXPECT_EQ(Values(*result.reader), (std::vector<int64_t>{1, 2, 3}));
  EXPECT_EQ(Told(), (std::vector<bool>{})) << "an engine is told only when the client asked";
  auto document = session_->Status(result.statement_id);
  ASSERT_EQ(document.partitions.size(), 1u);
  EXPECT_EQ(document.partitions[0].location, "");
}

TEST_F(ResultLocations, AnEngineThatHandsOutPartitionsUnaskedFailsTheStatement) {
  // The client did not say it can read elsewhere, so a location would strand it: the
  // statement fails as the server's fault, and the client's rows never arrive crosswise.
  {
    std::lock_guard lock(lab_->mutex);
    lab_->misbehave = true;
  }
  try {
    session_->Execute("remote");
    FAIL() << "the statement ran";
  } catch (const chargewire::client::Error& error) {
    EXPECT_EQ(error.code(), "internal_error");
    EXPECT_NE(std::string(error.what()).find("did not allow"), std::string::npos) << error.what();
  }
}

TEST_F(ResultLocations, ARemotePartitionIsNotReadAtTheCoordinator) {
  chargewire::client::StatementOptions options;
  options.follow_locations = true;
  auto document = session_->Submit("remote", /*wait_s=*/5, options);
  ASSERT_EQ(document.state, "succeeded");
  const Answer answer = Send(coordinator_->port(), http::verb::get,
                             "/chargewire/v1/sessions/" + session_->id() + "/statements/" + document.statement_id +
                                 "/result?partition=1",
                             TokenFor(coordinator_->port(), "alice"));
  EXPECT_EQ(answer.status, 400) << answer.body;
  EXPECT_NE(answer.body.find("is held by " + lab_->worker_url), std::string::npos) << answer.body;
}

TEST_F(ResultLocations, AnAliasServesItsPrincipalOnlyAndOnlyTheWorkerTakesServeAs) {
  chargewire::client::StatementOptions options;
  options.follow_locations = true;
  auto document = session_->Submit("remote", /*wait_s=*/5, options);
  ASSERT_EQ(document.state, "succeeded");
  const std::string path =
      "/chargewire/v1/sessions/" + session_->id() + "/statements/" + document.statement_id + "/result?partition=1";
  // alice reads her partition at the worker; bob, with the same ids, finds no session.
  EXPECT_EQ(Send(worker_->port(), http::verb::get, path, TokenFor(worker_->port(), "alice")).status, 200);
  const Answer bob = Send(worker_->port(), http::verb::get, path, TokenFor(worker_->port(), "bob"));
  EXPECT_EQ(bob.status, 404) << bob.body;
  EXPECT_NE(bob.body.find("session_not_found"), std::string::npos) << bob.body;
  // Nor does a token of alice's with other claims (another authority key: a narrower scope,
  // catalog rules): it is not the identity the statement ran as.
  const Answer narrower = Send(worker_->port(), http::verb::get, path, TokenFor(worker_->port(), "alice", "narrower"));
  EXPECT_EQ(narrower.status, 404) << narrower.body;
  EXPECT_NE(narrower.body.find("session_not_found"), std::string::npos) << narrower.body;
  // The public listener refuses Serve-As outright.
  const std::string token = TokenFor(coordinator_->port(), "alice");
  const Answer refused =
      Send(coordinator_->port(), http::verb::post, "/chargewire/v1/sessions/" + session_->id() + "/statements", token,
           {{"Chargewire-Serve-As", session_->id() + "/" + document.statement_id + "/9"}}, R"({"sql": "part 9"})");
  EXPECT_EQ(refused.status, 400) << refused.body;
  EXPECT_NE(refused.body.find("not accepted on this listener"), std::string::npos) << refused.body;
  // And the worker refuses a malformed one.
  const Answer malformed =
      Send(worker_->port(), http::verb::post, "/chargewire/v1/sessions", TokenFor(worker_->port(), "alice"), {}, "{}");
  ASSERT_EQ(malformed.status, 201) << malformed.body;
  const std::string worker_session = std::string(json::parse(malformed.body).at("session_id").as_string());
  for (const std::string header : {"nonsense", "s/q/", "s/q/zero", "s/q/0", "s/q/-1"}) {
    const Answer bad = Send(worker_->port(), http::verb::post, "/chargewire/v1/sessions/" + worker_session + "/statements",
                            TokenFor(worker_->port(), "alice"), {{"Chargewire-Serve-As", header}}, R"({"sql": "part 9"})");
    EXPECT_EQ(bad.status, 400) << header << ": " << bad.body;
    EXPECT_NE(bad.body.find("<session_id>/<statement_id>/<partition>"), std::string::npos) << header << ": " << bad.body;
  }
}

TEST_F(ResultLocations, TheEngineIsToldWhenTheStatementIsLetGoAndTheAliasDiesWithTheWorkersSession) {
  chargewire::client::StatementOptions options;
  options.follow_locations = true;
  auto document = session_->Submit("remote", /*wait_s=*/5, options);
  ASSERT_EQ(document.state, "succeeded");
  const std::string path =
      "/chargewire/v1/sessions/" + session_->id() + "/statements/" + document.statement_id + "/result?partition=2";
  const std::string token = TokenFor(worker_->port(), "alice");
  EXPECT_EQ(Send(worker_->port(), http::verb::get, path, token).status, 200);
  auto released = [&] {
    std::lock_guard lock(lab_->mutex);
    return lab_->released;
  };
  EXPECT_EQ(released(), 0) << "the result is still held";
  // Deleting the statement lets it go: the engine is told, closes its worker session, and
  // the partition is no longer served under the coordinator's ids.
  session_->DeleteStatement(document.statement_id);
  EXPECT_EQ(released(), 1);
  const Answer gone = Send(worker_->port(), http::verb::get, path, token);
  EXPECT_EQ(gone.status, 404) << gone.body;
  // Closing the session releases what it still holds.
  auto second = session_->Submit("remote", /*wait_s=*/5, options);
  ASSERT_EQ(second.state, "succeeded");
  session_.reset();
  EXPECT_EQ(released(), 2);
}

}  // namespace
