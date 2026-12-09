// Session::Abandon: lets go of a session without ending it on the server. Nothing is sent,
// the session's connection is closed and later calls fail, where Close asks the server to
// end the session and waits for its answer. Against a stand-in that records the requests
// it gets and can stop answering a session's requests. And Client::EndSession, which ends
// such a session by its id once the server answers again.
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>

#include "chargewire/client.hpp"
#include "stub_server.hpp"

namespace wc = chargewire::client;
using namespace std::chrono_literals;
using namespace chargewire_test_stub;

namespace {

const std::string kSessions = "/chargewire/v1/sessions";
const std::string kSession = "/chargewire/v1/sessions/s1";

// Serves discovery, a sign-in and session s1; every DELETE is 204. While `silent`, a request
// of the session is answered only after `kHeld`.
constexpr auto kHeld = 1500ms;

struct Stand {
  Stand()
      : stub([this](const Seen& request, int) {
          const std::string path = request.target.substr(0, request.target.find('?'));
          if (silent && path.starts_with(kSession)) std::this_thread::sleep_for(kHeld);
          if (request.method == "GET" && path == "/chargewire") return Discovery();
          if (request.method == "POST" && path == "/chargewire/v1/auth/token") return Token();
          if (request.method == "POST" && path == kSessions) return Created();
          if (const Answer refused = Refusal(); request.method == "DELETE" && refused.status != 0) return refused;
          if (request.method == "DELETE") return Answer{204, "application/json", "", {}};
          return Answer{404, "application/problem+json", R"({"status":404,"code":"not_found","detail":"from the stub"})", {}};
        }) {
    client = std::make_unique<wc::Client>(stub.Options());
    client->SignInWithPassword(/*username=*/"joe", /*password=*/"pw");
  }
  int Ended() { return stub.Count("DELETE", kSession); }
  std::atomic<bool> silent = false;
  // What a DELETE is answered with, once set.
  void Refuse(int status, const std::string& code) {
    std::lock_guard lock(refusal_mutex);
    refusal = Answer{status, "application/problem+json",
                     R"({"status":)" + std::to_string(status) + R"(,"code":")" + code + R"(","detail":"from the stub"})", {}};
  }
  Answer Refusal() {
    std::lock_guard lock(refusal_mutex);
    return refusal;
  }
  std::mutex refusal_mutex;
  Answer refusal{0, "", "", {}};
  StubServer stub;
  std::unique_ptr<wc::Client> client;
};

std::string CodeOf(const std::function<void()>& call) {
  try {
    call();
    return "no error";
  } catch (const wc::Error& e) {
    return e.code();
  }
}

TEST(AbandonSession, NothingIsSentAndTheSessionIsClosedHere) {
  Stand stand;
  auto session = stand.client->CreateSession();
  session->Abandon();
  EXPECT_EQ(stand.Ended(), 0);
  EXPECT_EQ(CodeOf([&] { session->Execute("SELECT 1"); }), "client_session_closed");
  // Nor by what closes a session otherwise: it is closed here already.
  session->Abandon();
  session->Close();
  session.reset();
  EXPECT_EQ(stand.Ended(), 0);
  // The client goes on: a session it closes is ended on the server.
  auto next = stand.client->CreateSession();
  EXPECT_EQ(stand.stub.Count("POST", kSessions), 2);
  next->Close();
  EXPECT_EQ(stand.Ended(), 1);
}

TEST(AbandonSession, AServerThatStoppedAnsweringIsNotAskedAgain) {
  Stand stand;
  stand.client->SetWaitCheck(50ms, [](std::chrono::milliseconds waited) {
    return waited >= 400ms ? std::string("the server says nothing") : std::string();
  });
  // Closed, the session is ended on the server: asked once more, and waited for until the
  // check says not to.
  auto closed = stand.client->CreateSession();
  stand.silent = true;
  EXPECT_EQ(CodeOf([&] { closed->Execute("SELECT 1"); }), "client_wait_abandoned");
  auto started = std::chrono::steady_clock::now();
  closed->Close();
  EXPECT_GE(std::chrono::steady_clock::now() - started, 300ms);
  EXPECT_EQ(stand.Ended(), 1);
  // Abandoned, it is let go of at once and the server hears nothing.
  stand.silent = false;
  auto abandoned = stand.client->CreateSession();
  stand.silent = true;
  EXPECT_EQ(CodeOf([&] { abandoned->Execute("SELECT 1"); }), "client_wait_abandoned");
  started = std::chrono::steady_clock::now();
  abandoned->Abandon();
  abandoned.reset();
  EXPECT_LT(std::chrono::steady_clock::now() - started, 200ms);
  std::this_thread::sleep_for(100ms);
  EXPECT_EQ(stand.Ended(), 1);
}

TEST(EndSession, AnAbandonedSessionIsEndedByItsId) {
  Stand stand;
  auto session = stand.client->CreateSession();
  const std::string id = session->id();
  ASSERT_EQ(id, "s1");
  session->Abandon();
  session.reset();
  ASSERT_EQ(stand.Ended(), 0);
  stand.client->EndSession(id);
  EXPECT_EQ(stand.Ended(), 1);
  // Signed as the client's other requests are, and with no sign-in of its own.
  const int sign_ins = stand.stub.Count("POST", "/chargewire/v1/auth/token");
  std::string create_authorization, end_authorization;
  for (const Seen& request : stand.stub.Requests()) {
    if (request.method == "POST" && request.target == kSessions) create_authorization = request.authorization;
    if (request.method == "DELETE") end_authorization = request.authorization;
  }
  EXPECT_FALSE(end_authorization.empty());
  EXPECT_EQ(end_authorization, create_authorization);
  EXPECT_EQ(sign_ins, 1);
  // On a connection the client had: the abandoned session's was closed, this one is kept.
  const uint64_t opened = stand.client->connections_opened();
  stand.client->EndSession(id);
  EXPECT_EQ(stand.client->connections_opened(), opened);
  // An id is one path segment, whatever is in it.
  stand.client->EndSession("a/b c");
  EXPECT_EQ(stand.stub.Count("DELETE", kSessions + "/a%2Fb%20c"), 1);
  EXPECT_EQ(CodeOf([&] { stand.client->EndSession(""); }), "client_invalid_argument");
}

TEST(EndSession, ASessionTheServerNoLongerHasIsEndedAndARefusalIsAnError) {
  Stand stand;
  stand.Refuse(404, "session_not_found");
  EXPECT_EQ(CodeOf([&] { stand.client->EndSession("s1"); }), "no error");
  // Another 404 is not that answer (a server without the endpoint, a proxy's page).
  stand.Refuse(404, "not_found");
  EXPECT_EQ(CodeOf([&] { stand.client->EndSession("s1"); }), "not_found");
  stand.Refuse(401, "invalid_token");
  EXPECT_EQ(CodeOf([&] { stand.client->EndSession("s1"); }), "invalid_token");
  EXPECT_EQ(stand.stub.Count("POST", "/chargewire/v1/auth/token"), 1);  // an end never signs in again
}

TEST(EndSession, AServerThatDoesNotAnswerIsGivenUp) {
  Stand stand;
  stand.client->SetWaitCheck(50ms, [](std::chrono::milliseconds waited) {
    return waited >= 400ms ? std::string("the server says nothing") : std::string();
  });
  stand.silent = true;
  const auto started = std::chrono::steady_clock::now();
  EXPECT_EQ(CodeOf([&] { stand.client->EndSession("s1"); }), "client_wait_abandoned");
  EXPECT_LT(std::chrono::steady_clock::now() - started, kHeld);
  // Asked again when the server answers, it is ended.
  std::this_thread::sleep_for(kHeld);
  stand.silent = false;
  EXPECT_EQ(CodeOf([&] { stand.client->EndSession("s1"); }), "no error");
}

}  // namespace
