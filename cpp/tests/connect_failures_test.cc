// Why a server could not be reached (Error::failure, Error::technical), and
// ConnectOptions::login_timeout, which ends the wait for one that takes the connection and never
// answers without cutting short a statement, a server that resumes or a person signing in in a
// browser. The texts and codes other callers read stay what they were.
#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <utility>

#include "chargewire/client.hpp"
#include "scripted_listener.hpp"
#include "stub_server.hpp"
#include "transport.hpp"

namespace wc = chargewire::client;
using namespace std::chrono_literals;
using namespace chargewire_test_stub;
using std::chrono::steady_clock;
using wc::Failure;

namespace {

// How many times slower than a laptop this machine may be, for the upper bounds only.
int Patience() {
  const char* scale = std::getenv("CHARGEWIRE_TEST_TIMEOUT_SCALE");
  return scale != nullptr ? std::max(1, std::atoi(scale)) : 1;
}

wc::ConnectOptions To(uint16_t port, bool tls = false, const std::string& roots = "") {
  wc::ConnectOptions options;
  options.host = "127.0.0.1";
  options.port = port;
  options.tls.enabled = tls;
  options.tls.root_certs_file = roots;
  options.connect_lazily_when_stopped = true;
  return options;
}

wc::Error SignInError(const wc::ConnectOptions& options) {
  try {
    wc::Client client(options);
    client.SignInWithPassword("joe", "pw");
  } catch (const wc::Error& e) {
    return e;
  }
  ADD_FAILURE() << "signed in";
  return wc::Error(0, "", "");
}

}  // namespace

TEST(ConnectFailures, AServerThatIsNotThere) {
  const uint16_t closed = ClosedPort();
  auto down = SignInError(To(closed));
  EXPECT_EQ(down.failure(), Failure::kConnectFailed);
  EXPECT_EQ(down.code(), "client_connection_failed");
  EXPECT_FALSE(down.technical().empty());
  EXPECT_EQ(down.detail(), "could not connect to http://127.0.0.1:" + std::to_string(closed) + ": " + down.technical());

  auto options = To(31337);
  options.host = "no-such-host.invalid";
  auto unknown = SignInError(options);
  EXPECT_EQ(unknown.failure(), Failure::kHostNotFound);
  EXPECT_EQ(unknown.detail().find("could not resolve host 'no-such-host.invalid': "), 0u) << unknown.detail();
}

TEST(ConnectFailures, AServerThatNeverAnswersIsGivenUpAfterTheLoginTimeout) {
  for (const bool tls : {false, true}) {
    ScriptedListener silent(std::nullopt);
    auto options = To(silent.port(), tls);
    options.connect_timeout = 60s;
    options.login_timeout = 1s;
    const auto started = steady_clock::now();
    const auto error = SignInError(options);
    const auto took = steady_clock::now() - started;
    EXPECT_EQ(error.failure(), tls ? Failure::kHandshakeTimedOut : Failure::kNoAnswer) << error.detail();
    EXPECT_EQ(error.status(), 0);
    EXPECT_GE(took, 950ms);
    EXPECT_LT(took, 10s * Patience());
    EXPECT_EQ(silent.connections(), 1) << "asked again after the timeout";
  }
}

TEST(ConnectFailures, ASessionWithATokenIsGivenUpToo) {
  ScriptedListener silent(std::nullopt);
  auto options = To(silent.port());
  options.login_timeout = 500ms;
  wc::Client client(options);
  client.SetAccessToken("t");
  try {
    client.CreateSession();
    FAIL() << "created";
  } catch (const wc::Error& e) {
    EXPECT_EQ(e.failure(), Failure::kNoAnswer) << e.detail();
  }
}

TEST(ConnectFailures, WithoutALoginTimeoutNothingChanges) {
  EXPECT_EQ(wc::ConnectOptions{}.login_timeout, 0ms);
  // Longer than the connect timeout, which never bounded an answer.
  StubServer slow([](const Seen& request, int) {
    if (request.method == "GET") std::this_thread::sleep_for(700ms);
    return request.method == "GET" ? Discovery() : Token();
  });
  auto options = slow.Options();
  options.connect_timeout = 300ms;
  wc::Client client(options);
  client.SignInWithPassword("joe", "pw");
  EXPECT_TRUE(client.SignedIn());
}

TEST(ConnectFailures, ASignInIsGivenLongerThanAShortLoginTimeout) {
  // A server that resumes may hold a sign-in: min_sign_in_wait, not login_timeout, bounds it.
  StubServer holding([](const Seen& request, int) {
    if (request.method == "GET") return Discovery();
    std::this_thread::sleep_for(900ms);
    return request.target.ends_with("/sessions") ? Created() : Token();
  });
  auto options = holding.Options();
  options.login_timeout = 300ms;
  options.min_sign_in_wait = 60s;
  wc::Client client(options);
  client.SignInWithPassword("joe", "pw");
  EXPECT_EQ(client.CreateSession()->id(), "s1");

  options.min_sign_in_wait = 400ms;  // and not without end
  wc::Client impatient(options);
  try {
    impatient.SignInWithPassword("joe", "pw");
    FAIL() << "signed in";
  } catch (const wc::Error& e) {
    EXPECT_EQ(e.failure(), Failure::kNoAnswer) << e.detail();
  }
}

TEST(ConnectFailures, AServerThatResumesIsWaitedForPastTheLoginTimeout) {
  StubServer resuming([](const Seen& request, int nth) {
    if (request.method == "GET") return Discovery();
    if (nth < 3) return Resuming("1");
    return request.target.ends_with("/sessions") ? Created() : Token();
  });
  // The waits take the time they say, scaled down: 3 of 400 ms are more than either limit.
  wc::detail::SetResumeSleepForTesting([](std::chrono::milliseconds) { std::this_thread::sleep_for(400ms); });
  auto options = resuming.Options();
  options.login_timeout = 1s;
  options.min_sign_in_wait = 1s;
  wc::Client client(options);
  const auto started = steady_clock::now();
  client.SignInWithPassword("joe", "pw");
  auto session = client.CreateSession();
  wc::detail::SetResumeSleepForTesting(nullptr);
  EXPECT_GE(steady_clock::now() - started, 2400ms);
  EXPECT_EQ(resuming.Count("POST", "/chargewire/v1/auth/token"), 4);
}

TEST(ConnectFailures, ALongStatementIsNotCutShort) {
  StubServer stub([](const Seen& request, int) -> Answer {
    if (request.method == "GET") return Discovery();
    if (request.target.ends_with("/statements")) {
      std::this_thread::sleep_for(1500ms);
      return {200, "application/json", R"({"statement_id":"q1","state":"succeeded","result":{"kind":"update","rows_affected":3}})", {}};
    }
    if (request.method == "DELETE") return {204, "application/json", "", {}};
    return request.target.ends_with("/sessions") ? Created() : Token();
  });
  auto options = stub.Options();
  options.login_timeout = options.min_sign_in_wait = 500ms;
  wc::Client client(options);
  client.SignInWithPassword("joe", "pw");
  auto session = client.CreateSession();
  const auto result = session->Execute("UPDATE t SET a = 1");
  ASSERT_TRUE(result.document);
  EXPECT_EQ(result.document->rows_affected, 3);
}

TEST(ConnectFailures, APersonInABrowserIsNotCutShort) {
  StubServer stub([](const Seen& request, int nth) -> Answer {
    if (request.method == "GET") return Discovery();
    if (request.target.ends_with("/flows")) {
      return {201, "application/json", R"({"flow_id":"f1","poll_secret":"p","authorize_url":"https://idp.example/x","poll_interval_s":1})", {}};
    }
    if (nth < 2) return {200, "application/json", R"({"state":"pending"})", {}};
    return {200, "application/json", R"({"state":"complete","access_token":"t","expires_in":3600})", {}};
  });
  auto options = stub.Options();
  options.login_timeout = options.min_sign_in_wait = 700ms;  // less than the two seconds of polls
  wc::Client client(options);
  client.SignInWithBrowser([](const std::string&) {}, 60s);
  EXPECT_TRUE(client.SignedIn());
}

TEST(ConnectFailures, EncryptionThatDoesNotMatch) {
  ScriptedListener plain(HttpAnswer("400 Bad Request", ""));
  auto error = SignInError(To(plain.port(), true));
  EXPECT_EQ(error.failure(), Failure::kNotTls) << error.detail();
  EXPECT_EQ(error.code(), "client_tls_failed");
  EXPECT_NE(error.detail().find("the TLS handshake with https://127.0.0.1:"), std::string::npos) << error.detail();

  ScriptedListener closes("");
  EXPECT_EQ(SignInError(To(closes.port(), true)).failure(), Failure::kHandshakeClosed);
  EXPECT_EQ(SignInError(To(closes.port(), false)).failure(), Failure::kNoHttpAnswer);

  // A TLS server's alert, read as an HTTP answer.
  ScriptedListener alert(std::string("\x15\x03\x01\x00\x02\x02\x46\r\n\r\n", 11));
  EXPECT_EQ(SignInError(To(alert.port(), false)).failure(), Failure::kNoHttpAnswer);
}

TEST(ConnectFailures, AnotherWebServer) {
  for (const std::string& body : {std::string("<html></html>"), std::string()}) {
    for (const std::string status : {"200 OK", "404 Not Found", "301 Moved Permanently"}) {
      ScriptedListener web(HttpAnswer(status, body));
      const auto error = SignInError(To(web.port()));
      EXPECT_EQ(error.failure(), Failure::kNotChargewire) << status << ": " << error.detail();
      EXPECT_EQ(std::to_string(error.status()), status.substr(0, 3));
    }
  }
  // A problem document from a Chargewire server is its own answer.
  StubServer refuses([](const Seen& request, int) -> Answer {
    if (request.method == "GET") return Discovery();
    return {401, "application/problem+json", R"({"status":401,"code":"invalid_credentials","detail":"no"})", {}};
  });
  const auto refused = SignInError(refuses.Options());
  EXPECT_EQ(refused.code(), "invalid_credentials");
  EXPECT_EQ(refused.failure(), Failure::kNone);
}

TEST(ConnectFailures, CertificatesThatDoNotVerifyAreToldApart) {
  const TestFolder folder;
  const auto ca = MakeCertificate("DNS:ca", -10, 10, nullptr, true);
  const auto other_ca = MakeCertificate("DNS:ca", -10, 10, nullptr, true);  // the same name, another key
  const auto expired_ca = MakeCertificate("DNS:ca", -10, -1, nullptr, true);
  const std::string roots = folder.Write("ca.pem", ca.certificate);
  struct Case {
    const char* name;
    TestCertificate server;
    std::string roots;
    Failure failure;
  };
  const Case cases[] = {
      {"self-signed", MakeCertificate("IP:127.0.0.1", -1, 1), roots, Failure::kCertificateUntrusted},
      {"another CA of the same name", MakeCertificate("IP:127.0.0.1", -1, 1, &other_ca), roots, Failure::kCertificateUntrusted},
      {"expired", MakeCertificate("IP:127.0.0.1", -3, -2, &ca), roots, Failure::kCertificateExpired},
      {"not valid yet", MakeCertificate("IP:127.0.0.1", 2, 3, &ca), roots, Failure::kCertificateNotYetValid},
      {"another name", MakeCertificate("DNS:db.example.com", -1, 1, &ca), roots, Failure::kCertificateWrongName},
      {"an expired CA", MakeCertificate("IP:127.0.0.1", -1, 1, &expired_ca), folder.Write("expired.pem", expired_ca.certificate),
       Failure::kCertificateExpired},
  };
  for (const auto& c : cases) {
    ScriptedListener server(HttpAnswer("200 OK", ""), c.server);
    const auto error = SignInError(To(server.port(), true, c.roots));
    EXPECT_EQ(error.failure(), c.failure) << c.name << ": " << error.technical();
    EXPECT_FALSE(error.technical().empty()) << c.name;
    EXPECT_EQ(error.code(), "client_tls_failed") << c.name;
    // What the callers that match the text look for. OpenSSL reports a signature that does not
    // match by the error of the check itself.
    if (std::string(c.name) == "another CA of the same name") continue;
    EXPECT_NE(error.detail().find("certificate verify failed"), std::string::npos) << c.name << ": " << error.detail();
  }
  // The same certificate, trusted and valid: the server is reached.
  ScriptedListener good(HttpAnswer("200 OK", "<html></html>"), MakeCertificate("IP:127.0.0.1", -1, 1, &ca));
  EXPECT_EQ(SignInError(To(good.port(), true, roots)).failure(), Failure::kNotChargewire);
}
