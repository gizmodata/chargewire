// Why a server could not be reached (Error::failure, Error::technical), and
// ConnectOptions::login_timeout, which ends the wait for one that takes the connection and never
// answers without cutting short a statement, a server that resumes or a person signing in in a
// browser. The texts and codes other callers read stay what they were.
#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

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

// A line break in the token would end its header and start another.
TEST(ConnectFailures, AnAccessTokenThatWouldBreakItsHeaderIsRefused) {
  std::atomic<int> sent = 0;
  StubServer stub([&](const Seen& request, int) {
    if (request.target.ends_with("/sessions")) sent += request.authorization == "Bearer a-token" ? 1 : 100;
    return request.method == "GET" ? Discovery() : Created();
  });
  wc::Client client(stub.Options());
  for (const std::string token : {"s3cret\nmore", "s3cret\r\nX-Added: 1", "\ns3cret", "s3cret\tmore", "s3cret\x01", "s3cret\x7Fmore"}) {
    try {
      client.SetAccessToken(token);
      ADD_FAILURE() << "accepted";
    } catch (const wc::Error& e) {
      EXPECT_EQ(e.code(), "client_invalid_token");
      EXPECT_EQ(e.detail().find("s3cret"), std::string::npos) << e.detail();
    }
    EXPECT_FALSE(client.SignedIn());
  }
  int sessions = 0;
  for (const std::string end : {"", " ", "\t", "\r\n", "\n", " \n\n"}) {  // read from a file
    client.SetAccessToken("a-token" + end);
    EXPECT_NO_THROW(client.CreateSession());
    EXPECT_EQ(sent, ++sessions);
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
  EXPECT_EQ(SignInError(To(alert.port(), false)).failure(), Failure::kTlsAnswer);
  // The alert as it really comes: seven bytes and no line end.
  ScriptedListener bare(std::string("\x15\x03\x01\x00\x02\x02\x46", 7));
  EXPECT_EQ(SignInError(To(bare.port(), false)).failure(), Failure::kTlsAnswer);
  // Something else altogether, an SSH server here.
  ScriptedListener ssh("SSH-2.0-OpenSSH_9.9\r\n");
  const auto other = SignInError(To(ssh.port(), false));
  EXPECT_EQ(other.failure(), Failure::kNotHttp) << other.detail();
  EXPECT_TRUE(other.answered());
}

TEST(ConnectFailures, AFirstConnectionTheNetworkDropsIsMadeAgain) {
  for (const std::string base : {"/chargewire", "/elsewhere"}) {
    StubServer stub([&](const Seen& request, int) {
      if (request.method == "GET") return Discovery();
      return request.target.ends_with("/sessions") ? Created() : Token();
    });
    stub.DropConnections(1);
    auto options = stub.Options();
    options.base_path = base;
    options.connect_lazily_when_stopped = true;
    options.login_timeout = 30s;
    wc::Client client(options);
    EXPECT_NO_THROW(client.SignInWithPassword("joe", "pw")) << base;
  }
}

TEST(ConnectFailures, BothTriesOfTheFirstRequestShareTheLoginTimeout) {
  // Dropped after 600 ms, then taken without an answer: given up after 1.5 s, not 2.1 s.
  boost::asio::io_context io;
  boost::asio::ip::tcp::acceptor front(io, {boost::asio::ip::make_address("127.0.0.1"), 0});
  boost::asio::ip::tcp::socket first(io), second(io);
  std::thread accepting([&] {
    boost::system::error_code ec;
    front.accept(first, ec);
    std::this_thread::sleep_for(600ms);
    first.close(ec);
    front.accept(second, ec);
  });
  auto options = To(front.local_endpoint().port());
  options.login_timeout = 1500ms;
  const auto started = steady_clock::now();
  const auto error = SignInError(options);
  const auto took = steady_clock::now() - started;
  {  // wakes the accept, should there have been one try only
    boost::asio::ip::tcp::socket poke(io);
    boost::system::error_code ignored;
    poke.connect(front.local_endpoint(), ignored);
  }
  accepting.join();
  EXPECT_EQ(error.failure(), Failure::kNoAnswer) << error.detail();
  EXPECT_GE(took, 1400ms);
  if (Patience() == 1) {
    EXPECT_LT(took, 2050ms);
  }
}

TEST(ConnectFailures, ARequestThatTimedOutIsNotSentAgain) {
  // The sign-in goes over the connection the discovery used (a base path of its own).
  std::atomic<bool> stop = false;
  StubServer stub([&](const Seen& request, int) {
    if (request.method == "GET") return Discovery();
    while (!stop) std::this_thread::sleep_for(10ms);
    return Token();
  });
  auto options = To(stub.port());
  options.base_path = "/elsewhere";
  options.login_timeout = options.min_sign_in_wait = 500ms;
  const auto error = SignInError(options);
  stop = true;
  EXPECT_EQ(error.failure(), Failure::kNoAnswer) << error.detail();
  EXPECT_TRUE(error.answered()) << "the discovery was answered";
  EXPECT_EQ(stub.Count("POST", "/elsewhere/v1/auth/token"), 1);
}

TEST(ConnectFailures, OneTryHasOneLimitForItsHeaderAndBody) {
  StubServer stub([&](const Seen& request, int) {
    if (request.method == "GET") return Discovery();
    std::this_thread::sleep_for(1200ms);
    Answer answer = Token();
    answer.unfinished = true;
    return answer;
  });
  auto options = To(stub.port());
  options.login_timeout = options.min_sign_in_wait = 2s;
  const auto started = steady_clock::now();
  const auto error = SignInError(options);
  const auto took = steady_clock::now() - started;
  EXPECT_EQ(error.failure(), Failure::kNoAnswer) << error.detail();
  EXPECT_GE(took, 1900ms);
  if (Patience() == 1) {
    EXPECT_LT(took, 3100ms) << "the body had a limit of its own";
  }
}

TEST(ConnectFailures, ASignInMayTakeTwoMinutesUnlessToldOtherwise) {
  EXPECT_EQ(wc::ConnectOptions{}.min_sign_in_wait, 120s);
}

TEST(ConnectFailures, ASessionGivenUpOnIsEnded) {
  StubServer stub([&](const Seen& request, int) -> Answer {
    if (request.method == "GET") return Discovery();
    if (request.method == "DELETE") return {204, "application/json", "", {}};
    if (!request.target.ends_with("/sessions")) return Token();
    Answer answer = Created();
    answer.headers["Location"] = "/chargewire/v1/sessions/s77";
    answer.unfinished = true;
    return answer;
  });
  auto options = To(stub.port());
  options.login_timeout = options.min_sign_in_wait = 500ms;
  wc::Client client(options);
  client.SignInWithPassword("joe", "pw");
  EXPECT_THROW(client.CreateSession(), wc::Error);
  EXPECT_EQ(stub.Count("POST", "/chargewire/v1/sessions"), 1);
  EXPECT_EQ(stub.Count("DELETE", "/chargewire/v1/sessions/s77"), 1);
}

TEST(ConnectFailures, ADeadFirstAddressLeavesTimeForTheNext) {
  StubServer stub([](const Seen& request, int) { return request.method == "GET" ? Discovery() : Token(); });
  DeadAddress dead;
  const boost::asio::ip::tcp::endpoint good(boost::asio::ip::make_address("127.0.0.1"), stub.port());
  struct Resolver {
    explicit Resolver(std::vector<boost::asio::ip::tcp::endpoint> addresses) {
      wc::detail::SetResolverForTesting([addresses](const std::string&) { return addresses; });
    }
    ~Resolver() { wc::detail::SetResolverForTesting(nullptr); }
  };
  auto options = To(stub.port());
  options.connect_timeout = options.login_timeout = 6s;
  {
    Resolver two({dead.endpoint(), good});
    wc::Client client(options);
    EXPECT_NO_THROW(client.SignInWithPassword("joe", "pw"));
  }
  {
    Resolver refusing({{good.address(), ClosedPort()}, good});
    wc::Client client(options);
    EXPECT_NO_THROW(client.SignInWithPassword("joe", "pw"));
  }
#ifndef _WIN32
  {
    Resolver none({dead.endpoint(), dead.endpoint()});
    options.connect_timeout = options.login_timeout = 1s;
    const auto started = steady_clock::now();
    EXPECT_EQ(SignInError(options).failure(), Failure::kConnectTimedOut);
    EXPECT_GE(steady_clock::now() - started, 950ms);
  }
#endif
}

TEST(ConnectFailures, ClientCertificatesAreToldApart) {
  const TestFolder folder;
  const auto ca = MakeCertificate("DNS:ca", -10, 10, nullptr, true);
  const auto alien = MakeCertificate("DNS:alien", -10, 10, nullptr, true, "Another CA");
  const auto server = MakeCertificate("IP:127.0.0.1", -1, 1, &ca);
  const auto good = MakeCertificate("DNS:joe", -1, 1, &ca);
  const auto wrong = MakeCertificate("DNS:joe", -1, 1, &alien);
  for (const bool tls12 : {false, true}) {
    ScriptedListener listener(HttpAnswer("200 OK", "<html></html>"), server, chargewire_test_stub::ClientCheck{ca.certificate, tls12});
    auto options = To(listener.port(), true, folder.Write("ca.pem", ca.certificate));
    const auto none = SignInError(options);
    EXPECT_EQ(none.failure(), Failure::kClientCertificateRequired) << tls12 << ": " << none.detail();
    EXPECT_EQ(none.code(), tls12 ? "client_tls_failed" : "certificate_required");
    options.tls.cert_file = folder.Write("wrong.pem", wrong.certificate);
    options.tls.key_file = folder.Write("wrong.key", wrong.key);
    const auto refused = SignInError(options);
    EXPECT_EQ(refused.failure(), Failure::kClientCertificateRefused) << tls12 << ": " << refused.detail();
    options.tls.cert_file = folder.Write("good.pem", good.certificate);
    options.tls.key_file = folder.Write("good.key", good.key);
    EXPECT_EQ(SignInError(options).failure(), Failure::kNotChargewire) << tls12;
  }
}

TEST(ConnectFailures, AnIntermediateCaAloneIsToldFromAnUnknownOne) {
  const TestFolder folder;
  const auto root = MakeCertificate("DNS:root", -10, 10, nullptr, true, "Root CA");
  const auto middle = MakeCertificate("DNS:middle", -10, 10, &root, true, "Middle CA");
  ScriptedListener server(HttpAnswer("200 OK", "<html></html>"), MakeCertificate("IP:127.0.0.1", -1, 1, &middle));
  const auto with = [&](const std::string& roots) { return SignInError(To(server.port(), true, folder.Write("roots.pem", roots))); };
  EXPECT_EQ(with(middle.certificate).failure(), Failure::kCertificateChainIncomplete);
  EXPECT_EQ(with(root.certificate).failure(), Failure::kCertificateUntrusted);
  EXPECT_EQ(with(middle.certificate + root.certificate).failure(), Failure::kNotChargewire);
}

TEST(ConnectFailures, ACertificateForAnotherNameSaysWhichNamesItHas) {
  const TestFolder folder;
  const auto ca = MakeCertificate("DNS:ca", -10, 10, nullptr, true);
  const auto with = [&](const TestCertificate& certificate) {
    ScriptedListener server(HttpAnswer("200 OK", ""), certificate);
    return SignInError(To(server.port(), true, folder.Write("ca.pem", ca.certificate)));
  };
  const auto other = with(MakeCertificate("DNS:db.example.com,IP:10.1.2.3", -1, 1, &ca));
  EXPECT_EQ(other.failure(), Failure::kCertificateWrongName);
  EXPECT_EQ(other.technical(), "it is for db.example.com, 10.1.2.3");
  const auto common = with(MakeCertificate("", -1, 1, &ca, false, "db.example.com"));
  EXPECT_EQ(common.failure(), Failure::kCertificateWrongName);
  EXPECT_EQ(common.technical(), "it is for db.example.com");
  EXPECT_EQ(with(MakeCertificate("", -1, 1, &ca, false, "127.0.0.1")).failure(), Failure::kCertificateNameNotListed);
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
