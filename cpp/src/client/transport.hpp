// One HTTP/1.1 connection (plain or TLS) on Boost.Beast, kept alive between requests and
// reopened when the server has closed it. It knows one thing about Chargewire: a server that
// is resuming (spec §11.2) answers 503 server_resuming, and the request is sent again. Not
// thread-safe: each user of the protocol that may run concurrently (a cancel from another
// thread) opens its own Transport.
#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>

#include <boost/asio/io_context.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/ssl.hpp>
#include <boost/beast/core.hpp>
#include <atomic>
#include <boost/beast/http.hpp>
#include <boost/beast/ssl.hpp>

#include "chargewire/client.hpp"

namespace chargewire::client::detail {

namespace net = boost::asio;
namespace beast = boost::beast;
namespace http = beast::http;
namespace ssl = net::ssl;
using tcp = net::ip::tcp;

// The system's CA bundle: $SSL_CERT_FILE when it names a readable file, else the first
// well-known bundle that exists; nullopt when there is none (OpenSSL's compiled-in
// directory is a build-time path, so a portable build can't rely on it).
std::optional<std::string> FindSystemCaCertFile();

// A TLS client context for these options (verification, roots, client certificate).
// Throws Error (code tls_failed) when a file can't be loaded.
std::shared_ptr<ssl::context> MakeTlsContext(const TlsOptions& options);

struct Reply {
  int status = 0;
  http::fields headers;
  std::string body;
  bool legacy = false;  // from a server in the pre-rename spelling (legacy_dialect.hpp)
  std::string Header(std::string_view name) const;
  std::string ContentType() const;  // without parameters, lower case
};

// Produces a chunked request body one piece at a time; nullopt ends it.
using ChunkSource = std::function<std::optional<std::string>()>;

class Transport;

// What a client's calls ask while they wait for the server (Client::SetWaitCheck): one for
// all of a client's connections, set from any thread and asked on whichever thread waits.
class WaitCheck {
 public:
  using Check = std::function<std::string(std::chrono::milliseconds)>;
  void Set(std::chrono::milliseconds every, Check check) {
    std::lock_guard lock(mutex_);
    every_ = check ? every : std::chrono::milliseconds(0);
    check_ = std::move(check);
  }
  std::chrono::milliseconds every() const {
    std::lock_guard lock(mutex_);
    return every_;
  }
  // Why to give up after `waited`, or nothing: wait on.
  std::string Ask(std::chrono::milliseconds waited) const {
    Check check;
    {
      std::lock_guard lock(mutex_);
      check = check_;
    }
    return check ? check(waited) : std::string();
  }

 private:
  mutable std::mutex mutex_;
  std::chrono::milliseconds every_{0};
  Check check_;
};

// A response whose body is read as it arrives.
class BodyReader {
 public:
  BodyReader(Transport& transport, uint64_t generation);
  ~BodyReader();  // a body not read to its end drops the connection
  BodyReader(const BodyReader&) = delete;
  BodyReader& operator=(const BodyReader&) = delete;

  int status() const;
  const http::fields& headers() const;
  std::string Header(std::string_view name) const;
  std::string ContentType() const;

  // Up to `size` bytes of the body into `out`, waiting for at least one; 0 at the body's
  // end. Throws Error (connection_failed) when the connection fails before the end.
  std::size_t Read(char* out, std::size_t size);
  std::string ReadAll();
  bool done() const { return done_ && replay_at_ >= replay_.size(); }

 private:
  friend class Transport;
  Transport& transport_;
  uint64_t generation_;
  std::unique_ptr<http::response_parser<http::buffer_body>> parser_;
  bool done_ = false;
  // A body already read (to see whether a 503 was server_resuming), handed out again.
  std::string replay_;
  std::size_t replay_at_ = 0;
};

// How long to wait before repeating a request answered server_resuming (spec §11.2): the
// answer's Retry-After in seconds, 3 s when it is missing or not an integer, at most 60 s.
std::chrono::milliseconds ResumeWait(std::string_view retry_after);

// Tests only: replaces the wait between server_resuming attempts (nullptr: sleep).
void SetResumeSleepForTesting(std::function<void(std::chrono::milliseconds)> sleep);

// Tests only: the addresses a host name has (nullptr: ask the system).
void SetResolverForTesting(std::function<std::vector<net::ip::tcp::endpoint>(const std::string& host)> resolve);

class Transport {
 public:
  // `legacy`, when set and true, makes requests and header lookups use the protocol's
  // pre-rename spelling (legacy_dialect.hpp); it may turn true after construction.
  // `resume_timeout` > 0 repeats a request answered server_resuming (spec §11.2) for that
  // long (see Open); 0 never does.
  Transport(std::string host, uint16_t port, std::shared_ptr<ssl::context> tls,
            std::chrono::milliseconds connect_timeout,
            std::shared_ptr<const std::atomic<bool>> legacy = nullptr,
            std::chrono::milliseconds resume_timeout = std::chrono::milliseconds(0),
            std::function<bool(const ResumeProgress&)> on_resuming = nullptr);
  ~Transport();
  Transport(const Transport&) = delete;
  Transport& operator=(const Transport&) = delete;

  // Sends `request` (its body, or the chunks of `chunks` with chunked encoding) and reads
  // the response's header; the body is read through the returned reader, which must be
  // done or destroyed before the next request. `timeout` (0: none) bounds the whole call.
  // A request without `chunks` that the server answers 503 server_resuming is sent again
  // after the answer's Retry-After, until the resume timeout (or `timeout`) would pass,
  // and then that answer throws as an Error with the server's detail.
  std::unique_ptr<BodyReader> Open(http::request<http::string_body> request, const ChunkSource* chunks = nullptr,
                                   std::chrono::milliseconds timeout = std::chrono::milliseconds(0));
  // The whole exchange. `partial`, when given, has the answer's status and headers as soon as
  // they are read, also when the body then fails.
  Reply Exchange(http::request<http::string_body> request, const ChunkSource* chunks = nullptr,
                 std::chrono::milliseconds timeout = std::chrono::milliseconds(0), Reply* partial = nullptr);

  // Shared by a client's connections: whether the server sent any of them an HTTP answer, or
  // part of one (Error::answered).
  void SetHeard(std::shared_ptr<std::atomic<bool>> heard) { heard_ = std::move(heard); }

  // While a request of this connection waits for the server (for its answer to begin, or
  // for more of it), `check` is asked every check->every() whether to wait on; an answer
  // that says why not closes the connection and the call throws Error
  // client_wait_abandoned with it. Not asked while connecting (the connect timeout bounds
  // that).
  void SetWaitCheck(std::shared_ptr<const WaitCheck> check) { wait_check_ = std::move(check); }

  // Bounds requests sent without a `timeout`, until cleared (ConnectOptions::login_timeout).
  // AnswerWithin: each try of a request, from when it is sent to the end of its answer; opening
  // the connection has the connect timeout, and server_resuming answers are retried as ever.
  // AnswerBy: everything, opening the connection included, until this moment, moved on by the
  // time that looking the host name up took.
  void AnswerWithin(std::chrono::milliseconds limit) { answer_within_ = limit; }
  void AnswerBy(std::chrono::steady_clock::time_point moment) { answer_by_ = moment; }
  void ClearAnswerLimit() {
    answer_within_ = {};
    answer_by_ = {};
  }

  // Closes the connection (the next request opens a new one).
  void Close();
  // Connected, with no response left to read: fit for another request, from anyone.
  bool Idle() const { return connected_ && active_ == nullptr; }
  // http(s)://host:port, for messages.
  std::string Origin() const;
  const std::string& host() const { return host_; }

 private:
  friend class BodyReader;

  std::unique_ptr<BodyReader> OpenWaiting(http::request<http::string_body> request, const ChunkSource* chunks,
                                          std::chrono::milliseconds timeout);
  std::unique_ptr<BodyReader> OpenOnce(http::request<http::string_body> request, const ChunkSource* chunks,
                                       std::chrono::milliseconds timeout);
  // A failure thrown on, saying whether the server had answered before.
  template <class F>
  auto Marked(F&& f);
  void Connect();
  // Opens a TCP connection to the first of `addresses` that takes one before `due`.
  boost::system::error_code ConnectAny(std::vector<net::ip::tcp::endpoint> addresses,
                                       std::chrono::steady_clock::time_point due,
                                       std::unique_ptr<net::ip::tcp::socket>& connected);
  // A TLS error of the connection there is, as the error to throw.
  Error TlsError(const boost::system::error_code& ec, std::string_view during) const;
  void Drop();
  // Whether nothing is there to read right now: no bytes buffered unparsed, none pending in
  // TLS, none readable on the socket (a read would wait).
  bool NothingReadable();
  template <class Op>
  boost::system::error_code Run(Op&& op);
  template <class F>
  void WithStream(F&& f);
  void SetTimeout(std::chrono::milliseconds timeout);
  void ArmWaitCheck(std::chrono::milliseconds after);
  // When an answer awaited from now on is due (AnswerWithin, AnswerBy); the epoch: no limit.
  std::chrono::steady_clock::time_point AnswerDue() const;
  std::chrono::steady_clock::time_point ConnectDue() const;
  [[noreturn]] void Fail(std::string_view what, const boost::system::error_code& ec);

  std::string host_;
  uint16_t port_;
  std::shared_ptr<ssl::context> tls_;
  std::chrono::milliseconds connect_timeout_;
  std::chrono::milliseconds resume_timeout_;
  std::function<bool(const ResumeProgress&)> on_resuming_;
  net::io_context io_;
  // The wait check's timer (Run): armed while an operation waits, and left to run out
  // between operations.
  net::steady_timer wait_timer_{io_};
  bool wait_armed_ = false;
  bool waiting_ = false;  // an operation is in flight under the wait check
  std::chrono::steady_clock::time_point wait_started_{};
  std::string gave_up_;  // why the wait check ended the operation in flight
  std::unique_ptr<beast::tcp_stream> plain_;
  std::unique_ptr<beast::ssl_stream<beast::tcp_stream>> secure_;
  beast::flat_buffer buffer_;
  bool connected_ = false;
  uint64_t generation_ = 0;  // bumped on every drop, so a stale BodyReader can tell
  BodyReader* active_ = nullptr;
  std::chrono::steady_clock::time_point deadline_{};
  // When the answer to the request sent last is due, to its end (AnswerWithin, AnswerBy).
  std::chrono::steady_clock::time_point answer_due_{};
  bool certificate_asked_ = false;  // the server's handshake asked for a client certificate
  std::shared_ptr<std::atomic<bool>> heard_ = std::make_shared<std::atomic<bool>>(false);
  std::chrono::milliseconds answer_within_{0};
  std::chrono::steady_clock::time_point answer_by_{};
  std::shared_ptr<const std::atomic<bool>> legacy_;
  std::shared_ptr<const WaitCheck> wait_check_;
  bool Legacy() const { return legacy_ && legacy_->load(); }
};

std::string UrlEncode(std::string_view text);

}  // namespace chargewire::client::detail
