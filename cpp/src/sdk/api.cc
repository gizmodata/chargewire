#include "api.hpp"

#include <algorithm>
#include <cctype>
#include <charconv>
#include <cstdio>
#include <cstdlib>
#include <deque>
#include <format>
#include <utility>

#include <arrow/array.h>
#include <arrow/table.h>
#include <arrow/util/config.h>  // ARROW_VERSION_STRING

#include "forwarded.hpp"
#include "ids.hpp"
#include "ipc.hpp"
#include "json.hpp"
#include "legacy_dialect.hpp"
#include "metadata.hpp"
#include "openapi_document.hpp"
#include "tls_context.hpp"
#include "upload.hpp"

namespace chargewire::detail {

namespace {

// Whose Idempotency-Key a request's is (spec §6.7: the same principal's): the owner's name
// and authority (spec §9.2), length-prefixed so no two owners share a scope.
std::string IdempotencyScope(const Principal& owner) {
  return std::format("{}:{}{}", owner.name.size(), owner.name, owner.authority_key);
}

// How often a result stream waiting for its next batch checks that its client is still
// there, so an abandoned query is cancelled rather than left running.
constexpr auto kClientCheck = std::chrono::seconds(1);

// The result stream's pipeline (Api::StreamBatches): batches being encoded at once
// (compressing is slow, so more of them then), the bytes they may hold, and how much
// encoded data is gathered into one write.
constexpr std::size_t kEncodeWindow = 2;
constexpr std::size_t kEncodeWindowCompressed = 8;
// A result that may be split (spec §6.10) holds back its first batches until its size
// shows (Statement::PartitionCount). A reader waiting for the split decides it itself
// when the first batch has waited kSplitDecideWait (the result comes slowly, so few
// partitions do), or when no batch came within kSplitWait (the stream's schema message
// isn't held back longer). It looks every kSplitPoll.
constexpr auto kSplitWait = std::chrono::seconds(5);
constexpr auto kSplitDecideWait = std::chrono::milliseconds(100);
constexpr auto kSplitPoll = std::chrono::milliseconds(10);

// Decides `statement`'s split if a reader that started waiting at `waiting_since` should
// no longer wait for it; returns when to look again.
Clock::time_point SettleSplitIfDue(Statement& statement, Clock::time_point waiting_since) {
  const auto now = Clock::now();
  if (!statement.HasRows() || statement.PartitionCount()) return Clock::time_point::max();
  const auto first = statement.FirstBatchAt();
  if ((first && now - *first >= kSplitDecideWait) || now - waiting_since >= kSplitWait) {
    statement.SettleSplit();
    return now;
  }
  return now + kSplitPoll;
}
// The most partitions a client may ask for (Chargewire-Result-Partitions).
constexpr int64_t kMaxRequestedPartitions = 256;
constexpr std::size_t kEncodeBytes = 64 * 1024 * 1024;
constexpr std::size_t kGatherBytes = 1024 * 1024;
// Authentication failures one connection may have before the server closes it.
constexpr int kMaxAuthFailuresPerConnection = 5;

// CHARGEWIRE_STREAM_STATS=1 logs, for every result stream and statement, how long each
// stage of the pipeline took (stderr), to see which one limits a stream.
bool StreamStatsEnabled() {
  static const bool enabled = [] {
    const char* value = std::getenv("CHARGEWIRE_STREAM_STATS");
    return value != nullptr && std::string_view(value) == "1";
  }();
  return enabled;
}

double Seconds(Clock::duration d) { return std::chrono::duration<double>(d).count(); }

int64_t BatchBytes(const arrow::RecordBatch& batch) {
  int64_t bytes = 0;
  for (const auto& column : batch.columns()) {
    for (const auto& buffer : column->data()->buffers) {
      if (buffer) bytes += buffer->size();
    }
  }
  return bytes;
}

std::vector<std::string_view> Segments(std::string_view path) {
  std::vector<std::string_view> out;
  while (!path.empty()) {
    const auto start = path.find_first_not_of('/');
    if (start == std::string_view::npos) {
      break;
    }
    path.remove_prefix(start);
    const auto end = path.find('/');
    out.push_back(path.substr(0, end));
    path = end == std::string_view::npos ? std::string_view{} : path.substr(end);
  }
  return out;
}

int64_t ParseInt(std::string_view text, std::string_view what) {
  int64_t value = 0;
  const auto* end = text.data() + text.size();
  auto [ptr, ec] = std::from_chars(text.data(), end, value);
  if (ec != std::errc{} || ptr != end) {
    throw Error(ErrorCode::kBadRequest, std::format("{} must be an integer", what));
  }
  return value;
}

std::string_view Trim(std::string_view text) {
  while (!text.empty() && (text.front() == ' ' || text.front() == '\t')) text.remove_prefix(1);
  while (!text.empty() && (text.back() == ' ' || text.back() == '\t')) text.remove_suffix(1);
  return text;
}

// RFC 7240 Prefer: "wait=N" and "respond-async", comma-separated.
struct Preferences {
  std::optional<std::chrono::seconds> wait;
  bool respond_async = false;
};

Preferences ParsePrefer(std::string_view header) {
  Preferences prefs;
  while (!header.empty()) {
    const auto comma = header.find(',');
    std::string_view item = Trim(header.substr(0, comma));
    header = comma == std::string_view::npos ? std::string_view{} : header.substr(comma + 1);
    if (item == "respond-async") {
      prefs.respond_async = true;
    } else if (item.starts_with("wait=")) {
      prefs.wait = std::chrono::seconds(std::max<int64_t>(0, ParseInt(item.substr(5), "wait")));
    }
  }
  return prefs;
}

bool AcceptsArrow(std::string_view accept) {
  return accept.find(kArrowStream) != std::string_view::npos;
}

Response NoContent() {
  Response response;
  response.status = http::status::no_content;
  response.headers.emplace_back("X-Content-Type-Options", "nosniff");
  response.headers.emplace_back("Cache-Control", "no-store");
  return response;
}

// The longest Chargewire-Query-Tag a server takes (spec §2.5).
constexpr std::size_t kMaxQueryTagBytes = 4096;

// The request's Chargewire-Query-Tag (spec §2.5): a JSON object in ASCII, at most 4,096 bytes.
std::optional<json::object> QueryTag(const Request& request) {
  const std::string_view header = request.Header("Chargewire-Query-Tag");
  if (header.empty()) return std::nullopt;
  if (header.size() > kMaxQueryTagBytes) {
    throw Error(ErrorCode::kBadRequest, std::format("Chargewire-Query-Tag is longer than {} bytes", kMaxQueryTagBytes));
  }
  if (std::ranges::any_of(header, [](char c) { return static_cast<unsigned char>(c) >= 0x80; })) {
    throw Error(ErrorCode::kBadRequest, "Chargewire-Query-Tag must be ASCII (write other characters as \\u escapes)");
  }
  boost::system::error_code ec;
  json::value tag = json::parse(header, ec);
  if (ec || !tag.is_object()) {
    throw Error(ErrorCode::kBadRequest, "Chargewire-Query-Tag must be a JSON object");
  }
  return std::move(tag.as_object());
}

// Runs `run` with the engine told the request's query tag, and untold after.
template <typename Fn>
auto WithQueryTag(EngineSession& engine, const std::optional<json::object>& tag, Fn run) {
  struct Told {
    EngineSession& engine;
    ~Told() { engine.SetQueryTag(nullptr); }
  } told{engine};
  engine.SetQueryTag(tag ? &*tag : nullptr);
  return run();
}

// Runs `run` with the engine told that the request's partitions may be held by other
// servers (spec §6.2, Chargewire-Result-Locations: remote), and untold after.
template <typename Fn>
auto WithResultLocations(EngineSession& engine, Fn run) {
  struct Told {
    EngineSession& engine;
    ~Told() { engine.SetResultLocations(false); }
  } told{engine};
  engine.SetResultLocations(true);
  return run();
}

// Runs `run` with the engine told the id of the work it runs (a statement's, a prepared
// statement's), and untold after.
template <typename Fn>
auto WithStatementId(EngineSession& engine, const std::string& id, Fn run) {
  struct Told {
    EngineSession& engine;
    ~Told() { engine.SetStatementId({}); }
  } told{engine};
  engine.SetStatementId(id);
  return run();
}

// Runs `run` with the engine told when its statement was submitted, and untold after.
template <typename Fn>
auto WithSubmitted(EngineSession& engine, Clock::time_point submitted, Fn run) {
  struct Told {
    EngineSession& engine;
    ~Told() { engine.SetStatementSubmitted({}); }
  } told{engine};
  engine.SetStatementSubmitted(submitted);
  return run();
}

json::object OptionErrorsDocument(const OptionErrors& errors) {
  json::object out;
  for (const auto& [name, error] : errors) {
    out[name] = json::object{{"code", CodeName(error.code())}, {"detail", error.what()}};
  }
  return out;
}

}  // namespace

bool RetainedQuota::Change(const std::string& principal, int64_t bytes) {
  std::lock_guard lock(mutex_);
  int64_t& used = used_[principal];
  if (bytes > 0 && used + bytes > limit_) {
    return false;
  }
  used = std::max<int64_t>(0, used + bytes);
  return true;
}

// Runs `work` on the session's strand (an engine thread), then reads the session's
// transaction again (spec §5.2), whether the work succeeded or not. A failure comes back by value:
// the engine thread copies it (OwnedError) and this coroutine throws a copy of its own,
// never the exception object the engine thread caught (as co_spawn's own propagation
// would), which that thread could free while this one still builds the response from it.
namespace {
// A request's time in the queue for the session's strand (Session::EnterEngineQueue): over
// when its work starts on the strand, or when the request ends without getting there.
struct EngineQueue {
  explicit EngineQueue(Session& session) : session(session) { session.EnterEngineQueue(); }
  ~EngineQueue() { Leave(); }
  EngineQueue(const EngineQueue&) = delete;
  EngineQueue& operator=(const EngineQueue&) = delete;
  void Leave() {
    if (queued) {
      queued = false;
      session.LeaveEngineQueue();
    }
  }
  Session& session;
  bool queued = true;  // touched by the strand only while this coroutine waits for it
};
}  // namespace

template <typename Fn>
Task<std::invoke_result_t<Fn>> Api::OnEngine(Session& session, Fn work) {
  using Result = std::invoke_result_t<Fn>;
  std::optional<Error> failure;
  EngineQueue queue(session);
  if constexpr (std::is_void_v<Result>) {
    co_await net::co_spawn(
        session.strand(), [work = std::move(work), &failure, &session, &queue]() mutable -> Task<void> {
          queue.Leave();
          try {
            work();
          } catch (...) {
            failure.emplace(OwnedError(std::current_exception()));
          }
          session.RefreshTransaction();
          co_return;
        },
        net::use_awaitable);
    if (failure) throw Error(*failure);
  } else {
    std::optional<Result> result = co_await net::co_spawn(
        session.strand(),
        [work = std::move(work), &failure, &session, &queue]() mutable -> Task<std::optional<Result>> {
          queue.Leave();
          std::optional<Result> result;
          try {
            result.emplace(work());
          } catch (...) {
            failure.emplace(OwnedError(std::current_exception()));
          }
          session.RefreshTransaction();
          co_return result;
        },
        net::use_awaitable);
    if (failure) throw Error(*failure);
    co_return std::move(*result);
  }
}

Task<Response> Api::Handle(Request& request) {
  // Clients released before the protocol's rename ask in its old spelling, and are answered
  // in it (legacy_dialect.hpp). Everything below sees only the current one.
  const bool legacy = AdoptLegacyDialect(request);
  Response response;
  try {
    // A connection whose client certificate was revoked (or expired) after its handshake
    // gets nothing more, and is closed (spec §4.4).
    if (!request.client_certificate_problem.empty()) {
      response.close = true;
      throw Error(ErrorCode::kCertificateRevoked, request.client_certificate_problem);
    }
    response = co_await Route(request);
  } catch (const Error& error) {
    ReportSecurityEvent(request, error);
    bool close = response.close;
    // A connection that keeps failing authentication is closed: each attempt then costs
    // the client a new connection (and TLS handshake), not just a request.
    switch (error.code()) {
      case ErrorCode::kInvalidToken:
      case ErrorCode::kInvalidCredentials:
      case ErrorCode::kCertificateMismatch:
      case ErrorCode::kCertificateIdentityMismatch:
      case ErrorCode::kUnknownCertificateIdentity:
      case ErrorCode::kCertificateRequired:
        if (request.connection_auth_failures != nullptr &&
            ++*request.connection_auth_failures >= kMaxAuthFailuresPerConnection) {
          close = true;
        }
        break;
      default:
        break;
    }
    response = ProblemResponse(error, request.request_id);
    response.close = close;
  } catch (const std::exception&) {
    response = ProblemResponse(Error(ErrorCode::kInternalError, "internal server error"), request.request_id);
  }
  response.headers.emplace_back("Chargewire-Request-Id", request.request_id);

  // CORS: only for origins on the allow-list (spec §9.5), each named exactly (never "*").
  // Credentials are allowed for them: a browser presents the user's client certificate
  // (§4.4) on a cross-origin request only in credentials mode "include", and then reads the
  // answer only if it says Access-Control-Allow-Credentials. The server reads no cookies
  // (§4.2), so this adds no cross-site request forgery exposure.
  const std::string_view origin = request.Header("Origin");
  const auto& allowed = state_.options.cors_allowed_origins;
  if (!origin.empty() && std::ranges::find(allowed, origin) != allowed.end()) {
    response.headers.emplace_back("Access-Control-Allow-Origin", std::string(origin));
    response.headers.emplace_back("Access-Control-Allow-Credentials", "true");
    response.headers.emplace_back("Vary", "Origin");
    response.headers.emplace_back(
        "Access-Control-Expose-Headers",
        "Location, Chargewire-Statement-Id, Chargewire-IPC-Compression, Chargewire-Request-Id, Retry-After, "
        "Chargewire-Result-Partitions, Chargewire-Result-Order, ETag");
    if (request.method == http::verb::options) {
      response.headers.emplace_back("Access-Control-Allow-Methods",
                                    "GET, POST, PATCH, DELETE, OPTIONS");
      response.headers.emplace_back(
          "Access-Control-Allow-Headers",
          "Authorization, Content-Type, Accept, Prefer, Idempotency-Key, "
          "Chargewire-Statement-Timeout, Chargewire-Retain-Result, Chargewire-Query-Tag, Chargewire-IPC-Compression, "
          "Chargewire-Result-Partitions, Chargewire-Result-Order, Chargewire-Result-Locations, If-None-Match");
      response.headers.emplace_back("Access-Control-Max-Age", "600");
    }
  }
  if (legacy) ApplyLegacyDialect(request, response);
  co_return response;
}

Task<Response> Api::Route(Request& request) {
  // The application's own endpoints (options.app_endpoints): the first whose prefix matches.
  // OPTIONS stays the server's (a CORS preflight, answered below).
  if (request.method != http::verb::options) {
    for (const auto& endpoint : state_.options.app_endpoints) {
      if (request.path.starts_with(endpoint.prefix)) {
        co_return co_await AppRoute(request, endpoint);
      }
    }
  }
  // GET and HEAD outside /chargewire: the application's, if it answers (options.plain_handler).
  if (state_.options.plain_handler &&
      (request.method == http::verb::get || request.method == http::verb::head)) {
    const auto segments = Segments(request.path);
    if (segments.empty() || segments[0] != "chargewire") {
      const bool head = request.method == http::verb::head;
      PlainRequest plain_request{head ? "HEAD" : "GET", request.path, {}};
      for (const auto& field : request.headers) {
        plain_request.headers.emplace_back(std::string(field.name_string()), std::string(field.value()));
      }
      if (auto plain = state_.options.plain_handler(plain_request)) {
        Response response;
        response.status = static_cast<http::status>(plain->status);
        response.content_type = std::move(plain->content_type);
        response.headers = std::move(plain->headers);
        if (head) {
          response.head_length = plain->body.size();
        } else {
          response.body = std::move(plain->body);
        }
        co_return response;
      }
    }
  }
  if (request.method == http::verb::options) {
    co_return NoContent();  // CORS preflight; Handle() adds the headers
  }
  const auto segments = Segments(request.path);
  const auto method = request.method;
  auto wrong_method = [] {
    return Error(ErrorCode::kMethodNotAllowed, "this endpoint does not take that method");
  };

  if (segments.size() == 1 && segments[0] == "chargewire") {
    if (method != http::verb::get) throw wrong_method();
    co_return co_await Discovery(request);
  }
  if (segments.size() < 3 || segments[0] != "chargewire" || segments[1] != "v1") {
    throw Error(ErrorCode::kNotFound, "no such endpoint");
  }
  const std::vector<std::string_view> rest(segments.begin() + 2, segments.end());

  if (rest.size() == 1 && rest[0] == "health") {
    if (method != http::verb::get) throw wrong_method();
    co_return co_await Health(request);
  }
  if (rest.size() == 1 && rest[0] == "openapi.json") {
    if (method != http::verb::get) throw wrong_method();
    co_return OpenApi(request);
  }
  if (rest.size() == 2 && rest[0] == "auth" && rest[1] == "token") {
    if (method != http::verb::post) throw wrong_method();
    co_return co_await IssueToken(request);
  }
  if (rest.size() >= 3 && rest[0] == "auth" && rest[1] == "oauth") {  // browser sign-in (spec §4.3)
    if (rest[2] == "flows" && rest.size() <= 4) {
      if (method != http::verb::post) throw wrong_method();
      if (rest.size() == 3) co_return co_await CreateBrowserFlow(request);
      co_return co_await PollBrowserFlow(request, std::string(rest[3]));
    }
    if (rest[2] == "callback" && rest.size() == 3) {
      if (method != http::verb::get) throw wrong_method();
      co_return co_await BrowserCallback(request);
    }
    throw Error(ErrorCode::kNotFound, "no such endpoint");
  }
  if (rest[0] != "sessions") {
    throw Error(ErrorCode::kNotFound, "no such endpoint");
  }
  if (rest.size() == 1) {
    if (method != http::verb::post) throw wrong_method();
    co_return co_await CreateSession(request);
  }

  const std::string session_id(rest[1]);
  if (rest.size() == 2) {
    switch (method) {
      case http::verb::get: co_return co_await GetSession(request, session_id);
      case http::verb::patch: co_return co_await UpdateSession(request, session_id);
      case http::verb::delete_: co_return co_await DeleteSession(request, session_id);
      default: throw wrong_method();
    }
  }
  if (rest.size() == 3 && (rest[2] == "commit" || rest[2] == "rollback")) {
    if (method != http::verb::post) throw wrong_method();
    co_return co_await EndTransaction(request, session_id, rest[2] == "commit");
  }
  if (rest[2] == "prepared") {
    if (rest.size() == 3) {
      if (method != http::verb::post) throw wrong_method();
      co_return co_await PrepareStatement(request, session_id);
    }
    const std::string prepared_id(rest[3]);
    if (rest.size() == 4) {
      if (method != http::verb::delete_) throw wrong_method();
      co_return co_await ClosePrepared(request, session_id, prepared_id);
    }
    if (rest.size() == 5 && rest[4] == "execute") {
      if (method != http::verb::post) throw wrong_method();
      co_return co_await ExecutePrepared(request, session_id, prepared_id);
    }
    throw Error(ErrorCode::kNotFound, "no such endpoint");
  }
  if (rest.size() == 3 && rest[2] == "cancel") {
    if (method != http::verb::post) throw wrong_method();
    co_return co_await CancelSession(request, session_id);
  }
  if (rest.size() == 3 && rest[2] == "ingest") {
    if (method != http::verb::post) throw wrong_method();
    co_return co_await Ingest(request, session_id);
  }
  if (rest[2] == "ingests") {  // partitioned ingest (spec §8.3)
    if (rest.size() == 3) {
      if (method != http::verb::post) throw wrong_method();
      co_return co_await OpenIngest(request, session_id);
    }
    const std::string ingest_id(rest[3]);
    if (rest.size() == 4) {
      switch (method) {
        case http::verb::get: co_return co_await GetIngest(request, session_id, ingest_id);
        case http::verb::delete_: co_return co_await AbortIngest(request, session_id, ingest_id);
        default: throw wrong_method();
      }
    }
    if (rest.size() == 5 && rest[4] == "commit") {
      if (method != http::verb::post) throw wrong_method();
      co_return co_await CommitIngest(request, session_id, ingest_id);
    }
    if (rest.size() == 6 && rest[4] == "parts") {
      if (method != http::verb::post) throw wrong_method();
      co_return co_await IngestPart(request, session_id, ingest_id, rest[5]);
    }
    throw Error(ErrorCode::kNotFound, "no such endpoint");
  }
  if (rest.size() == 4 && rest[2] == "metadata") {
    if (method != http::verb::get) throw wrong_method();
    co_return co_await Metadata(request, session_id, rest[3]);
  }
  if (rest[2] != "statements") {
    throw Error(ErrorCode::kNotFound, "no such endpoint");
  }
  if (rest.size() == 3) {
    if (method != http::verb::post) throw wrong_method();
    co_return co_await SubmitStatement(request, session_id);
  }

  const std::string statement_id(rest[3]);
  if (rest.size() == 4) {
    switch (method) {
      case http::verb::get: co_return co_await GetStatement(request, session_id, statement_id);
      case http::verb::delete_:
        co_return co_await DeleteStatement(request, session_id, statement_id);
      default: throw wrong_method();
    }
  }
  if (rest.size() == 5 && rest[4] == "result") {
    if (method != http::verb::get) throw wrong_method();
    co_return co_await GetResult(request, session_id, statement_id);
  }
  if (rest.size() == 5 && rest[4] == "cancel") {
    if (method != http::verb::post) throw wrong_method();
    co_return co_await CancelStatement(request, session_id, statement_id);
  }
  throw Error(ErrorCode::kNotFound, "no such endpoint");
}

// ---- Discovery, health, authentication ----

bool Api::OffersCertificateSignIn() const {
  if (!state_.options.tls || state_.options.tls->client_ca_file.empty() ||
      !state_.tokens->BindsCertificates()) {
    return false;
  }
  const json::array grants = state_.authenticator->GrantTypes();
  return std::ranges::find(grants, json::value("client_certificate")) != grants.end();
}

Task<Response> Api::Discovery(Request&) {
  const ServerIdentity identity = state_.backend->Identity();
  const BackendCapabilities engine = state_.backend->Capabilities();
  // The capabilities of spec §3.1: the SDK's own, and the engine's.
  json::array capabilities;
  if (engine.prepared_statements) capabilities.emplace_back("prepared_statements");
  if (engine.transactions) capabilities.emplace_back("transactions");
  if (engine.ingest) {
    capabilities.emplace_back("ingest");
    capabilities.emplace_back("partitioned_ingest");
  }
  if (engine.read_only_sessions) capabilities.emplace_back("read_only_sessions");  // spec §5.8
  for (const char* sdk : {"long_poll", "ipc_compression_zstd", "ipc_compression_lz4_frame", "result_partitions"}) {
    capabilities.emplace_back(sdk);
  }
  if (engine.result_locations) capabilities.emplace_back("result_locations");
  // client_certificate only where the server verifies client certificates and its tokens
  // can be bound to them (spec §4.4).
  json::array grants;
  for (const auto& grant : state_.authenticator->GrantTypes()) {
    if (grant != json::value("client_certificate") || OffersCertificateSignIn()) {
      grants.push_back(grant);
    }
  }
  if (OffersCertificateSignIn()) {
    capabilities.emplace_back("mtls_identity");
  }
  json::object auth{{"grant_types", std::move(grants)}};
  if (const auto& provider = state_.options.browser_sign_in) {
    capabilities.emplace_back("oauth_browser");
    json::object browser;
    if (std::string name = provider->DisplayName(); !name.empty()) browser["provider"] = std::move(name);
    auth["oauth_browser"] = std::move(browser);
  }
  capabilities.emplace_back("openapi");  // GET /chargewire/v1/openapi.json (spec §3.3)
  json::object doc{
      {"protocol", "chargewire"},
      {"protocol_versions", json::array{"1"}},
      {"server", {{"name", identity.name}, {"version", identity.version}}},
      {"capabilities", std::move(capabilities)},
      {"auth", std::move(auth)},
      {"links", {{"openapi", "/chargewire/v1/openapi.json"}}},
  };
  co_return JsonResponse(http::status::ok, doc);
}

Response Api::OpenApi(const Request& request) {
  // The same for every caller and fixed for this build, so cacheable (spec §3.3), unlike
  // every other answer: revalidated with the ETag after an hour.
  Response response;
  response.headers.emplace_back("X-Content-Type-Options", "nosniff");
  response.headers.emplace_back("Cache-Control", "public, max-age=3600");
  response.headers.emplace_back("ETag", std::string(OpenApiEtag()));
  const std::string_view if_none_match = request.Header("If-None-Match");
  if (!if_none_match.empty() &&
      (if_none_match == "*" || if_none_match.find(OpenApiEtag()) != std::string_view::npos)) {
    response.status = http::status::not_modified;
    return response;
  }
  response.status = http::status::ok;
  response.content_type = kJson;
  response.body = std::string(OpenApiJson());
  return response;
}

Task<Response> Api::Health(Request&) {
  auto not_serving = [](std::string_view reason) {
    return JsonResponse(http::status::service_unavailable,
                        json::object{{"status", "not_serving"}, {"reason", reason}});
  };
  if (state_.draining) {
    co_return not_serving("draining");
  }

  // The check runs on the engine pool and may hang; the answer must not (spec §3.2).
  struct Outcome {
    std::mutex mutex;
    bool done = false;
    bool ok = false;
    Signal signal;
  };
  auto outcome = std::make_shared<Outcome>();
  net::post(state_.engine_pool, [backend = state_.backend, outcome] {
    bool ok = true;
    try {
      backend->CheckHealth();
    } catch (...) {
      ok = false;
    }
    {
      std::lock_guard lock(outcome->mutex);
      outcome->done = true;
      outcome->ok = ok;
    }
    outcome->signal.Notify();
  });

  const auto deadline = Clock::now() + state_.options.health_timeout;
  uint64_t seen = 0;
  for (;;) {
    {
      std::lock_guard lock(outcome->mutex);
      if (outcome->done) {
        if (!outcome->ok) co_return not_serving("check_failed");
        // Clang 18 with TSan can corrupt an initializer-list temporary here.
        json::object body;
        body["status"] = "serving";
        co_return JsonResponse(http::status::ok, body);
      }
    }
    if (Clock::now() >= deadline) {
      co_return not_serving("check_failed");
    }
    seen = co_await outcome->signal.WaitChange(seen, deadline);
  }
}

Task<Response> Api::IssueToken(Request& request) {
  const json::object body = ParseObject(request.body);
  const std::string grant_type = RequiredString(body, "grant_type");
  auto authenticator = state_.authenticator;
  Principal principal;
  const auto& tls = state_.options.tls;
  const auto& certificate = request.client_certificate;
  // Identity match (spec §4.4): with it on, a password or token_exchange sign-in on a
  // connection with a client certificate must be for the certificate's identity.
  std::optional<std::string> must_be;
  if (certificate && tls && tls->require_identity_match && grant_type != "client_certificate") {
    must_be = CertificateIdentity(*certificate, tls->client_identity_source);
  }
  auto mismatch = [&](std::string_view name) {
    return Error(ErrorCode::kCertificateIdentityMismatch,
                 std::format("this connection's client certificate is for '{}', not '{}'", *must_be,
                             name));
  };
  if (grant_type == "password") {
    const std::string username = RequiredString(body, "username");
    const std::string password = RequiredString(body, "password");
    request.attempted_identity = username;
    // Before the password is checked, so the refusal says nothing about it.
    if (must_be && !SameIdentityName(*must_be, username)) throw mismatch(username);
    SignInContext context;
    context.client_address = PeerHost(request.peer);
    context.forwarding_ignored = request.proxy.empty() && (!request.Header("X-Forwarded-For").empty() ||
                                                           !request.Header("Forwarded").empty());
    principal = co_await net::co_spawn(
        state_.engine_pool,
        [=]() -> Task<Principal> {
          co_return authenticator->AuthenticatePassword(username, password, context);
        },
        net::use_awaitable);
  } else if (grant_type == "token_exchange") {
    const std::string subject_token = RequiredString(body, "subject_token");
    principal = co_await net::co_spawn(
        state_.engine_pool,
        [=]() -> Task<Principal> { co_return authenticator->ExchangeToken(subject_token); },
        net::use_awaitable);
  } else if (grant_type == "client_certificate" && OffersCertificateSignIn()) {
    if (!certificate) {
      throw Error(ErrorCode::kCertificateRequired,
                  "the client_certificate grant needs a TLS client certificate on this connection");
    }
    const std::string identity = CertificateIdentity(*certificate, tls->client_identity_source);
    request.attempted_identity = identity;
    principal = co_await net::co_spawn(
        state_.engine_pool,
        [=]() -> Task<Principal> {
          co_return authenticator->AuthenticateCertificate(identity, *certificate);
        },
        net::use_awaitable);
    principal.auth_method = "client_certificate";
    // Always bound: the token works only on connections presenting this certificate.
    principal.certificate_thumbprint = certificate->thumbprint;
  } else if (grant_type == "client_certificate") {
    throw Error(ErrorCode::kUnsupportedGrantType,
                "certificate sign-in is not enabled on this server (mutual TLS here only admits "
                "connections; sign in another way)");
  } else {
    throw Error(ErrorCode::kBadRequest, std::format("unsupported grant_type '{}'", grant_type));
  }
  if (must_be && !SameIdentityName(*must_be, principal.name)) throw mismatch(principal.name);
  // A token bound to a certificate (a server's scoped token sent as a password, say) is
  // exchanged only over that certificate: otherwise the new token would carry a binding
  // this connection can't honour, issued to someone without the key.
  if (!principal.certificate_thumbprint.empty() &&
      (!certificate || !ConstantTimeEquals(principal.certificate_thumbprint, certificate->thumbprint))) {
    throw Error(ErrorCode::kCertificateMismatch,
                "this credential is bound to a client certificate that this connection did not present");
  }
  const auto issued = state_.tokens->Issue(principal);
  co_return JsonResponse(http::status::ok,
                         json::object{{"access_token", issued.token},
                                      {"token_type", "Bearer"},
                                      {"expires_in", issued.expires_in.count()}});
}

// ---- Browser sign-in (spec §4.3) ----

namespace {

// The address of "address:port", "[v6]:port" or a forwarded "address" / "[v6]", for the
// per-address bound on flows.
std::string AddressOf(std::string_view peer) { return PeerHost(peer); }

std::string EscapeHtml(std::string_view text) {
  std::string out;
  for (const char c : text) {
    switch (c) {
      case '&': out += "&amp;"; break;
      case '<': out += "&lt;"; break;
      case '>': out += "&gt;"; break;
      case '"': out += "&quot;"; break;
      case '\'': out += "&#39;"; break;
      default: out += c;
    }
  }
  return out;
}

// What every callback answer carries (spec §4.3.4): nothing stored, no Referer with the
// code, never framed, and for a page, no script and nothing loaded.
void CallbackHeaders(Response& response) {
  response.headers.emplace_back("X-Content-Type-Options", "nosniff");
  response.headers.emplace_back("Cache-Control", "no-store");
  response.headers.emplace_back("Referrer-Policy", "no-referrer");
  response.headers.emplace_back("X-Frame-Options", "DENY");
  response.headers.emplace_back(
      "Content-Security-Policy",
      "default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'");
}

// The page a browser lands on when the flow has no return_to, or the callback can't be
// tied to a flow. Everything shown is escaped: the provider's error text is the visitor's.
Response CallbackPage(http::status status, std::string_view title, std::string_view message) {
  Response response;
  response.status = status;
  response.content_type = "text/html; charset=utf-8";
  response.body = std::format(
      "<!DOCTYPE html><html lang=\"en\"><head><meta charset=\"utf-8\">"
      "<meta name=\"viewport\" content=\"width=device-width, initial-scale=1\"><title>{0}</title>"
      "<style>body{{font-family:system-ui,sans-serif;display:flex;justify-content:center;margin:15vh 16px 0;"
      "color:#222;background:#fff}}main{{max-width:34em;text-align:center}}"
      "@media (prefers-color-scheme:dark){{body{{color:#eee;background:#111}}}}</style></head>"
      "<body><main><h1>{0}</h1><p>{1}</p></main></body></html>",
      EscapeHtml(title), EscapeHtml(message));
  CallbackHeaders(response);
  return response;
}

// A failed sign-in's detail, kept to a readable size.
std::string Detail(std::string text) {
  if (text.size() > 1000) text = text.substr(0, 1000) + "...";
  return text;
}

}  // namespace

Task<Response> Api::CreateBrowserFlow(Request& request) {
  const auto& provider = state_.options.browser_sign_in;
  if (!provider || !state_.browser_flows) {
    throw Error(ErrorCode::kNotImplemented, "browser sign-in is not configured on this server");
  }
  const json::object body = ParseObject(request.body);
  const std::optional<std::string> given = OptionalString(body, "return_to");
  if (given && !ValidReturnTo(*given)) {  // "" included: present means a path
    throw Error(ErrorCode::kInvalidReturnTo,
                "return_to must be a path on this server (\"/...\"), not a URL, with no '//' at its start, "
                "no backslash, fragment, whitespace or non-ASCII character");
  }
  const std::string return_to = given.value_or("");
  BrowserFlows::Created created;
  try {
    created = state_.browser_flows->Create(AddressOf(request.peer), return_to, provider->StatePrefix());
  } catch (const Error& e) {
    if (e.code() != ErrorCode::kRateLimited) throw;
    Response busy = ProblemResponse(e, request.request_id);
    busy.headers.emplace_back("Retry-After", "5");
    co_return busy;
  }
  const std::string authorize_url = provider->AuthorizeUrl(
      {.state = created.state, .code_challenge = created.code_challenge, .nonce = created.nonce});
  Response response = JsonResponse(
      http::status::created,
      json::object{{"flow_id", created.flow_id},
                   {"poll_secret", created.poll_secret},
                   {"authorize_url", authorize_url},
                   {"poll_interval_s", state_.options.browser_sign_in_poll_interval.count()},
                   {"expires_at", Rfc3339(created.expires_at)}});
  response.headers.emplace_back("Location", "/chargewire/v1/auth/oauth/flows/" + created.flow_id);
  co_return response;
}

Task<Response> Api::PollBrowserFlow(Request& request, const std::string& flow_id) {
  if (!state_.browser_flows) {
    throw Error(ErrorCode::kNotImplemented, "browser sign-in is not configured on this server");
  }
  const json::object body = ParseObject(request.body);
  const std::string poll_secret = RequiredString(body, "poll_secret");
  // Identity match (spec §4.4) applies when the token is collected: a connection whose
  // client certificate maps to another identity doesn't get it, and the flow stays.
  std::function<void(const Principal&)> accept;
  const auto& tls = state_.options.tls;
  if (request.client_certificate && tls && tls->require_identity_match) {
    const std::string must_be = CertificateIdentity(*request.client_certificate, tls->client_identity_source);
    accept = [must_be, &request](const Principal& principal) {
      request.attempted_identity = principal.name;
      if (!SameIdentityName(must_be, principal.name)) {
        throw Error(ErrorCode::kCertificateIdentityMismatch,
                    std::format("this connection's client certificate is for '{}', not '{}'", must_be,
                                principal.name));
      }
    };
  }
  auto poll = state_.browser_flows->Collect(flow_id, poll_secret, accept);
  switch (poll.state) {
    case BrowserFlows::Poll::State::kPending:
      co_return JsonResponse(http::status::ok, json::object{{"state", "pending"}});
    case BrowserFlows::Poll::State::kFailed:
      co_return JsonResponse(
          http::status::ok,
          json::object{{"state", "failed"},
                       {"error", json::object{{"code", poll.error_code}, {"detail", poll.error_detail}}}});
    case BrowserFlows::Poll::State::kComplete:
      break;
  }
  Principal principal = std::move(poll.principal);
  principal.auth_method = "oauth_browser";
  principal.certificate_thumbprint.clear();  // never bound (spec §4.3.2)
  const auto issued = state_.tokens->Issue(principal);
  co_return JsonResponse(http::status::ok, json::object{{"state", "complete"},
                                                        {"access_token", issued.token},
                                                        {"token_type", "Bearer"},
                                                        {"expires_in", issued.expires_in.count()}});
}

Task<Response> Api::BrowserCallback(Request& request) {
  const auto provider = state_.options.browser_sign_in;
  if (!provider || !state_.browser_flows) {
    throw Error(ErrorCode::kNotImplemented, "browser sign-in is not configured on this server");
  }
  auto param = [&](const char* name) -> std::optional<std::string> {
    auto it = request.query.find(name);
    return it == request.query.end() ? std::nullopt : std::optional<std::string>(it->second);
  };
  BrowserFlows::Exchange exchange;
  switch (state_.browser_flows->BeginCallback(param("state").value_or(""), &exchange)) {
    case BrowserFlows::CallbackOutcome::kUnknown:
      co_return CallbackPage(http::status::bad_request, "Sign-in expired",
                             "This sign-in is unknown or has expired. Start again from your application.");
    case BrowserFlows::CallbackOutcome::kNotPending:
      co_return CallbackPage(http::status::conflict, "Sign-in already finished",
                             "This sign-in has already been completed. Return to your application.");
    case BrowserFlows::CallbackOutcome::kStarted:
      break;
  }

  std::optional<std::pair<std::string, std::string>> failure;  // code, detail
  std::string signed_in_as;
  if (auto error = param("error")) {
    const std::string description = param("error_description").value_or("");
    failure.emplace("access_denied", Detail(description.empty() ? *error : *error + ": " + description));
  } else if (auto code = param("code"); !code || code->empty()) {
    failure.emplace("identity_provider_error", "the identity provider's redirect carried no authorization code");
  } else {
    BrowserSignInProvider::Callback callback{
        .code = *code, .code_verifier = exchange.code_verifier, .nonce = exchange.nonce};
    std::optional<Principal> principal;
    std::optional<std::pair<std::string, std::string>> refused;
    co_await net::co_spawn(
        state_.engine_pool,
        [provider, callback, &principal, &refused]() -> Task<void> {
          try {
            principal = provider->CompleteSignIn(callback);
          } catch (const Error& e) {
            refused.emplace(e.code() == ErrorCode::kInvalidCredentials ? "invalid_credentials"
                                                                       : "identity_provider_error",
                            Detail(e.what()));
          } catch (const std::exception& e) {
            refused.emplace("identity_provider_error", Detail(e.what()));
          }
          co_return;
        },
        net::use_awaitable);
    if (refused) {
      failure = std::move(refused);
    } else if (!principal || principal->name.empty()) {
      failure.emplace("invalid_credentials", "the identity provider's answer names no user");
    } else {
      signed_in_as = principal->name;
      state_.browser_flows->Complete(exchange.flow_id, std::move(*principal));
    }
  }
  if (failure) state_.browser_flows->Fail(exchange.flow_id, failure->first, failure->second);

  if (!exchange.return_to.empty()) {
    // The page that started the flow collects the outcome with its poll secret (spec
    // §4.3.3); the URL carries only the flow id, in the fragment.
    Response response;
    response.status = http::status::see_other;
    response.headers.emplace_back("Location", provider->PublicOrigin() + exchange.return_to + "#" +
                                                  std::string(kReturnFragmentKey) + "=" + exchange.flow_id);
    CallbackHeaders(response);
    co_return response;
  }
  if (failure) {
    co_return CallbackPage(http::status::ok, "Sign-in failed",
                           failure->second + ". Close this tab and try again.");
  }
  const std::string server = state_.backend->Identity().name;
  co_return CallbackPage(http::status::ok, "Signed in",
                         std::format("You are signed in to {} as {}. You can close this tab and return to "
                                     "your application. If you did not start this sign-in, tell your "
                                     "administrator.",
                                     server.empty() ? "the server" : server, signed_in_as));
}

void Api::ReportSecurityEvent(const Request& request, const Error& error) const {
  switch (error.code()) {
    case ErrorCode::kCertificateMismatch:
    case ErrorCode::kCertificateIdentityMismatch:
    case ErrorCode::kCertificateRevoked:
    case ErrorCode::kUnknownCertificateIdentity:
    case ErrorCode::kCertificateRequired:
      break;
    default:
      return;
  }
  if (!state_.options.on_security_event) return;
  SecurityEvent event;
  event.code = std::string(CodeName(error.code()));
  event.detail = EscapeForDisplay(error.what());
  if (request.token_principal) {
    event.user = EscapeForDisplay(request.token_principal->name);
    if (const auto* id = request.token_principal->claims.if_contains("token_id"); id && id->is_string()) {
      event.token_id = EscapeForDisplay(std::string(id->as_string()));
    }
  } else {
    event.user = EscapeForDisplay(request.attempted_identity);
  }
  if (request.client_certificate) {
    event.presented_thumbprint = request.client_certificate->thumbprint;
    event.certificate_subject = EscapeForDisplay(request.client_certificate->subject);
  }
  event.peer = request.peer;
  event.proxy = request.proxy;
  event.request_id = request.request_id;
  Emit(event);
}

void Api::Emit(const SecurityEvent& event) const {
  if (!state_.options.on_security_event) return;
  for (const auto& admitted : state_.security_events.Admit(event)) {
    try {
      state_.options.on_security_event(admitted);
    } catch (...) {
      // a failing logger must not change the answer
    }
  }
}

void Api::ReportHandshakeRefusal(const std::string& reason, const std::string& thumbprint,
                                 const std::string& subject, const std::string& peer) const {
  SecurityEvent event;
  event.code = "client_certificate_refused";
  event.detail = EscapeForDisplay("the TLS handshake refused the client certificate: " + reason);
  event.presented_thumbprint = thumbprint;
  event.certificate_subject = subject;
  event.peer = peer;
  Emit(event);
}

void Api::FlushSecurityEvents() const {
  if (!state_.options.on_security_event) return;
  for (const auto& summary : state_.security_events.Flush()) {
    try {
      state_.options.on_security_event(summary);
    } catch (...) {
    }
  }
}

Principal Api::Authenticate(const Request& request, bool announce) const {
  const std::string_view token = BearerToken(request.Header("Authorization"));
  Principal principal = state_.tokens->Validate(token);
  request.token_principal = principal;
  // A certificate-bound token works only on a connection presenting that certificate
  // (spec §4.4), on every request: keep-alive connections and partition reads included.
  if (!principal.certificate_thumbprint.empty() &&
      (!request.client_certificate ||
       !ConstantTimeEquals(principal.certificate_thumbprint, request.client_certificate->thumbprint))) {
    throw Error(ErrorCode::kCertificateMismatch,
                "this access token is bound to a client certificate that this connection did "
                "not present");
  }
  if (announce) state_.tokens->Accepted(token, principal);
  return principal;
}

std::pair<std::shared_ptr<Session>, std::shared_ptr<Statement>> Api::OwnStatement(Request& request,
                                                                                 const std::string& session_id,
                                                                                 const std::string& statement_id,
                                                                                 std::optional<int64_t> partition,
                                                                                 bool* aliased) {
  if (aliased) *aliased = false;
  const Principal principal = Authenticate(request, false);
  std::shared_ptr<Session> session;
  try {
    session = state_.sessions.Find(session_id, principal);
  } catch (const Error& not_found) {
    // Under result_locations, a statement of another server's read here under that
    // server's ids (Chargewire-Serve-As), for the same principal (spec §6.2).
    auto alias =
        state_.aliases ? state_.aliases->Resolve(session_id, statement_id, partition, principal) : std::nullopt;
    if (!alias) throw;
    state_.tokens->Accepted(BearerToken(request.Header("Authorization")), principal);
    TrackRequest(request, alias->first);
    if (aliased) *aliased = true;
    return {alias->first, alias->first->FindStatement(alias->second)};
  }
  state_.tokens->Accepted(BearerToken(request.Header("Authorization")), principal);
  TrackRequest(request, session);
  return {session, session->FindStatement(statement_id)};
}

std::optional<Principal> Api::EndingPrincipal(const Request& request, const Error& refusal) const {
  if (refusal.code() != ErrorCode::kInvalidToken || refusal.reason() != reason::kCredentialsChanged) return std::nullopt;
  auto principal = state_.tokens->ValidateToEndSession(BearerToken(request.Header("Authorization")));
  if (!principal) return std::nullopt;
  // The certificate binding holds as for any other request (spec §4.4).
  if (!principal->certificate_thumbprint.empty() &&
      (!request.client_certificate ||
       !ConstantTimeEquals(principal->certificate_thumbprint, request.client_certificate->thumbprint))) {
    return std::nullopt;
  }
  return principal;
}

std::shared_ptr<Session> Api::OwnSession(Request& request, const std::string& session_id) {
  const Principal principal = Authenticate(request, false);
  auto session = state_.sessions.Find(session_id, principal);
  state_.tokens->Accepted(BearerToken(request.Header("Authorization")), principal);
  TrackRequest(request, session);
  return session;
}

void Api::TrackRequest(Request& request, const std::shared_ptr<Session>& session) {
  struct Activity final : RequestCompletion {
    Activity(const std::shared_ptr<Session>& session, const Session::Client& client)
        : session_(session) {
      session->StartRequest(client);
    }
    ~Activity() override {
      if (auto session = session_.lock()) session->FinishRequest(response_sent);
    }
    std::weak_ptr<Session> session_;
  };
  request.completion = std::make_unique<Activity>(session, ClientOf(request));
}

Session::Client Api::ClientOf(const Request& request) {
  return {request.peer, request.proxy, request.Header("User-Agent"), request.tls_version, request.client_certificate};
}

void Api::RejectIfDraining() const {
  if (state_.draining) {
    throw Error(ErrorCode::kServerDraining, "the server is shutting down");
  }
}

void Api::RequireCapability(bool BackendCapabilities::*feature, std::string_view name) const {
  if (!(state_.backend->Capabilities().*feature)) {
    throw Error(ErrorCode::kNotImplemented, std::format("this server does not offer {} (spec §3.1)", name));
  }
}

// ---- Sessions ----

json::object Api::SessionDocument(Session& session) const {
  return json::object{
      {"session_id", session.id()},
      {"options", session.options()},
      {"transaction", TransactionStateName(session.transaction())},
      {"idle_timeout_s", state_.options.session_idle_timeout.count()},
      {"idle_in_transaction_timeout_s",
       session.IdleInTransactionTimeout().value_or(state_.options.idle_in_transaction_timeout).count()},
  };
}

// The read_only option of a create or options request (spec §5.8), taken out of `options`:
// the option is the SDK's, and the engine never sees it. nullopt: the request doesn't set
// it. Throws the option's error: unknown_option on a backend without read-only sessions (so
// no adapter can accept the option and ignore it), invalid_option_value for a value that
// is not a boolean.
namespace {
std::optional<bool> TakeReadOnlyOption(json::object& options, bool offered) {
  const json::value* given = options.if_contains("read_only");
  if (given == nullptr) return std::nullopt;
  const json::value value = *given;
  options.erase("read_only");
  if (!offered) {
    throw Error(ErrorCode::kUnknownOption, "this server has no read-only sessions");
  }
  if (!value.is_bool()) {
    throw Error(ErrorCode::kInvalidOptionValue, "read_only must be true or false");
  }
  return value.as_bool();
}
}  // namespace

// The refusal of a request that is a change by definition, in a read-only session (spec
// §5.8). `what`: the kind of request, never its content.
void Api::RefuseInReadOnlySession(const Session& session, std::string_view what) const {
  if (session.read_only()) {
    throw Error(ErrorCode::kReadOnly, std::format("{} is not allowed in a read-only session", what), "25006");
  }
}

Task<Response> Api::CreateSession(Request& request) {
  const Principal principal = Authenticate(request);
  RejectIfDraining();
  const json::object body = ParseObject(request.body);
  json::object options;
  if (const json::value* given = body.if_contains("options"); given && !given->is_null()) {
    if (!given->is_object()) {
      throw Error(ErrorCode::kBadRequest, "'options' must be an object");
    }
    options = given->as_object();
  }
  auto backend = state_.backend;
  const bool read_only_offered = backend->Capabilities().read_only_sessions;
  bool read_only = false;
  try {
    read_only = TakeReadOnlyOption(options, read_only_offered).value_or(false);
  } catch (const Error& error) {
    throw Error(error.code(), std::string("read_only: ") + error.what());  // §5.1: the detail names the option
  }

  auto session = std::make_shared<Session>(NewId("s"), principal,
                                           net::make_strand(state_.engine_pool.get_executor()));
  auto opened = co_await OnEngine(*session, [backend, principal, options, read_only, id = session->id()] {
    auto engine = backend->OpenSession(principal, id, options);
    // Read-only before the session is answered, so before any statement of the client can
    // run in it (spec §5.8). A failure fails the create, as any option's does.
    if (read_only) {
      try {
        engine->SetReadOnly();
      } catch (const Error& error) {
        throw Error(error.code(), std::string("read_only: ") + error.what(), error.sqlstate());
      }
    }
    json::object current = engine->Options();
    return std::make_pair(std::move(engine), std::move(current));
  });
  session->SetEngine(std::move(opened.first));
  session->set_options(std::move(opened.second));
  if (read_only_offered) session->OfferReadOnly();
  if (read_only) session->MarkReadOnly();
  session->Touch(ClientOf(request));
  // The engine's first answer (a session opened with autocommit off starts in one), on its
  // thread as every engine call is.
  co_await net::co_spawn(session->strand(), [session]() -> Task<void> {
    session->RefreshTransaction();
    co_return;
  }, net::use_awaitable);
  state_.sessions.Add(session);

  Response response = JsonResponse(http::status::created, SessionDocument(*session));
  response.headers.emplace_back("Location", "/chargewire/v1/sessions/" + session->id());
  co_return response;
}

Task<Response> Api::GetSession(Request& request, const std::string& session_id) {
  auto session = OwnSession(request, session_id);
  // A session the engine ended answers as every other request for it does (spec §5.6),
  // without waiting for a statement it may be running.
  session->CheckEnded();
  co_return JsonResponse(http::status::ok, SessionDocument(*session));
}

Task<Response> Api::UpdateSession(Request& request, const std::string& session_id) {
  auto session = OwnSession(request, session_id);
  const json::object body = ParseObject(request.body);
  const json::value* given = body.if_contains("options");
  if (given == nullptr || !given->is_object()) {
    throw Error(ErrorCode::kBadRequest, "'options' must be an object");
  }
  json::object options = given->as_object();
  // read_only is the SDK's option (spec §5.8), applied before the request's other options.
  OptionErrors read_only_error;
  std::optional<bool> read_only;
  try {
    read_only = TakeReadOnlyOption(options, state_.backend->Capabilities().read_only_sessions);
  } catch (const Error& error) {
    read_only_error.emplace("read_only", error);
  }
  auto result = co_await OnEngine(*session, [session, options, read_only] {
    OptionErrors errors;
    // Decided here, on the session's engine strand: after every statement that was running
    // or queued when the request came, and before any that comes later.
    if (read_only && !*read_only && session->read_only()) {
      // One-way: nothing sent through a read-only session makes it read-write.
      errors.emplace("read_only", Error(ErrorCode::kReadOnly,
                                        "a read-only session cannot be made read-write", "25006"));
    } else if (read_only && *read_only && !session->read_only()) {
      try {
        session->engine().SetReadOnly();
        session->MarkReadOnly();
      } catch (const Error& error) {
        errors.emplace("read_only", error);
      }
    }
    for (auto& failed : session->engine().SetOptions(options)) errors.insert(std::move(failed));
    json::object current = session->engine().Options();
    return std::make_pair(std::move(errors), std::move(current));
  });
  for (auto& failed : read_only_error) result.first.insert(std::move(failed));
  session->set_options(std::move(result.second));
  co_return JsonResponse(http::status::ok,
                         json::object{{"options", session->options()},
                                      {"errors", OptionErrorsDocument(result.first)}});
}

Task<Response> Api::DeleteSession(Request& request, const std::string& session_id) {
  std::shared_ptr<Session> session;
  try {
    session = OwnSession(request, session_id);
  } catch (const Error& error) {
    // A token refused only because its holder's credentials changed (spec §4.2) still ends
    // the sessions it opened: the client can clean up after a password change, which
    // usually ends those sessions too (§5.6). Nothing else works with that token.
    if (auto principal = EndingPrincipal(request, error)) {
      try {
        session = state_.sessions.Find(session_id, *principal);
      } catch (const Error& ended) {
        if (ended.code() != ErrorCode::kSessionEnded) throw;
        state_.sessions.ForgetEnded(session_id, *principal);
      }
    } else {
      // A session the engine ended (spec §5.6): its client is done with it, and there is
      // nothing left to free (or its teardown, under way, frees it).
      if (error.code() != ErrorCode::kSessionEnded) throw;
      state_.sessions.ForgetEnded(session_id, Authenticate(request, false));
    }
  }
  if (!session) co_return NoContent();
  state_.sessions.Remove(session_id);
  session->Close(CancelReason::kSessionClosed);
  net::post(session->strand(), [session] { session->DestroyEngine(); });
  co_return NoContent();
}

Task<Response> Api::EndTransaction(Request& request, const std::string& session_id,
                                   bool commit) {
  auto session = OwnSession(request, session_id);
  RequireCapability(&BackendCapabilities::transactions, "transactions");
  co_await OnEngine(*session, [session, commit] {
    if (commit) {
      session->engine().Commit();
    } else {
      session->engine().Rollback();
    }
  });
  co_return NoContent();
}

// ---- Statements ----

json::object Api::StatementDocument(Session& session, Statement& statement) const {
  std::optional<double> progress;
  if (statement.state() == StatementState::kRunning) {
    progress = session.Progress();
  }
  json::object document = statement.Document(progress);
  // The engine's own fields (spec §6.2, "Engine details"), never over the document's.
  for (auto& [name, value] : session.engine().StatementDetails(statement.id())) {
    if (!document.contains(name)) document[name] = std::move(value);
  }
  return document;
}

void Api::Cancel(const std::shared_ptr<Session>& session, const std::shared_ptr<Statement>& statement,
                 CancelReason reason) {
  if (statement->RequestCancel(reason)) {
    session->InterruptIfRunning(statement.get(), statement->cancel_reason());
    // A running statement may not have reached the engine yet (the backend is still
    // checking or queueing it), and an engine forgets an interrupt that comes before
    // its query starts (DuckDB clears it then): keep interrupting until it ends.
    KeepInterrupting(session, statement);
  }
}

void Api::KeepInterrupting(std::shared_ptr<Session> session, std::shared_ptr<Statement> statement) {
  auto timer = std::make_shared<net::steady_timer>(state_.io, std::chrono::milliseconds(100));
  timer->async_wait([this, timer, session = std::move(session),
                     statement = std::move(statement)](boost::system::error_code ec) mutable {
    if (ec || statement->IsTerminal()) {
      return;
    }
    session->InterruptIfRunning(statement.get(), statement->cancel_reason());
    KeepInterrupting(std::move(session), std::move(statement));
  });
}

void Api::Run(std::shared_ptr<Session> session, std::shared_ptr<Statement> statement,
              StatementWork work) {
  net::post(session->strand(), [session, statement, work = std::move(work)] {
    // Marked before it may start, cleared once it is over: interrupts meant for this
    // statement reach the engine only while it runs.
    struct Running {
      Session& session;
      Running(Session& s, const Statement* st) : session(s) { session.SetRunning(st); }
      ~Running() { session.SetRunning(nullptr); }
    } running{*session, statement.get()};
    if (!statement->BeginRunning()) {
      return;  // cancelled while queued
    }
    try {
      const auto started = Clock::now();
      StatementOutcome outcome = WithStatementId(session->engine(), statement->id(), [&] {
        return WithSubmitted(session->engine(), statement->submitted(), [&] { return work(session->engine()); });
      });
      // What the statement did to the session (its options, its transaction), into the
      // session document.
      auto apply_session_changes = [&] {
        if (session->engine().TakeOptionsChanged()) {
          try {
            session->set_options(session->engine().Options());
          } catch (const std::exception&) {
            // the document keeps the options it had; the statement itself succeeded
          }
        }
        session->RefreshTransaction();
      };
      if (outcome.rows) {
        statement->SetRows(outcome.rows->schema(), outcome.finish_if_abandoned);
        if (!outcome.remote_partitions.empty()) {
          // Partitions other servers hold (spec §6.2): only for a request that said it
          // can read them; an engine that hands them out otherwise is wrong, not the client.
          if (!statement->RemoteAllowed()) {
            throw Error(ErrorCode::kInternalError, "the engine answered with partitions on other servers, which the request did not allow");
          }
          statement->SetRemotePartitions(std::move(outcome.remote_partitions));
        }
        if (outcome.on_release) statement->SetOnRelease(std::move(outcome.on_release));
        Clock::duration producing{}, handing_over{};
        int64_t produced = 0, produced_bytes = 0;
        struct Report {
          Clock::time_point started;
          Clock::duration& producing;
          Clock::duration& handing_over;
          int64_t& produced;
          int64_t& produced_bytes;
          ~Report() {
            if (!StreamStatsEnabled()) return;
            std::fprintf(stderr,
                         "chargewire statement: %lld batches, %.1f MB in %.3f s: engine producing "
                         "%.3f s (%.0f MB/s), waiting for readers %.3f s\n",
                         static_cast<long long>(produced), produced_bytes / 1e6,
                         Seconds(Clock::now() - started), Seconds(producing),
                         Seconds(producing) > 0 ? produced_bytes / 1e6 / Seconds(producing) : 0.0,
                         Seconds(handing_over));
          }
        } report{started, producing, handing_over, produced, produced_bytes};
        // A read deleted before it started producing stops before its first batch.
        for (; !statement->CancelRequested();) {
          const auto next_started = Clock::now();
          auto next = outcome.rows->Next();
          producing += Clock::now() - next_started;
          if (!next.ok()) {
            throw Error(ErrorCode::kExecutionError, next.status().message());
          }
          std::shared_ptr<arrow::RecordBatch> batch = std::move(next).ValueUnsafe();
          if (batch == nullptr) {
            break;
          }
          if (batch->num_rows() == 0) {
            continue;
          }
          produced += 1;
          produced_bytes += BatchBytes(*batch);
          const auto add_started = Clock::now();
          const bool added = statement->AddBatch(std::move(batch));
          handing_over += Clock::now() - add_started;
          if (!added) {
            break;  // cancelled, or over the retention quota
          }
        }
        outcome.rows.reset();  // the engine runs one result at a time
        // Before the statement ends, so a client that reads the session once its statement
        // is over sees what the statement did to the transaction (spec §5.2).
        apply_session_changes();
        statement->Finish();
      } else {
        // A statement without rows gets its result and its end in one step (spec §6.2): its
        // outcome is what answers a streamed submit (HasOutcome(), spec §6.1), and a document
        // that says "update" must not still say "running". The session shows what the
        // statement did to its transaction and options before that (spec §5.2): a client
        // that reads the session as soon as its answer comes must not see the state before
        // the statement, BEGIN still "none" and COMMIT still "open" (a client deciding from
        // that whether a lost session's statement may run again, §5.7, could run it alone
        // after a BEGIN).
        apply_session_changes();
        statement->FinishUpdate(outcome.rows_affected);
      }
    } catch (const Error& error) {
      session->RefreshTransaction();
      statement->Fail(error);
    } catch (const std::exception& error) {
      // Not an Error: the engine's code failed, not the statement (spec §11).
      session->RefreshTransaction();
      statement->Fail(Error(ErrorCode::kInternalError, error.what()));
    }
  });
}

void Api::ScheduleTimeout(std::shared_ptr<Session> session, std::shared_ptr<Statement> statement,
                          std::chrono::milliseconds timeout) {
  auto timer = std::make_shared<net::steady_timer>(state_.io, timeout);
  // The wait holds neither the session nor the statement: one that has ended cancels it
  // (SetTimeoutTimer), and one deleted or forgotten meanwhile has nothing left to cancel.
  timer->async_wait([this, timer, weak_session = std::weak_ptr<Session>(session),
                     weak_statement = std::weak_ptr<Statement>(statement)](boost::system::error_code ec) {
    if (ec) return;
    auto session = weak_session.lock();
    auto statement = weak_statement.lock();
    if (session && statement) Cancel(session, statement, CancelReason::kTimeout);
  });
  statement->SetTimeoutTimer(timer);
}

std::optional<IdempotencyStore::Entry> Api::ReserveIdempotencyKey(const Request& request,
                                                                   const Session& session,
                                                                   const std::string& statement_id,
                                                                   const std::string& material) {
  const auto key = request.Header("Idempotency-Key");
  if (key.empty()) {
    return std::nullopt;
  }
  if (key.size() > 255) {
    throw Error(ErrorCode::kBadRequest, "Idempotency-Key is longer than 255 characters");
  }
  const std::string hash = Sha256Hex(material);
  auto existing = state_.idempotency.Reserve(
      IdempotencyScope(session.owner()), std::string(key),
      {hash, session.id(), statement_id, Clock::now() + state_.options.idempotency_window,
       std::make_shared<std::string>()});
  if (existing && existing->request_hash != hash) {
    throw Error(ErrorCode::kIdempotencyKeyReused,
                "this Idempotency-Key was used for a different request");
  }
  return existing;
}

Task<Response> Api::Launch(Request& request, std::shared_ptr<Session> session, StatementWork work,
                           const std::string& idempotency_material) {
  RejectIfDraining();
  const Preferences prefs = ParsePrefer(request.Header("Prefer"));
  const bool streamed = AcceptsArrow(request.Header("Accept")) && !prefs.respond_async;
  bool retain = !streamed;
  if (const auto header = request.Header("Chargewire-Retain-Result"); !header.empty()) {
    if (header != "true" && header != "false") {
      throw Error(ErrorCode::kBadRequest, "Chargewire-Retain-Result must be true or false");
    }
    retain = header == "true";
  }
  std::optional<std::chrono::milliseconds> timeout;
  if (state_.options.default_statement_timeout.count() > 0) {
    timeout = state_.options.default_statement_timeout;
  }
  // A timeout the session chose beats the server's; a request's own beats both.
  if (auto session_default = session->DefaultStatementTimeout()) {
    timeout = session_default->count() > 0 ? session_default : std::nullopt;
  }
  if (const auto header = request.Header("Chargewire-Statement-Timeout"); !header.empty()) {
    const int64_t ms = ParseInt(header, "Chargewire-Statement-Timeout");
    if (ms <= 0) {
      throw Error(ErrorCode::kBadRequest, "Chargewire-Statement-Timeout must be positive");
    }
    timeout = std::chrono::milliseconds(ms);
  }

  // Partitions on other servers (spec §6.2): only when the client can read them and the
  // engine can hand them out; the engine is told for the statement's run.
  const bool remote = state_.backend->Capabilities().result_locations &&
                      request.Header("Chargewire-Result-Locations") == "remote";
  if (remote) {
    work = [inner = std::move(work)](EngineSession& engine) {
      return WithResultLocations(engine, [&] { return inner(engine); });
    };
  }
  // Served under another server's ids (Chargewire-Serve-As), on a listener that takes it.
  struct ServeAs {
    std::string session_id;
    std::string statement_id;
    int64_t partition;
  };
  std::optional<ServeAs> serve_as;
  if (const auto header = request.Header("Chargewire-Serve-As"); !header.empty()) {
    if (!state_.options.serve_as_aliases) {
      throw Error(ErrorCode::kBadRequest, "Chargewire-Serve-As is not accepted on this listener");
    }
    const auto first = header.find('/');
    const auto second = first == std::string_view::npos ? first : header.find('/', first + 1);
    const Error malformed(ErrorCode::kBadRequest,
                          "Chargewire-Serve-As must be <session_id>/<statement_id>/<partition>, the partition 1 or more");
    if (first == std::string_view::npos || second == std::string_view::npos || first == 0 || second == first + 1 ||
        second + 1 == header.size()) {
      throw malformed;
    }
    int64_t partition = 0;
    try {
      partition = ParseInt(header.substr(second + 1), "Chargewire-Serve-As");
    } catch (const Error&) {
      throw malformed;
    }
    if (partition < 1) throw malformed;
    serve_as.emplace(ServeAs{std::string(header.substr(0, first)), std::string(header.substr(first + 1, second - first - 1)),
                             partition});
  }
  if (auto tag = QueryTag(request)) {
    work = [tag = std::move(tag), inner = std::move(work)](EngineSession& engine) {
      return WithQueryTag(engine, tag, [&] { return inner(engine); });
    };
  }

  const std::string statement_id = NewId("q");
  // Idempotent submission (spec §6.7): a retry gets the original statement.
  if (auto existing =
          ReserveIdempotencyKey(request, *session, statement_id, idempotency_material)) {
    auto original = state_.sessions.Find(existing->session_id, session->owner())
                        ->FindStatement(existing->statement_id);
    // A statement response, so it names the statement (spec §2.6), as the first answer did.
    Response replay = JsonResponse(http::status::ok, StatementDocument(*session, *original));
    replay.headers.emplace_back("Chargewire-Statement-Id", original->id());
    co_return replay;
  }

  Statement::Config config;
  config.retain = retain;
  config.remote_allowed = remote;
  // Partitioned results (spec §6.10), when the client asks and the server allows.
  if (const auto header = request.Header("Chargewire-Result-Partitions"); !header.empty()) {
    const int64_t wanted = ParseInt(header, "Chargewire-Result-Partitions");
    if (wanted < 1 || wanted > kMaxRequestedPartitions) {
      throw Error(ErrorCode::kBadRequest,
                  std::format("Chargewire-Result-Partitions must be between 1 and {}", kMaxRequestedPartitions));
    }
    config.partitions = std::min<std::size_t>(static_cast<std::size_t>(wanted),
                                              std::max<std::size_t>(state_.options.max_result_partitions, 1));
  }
  if (const auto header = request.Header("Chargewire-Result-Order"); !header.empty()) {
    if (header != "preserve" && header != "any") {
      throw Error(ErrorCode::kBadRequest, "Chargewire-Result-Order must be preserve or any");
    }
    config.any_order = header == "any";
  }
  config.retention = state_.options.result_ttl;
  config.reserve_bytes = [this, owner = session->owner().name](int64_t bytes) {
    return state_.quota.Change(owner, bytes);
  };
  auto statement = std::make_shared<Statement>(statement_id, config);
  session->AddStatement(statement);
  if (serve_as && state_.aliases) {
    state_.aliases->Add(serve_as->session_id, serve_as->statement_id, serve_as->partition,
                        {session, statement_id, session->owner().name, session->owner().authority_key});
  }
  Run(session, statement, std::move(work));
  if (timeout) {
    ScheduleTimeout(session, statement, *timeout);
  }

  // Wait for the outcome (streamed) or for the end (status document), within limits. A
  // statement without rows has its outcome only when it has ended (FinishUpdate()), so its
  // streamed answer is its final document.
  const auto wait = prefs.respond_async
                        ? std::chrono::seconds(0)
                        : std::min(prefs.wait.value_or(streamed ? state_.options.max_wait
                                                                : state_.options.default_wait),
                                   state_.options.max_wait);
  const auto deadline = Clock::now() + wait;
  uint64_t seen = statement->changed().version();
  // A streamed answer that may be split waits until the split is decided too: its
  // headers say how many partitions there are.
  auto ready = [&] {
    if (!streamed) return statement->IsTerminal();
    return statement->HasOutcome() && (!statement->HasRows() || statement->PartitionCount());
  };
  const auto waiting_since = Clock::now();
  while (Clock::now() < deadline && !ready()) {
    const auto look_again = streamed ? SettleSplitIfDue(*statement, waiting_since) : Clock::time_point::max();
    if (ready()) break;
    seen = co_await statement->changed().WaitChange(seen, std::min(deadline, look_again));
  }

  // A statement that failed or was cancelled before its answer started is an error
  // response (§6.1), even with rows already buffered: those rows were never sent, and a
  // 200 with a statement document is what a statement without rows answers, so a client
  // that took it at its status would report a failed query as an empty success. (The
  // streamed path waits for a split's decision, so a failure there was the common case.)
  if (const auto state = statement->state(); state == StatementState::kFailed || state == StatementState::kCancelled) {
    Response response = ProblemResponse(*statement->error(), request.request_id);
    response.headers.emplace_back("Chargewire-Statement-Id", statement_id);
    co_return response;
  }
  if (streamed && statement->HasRows() && statement->PartitionCount()) {
    statement->ClaimRead(0, 0);
    co_return ResultStream(session, statement, 0, 0, request.Header("Chargewire-IPC-Compression"));
  }
  Response response = JsonResponse(streamed ? http::status::ok : http::status::created,
                                   StatementDocument(*session, *statement));
  response.headers.emplace_back(
      "Location", std::format("/chargewire/v1/sessions/{}/statements/{}", session->id(), statement_id));
  response.headers.emplace_back("Chargewire-Statement-Id", statement_id);
  co_return response;
}

namespace {

// Bind parameters from a JSON body: an array binds positionally (? or $1), an object by
// name ($name) (spec §6.1).
json::value JsonParameters(const json::object& body) {
  const json::value* given = body.if_contains("parameters");
  if (given == nullptr || given->is_null()) {
    return nullptr;
  }
  if (!given->is_array() && !given->is_object()) {
    throw Error(ErrorCode::kBadRequest, "'parameters' must be an array or an object");
  }
  return *given;
}

}  // namespace

Task<Response> Api::SubmitStatement(Request& request, const std::string& session_id) {
  auto session = OwnSession(request, session_id);
  const json::object body = ParseObject(request.body);
  std::string sql = RequiredString(body, "sql");
  json::value parameters = JsonParameters(body);
  StatementWork work = [sql = std::move(sql), parameters = std::move(parameters)](
                           EngineSession& engine) { return engine.Execute(sql, parameters); };
  co_return co_await Launch(request, session, std::move(work), request.path + "\n" + request.body);
}

// ---- Prepared statements (spec §7) ----

Task<Response> Api::PrepareStatement(Request& request, const std::string& session_id) {
  auto session = OwnSession(request, session_id);
  RequireCapability(&BackendCapabilities::prepared_statements, "prepared statements");
  RejectIfDraining();
  const json::object body = ParseObject(request.body);
  std::string sql = RequiredString(body, "sql");
  struct Prepared {
    std::shared_ptr<PreparedStatement> statement;
    json::value parameter_schema;
    json::value result_schema;
    json::value result_kind;
  };
  // The id is chosen first, so the engine knows it while it prepares (SetStatementId).
  std::string id = NewId("p");
  auto prepared = co_await OnEngine(*session, [session, sql = std::move(sql), id] {
    Prepared out;
    out.statement =
        WithStatementId(session->engine(), id, [&] { return session->engine().Prepare(sql); });
    out.parameter_schema = SchemaBase64(out.statement->ParameterSchema());
    std::optional<bool> rows = out.statement->ReturnsRows();
    if (auto result = out.statement->ResultSchema()) {
      out.result_schema = SchemaBase64(result);
      rows = true;
    }
    out.result_kind = rows ? json::value(*rows ? "rows" : "update") : json::value(nullptr);
    return out;
  });
  session->AddPrepared(id, prepared.statement);
  Response response = JsonResponse(http::status::created,
                                   json::object{{"prepared_id", id},
                                                {"parameter_schema", prepared.parameter_schema},
                                                {"result_schema", prepared.result_schema},
                                                {"result_kind", prepared.result_kind}});
  response.headers.emplace_back(
      "Location", std::format("/chargewire/v1/sessions/{}/prepared/{}", session_id, id));
  co_return response;
}

Task<Response> Api::ExecutePrepared(Request& request, const std::string& session_id,
                                    const std::string& prepared_id) {
  auto session = OwnSession(request, session_id);
  RequireCapability(&BackendCapabilities::prepared_statements, "prepared statements");
  auto prepared = session->FindPrepared(prepared_id);
  Parameters parameters;
  std::shared_ptr<ValidatedReader> rows;
  if (request.Header("Content-Type").starts_with(kArrowStream)) {
    rows = OpenValidatedIpc(request.body, state_.options.max_ingest_message_bytes);  // one execution per row
    parameters.rows = rows;
  } else {
    parameters.json = JsonParameters(ParseObject(request.body));
  }
  StatementWork work = [prepared, parameters, rows](EngineSession& engine) {
    try {
      return engine.ExecutePrepared(*prepared, parameters);
    } catch (...) {
      if (rows && rows->limit_exceeded()) throw rows->limit_error();
      if (rows && rows->failure()) {
        throw Error(ErrorCode::kUnsupportedArrowType, *rows->failure());
      }
      throw;
    }
  };
  co_return co_await Launch(request, session, std::move(work),
                            request.path + "\n" + Sha256Hex(request.body));
}

Task<Response> Api::ClosePrepared(Request& request, const std::string& session_id,
                                  const std::string& prepared_id) {
  auto session = OwnSession(request, session_id);
  auto prepared = session->RemovePrepared(prepared_id);
  // Engine objects are destroyed on the session's strand.
  net::post(session->strand(), [prepared = std::move(prepared)]() mutable { prepared.reset(); });
  co_return NoContent();
}

// ---- Bulk ingest (spec §8) ----

namespace {

// An ingest's target (spec §8.1), from query parameters or a JSON document's fields.
IngestTarget ParseIngestTarget(const std::function<std::optional<std::string>(const char*)>& field) {
  IngestTarget target;
  target.table = field("table").value_or("");
  if (target.table.empty()) {
    throw Error(ErrorCode::kBadRequest, "the ingest's 'table' is required");
  }
  target.catalog = field("catalog").value_or("");
  target.schema = field("schema").value_or("");
  const std::string mode = field("mode").value_or("create_append");
  if (mode == "create") target.mode = IngestMode::kCreate;
  else if (mode == "append") target.mode = IngestMode::kAppend;
  else if (mode == "replace") target.mode = IngestMode::kReplace;
  else if (mode == "create_append") target.mode = IngestMode::kCreateAppend;
  else throw Error(ErrorCode::kBadRequest, "mode must be create, append, replace or create_append");
  const std::string temporary = field("temporary").value_or("false");
  if (temporary != "true" && temporary != "false") {
    throw Error(ErrorCode::kBadRequest, "temporary must be true or false");
  }
  target.temporary = temporary == "true";
  return target;
}

// Waits on `signal` until `done` gives an answer (deadline long: an upload's rows).
template <typename Fn>
Task<std::invoke_result_t<Fn>> AwaitIngest(Signal& signal, Fn done) {
  uint64_t seen = signal.version();
  for (;;) {
    if (auto answer = done()) co_return answer;
    seen = co_await signal.WaitChange(seen, Clock::now() + std::chrono::seconds(5));
  }
}

}  // namespace

Task<Response> Api::OpenIngest(Request& request, const std::string& session_id) {
  auto session = OwnSession(request, session_id);
  RequireCapability(&BackendCapabilities::ingest, "ingest");
  RejectIfDraining();
  RefuseInReadOnlySession(*session, "bulk ingest");
  const json::object body = ParseObject(request.body);
  IngestTarget target = ParseIngestTarget([&](const char* name) -> std::optional<std::string> {
    const json::value* value = body.if_contains(name);
    if (value == nullptr || value->is_null()) return std::nullopt;
    if (value->is_string()) return std::string(value->as_string());
    if (value->is_bool()) return std::string(value->as_bool() ? "true" : "false");
    throw Error(ErrorCode::kBadRequest, std::format("'{}' must be a string", name));
  });
  // The engine may refuse it before it exists (its own checks of the session: a held one).
  co_await OnEngine(*session, [session, target] { session->engine().OpeningIngest(target); });
  auto tag = QueryTag(request);
  const std::string id = NewId("i");
  if (auto existing = ReserveIdempotencyKey(request, *session, id, request.path + "\n" + request.body)) {
    auto ingest = session->FindIngest(existing->statement_id);
    co_return JsonResponse(http::status::ok, ingest->Document());
  }
  auto ingest = std::make_shared<IngestOperation>(id, std::move(target), std::move(tag),
                                                 state_.options.max_ingest_message_bytes);
  session->AddIngest(ingest);
  Response response = JsonResponse(http::status::created, ingest->Document());
  response.headers.emplace_back("Location", std::format("/chargewire/v1/sessions/{}/ingests/{}", session_id, id));
  co_return response;
}

Task<Response> Api::GetIngest(Request& request, const std::string& session_id, const std::string& ingest_id) {
  auto session = OwnSession(request, session_id);
  co_return JsonResponse(http::status::ok, session->FindIngest(ingest_id)->Document());
}

Task<Response> Api::AbortIngest(Request& request, const std::string& session_id, const std::string& ingest_id) {
  auto session = OwnSession(request, session_id);
  auto ingest = session->FindIngest(ingest_id);
  ingest->Abort(Error(ErrorCode::kStatementCancelled, "the ingest was aborted"));
  session->RemoveIngest(ingest_id);
  co_return NoContent();
}

Task<Response> Api::CommitIngest(Request& request, const std::string& session_id,
                                 const std::string& ingest_id) {
  auto session = OwnSession(request, session_id);
  auto ingest = session->FindIngest(ingest_id);
  const json::object body = ParseObject(request.body);
  const json::value* parts = body.if_contains("part_count");
  if (parts == nullptr || !parts->is_int64()) {
    throw Error(ErrorCode::kBadRequest, "'part_count' must be the number of parts");
  }
  ingest->Seal(static_cast<int>(parts->as_int64()));
  const int64_t rows = *co_await AwaitIngest(ingest->changed(), [&] { return ingest->Committed(); });
  co_return JsonResponse(http::status::ok, json::object{{"rows_ingested", rows}});
}

Task<Response> Api::IngestPart(Request& request, const std::string& session_id, const std::string& ingest_id,
                               std::string_view part_text) {
  auto session = OwnSession(request, session_id);
  RejectIfDraining();
  if (!request.body_source) {
    throw Error(ErrorCode::kBadRequest, "a part needs an Arrow IPC stream body");
  }
  const int64_t part = ParseInt(part_text, "the part number");
  if (part < 0 || part > 255) {
    throw Error(ErrorCode::kBadRequest, "a part number is from 0 to 255");
  }
  auto ingest = session->FindIngest(ingest_id);
  // A retried part returns the first upload's answer, without reading the body again.
  if (auto existing = ReserveIdempotencyKey(request, *session, "", request.path)) {
    if (existing->response && !existing->response->empty()) {
      Response response = JsonResponse(http::status::ok, json::parse(*existing->response));
      response.close = true;  // the retried body is not read
      co_return response;
    }
    throw Error(ErrorCode::kIdempotencyKeyReused, "a part with this key is still being uploaded");
  }
  const std::string key(request.Header("Idempotency-Key"));

  bool first = false;
  auto queue = ingest->AddPart(static_cast<int>(part), &first);
  struct Uploading {
    std::shared_ptr<IngestOperation> ingest;
    ~Uploading() { ingest->PartUploadEnded(); }
  } uploading{ingest};
  if (first) {
    // The first part to arrive starts the engine's one statement, with its schema.
    net::post(session->strand(), [session, ingest, queue, number = static_cast<int>(part),
                                  max_message_bytes = state_.options.max_ingest_message_bytes] {
      std::optional<int64_t> rows;
      std::exception_ptr error;
      try {
        auto reader = OpenValidatedIpc(QueueInput(queue), max_message_bytes);
        rows = WithQueryTag(session->engine(), ingest->query_tag(),
                            [&] { return session->engine().Ingest(ingest->target(), ingest->Batches(number, reader)); });
      } catch (...) {
        error = std::current_exception();
      }
      session->RefreshTransaction();
      ingest->EngineDone(rows, error);
    });
  }

  // Feed the part to the engine as it arrives; the queue's bound is the backpressure.
  try {
    while (auto piece = co_await request.body_source->Next()) {
      if (!co_await queue->Push(std::move(*piece))) {
        break;  // the ingest failed: its error is the answer
      }
    }
    queue->Close();
  } catch (const std::exception& e) {
    // The connection broke in the middle of the part: the ingest fails (spec §8.3).
    ingest->Fail(Error(ErrorCode::kExecutionError, std::format("the upload of part {} broke off: {}", part, e.what())));
    queue->Abort();
    throw;
  }
  const int64_t rows = *co_await AwaitIngest(ingest->changed(), [&] { return ingest->PartRows(static_cast<int>(part)); });

  json::object answer{{"part", part}, {"rows_received", rows}};
  if (!key.empty()) {
    if (auto entry = state_.idempotency.Reserve(IdempotencyScope(session->owner()), key, {})) {
      if (entry->response) *entry->response = json::serialize(answer);
    }
  }
  co_return JsonResponse(http::status::ok, answer);
}

Task<Response> Api::Ingest(Request& request, const std::string& session_id) {
  auto session = OwnSession(request, session_id);
  RequireCapability(&BackendCapabilities::ingest, "ingest");
  RejectIfDraining();
  // Before any of the body is read: a read-only session writes nothing (spec §5.8).
  RefuseInReadOnlySession(*session, "bulk ingest");
  if (!request.body_source) {
    throw Error(ErrorCode::kBadRequest, "ingest needs an Arrow IPC stream body");
  }

  IngestTarget target;
  auto query = [&](const char* name) -> std::optional<std::string> {
    auto it = request.query.find(name);
    return it == request.query.end() ? std::nullopt : std::optional(it->second);
  };
  target.table = query("table").value_or("");
  if (target.table.empty()) {
    throw Error(ErrorCode::kBadRequest, "the 'table' query parameter is required");
  }
  target.catalog = query("catalog").value_or("");
  target.schema = query("schema").value_or("");
  const std::string mode = query("mode").value_or("create_append");
  if (mode == "create") target.mode = IngestMode::kCreate;
  else if (mode == "append") target.mode = IngestMode::kAppend;
  else if (mode == "replace") target.mode = IngestMode::kReplace;
  else if (mode == "create_append") target.mode = IngestMode::kCreateAppend;
  else throw Error(ErrorCode::kBadRequest, "mode must be create, append, replace or create_append");
  const std::string temporary = query("temporary").value_or("false");
  if (temporary != "true" && temporary != "false") {
    throw Error(ErrorCode::kBadRequest, "temporary must be true or false");
  }
  target.temporary = temporary == "true";

  // A retried upload returns the first one's answer. The key covers the target, not the
  // body: hashing the body would mean reading all of it before answering a retry.
  std::string material = request.path;
  for (const auto& [name, value] : request.query) {
    material += "\n" + name + "=" + value;
  }
  if (auto existing = ReserveIdempotencyKey(request, *session, "", material)) {
    if (existing->response && !existing->response->empty()) {
      Response response = JsonResponse(http::status::ok, json::parse(*existing->response));
      response.close = true;  // the retried body is not read
      co_return response;
    }
    throw Error(ErrorCode::kIdempotencyKeyReused, "an upload with this key is still running");
  }
  const std::string key(request.Header("Idempotency-Key"));

  auto tag = QueryTag(request);
  auto queue = std::make_shared<ByteQueue>(8);
  // Closing the session (a server stop closes every one) aborts the upload, so the engine
  // thread below never waits for bytes this coroutine will no longer push.
  session->AddUpload(queue);
  struct ForgetUpload {
    Session& session;
    const ByteQueue* upload;
    ~ForgetUpload() { session.RemoveUpload(upload); }
  } forget_upload{*session, queue.get()};
  auto completion = std::make_shared<Completion<int64_t>>();
  net::post(session->strand(), [session, queue, completion, target, tag,
                                max_message_bytes = state_.options.max_ingest_message_bytes] {
    std::shared_ptr<ValidatedReader> rows;
    std::optional<int64_t> written;
    std::exception_ptr failure;
    try {
      rows = OpenValidatedIpc(QueueInput(queue), max_message_bytes);
      written = WithQueryTag(session->engine(), tag, [&] { return session->engine().Ingest(target, rows); });
    } catch (...) {
      failure = rows && rows->limit_exceeded() ? std::make_exception_ptr(rows->limit_error())
                  : rows && rows->failure() ? std::make_exception_ptr(Error(
                                              ErrorCode::kUnsupportedArrowType, *rows->failure()))
                                        : std::current_exception();
    }
    // Before the answer, so the client's next look at the session sees it (spec §5.2).
    session->RefreshTransaction();
    if (failure) {
      completion->Fail(failure);
    } else {
      completion->Succeed(*written);
    }
    queue->StopReading();
  });

  // Feed the body to the engine as it arrives; the queue's bound is the backpressure.
  try {
    while (auto piece = co_await request.body_source->Next()) {
      if (!co_await queue->Push(std::move(*piece))) {
        break;  // the engine stopped reading: its error is the answer
      }
    }
    queue->Close();
  } catch (...) {
    queue->Abort();
  }
  const int64_t rows = co_await completion->Wait();

  json::object answer{{"rows_ingested", rows}};
  if (!key.empty()) {
    if (auto entry = state_.idempotency.Reserve(IdempotencyScope(session->owner()), key, {})) {
      if (entry->response) *entry->response = json::serialize(answer);
    }
  }
  co_return JsonResponse(http::status::ok, answer);
}

// ---- Metadata (spec §10) ----

Task<Response> Api::Metadata(Request& request, const std::string& session_id,
                             std::string_view kind_name) {
  auto session = OwnSession(request, session_id);
  if (kind_name == "server-info") {
    const ServerIdentity identity = state_.backend->Identity();
    // Spec §10's keys; the backend adds what it knows (server_read_only, its own).
    json::object info{
        {"server_name", identity.name},
        {"server_version", identity.version},
        {"server_arrow_version", ARROW_VERSION_STRING},
        {"sql_identifier_quote_char", "\""},
        {"sql_transactions_supported", state_.backend->Capabilities().transactions},
    };
    for (const auto& item : state_.backend->ServerInfo()) {
      info[item.key()] = item.value();
    }
    co_return JsonResponse(http::status::ok, info);
  }

  static const std::map<std::string_view, MetadataKind> kKinds{
      {"catalogs", MetadataKind::kCatalogs},
      {"db-schemas", MetadataKind::kDbSchemas},
      {"tables", MetadataKind::kTables},
      {"table-types", MetadataKind::kTableTypes},
      {"primary-keys", MetadataKind::kPrimaryKeys},
      {"imported-keys", MetadataKind::kImportedKeys},
      {"exported-keys", MetadataKind::kExportedKeys},
      {"cross-reference", MetadataKind::kCrossReference},
      {"type-info", MetadataKind::kTypeInfo},
  };
  auto found = kKinds.find(kind_name);
  if (found == kKinds.end()) {
    throw Error(ErrorCode::kNotFound, "no such metadata");
  }
  const MetadataKind kind = found->second;

  auto query = [&](const char* name) -> std::optional<std::string> {
    auto it = request.query.find(name);
    return it == request.query.end() ? std::nullopt : std::optional(it->second);
  };
  MetadataFilter filter;
  if (kind == MetadataKind::kCrossReference) {
    filter.catalog = query("pk_catalog");
    filter.db_schema = query("pk_db_schema");
    filter.table = query("pk_table");
    filter.fk_catalog = query("fk_catalog");
    filter.fk_db_schema = query("fk_db_schema");
    filter.fk_table = query("fk_table");
  } else {
    filter.catalog = query("catalog");
    filter.db_schema = query("db_schema");
    if (!filter.db_schema) filter.db_schema = query("db_schema_filter_pattern");
    filter.table = query("table");
    if (!filter.table) filter.table = query("table_name_filter_pattern");
  }
  if (auto types = query("table_types")) {
    std::string_view rest = *types;
    while (!rest.empty()) {
      const auto comma = rest.find(',');
      filter.table_types.emplace_back(Trim(rest.substr(0, comma)));
      rest = comma == std::string_view::npos ? std::string_view{} : rest.substr(comma + 1);
    }
  }
  filter.include_schema = query("include_schema").value_or("false") == "true";
  if (auto data_type = query("data_type")) {
    filter.data_type = static_cast<int32_t>(ParseInt(*data_type, "data_type"));
  }
  // Primary and imported keys without a table cover every table the principal sees, so
  // a client lists all constraints in one request (spec §10).
  if (kind == MetadataKind::kExportedKeys && !filter.table) {
    throw Error(ErrorCode::kBadRequest, "the 'table' query parameter is required");
  }

  auto table = co_await OnEngine(*session, [session, kind, filter] {
    auto rows = session->engine().Metadata(kind, filter);
    return ConformMetadata(kind, filter.include_schema, *rows);
  });

  IpcStreamEncoder encoder(table->schema(),
                           ParseIpcCompression(request.Header("Chargewire-IPC-Compression")));
  std::string body;
  arrow::TableBatchReader batches(*table);
  for (;;) {
    std::shared_ptr<arrow::RecordBatch> batch;
    if (!batches.ReadNext(&batch).ok() || batch == nullptr) {
      break;
    }
    body += encoder.Write(*batch);
  }
  body += encoder.Finish();
  Response response;
  response.content_type = kArrowStream;
  response.body = std::move(body);
  response.headers.emplace_back("X-Content-Type-Options", "nosniff");
  response.headers.emplace_back("Cache-Control", "no-store");
  co_return response;
}

Task<Response> Api::GetStatement(Request& request, const std::string& session_id,
                                 const std::string& statement_id) {
  auto [session, statement] = OwnStatement(request, session_id, statement_id, std::nullopt, nullptr);
  const Preferences prefs = ParsePrefer(request.Header("Prefer"));
  if (prefs.wait) {
    // Long-poll: hold until the state changes (spec §6.3). A finished statement's
    // state can't change, so it answers at once.
    const auto initial = statement->state();
    const auto deadline = Clock::now() + std::min(*prefs.wait, state_.options.max_wait);
    uint64_t seen = statement->changed().version();
    while (!statement->IsTerminal() && statement->state() == initial && Clock::now() < deadline) {
      seen = co_await statement->changed().WaitChange(seen, deadline);
    }
  }
  // A progress observer may be waiting for the partition layout before opening its
  // Arrow readers. Apply the same bounded split decision as the streamed path.
  SettleSplitIfDue(*statement, statement->submitted());
  co_return JsonResponse(http::status::ok, StatementDocument(*session, *statement));
}

Task<Response> Api::GetResult(Request& request, const std::string& session_id,
                              const std::string& statement_id) {
  int64_t partition = 0;
  if (auto it = request.query.find("partition"); it != request.query.end()) {
    partition = ParseInt(it->second, "partition");
    if (partition < 0) {
      throw Error(ErrorCode::kBadRequest, "partition must not be negative");
    }
  }
  bool aliased = false;
  auto [session, statement] = OwnStatement(request, session_id, statement_id, partition, &aliased);
  int64_t from_batch = 0;
  if (auto it = request.query.find("from_batch"); it != request.query.end()) {
    from_batch = ParseInt(it->second, "from_batch");
  }

  // The result is ready to read once its schema is known and, for a result that may be
  // split, once the split is decided (spec §6.10).
  auto ready = [&] {
    return statement->IsTerminal() || (statement->HasOutcome() && (!statement->HasRows() || statement->PartitionCount()));
  };
  const auto deadline = Clock::now() + state_.options.max_wait;
  const auto waiting_since = Clock::now();
  uint64_t seen = statement->changed().version();
  while (!ready() && Clock::now() < deadline) {
    const auto look_again = SettleSplitIfDue(*statement, waiting_since);
    if (ready()) break;
    seen = co_await statement->changed().WaitChange(seen, std::min(deadline, look_again));
  }
  if (!ready()) {
    throw Error(ErrorCode::kResultNotReady, "the statement has not produced a result yet");
  }
  if (const auto state = statement->state();
      state == StatementState::kFailed || state == StatementState::kCancelled) {
    throw *statement->error();
  }
  if (!statement->HasRows()) {
    throw Error(ErrorCode::kBadRequest, "this statement returns no rows");
  }
  // An alias names a whole statement held here: whatever partition index the coordinator
  // gave it, the rows are this statement's one partition.
  if (aliased) partition = 0;
  if (const std::string location = statement->PartitionLocation(static_cast<std::size_t>(partition)); !location.empty()) {
    throw Error(ErrorCode::kBadRequest, "partition " + std::to_string(partition) + " is held by " + location +
                                            ": read it there, with this session's and statement's ids (spec §6.2)");
  }
  statement->ClaimRead(static_cast<std::size_t>(partition), from_batch);
  co_return ResultStream(session, statement, static_cast<std::size_t>(partition), from_batch,
                         request.Header("Chargewire-IPC-Compression"));
}

Response Api::ResultStream(std::shared_ptr<Session> session, std::shared_ptr<Statement> statement,
                           std::size_t partition, int64_t from_batch,
                           std::string_view compression_header) {
  const IpcCompression compression = ParseIpcCompression(compression_header);
  Response response;
  response.status = http::status::ok;
  response.content_type = kArrowStream;
  response.headers.emplace_back("Chargewire-Statement-Id", statement->id());
  response.headers.emplace_back("Chargewire-IPC-Compression", std::string(IpcCompressionName(compression)));
  if (const auto count = statement->PartitionCount(); count && *count > 1) {
    response.headers.emplace_back("Chargewire-Result-Partitions", std::to_string(*count));
    response.headers.emplace_back("Chargewire-Result-Order", std::string(statement->PartitionOrder()));
  }
  response.headers.emplace_back("X-Content-Type-Options", "nosniff");
  response.headers.emplace_back("Cache-Control", "no-store");

  // However the read ends, release it; an unretained result that wasn't read to the end
  // can never be read again, so its statement is cancelled (spec §6.5). The read was
  // claimed before this response was made, so the response owns the guard: a stream that
  // never starts (the client went before the headers were written) ends the read too, or
  // a retained result would be held past its expiry for a reader that isn't there.
  struct ReadGuard {
    ReadGuard(Api* api, std::shared_ptr<Session> session, std::shared_ptr<Statement> statement,
              std::size_t partition)
        : api(api), session(std::move(session)), statement(std::move(statement)), partition(partition) {}
    ReadGuard(const ReadGuard&) = delete;
    ReadGuard& operator=(const ReadGuard&) = delete;
    Api* api;
    std::shared_ptr<Session> session;
    std::shared_ptr<Statement> statement;
    std::size_t partition;
    bool complete = false;
    bool ended = false;
    void End() {
      if (std::exchange(ended, true)) return;
      statement->EndRead(partition);
      if (!complete && !statement->retained() && !statement->AbandonRead()) {
        api->Cancel(session, statement, CancelReason::kClient);
      }
    }
    ~ReadGuard() { End(); }
  };
  auto read = std::make_shared<ReadGuard>(this, session, statement, partition);

  response.stream = [this, read, statement, partition, from_batch,
                     compression](BodyWriter& out) -> Task<bool> {
    // The read ends as soon as the stream does, before the response's last chunk is sent.
    struct EndAtExit {
      ReadGuard& read;
      ~EndAtExit() { read.End(); }
    } end_at_exit{*read};
    ReadGuard& guard = *read;

    IpcStreamEncoder encoder(statement->schema(), compression);
    co_await out.Write(encoder.Begin());
    if (!CanEncodeIndependently(*statement->schema())) {
      // Dictionaries depend on the stream's state: one batch after another.
      int64_t index = from_batch;
      for (;;) {
        const uint64_t seen = statement->changed().version();
        auto [step, batch] = statement->Read(partition, index);
        switch (step) {
          case ReadStep::kBatch:
            co_await out.Write(encoder.Write(*batch));
            ++index;
            continue;
          case ReadStep::kEnd:
            co_await out.Write(encoder.Finish());
            guard.complete = true;
            co_return true;
          case ReadStep::kFailed:
            co_return false;  // no end-of-stream marker: the client sees an incomplete stream
          case ReadStep::kWait:
            co_await statement->changed().WaitChange(seen, Clock::now() + kClientCheck);
            if (out.ClientGone()) {
              co_return false;  // the read is incomplete: an unretained statement is cancelled
            }
            continue;
        }
      }
    }
    const bool complete = co_await StreamBatches(*statement, partition, from_batch, compression, out);
    guard.complete = complete;
    co_return complete;
  };
  return response;
}

// The result stream's pipeline. The statement's engine thread produces batches; encoding
// (and compression) runs on the encode pool, several batches at once; this
// coroutine, on the connection's strand, writes the encoded batches in order, gathered
// into large writes (with TLS, each is encrypted in one go). Each stage runs while the
// others do, within bounds: the statement buffers a few batches, at most kEncodeWindow
// (kEncodeBytes) are being encoded, and one write is in flight.
Task<bool> Api::StreamBatches(Statement& statement, std::size_t partition, int64_t from_batch,
                              IpcCompression compression, BodyWriter& out) {
  struct Job {
    std::shared_ptr<arrow::RecordBatch> batch;
    std::size_t bytes = 0;
    Completion<EncodedBatch> encoded;
    Clock::duration took{};
  };
  struct Stats {
    std::size_t partition;
    Clock::time_point started = Clock::now();
    Clock::duration wait_rows{}, wait_encode{}, write{}, encode{};
    int64_t batches = 0, writes = 0;
    std::size_t raw = 0, sent = 0;
    ~Stats() {
      if (!StreamStatsEnabled()) return;
      const double wall = Seconds(Clock::now() - started);
      std::fprintf(stderr,
                   "chargewire stream: partition %zu, %lld batches, %.1f MB raw, %.1f MB sent, %.3f s "
                   "(%.0f MB/s sent): waiting for rows %.3f s, waiting for encoding %.3f s, "
                   "writing %.3f s in %lld writes (%.0f MB/s while writing), encoding %.3f s of CPU "
                   "(%.0f MB/s per thread)\n",
                   partition, static_cast<long long>(batches), raw / 1e6, sent / 1e6, wall,
                   wall > 0 ? sent / 1e6 / wall : 0.0, Seconds(wait_rows), Seconds(wait_encode),
                   Seconds(write), static_cast<long long>(writes),
                   Seconds(write) > 0 ? sent / 1e6 / Seconds(write) : 0.0, Seconds(encode),
                   Seconds(encode) > 0 ? raw / 1e6 / Seconds(encode) : 0.0);
    }
  } stats{partition};
  const std::size_t window = compression == IpcCompression::kNone ? kEncodeWindow : kEncodeWindowCompressed;
  std::deque<std::shared_ptr<Job>> encoding;
  std::size_t encoding_bytes = 0;
  std::vector<EncodedBatch> gathered;  // encoded, not yet written
  std::vector<net::const_buffer> pieces;
  std::size_t gathered_bytes = 0;
  auto flush = [&]() -> Task<void> {
    if (!pieces.empty()) {
      const auto started = Clock::now();
      co_await out.WriteGather(pieces);
      stats.write += Clock::now() - started;
      stats.writes += 1;
      stats.sent += gathered_bytes;
    }
    pieces.clear();
    gathered.clear();
    gathered_bytes = 0;
  };

  int64_t index = from_batch;
  bool produced_all = false;
  for (;;) {
    const uint64_t seen = statement.changed().version();
    while (!produced_all && encoding.size() < window &&
           (encoding.empty() || encoding_bytes < kEncodeBytes)) {
      auto [step, batch] = statement.Read(partition, index);
      if (step == ReadStep::kFailed) {
        co_return false;  // no end-of-stream marker: the client sees an incomplete stream
      }
      if (step == ReadStep::kEnd) {
        produced_all = true;
        break;
      }
      if (step == ReadStep::kWait) {
        break;
      }
      ++index;
      auto job = std::make_shared<Job>();
      job->bytes = static_cast<std::size_t>(BatchBytes(*batch));
      job->batch = std::move(batch);
      encoding_bytes += job->bytes;
      net::post(state_.encode_pool, [job, compression] {
        try {
          const auto started = Clock::now();
          EncodedBatch encoded = EncodeBatch(*job->batch, compression);
          job->took = Clock::now() - started;
          job->batch.reset();  // the encoded batch holds the buffers it sends
          job->encoded.Succeed(std::move(encoded));
        } catch (...) {
          job->encoded.Fail(std::current_exception());
        }
      });
      encoding.push_back(std::move(job));
    }

    if (encoding.empty()) {
      if (produced_all) {
        pieces.push_back(net::buffer(EndOfStreamMarker()));
        co_await flush();
        co_return true;
      }
      // Nothing to encode until the statement produces more: send what is ready, then wait.
      co_await flush();
      const auto started = Clock::now();
      co_await statement.changed().WaitChange(seen, Clock::now() + kClientCheck);
      stats.wait_rows += Clock::now() - started;
      if (out.ClientGone()) {
        co_return false;  // the read is incomplete: an unretained statement is cancelled
      }
      continue;
    }
    auto job = encoding.front();
    if (!job->encoded.done() && !pieces.empty()) {
      co_await flush();  // write what is ready while the next batch is encoded
      continue;
    }
    const auto wait_started = Clock::now();
    EncodedBatch encoded = co_await job->encoded.Wait();  // an encoding failure ends the stream incomplete
    stats.wait_encode += Clock::now() - wait_started;
    stats.encode += job->took;
    stats.batches += 1;
    stats.raw += job->bytes;
    encoding.pop_front();
    encoding_bytes -= job->bytes;
    gathered_bytes += encoded.size();
    pieces.insert(pieces.end(), encoded.pieces().begin(), encoded.pieces().end());
    gathered.push_back(std::move(encoded));
    if (gathered_bytes >= kGatherBytes) {
      co_await flush();
    }
  }
}

Task<Response> Api::CancelStatement(Request& request, const std::string& session_id,
                                    const std::string& statement_id) {
  auto session = OwnSession(request, session_id);
  auto statement = session->FindStatement(statement_id);
  Cancel(session, statement, CancelReason::kClient);
  co_return JsonResponse(http::status::accepted, StatementDocument(*session, *statement));
}

Task<Response> Api::CancelSession(Request& request, const std::string& session_id) {
  auto session = OwnSession(request, session_id);
  json::array cancelled;
  for (const auto& statement : session->Statements()) {
    if (!statement->IsTerminal()) {
      Cancel(session, statement, CancelReason::kClient);
      cancelled.push_back(json::value(statement->id()));
    }
  }
  co_return JsonResponse(http::status::accepted, json::object{{"cancelled", std::move(cancelled)}});
}

std::size_t Api::CancelWork(const std::shared_ptr<Session>& session, CancelReason reason) {
  std::size_t stopped = 0;
  for (const auto& statement : session->Statements()) {
    if (!statement->IsTerminal()) {
      Cancel(session, statement, reason);
      stopped++;
    }
  }
  for (const auto& ingest : session->Ingests()) {
    if (!ingest->Finished()) {
      ingest->Abort(Error(ErrorCode::kStatementCancelled,
                          "the ingest was aborted (" + std::string(CancelReasonName(reason)) + ")"));
      stopped++;
    }
  }
  stopped += session->AbortUploads();
  return stopped;
}

SessionActivity Api::Describe(Session& session) const {
  SessionActivity out;
  out.session_id = session.id();
  out.username = session.owner().name;
  out.created_at = session.created_at();
  out.token_certificate_bound = !session.owner().certificate_thumbprint.empty();
  out.ended = session.ended().has_value();
  const Session::LastRequest last = session.last_request();
  out.last_request_at = last.at;
  out.client_address = last.address;
  out.proxy_address = last.proxy;
  out.user_agent = last.user_agent;
  out.tls = !last.tls_version.empty();
  out.tls_version = last.tls_version;
  if (last.certificate) {
    out.client_certificate_thumbprint = last.certificate->thumbprint;
    if (state_.options.tls) {
      try {
        out.certificate_identity = CertificateIdentity(*last.certificate, state_.options.tls->client_identity_source);
      } catch (const std::exception&) {
        // no single identity in it: it signs nobody in
      }
    }
  }
  // The statement it works on: the one on the engine, else the oldest queued one, else
  // one whose result is being read.
  const Statement* current = nullptr;
  Statement::Snapshot chosen;
  int rank = 0;  // 3 running on the engine, 2 queued, 1 read
  for (const auto& statement : session.Statements()) {
    const Statement::Snapshot snap = statement->Describe();
    out.open_result_streams += snap.active_readers;
    if (snap.holds_retained_result) {
      out.retained_results++;
      out.retained_rows += snap.rows;
    }
    const bool terminal = snap.state == StatementState::kSucceeded || snap.state == StatementState::kFailed ||
                          snap.state == StatementState::kCancelled;
    int mine = 0;
    if (!terminal && session.IsRunning(statement.get())) {
      mine = 3;
    } else if (!terminal) {
      mine = 2;
    } else if (snap.active_readers > 0) {
      mine = 1;
    }
    if (mine > rank || (mine == rank && mine > 0 && snap.submitted_at < chosen.submitted_at)) {
      rank = mine;
      current = statement.get();
      chosen = snap;
    }
  }
  if (current != nullptr) {
    out.statement_id = current->id();
    out.statement_state = StateName(chosen.state);
    out.statement_has_rows = chosen.has_rows;
    out.statement_batches = chosen.batches;
    out.statement_submitted_at = chosen.submitted_at;
    out.statement_started_at = chosen.started_at;
    if (chosen.state == StatementState::kRunning || chosen.state == StatementState::kQueued) {
      out.cancel_reason = CancelReasonName(chosen.cancel_reason);
    }
    out.result_partitions = static_cast<int>(chosen.partitions.value_or(0));
  }
  for (const auto& ingest : session.Ingests()) {
    if (!ingest->Finished()) out.open_ingest_parts += ingest->ActiveUploads();
  }
  out.open_ingest_parts += static_cast<int>(session.UploadCount());
  return out;
}

Task<Response> Api::DeleteStatement(Request& request, const std::string& session_id,
                                    const std::string& statement_id) {
  auto session = OwnSession(request, session_id);
  auto statement = session->FindStatement(statement_id);
  if (!statement->AbandonRead()) {
    Cancel(session, statement, CancelReason::kClient);  // a write runs on (spec §6.8)
  }
  statement->Release();
  session->RemoveStatement(statement_id);
  co_return NoContent();
}

namespace {

// The request's body as the application reads it: the streamed source, or (a body the
// HTTP layer read whole, which app endpoints never get, but keep it right) the string once.
class AppBodyAdapter : public AppBody {
 public:
  AppBodyAdapter(std::shared_ptr<BodySource> source, std::string whole)
      : source_(std::move(source)), whole_(std::move(whole)) {}

  Task<std::optional<std::string>> Next() override {
    if (source_) co_return co_await source_->Next();
    if (whole_.empty() || given_) co_return std::nullopt;
    given_ = true;
    co_return std::move(whole_);
  }

 private:
  std::shared_ptr<BodySource> source_;
  std::string whole_;
  bool given_ = false;
};

class AppWriterAdapter : public AppBodyWriter {
 public:
  explicit AppWriterAdapter(BodyWriter& writer) : writer_(writer) {}
  Task<void> Write(std::string_view bytes) override { co_await writer_.Write(bytes); }
  bool ClientGone() override { return writer_.ClientGone(); }

 private:
  BodyWriter& writer_;
};

}  // namespace

Task<Response> Api::AppRoute(Request& request, const AppEndpoint& endpoint) {
  auto app = std::make_shared<AppRequest>();
  app->method = std::string(http::to_string(request.method));
  app->path = request.path;
  app->target = request.target;
  app->peer = request.peer;
  for (const auto& field : request.headers) {
    app->headers.emplace_back(std::string(field.name_string()), std::string(field.value()));
  }
  // A bearer token is checked whenever there is one; whether there must be one is the
  // endpoint's choice.
  if (!request.Header("Authorization").empty()) {
    app->principal = Authenticate(request, false);
  } else if (endpoint.requires_token) {
    throw Error(ErrorCode::kInvalidToken, "this endpoint needs a bearer token");
  }
  if (request.body_source || !request.body.empty()) {
    app->body = std::make_shared<AppBodyAdapter>(request.body_source, std::move(request.body));
  }
  AppResponse answer = co_await endpoint.handler(*app);
  Response response;
  response.status = static_cast<http::status>(answer.status);
  response.content_type = std::move(answer.content_type);
  response.headers = std::move(answer.headers);
  if (answer.stream) {
    // The request (its body source) lives as long as the answer streams.
    response.stream = [app, stream = std::move(answer.stream)](BodyWriter& writer) -> Task<bool> {
      AppWriterAdapter adapter(writer);
      co_return co_await stream(adapter);
    };
  } else {
    response.body = std::move(answer.body);
  }
  co_return response;
}

}  // namespace chargewire::detail

namespace chargewire {

std::string_view AppRequest::Header(std::string_view name) const {
  for (const auto& [key, value] : headers) {
    if (key.size() == name.size() &&
        std::equal(key.begin(), key.end(), name.begin(), [](char a, char b) {
          return std::tolower(static_cast<unsigned char>(a)) == std::tolower(static_cast<unsigned char>(b));
        })) {
      return value;
    }
  }
  return {};
}

std::string_view PlainRequest::Header(std::string_view name) const {
  for (const auto& [key, value] : headers) {
    if (key.size() == name.size() &&
        std::equal(key.begin(), key.end(), name.begin(), [](char a, char b) {
          return std::tolower(static_cast<unsigned char>(a)) == std::tolower(static_cast<unsigned char>(b));
        })) {
      return value;
    }
  }
  return {};
}

}  // namespace chargewire
