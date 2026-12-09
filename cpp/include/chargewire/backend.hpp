// What an engine implements to sit behind a Chargewire server.
//
// The SDK owns everything the protocol requires for safety and correctness:
// authentication, binding handles to principals, retries, retention, streaming,
// cancellation plumbing and draining. A backend only runs SQL. Every method has a
// default that reports "not implemented", so an engine overrides what it supports,
// as with Arrow Flight SQL's server base class.
//
// Threading: the SDK calls at most one method of an EngineSession at a time, on an
// engine thread, except Interrupt() and Progress(), which may be called from any
// thread while another call is running.
#pragma once

#include <arrow/record_batch.h>
#include <boost/json.hpp>

#include <chrono>
#include <cstdint>
#include <map>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "chargewire/errors.hpp"

namespace chargewire {

// A new id in the shape the SDK gives its own (spec §2.3): `prefix`, '_', then 32
// random base32 characters ("q_3x..."). For an engine's ids of its own kind, so they read
// like the protocol's.
std::string NewId(std::string_view prefix);

// The identity an access token establishes (spec §9.1). Handles belong to a principal:
// its name and its authority_key (spec §9.2, SameIdentity); the other fields are what the
// server's authorization reads.
struct Principal {
  std::string name;
  std::string role;               // e.g. "admin", "user", "readonly"; empty if unused
  std::string auth_method;        // how the principal signed in, e.g. "password"
  boost::json::object claims;     // anything else the server carries (e.g. catalog access)
  // The client certificate a token is bound to (spec §4.4, RFC 8705 "x5t#S256": base64url
  // SHA-256 of its DER, no padding); empty: the token is not bound. A TokenService must
  // carry it from Issue() to Validate() (see TokenService::BindsCertificates); the SDK then
  // refuses every request with the token on a connection without that certificate.
  std::string certificate_thumbprint;
  // What this principal may do, as an opaque value the backend computes (a hash of the
  // role, the token's scope, its catalog limits, the tenant, the identity provider, ...;
  // never a secret). Handles belong to a name AND its authority (spec §9.2): a token of the
  // same name with another authority_key gets session_not_found on another's session,
  // exactly as another user would, so a weaker credential (a readonly or scoped token of
  // the user) can't act through a session a stronger one opened. A backend whose
  // credentials can carry different authority for one name MUST set it, wherever its
  // principals come from: its Authenticator (the default TokenService keeps the whole
  // Principal) or its own TokenService's Validate(). Leave out what changes on every
  // sign-in without changing authority (token id, issue time, expiry), or a client's new
  // token can't reach its own sessions. Empty for every principal (the default): handles
  // belong to a name, as before. The SDK compares certificate_thumbprint separately
  // (certificate_mismatch), so it needn't be part of it.
  std::string authority_key;

  bool SameIdentity(const Principal& other) const {
    return name == other.name && authority_key == other.authority_key;
  }
};

// A client certificate the TLS handshake verified against the server's client CAs (spec
// §4.4): its leaf, described. Only verified certificates are ever described.
struct ClientCertificate {
  std::string thumbprint;  // base64url SHA-256 of the DER encoding, no padding (x5t#S256)
  std::string subject;     // RFC 2253, for logs
  std::string issuer;      // RFC 2253, for logs
  std::string serial;      // hex
  // The values of each kind an identity can come from, as the certificate carries them
  // (byte for byte: the SDK refuses values with control characters when it maps one).
  std::vector<std::string> san_emails;   // rfc822Name subject alternative names
  std::vector<std::string> san_uris;     // uniformResourceIdentifier subject alternative names
  std::vector<std::string> common_names; // the subject's CN attributes
  // The certificate has more than one subjectAltName extension: no SAN value is trusted.
  bool duplicate_san_extension = false;
};

// How certificate identities compare (spec §4.4): a URI-form identity ("spiffe://...", any
// "scheme://..."), whose path is case-sensitive, matches only exactly; an e-mail address or
// a common name matches ignoring ASCII case.
bool IsUriIdentity(std::string_view identity);
bool CertificateIdentitiesMatch(std::string_view a, std::string_view b);

// What running one statement produced: rows, or the count of rows it changed.
struct StatementOutcome {
  std::shared_ptr<arrow::RecordBatchReader> rows;  // null when the statement returns no rows
  std::optional<int64_t> rows_affected;            // for statements without rows, when known
  // Partitions held by other servers (spec §6.2, capability result_locations): the base
  // URL of each, partitions 1 to n; `rows` is partition 0, this server's. Only when the
  // request allowed it (SetResultLocations(true)), never otherwise. Each other server
  // answers the standard result path for this statement's session and statement ids and
  // the client's token (the engine arranges that, with Chargewire-Serve-As on a server
  // that takes it).
  std::vector<std::string> remote_partitions;
  // The statement changes data (INSERT … RETURNING, …): when its reader goes away it runs
  // to the end with its rows discarded, rather than being cancelled (spec §6.5).
  bool finish_if_abandoned = false;
  // Called once when the statement is let go: its result deleted or expired, its session
  // closed, or the record forgotten. What an engine holds for the statement's sake past its
  // run (partitions on other servers) goes then. From any thread; must not block.
  std::function<void()> on_release;
};

// The rows of a bulk ingest, readable from several threads at once (spec §8.1). The
// reader EngineSession::Ingest receives is one. Each NextIndexed() call takes the next
// batch from the upload in order, under a lock, and decodes, decompresses and validates
// it outside the lock, in the calling thread: an engine that calls it from N threads
// does that work N at a time. ReadNext() is NextIndexed() without the position.
class IngestBatches : public arrow::RecordBatchReader {
 public:
  // The next batch and its position in the upload (0, 1, …), or a null batch at the end.
  virtual arrow::Status NextIndexed(std::shared_ptr<arrow::RecordBatch>* batch, int64_t* index) = 0;
  // Whether the batches' order is the upload's (one stream); false for a partitioned
  // ingest (spec §8.3), whose parts arrive in no defined order. The positions are
  // still distinct and increase for each thread that reads.
  virtual bool Ordered() const { return true; }
  arrow::Status ReadNext(std::shared_ptr<arrow::RecordBatch>* batch) override {
    int64_t index = 0;
    return NextIndexed(batch, &index);
  }
};

// Per-option failures from EngineSession::SetOptions (spec §5.3).
using OptionErrors = std::map<std::string, Error>;

// A statement prepared once and executed many times (spec §7).
class PreparedStatement {
 public:
  virtual ~PreparedStatement() = default;
  // One field per parameter, in binding order (named parameters carry their name).
  virtual std::shared_ptr<arrow::Schema> ParameterSchema() = 0;
  // The rows' schema, or null when the statement returns no rows or the schema is only
  // known at execution.
  virtual std::shared_ptr<arrow::Schema> ResultSchema() = 0;
  // Whether executing returns rows (true) or only a count (false); nullopt when it is
  // only known at execution. A non-null ResultSchema() means rows.
  virtual std::optional<bool> ReturnsRows() { return std::nullopt; }
};

// A JSON bind parameter that is an integer outside the 64-bit range (spec §6.1) reaches
// the engine as an object with this one key and the integer's digits as a string,
// {"\0integer": "-170141183460469231731687303715884105728"}, so it keeps its exact value
// (JSON parsers read such numbers as doubles). An engine binds it exactly or refuses it.
inline constexpr std::string_view kWideIntegerKey{"\0integer", 8};

// Bind parameters for one request: JSON (spec §6.1), or Arrow rows, one execution per
// row (spec §7.2).
struct Parameters {
  boost::json::value json = nullptr;
  std::shared_ptr<arrow::RecordBatchReader> rows;
};

enum class IngestMode { kCreate, kAppend, kReplace, kCreateAppend };

// Where a bulk ingest writes (spec §8.1). Empty catalog/schema: the session's current.
struct IngestTarget {
  std::string catalog;
  std::string schema;
  std::string table;
  IngestMode mode = IngestMode::kCreateAppend;
  bool temporary = false;
};

// Metadata filters (spec §10). Unset fields don't narrow the search; patterns use SQL
// LIKE syntax.
struct MetadataFilter {
  std::optional<std::string> catalog;
  std::optional<std::string> db_schema;  // exact (keys) or pattern (db-schemas, tables)
  std::optional<std::string> table;      // exact (keys) or pattern (tables)
  std::vector<std::string> table_types;
  bool include_schema = false;
  // cross-reference: the foreign-key side
  std::optional<std::string> fk_catalog;
  std::optional<std::string> fk_db_schema;
  std::optional<std::string> fk_table;
  // type-info: only this data type (Flight SQL's data_type code)
  std::optional<int32_t> data_type;
};

// A session's transaction (spec §5.2): none, open (from BEGIN, or while autocommit is
// off, to its end), or aborted (a statement failed inside it and the engine refuses the
// rest until a rollback).
enum class TransactionState { kNone, kOpen, kAborted };

// "none", "open" or "aborted", as the session document says it.
std::string_view TransactionStateName(TransactionState state);

enum class MetadataKind {
  kCatalogs,
  kDbSchemas,
  kTables,
  kTableTypes,
  kPrimaryKeys,
  kImportedKeys,
  kExportedKeys,
  kCrossReference,
  kTypeInfo,
};

// The exact result schema every backend returns for `kind` (Arrow Flight SQL's).
std::shared_ptr<arrow::Schema> MetadataSchema(MetadataKind kind, bool include_schema = false);

class EngineSession {
 public:
  virtual ~EngineSession() = default;

  // Fields of the engine's own for the statement document of `statement_id` (spec §6.2,
  // "Engine details"): a `distribution` block for a statement run across several servers,
  // say. Added to the document where it has no field of that name; empty for none. Asked
  // on every document, from any thread, while the statement may be running on the
  // engine's own: it must not touch the engine's state without its own locking.
  virtual boost::json::object StatementDetails(std::string_view statement_id) {
    (void)statement_id;
    return {};
  }

  // Runs SQL. May block for as long as the statement runs; reading the returned rows
  // may block too. `parameters` is the request's bind parameters (spec §6.1): null for
  // none, an array for positional parameters, or an object for named ones.
  virtual StatementOutcome Execute(std::string_view sql, const boost::json::value& parameters);

  virtual std::unique_ptr<PreparedStatement> Prepare(std::string_view sql);
  // Executes `statement` once (JSON parameters or none) or once per Arrow parameter row;
  // rows from several executions are concatenated in order.
  virtual StatementOutcome ExecutePrepared(PreparedStatement& statement,
                                           const Parameters& parameters);

  // Writes every row of `rows` into `target`, atomically where the engine can, and
  // returns how many (spec §8.1). Each batch is validated as it is read. `rows` is an
  // IngestBatches (see there), so an engine can read it from several threads.
  virtual int64_t Ingest(const IngestTarget& target,
                         std::shared_ptr<arrow::RecordBatchReader> rows);

  // A partitioned ingest into `target` is about to be opened in this session (spec §8.2):
  // throw to refuse it, and the error is the request's answer (no ingest is opened, no
  // idempotency key is kept). Called on the session's engine thread, before any part can
  // arrive; each part still reaches Ingest() and is checked there. The default accepts.
  virtual void OpeningIngest(const IngestTarget& target) { (void)target; }

  // Metadata as `MetadataSchema(kind)` describes it, only what the principal may see.
  virtual std::shared_ptr<arrow::RecordBatchReader> Metadata(MetadataKind kind,
                                                             const MetadataFilter& filter);

  // Asks the running Execute(), or the read of its rows, to stop. Safe from any thread.
  virtual void Interrupt();

  // Interrupt(), for a statement cancelled for `reason`: the statement document's
  // cancel_reason (spec §6.2: "client", "timeout", "session_closed", "killed",
  // "cancelled", "server_shutdown"), for an engine that records why its work stopped. The
  // SDK calls this, never Interrupt() directly, when it cancels a statement; the default
  // calls Interrupt(). Safe from any thread.
  virtual void Cancel(std::string_view reason) {
    (void)reason;
    Interrupt();
  }

  // Fraction of the running statement done, in [0, 1], when the engine knows.
  virtual std::optional<double> Progress();

  // Throws the session_ended error (Error::SessionEnded, spec §5.6) once the engine has
  // ended this session (an administrator killed it, its principal's credentials
  // changed, ...), so every request naming the session says so, GET of the session
  // (a liveness probe) included. Safe from any thread, while another call runs.
  virtual void CheckEnded() {}

  // The timeout for this session's statements that set none (Chargewire-Statement-Timeout),
  // e.g. one the session chose with SQL. nullopt: the server's default applies; zero:
  // no timeout. Safe from any thread.
  virtual std::optional<std::chrono::milliseconds> DefaultStatementTimeout();

  // How long this session may hold a transaction open with nothing running and no request
  // before the server ends it (session_ended, reason idle_in_transaction, spec §5.6 and
  // §5.7), e.g. a value the session chose with SQL. nullopt: the server's
  // ServerOptions::idle_in_transaction_timeout applies; zero: never. Safe from any thread.
  virtual std::optional<std::chrono::seconds> IdleInTransactionTimeout() { return std::nullopt; }

  // The server is about to destroy this session because it ended it itself: `reason` is
  // "idle" (no request for ServerOptions::session_idle_timeout, spec §5.7) or
  // "idle_in_transaction" (IdleInTransactionTimeout, or session_idle_timeout reached while
  // the session held a transaction open, which was rolled back). Called on the session's engine thread,
  // right before the session is destroyed, so an engine that records why its sessions end
  // (a session log) can. The default ignores it.
  virtual void Ending(std::string_view reason) { (void)reason; }

  // Makes this session read-only for the rest of its life (spec §5.8). From the moment it
  // returns, the engine refuses with Error(ErrorCode::kReadOnly) everything the spec calls a
  // change, on every path (Execute, Prepare, ExecutePrepared, Ingest, SetOptions), whatever SQL
  // arrives, and nothing sent through the session undoes it: there is no way back. The engine
  // decides what a statement does; the SDK keeps the option, its one-way rule and the session
  // document, and refuses bulk ingest itself. Throws when it can't do so now
  // (Error(ErrorCode::kInvalidOptionValue): a transaction with work in it is open, spec §5.8);
  // the session then stays as it was. Called on the session's engine thread, at most once per
  // session unless it threw, and only when BackendCapabilities::read_only_sessions is set. The
  // default throws not_implemented.
  virtual void SetReadOnly();

  // Applies session options; returns the ones that failed, by name. Never receives
  // `read_only`: that option is the SDK's (SetReadOnly).
  virtual OptionErrors SetOptions(const boost::json::object& options);
  // The session's current options.
  virtual boost::json::object Options();
  // True (once) after a statement that may have changed Options() itself, such as SQL
  // USE moving the current schema; the SDK then reads Options() again (spec §5.2).
  virtual bool TakeOptionsChanged() { return false; }

  virtual void Commit();
  virtual void Rollback();

  // The request's Chargewire-Query-Tag (spec §2.5), a JSON object, for the statement or ingest
  // about to run in this session; null when the request carried none. Called on the
  // session's engine thread right before Execute(), ExecutePrepared() and Ingest(), and
  // with null right after they return. An engine that records statements (a query history,
  // an audit log) records the tag with the statement it starts; the default ignores it.
  virtual void SetQueryTag(const boost::json::object* tag) { (void)tag; }
  // Whether the request about to run may answer with partitions held by other servers
  // (the client sent Chargewire-Result-Locations: remote, spec §6.2); told before Execute
  // and untold (false) after. An engine without the capability is never told true.
  virtual void SetResultLocations(bool remote) { (void)remote; }

  // The id the client holds (spec §2.3) for the work about to run in this session: the
  // statement's id (q_...) right before Execute() and ExecutePrepared(), the prepared
  // statement's id (p_...) right before Prepare() (the id the prepare answer will carry
  // when it succeeds); empty right after they return. Called on the session's engine
  // thread. An engine that records or logs statements uses these ids, so what a client
  // holds (from Chargewire-Statement-Id, an error, a prepare answer) finds its record; the
  // default ignores them.
  virtual void SetStatementId(std::string_view id) { (void)id; }

  // When the server accepted the statement about to run in this session (spec §6.1), on
  // std::chrono::steady_clock: the instant its timeout (Chargewire-Statement-Timeout, the
  // session's or the server's default) counts from, before it waited for this session's
  // engine thread. Called on that thread right before Execute() and ExecutePrepared(), and
  // with a default-constructed time point right after they return. An engine that logs how
  // long a statement ran measures from it, so a statement its timeout stopped shows at
  // least the timeout; the default ignores it.
  virtual void SetStatementSubmitted(std::chrono::steady_clock::time_point submitted) { (void)submitted; }

  // The session's transaction (spec §5.2), as the engine has it now. Called on the
  // session's engine thread after every call that runs work in it (a statement, an ingest,
  // an option change, a commit or rollback), whether it succeeded or failed; the SDK keeps
  // the answer for the session document. An engine without transactions keeps the
  // default, kNone.
  virtual TransactionState Transaction() { return TransactionState::kNone; }
};

struct ServerIdentity {
  std::string name;
  std::string version;
};

// The optional features (spec §3.1) whose support depends on the engine. The SDK lists
// each in discovery only when the backend has it, refuses its endpoints otherwise
// (not_implemented), and says sql_transactions_supported in server-info accordingly.
struct BackendCapabilities {
  bool prepared_statements = false;  // EngineSession::Prepare() and ExecutePrepared() (spec §7)
  bool transactions = false;         // Commit(), Rollback() and autocommit false (spec §5.5)
  bool ingest = false;               // EngineSession::Ingest(): bulk and partitioned ingest (spec §8)
  // Results whose partitions other servers hold (spec §6.2, StatementOutcome::remote_partitions).
  bool result_locations = false;
  // EngineSession::SetReadOnly(): the read_only session option (spec §5.8). Only an engine
  // that enforces it sets this. Without it the SDK answers unknown_option for read_only and
  // never passes the option on, so a session is never reported read-only when it is not.
  bool read_only_sessions = false;
};

class Backend {
 public:
  virtual ~Backend() = default;

  virtual ServerIdentity Identity() = 0;

  // What the engine supports of the optional features (spec §3.1). The default: none.
  virtual BackendCapabilities Capabilities() { return {}; }

  // Opens the engine side of a new session for `principal`. `session_id` is the session's
  // id (spec §2.3), the one its client holds: an engine that shows or takes session ids
  // (a sessions table, a command that ends a session, logs) uses this one, so a client
  // finds its own session without a second id to translate. `options` are the create
  // request's session options (spec §5.1), without `read_only` (the SDK calls SetReadOnly()
  // on the new session before it answers): one that fails fails the create, so throw its
  // error (unknown_option or invalid_option_value, naming the option).
  virtual std::unique_ptr<EngineSession> OpenSession(const Principal& principal, const std::string& session_id,
                                                     const boost::json::object& options) = 0;

  // Reports whether the engine can take work (spec §3.2). Throws if not. Must not hang:
  // the SDK gives up on it after the health timeout either way.
  virtual void CheckHealth() {}

  // Facts for GET …/metadata/server-info (spec §10), merged over the SDK's own
  // (server_name, server_version, server_arrow_version, sql_identifier_quote_char,
  // sql_transactions_supported). Protocol keys are Flight SQL SqlInfo names (server_read_only,
  // ...); an engine's own keys take its prefix (spec §2.7: duckdb_version).
  virtual boost::json::object ServerInfo() { return {}; }
};

// Issues and checks the bearer tokens the server hands out (spec §4.1-§4.2). The SDK's
// default keeps random tokens in memory; a server that runs several replicas, or must
// accept its tokens after a restart, supplies signed ones (e.g. JWTs).
class TokenService {
 public:
  virtual ~TokenService() = default;

  struct Issued {
    std::string token;
    std::chrono::seconds expires_in;
  };
  virtual Issued Issue(const Principal& principal) = 0;
  // The principal a token belongs to. Throws Error(kInvalidToken) when it is missing,
  // malformed, forged or expired.
  virtual Principal Validate(std::string_view token) = 0;
  // The principal of a token Validate() refuses with reason credentials_changed (spec
  // §4.2) and for nothing else: its holder may still end the sessions it opened with it
  // (DELETE of the session, spec §5.6), and the SDK asks only for that. nullopt, the
  // default, when the token doesn't qualify (or the service doesn't offer it): the DELETE is
  // refused as the token is everywhere else.
  virtual std::optional<Principal> ValidateToEndSession(std::string_view token) {
    (void)token;
    return std::nullopt;
  }
  // Whether Validate() returns the Principal::certificate_thumbprint Issue() was given.
  // The SDK offers the client_certificate grant (spec §4.4) only with a service that does:
  // a token that lost its binding would work without the certificate.
  virtual bool BindsCertificates() const { return false; }
  // Called once a request's token has passed every check: Validate(), the certificate
  // binding (spec §4.4) and, for a session's endpoints, the session's own binding. A
  // service that logs successful uses logs here, so a refused token never reads as used.
  virtual void Accepted(std::string_view token, const Principal& principal) {
    (void)token;
    (void)principal;
  }
};

// Browser sign-in (spec §4.3): the server's side of an OAuth 2.0 authorization code flow
// with an identity provider, given as ServerOptions::browser_sign_in. The SDK keeps the
// flows (ids, poll secrets, state, PKCE verifiers, nonces, expiry and bounds), serves
// POST /chargewire/v1/auth/oauth/flows, the polls and the callback
// (GET /chargewire/v1/auth/oauth/callback, which the provider's redirect URI must name), and
// issues the access token; the provider knows the identity provider: its endpoints,
// client id and secret, scopes, and how its answer maps to a principal.
class BrowserSignInProvider {
 public:
  virtual ~BrowserSignInProvider() = default;

  // The identity provider's name for people ("Okta"), for discovery; empty: none.
  virtual std::string DisplayName() { return {}; }

  struct Authorization {
    std::string state;           // the request's `state`, as is
    std::string code_challenge;  // PKCE (RFC 7636), method S256
    std::string nonce;           // OpenID Connect's `nonce`
  };
  // The URL a person opens to sign in: the identity provider's authorization endpoint
  // with response_type=code, the client id, the redirect URI (the server's callback), the
  // scopes, and these, code_challenge_method=S256 included. Called on an I/O thread: no
  // network calls.
  virtual std::string AuthorizeUrl(const Authorization& authorization) = 0;

  struct Callback {
    std::string code;           // the authorization code the identity provider sent back
    std::string code_verifier;  // PKCE: send it with the code
    std::string nonce;          // the flow's: the ID token must carry it
  };
  // Exchanges the code at the identity provider's token endpoint, verifies the answer and
  // returns the principal it signs in. Runs on an engine thread and may block on the
  // network. Throws Error(kInvalidCredentials) when the answer does not verify or names
  // no principal allowed to sign in (the poll's error code invalid_credentials, with the
  // detail); any other exception fails the flow as identity_provider_error, with its
  // message as the detail. The SDK sets auth_method "oauth_browser" and never binds the
  // token to a certificate.
  virtual Principal CompleteSignIn(const Callback& callback) = 0;

  // A prefix for every `state`, for a proxy on another origin that receives the identity
  // provider's redirects for several servers and routes each by its state's prefix.
  // Empty: none.
  virtual std::string StatePrefix() { return {}; }
  // The server's public origin ("https://db.example.com"), when the callback may reach it
  // through such a proxy: the redirect to a flow's return_to (spec §4.3.3) is then an
  // absolute URL on it. Empty: a relative redirect.
  virtual std::string PublicOrigin() { return {}; }
};

// Where a sign-in came from, for an authenticator's own limits on guessing (failed-sign-in
// counts per client address, say).
struct SignInContext {
  // The client's address without a port ("203.0.113.9", "2001:db8::7"): the connection's
  // peer, or, from a trusted proxy (ServerOptions::trusted_proxies), the address its
  // forwarding header gives. Empty when unknown.
  std::string client_address;
  // The request carried X-Forwarded-For or Forwarded that was not believed (its peer is not
  // a trusted proxy): behind a proxy missing from trusted_proxies, every client has the
  // proxy's address.
  bool forwarding_ignored = false;
};

// Turns credentials into a principal (spec §4.1).
class Authenticator {
 public:
  virtual ~Authenticator() = default;

  // grant_type "password". Throws Error(kInvalidCredentials) on any mismatch.
  virtual Principal AuthenticatePassword(std::string_view username, std::string_view password);
  // The same, with where the request came from; what the SDK calls. An authenticator that
  // limits guessing overrides it and may refuse with Error::RetryAfter(kRateLimited, ...),
  // which the client receives as 429 rate_limited with Retry-After. The default calls the
  // two-argument form.
  virtual Principal AuthenticatePassword(std::string_view username, std::string_view password,
                                         const SignInContext& context);

  // grant_type "token_exchange". Throws Error(kInvalidCredentials) if the token is not
  // one the server trusts.
  virtual Principal ExchangeToken(std::string_view subject_token);

  // grant_type "client_certificate" (spec §4.4): `identity` is what the connection's
  // verified client certificate maps to (TlsOptions::client_identity_source), already
  // checked to be one value without control characters; `certificate` is the certificate.
  // Returns the principal that identity signs in as. Throws
  // Error(kUnknownCertificateIdentity) when it names no principal who may sign in this way.
  // The SDK binds the token it issues to the certificate and sets auth_method to
  // "client_certificate". Offered only when GrantTypes() lists "client_certificate" and
  // the server verifies client certificates.
  virtual Principal AuthenticateCertificate(std::string_view identity,
                                            const ClientCertificate& certificate);

  // The grant types this authenticator supports, for discovery (spec §3.1).
  virtual boost::json::array GrantTypes() = 0;
};

}  // namespace chargewire
