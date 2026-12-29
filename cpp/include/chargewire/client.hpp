// The Chargewire client library (libchargewire_client): the protocol's client side, over
// HTTP/1.1 and TLS on Boost.Beast, with results as Arrow record batches.
//
//   chargewire::client::Client client({.host = "db.example.com", .port = 31337,
//                                   .tls = {.enabled = true}});
//   client.SignInWithPassword("joe", password);
//   auto session = client.CreateSession();
//   auto result = session->Execute("SELECT 42 AS answer");
//   auto table = result.reader->ToTable();
//
// Every call throws chargewire::client::Error on failure: a problem document from the
// server (spec §11) or a transport failure (status 0). A Session is used by one thread
// at a time, except Session::CancelRunning, which any thread may call while another
// thread waits on a statement (it is what a command-line client's Ctrl-C calls).
#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

#include <arrow/record_batch.h>
#include <arrow/table.h>
#include <arrow/type.h>
#include <boost/json.hpp>

namespace chargewire::client {

namespace json = boost::json;

// ---- Options ----

struct TlsOptions {
  bool enabled = false;
  // PEM file of the certificate authorities to trust; empty: the system's CA bundle.
  std::string root_certs_file;
  // Accept any certificate and host name. Development only.
  bool skip_verify = false;
  // Mutual TLS: the client's certificate chain and private key (PEM).
  std::string cert_file;
  std::string key_file;
  // PEM file of certificate revocation lists (one or more): the server's certificate and every
  // CA certificate above it are checked against them, and one that is revoked, or whose issuer
  // has no CRL in the file, is refused. Read when the client is made: a client made after the
  // file changed reads it again. Empty: no revocation check.
  std::string crl_file;
  // Asked once the server's certificate chain verifies, with the certificate's URI subject
  // alternative names and its subject common name: a non-empty answer refuses the connection
  // (code server_certificate_refused) with that reason. Unset: any certificate that verifies.
  std::function<std::string(const std::vector<std::string>& uri_names, const std::string& common_name)>
      check_server_certificate;
  // Told why, each time a server's certificate is refused (it does not verify, is revoked, or
  // check_server_certificate refused it); the connection then fails with server_certificate_refused.
  // With neither this nor check_server_certificate set, a certificate that does not verify fails
  // the connection with client_tls_failed, as without them.
  std::function<void(const std::string& why)> on_server_certificate_refused;
};

// Where a wait on a resuming server stands (ConnectOptions::on_resuming, spec §11.2).
struct ResumeProgress {
  int attempt = 1;                        // the server_resuming answers received so far
  std::chrono::milliseconds retry_in{0};  // until the request is sent again
  std::chrono::milliseconds elapsed{0};   // since the first attempt
  std::chrono::milliseconds resume_timeout{0};  // when the client gives up, from the first attempt
  std::string detail;                     // the server's detail, e.g. "the server is resuming; retry after 5 s"
};

struct ConnectOptions {
  std::string host = "localhost";
  uint16_t port = 31337;
  std::string base_path = "/chargewire";  // where the server mounts the protocol (spec §2.1)
  TlsOptions tls;
  // Bounds the TCP connection and the TLS handshake only, never a request: a sign-in a server
  // holds while it resumes (spec §11.2, up to 25 s) is still answered.
  std::chrono::milliseconds connect_timeout{10000};
  // Bounds the wait for answers while connecting; 0 (the default): none, a server that takes the
  // connection and says nothing is waited for without end. When set:
  // - the client's first request, its discovery request, is answered within this time, opening
  //   its connection included. A lazy connect (below) whose first try the network drops asks a
  //   second time, in what is left of it; without this limit it does so after a timeout too.
  //   Looking the host name up is not counted: the system's resolver can't be interrupted.
  // - every try of a sign-in request and of a session's creation is answered to its end within
  //   this time or min_sign_in_wait, whichever is longer: a server that resumes may hold a
  //   sign-in (spec §11.2), and one under load takes its time. Its server_resuming answers are
  //   retried for resume_timeout as ever, and a browser sign-in waits for the person as long
  //   as SignInWithBrowser says. A request given up on is never sent again.
  // Statements and their results are never bounded by it.
  std::chrono::milliseconds login_timeout{0};
  std::chrono::milliseconds min_sign_in_wait{120000};
  // How long to keep sending a request again that the server answers with server_resuming
  // (spec §11.2: a stopped server starting again), waiting its Retry-After (3 s when it
  // sends none, at least 1 s, at most 60 s) between attempts; then the call throws that error. Every
  // request but discovery and health, the sign-in included; a request whose body streams
  // (an ingest, Arrow parameters) is not sent again. 0: no retry.
  std::chrono::seconds resume_timeout{600};
  // Called while the client waits out a server_resuming answer (see ResumeProgress), so an
  // application can say the server is starting instead of looking frozen: at the start of
  // each wait, then about once a second until the request is sent again. Returning false
  // stops waiting: the call throws the server_resuming error at once (e.g. on Ctrl-C). It
  // runs on the calling thread; an exception it throws is ignored. Empty: waits silently.
  std::function<bool(const ResumeProgress&)> on_resuming;
  // Lazy connect (spec §11.2): when the server's discovery document says "state": "stopped"
  // (a stand-in answering for a stopped server), connecting starts nothing. The sign-ins
  // (SignInWithPassword, SignInWithToken, SignInWithClientCertificate) and CreateSession then
  // send nothing after that one discovery request; the sign-in and the session happen at the
  // session's first request that does work (a statement, a prepare, metadata, an ingest,
  // server info), and that sign-in is what starts the server (its server_resuming wait
  // follows). Until then a session's id is empty; closing it, cancelling or deleting its
  // statements, and Commit and Rollback (there is no transaction) send nothing; SetOptions
  // keeps the options for the session's creation (an option the server refuses then fails that
  // first request) and answers with the options kept. A wrong credential is reported by that
  // first request, as the sign-in would have. Each Client decides from its own discovery
  // request, made as it signs in or creates its first session. Without "state" (a server that serves),
  // or with this off (the default), sign-ins and sessions happen at once, as always.
  bool connect_lazily_when_stopped = false;
  // Empty: "chargewire-client-cpp/<version>".
  std::string user_agent;
};

// The base URL these options name: http(s)://host:port/chargewire.
std::string BaseUrl(const ConnectOptions& options);

// ---- Errors ----

// What went wrong while reaching a server, for a caller that explains it in its own words
// (Error::failure). An open list: treat a value you don't know as kNone.
enum class Failure {
  kNone,                    // not a failure to reach the server, or not known
  kHostNotFound,            // the host name was not resolved
  kHostLookupFailed,        // the name service did not answer; whether the name exists is not known
  kConnectFailed,           // nothing accepted the connection (refused, unreachable)
  kConnectTimedOut,         // nothing accepted the connection in time
  kHandshakeTimedOut,       // accepted, but the TLS handshake was not answered in time
  kNoAnswer,                // accepted, but a request was not answered in time
  kNotTls,                  // the server answered the TLS handshake without TLS
  kHandshakeClosed,         // the server closed the connection during the TLS handshake
  kCertificateUntrusted,    // no trusted certificate authority signed the server's certificate
  kCertificateChainIncomplete,  // an intermediate CA is trusted, but not the CA that signed that one
  kCertificateExpired,      // it, or a CA certificate above it, has expired
  kCertificateNotYetValid,  // it, or a CA certificate above it, is not valid yet
  kCertificateWrongName,    // it does not name the host connected to
  kCertificateNameNotListed,  // it names that IP address, but as its Common Name, which doesn't count
  kCertificateRefused,      // it does not verify for another reason (technical() says which)
  kClientCertificateRequired,  // the server wants a client certificate, and none was sent
  kClientCertificateRefused,   // the server refused the client certificate that was sent
  kNoHttpAnswer,            // the connection ended where an answer was due
  kTlsAnswer,               // the server answered a request without TLS with a TLS alert
  kNotHttp,                 // the server answered with something other than HTTP
  kNotChargewire,           // an HTTP answer, but not one a Chargewire server gives
};

class Error : public std::runtime_error {
 public:
  Error(int status, std::string code, std::string detail);

  int status() const { return status_; }        // HTTP status; 0 for a transport failure
  // The problem code, or one of the client's own (spec §11: they begin with "client_"):
  // "client_connection_failed", "client_tls_failed", "client_protocol_error",
  // "client_http_<status>" for an error answer without a problem document, and for a TLS
  // alert refusing the client certificate the §4.4 code it stands for,
  // "certificate_revoked" or "certificate_required".
  const std::string& code() const { return code_; }
  const std::string& detail() const { return detail_; }
  const std::string& sqlstate() const { return sqlstate_; }
  const std::string& request_id() const { return request_id_; }
  // Why: session_ended's reason (§5.6), or invalid_token's (§4.2) when the server says.
  const std::string& reason() const { return reason_; }
  const std::string& cancel_reason() const { return cancel_reason_; }  // a cancelled statement's

  // What went wrong while reaching the server, and the system's, OpenSSL's or the HTTP parser's
  // own words for it ("Connection refused", "certificate has expired"), when there are any.
  Failure failure() const { return failure_; }
  const std::string& technical() const { return technical_; }
  // Whether this client had an HTTP answer from the server, or part of one, before this
  // failure: its address, port and encryption are then right.
  bool answered() const { return answered_; }

  // A statement that was cancelled (by a client, a timeout, a kill, ...).
  bool IsCancelled() const { return code_ == "statement_cancelled" || code_ == "statement_timeout"; }
  // A failure to reach the server at all (nothing was sent or answered).
  bool IsTransport() const { return status_ == 0; }

  // A problem document (spec §11) as an Error.
  static Error FromProblem(int status, const json::object& problem);
  void set_cancel_reason(std::string reason) { cancel_reason_ = std::move(reason); }
  Error&& With(Failure failure, std::string technical = {}) && {
    failure_ = failure;
    technical_ = std::move(technical);
    return std::move(*this);
  }
  void set_answered(bool answered) { answered_ = answered; }

 private:
  int status_;
  std::string code_;
  std::string detail_;
  std::string sqlstate_;
  std::string request_id_;
  std::string reason_;
  std::string cancel_reason_;
  Failure failure_ = Failure::kNone;
  std::string technical_;
  bool answered_ = false;
};

// ---- Documents ----

struct Discovery {
  json::object document;
  std::string server_name;
  std::string server_version;
  std::vector<std::string> capabilities;
  std::vector<std::string> grant_types;
  // "stopped" from a stand-in for a stopped server (spec §3.1, §11.2); empty: the server serves.
  // An open value: treat one you don't know as empty.
  std::string state;
  bool Has(const std::string& capability) const;
};

// A browser sign-in flow (spec §4.3): open authorize_url in a browser, then poll with
// the secret (Client::PollBrowserSignIn).
struct BrowserSignInFlow {
  std::string flow_id;
  std::string poll_secret;  // collects the token: never show or log it
  std::string authorize_url;
  int64_t poll_interval_s = 2;
  std::string expires_at;
};

struct Partition {
  int64_t index = 0;
  std::string location;  // empty: this server
  std::optional<int64_t> batches;
  std::optional<int64_t> rows;
};

// A statement document (spec §6.2).
struct StatementDocument {
  json::object document;
  std::string statement_id;
  std::string state;  // queued, running, succeeded, failed, cancelled
  std::optional<Error> error;  // failed or cancelled
  std::string result_kind;     // "rows", "update", or empty while unknown
  std::optional<int64_t> rows_affected;
  std::shared_ptr<arrow::Schema> schema;  // a rows result's
  std::vector<Partition> partitions;
  std::string partition_order;  // "interleaved" or "any" for a result split on this server (§6.10)
  bool retained = false;
  std::string expires_at;

  bool Terminal() const { return state == "succeeded" || state == "failed" || state == "cancelled"; }
  // Rows of every partition, when the server has counted them all.
  std::optional<int64_t> TotalRows() const;
};

// ---- Statements ----

struct StatementOptions {
  // Bind parameters (spec §6.1): an array (positional) or an object (by name); null: none.
  json::value parameters;
  std::optional<int64_t> timeout_ms;   // Chargewire-Statement-Timeout
  std::optional<bool> retain_result;   // Chargewire-Retain-Result
  std::string query_tag;               // Chargewire-Query-Tag: a JSON object's text
  std::string idempotency_key;         // empty: a random one per request
  // Chargewire-IPC-Compression (spec §8.2): the Arrow buffer compression accepted, in order of
  // preference ("lz4_frame, zstd"); empty: none.
  std::string ipc_compression;
  // Split results (spec §6.10): up to this many partitions, read at once over separate
  // connections (sent only to a server with the result_partitions capability). With
  // any_order the batches come as they arrive; without, in the result's order.
  int result_partitions = 8;           // Chargewire-Result-Partitions (1: one stream)
  bool any_order = false;              // Chargewire-Result-Order: any
  // Observe status about four times a second, through execution and result consumption.
  // Called on a monitoring thread once results open; exceptions are ignored.
  // Uses an asynchronous submission, then streams without forcing result retention.
  std::function<void(const StatementDocument&)> on_progress;
  // Chargewire-Result-Locations: remote (spec §6.2): the client reads a partition another
  // server holds at its location, with this statement's ids and the same token. Off, a
  // server never hands out such a partition.
  bool follow_locations = false;
  // Chargewire-Serve-As: <session_id>/<statement_id>/<partition> (spec §6.2): this
  // statement's result is a partition of that statement of the asking server's, served
  // under those ids. For a server submitting to another over a listener that takes it; a
  // client never sets it.
  std::string serve_as;
};

// The record batches of a result, read from the network as they arrive. A stream that
// ends without Arrow's end-of-stream marker failed (spec §6.6): Next() then throws the
// statement's own error, read from its statement document.
class ResultReader {
 public:
  virtual ~ResultReader() = default;
  virtual const std::string& statement_id() const = 0;
  virtual std::shared_ptr<arrow::Schema> schema() const = 0;
  // The next batch, or nullptr at the end of the result.
  virtual std::shared_ptr<arrow::RecordBatch> Next() = 0;
  // Stops reading. A result not read to its end is abandoned: the connection closes and
  // the server cancels an unretained query (spec §6.5).
  virtual void Close() = 0;
  // Every remaining batch, as a table.
  std::shared_ptr<arrow::Table> ToTable();
  // At most `limit` more rows (0: all), as a table; *more is set when rows were left.
  std::shared_ptr<arrow::Table> ToTable(int64_t limit, bool* more);
  // This reader as an arrow::RecordBatchReader (errors become arrow::Status).
  std::shared_ptr<arrow::RecordBatchReader> AsRecordBatchReader();
};

// What executing a statement returned: rows to read, or the document of a statement
// that returns none (DML, DDL, SET, ...).
struct ExecuteResult {
  std::string statement_id;
  std::shared_ptr<ResultReader> reader;     // rows
  std::optional<StatementDocument> document;  // no rows
  bool HasRows() const { return reader != nullptr; }
};

struct IngestOptions {
  std::string catalog;
  std::string schema;
  std::string mode = "create_append";  // create, append, replace, create_append (spec §8.1)
  bool temporary = false;
  std::string idempotency_key;
  std::string query_tag;
  // A partitioned ingest (spec §8.3): an upload of two batches or more goes over up to
  // this many connections at once, committed as one, on a server with the
  // partitioned_ingest capability. 1: one stream (§8.1). Rows then land in no defined
  // order; use 1 to keep the upload's order.
  int parts = 8;
};

struct TablesRequest {
  std::string catalog;
  std::string db_schema_filter_pattern;
  std::string table_name_filter_pattern;
  std::vector<std::string> table_types;
  bool include_schema = false;
};

class SessionCore;  // shared by a session and the readers it hands out

class PreparedStatement {
 public:
  PreparedStatement(std::shared_ptr<SessionCore> core, std::string id,
                    std::shared_ptr<arrow::Schema> parameter_schema,
                    std::shared_ptr<arrow::Schema> result_schema, std::string result_kind);
  ~PreparedStatement();
  PreparedStatement(const PreparedStatement&) = delete;
  PreparedStatement& operator=(const PreparedStatement&) = delete;

  const std::string& id() const { return id_; }
  std::shared_ptr<arrow::Schema> parameter_schema() const { return parameter_schema_; }
  std::shared_ptr<arrow::Schema> result_schema() const { return result_schema_; }  // may be null
  const std::string& result_kind() const { return result_kind_; }  // rows, update or empty

  // Runs it once with JSON parameters (options.parameters), streaming any rows.
  ExecuteResult Execute(const StatementOptions& options = {});
  // Runs it once per row of `parameters` (an Arrow stream matching parameter_schema).
  ExecuteResult Execute(arrow::RecordBatchReader& parameters, const StatementOptions& options = {});
  // DELETE (§7.3). Never signs in and gives up after 3 s; a statement already gone (404) or a
  // token that no longer stands (401) counts as closed.
  void Close();

 private:
  std::shared_ptr<SessionCore> core_;
  std::string id_;
  std::shared_ptr<arrow::Schema> parameter_schema_;
  std::shared_ptr<arrow::Schema> result_schema_;
  std::string result_kind_;
  bool closed_ = false;
};

class Session {
 public:
  explicit Session(std::shared_ptr<SessionCore> core);
  ~Session();  // closes the session (best effort)
  Session(const Session&) = delete;
  Session& operator=(const Session&) = delete;

  const std::string& id() const;  // empty until a lazily connected session is created
  int64_t idle_timeout_s() const;
  // Whether read-only is confirmed, or requested for a pending lazy session. Sends nothing.
  // Get() forces creation/confirmation of a pending session before returning its document.
  bool read_only() const;
  // The session document (§5.2): its current options.
  json::object Get();
  // Sets options (§5.3); returns the server's report ({"options", "errors"}). One option's
  // failure is not left in the report: {"read_only", true} (§5.8) throws unless the answer
  // shows the session read-only, with the server's code for it (unknown_option on a server
  // without read-only sessions, invalid_option_value while a transaction with work in it is
  // open) or client_read_only_not_confirmed, because the request answers 200 either way and
  // the session would go on writing. An ignored request closes the session; an explicit
  // server refusal leaves it usable. A confirmed restriction cannot be turned off.
  json::object SetOptions(const json::object& options);

  // Runs a statement on the streamed path (§6.1): rows stream as they are produced.
  ExecuteResult Execute(const std::string& sql, const StatementOptions& options = {});
  // Submits a statement on the status-document path; `wait_s` > 0 sends Prefer:
  // wait=N, 0 sends respond-async.
  StatementDocument Submit(const std::string& sql, int wait_s = 0, const StatementOptions& options = {});
  // A statement's document; `wait_s` > 0 long-polls (capability long_poll).
  StatementDocument Status(const std::string& statement_id, int wait_s = 0);
  // Polls until the statement finishes; returns its final document.
  StatementDocument Wait(const std::string& statement_id);
  // Observes on a separate, bounded transport. Release the handle to stop and join.
  std::shared_ptr<void> WatchProgress(const std::string& statement_id,
                                    std::function<void(const StatementDocument&)> report);
  // A partition of a statement's result (§6.4), from batch `from_batch`, accepting the
  // Arrow buffer compression in `ipc_compression` (as StatementOptions::ipc_compression).
  std::shared_ptr<ResultReader> FetchResult(const std::string& statement_id, int64_t partition = 0,
                                            int64_t from_batch = 0, const std::string& ipc_compression = "");
  // Neither signs in. A cancel gives up after 5 s, a delete after 3 s; a delete of a statement
  // already gone (404), or refused for a token that no longer stands (401), is done.
  void CancelStatement(const std::string& statement_id);
  void DeleteStatement(const std::string& statement_id);
  // Cancels what this session runs now (§6.8): the statement being executed, when its
  // id is known, else every statement of the session. Safe from any thread, while
  // another thread waits in Execute or reads its result.
  void CancelRunning();

  void Commit();
  void Rollback();

  std::unique_ptr<PreparedStatement> Prepare(const std::string& sql);

  // Bulk ingest (§8): uploads `data` as one chunked Arrow stream; returns rows_ingested.
  int64_t Ingest(const std::string& table, arrow::RecordBatchReader& data, const IngestOptions& options = {});

  // Metadata (§10), as Flight SQL's result schemas.
  std::shared_ptr<arrow::Table> Catalogs();
  std::shared_ptr<arrow::Table> DbSchemas(const std::string& catalog = "",
                                          const std::string& db_schema_filter_pattern = "");
  std::shared_ptr<arrow::Table> Tables(const TablesRequest& request = {});
  std::shared_ptr<arrow::Table> TableTypes();
  std::shared_ptr<arrow::Table> PrimaryKeys(const std::string& catalog, const std::string& db_schema,
                                            const std::string& table);
  std::shared_ptr<arrow::Table> ImportedKeys(const std::string& catalog, const std::string& db_schema,
                                             const std::string& table);
  std::shared_ptr<arrow::Table> ExportedKeys(const std::string& catalog, const std::string& db_schema,
                                             const std::string& table);
  std::shared_ptr<arrow::Table> TypeInfo(std::optional<int> data_type = std::nullopt);
  json::object ServerInfo();

  // Ends the session (§5.4). Later calls fail. Never signs in, gives up after 3 s (a server
  // resuming included), and ignores errors: a session the server no longer has is ended.
  void Close();
  // Lets go of the session without ending it on the server: nothing is sent, the session's
  // connection is closed, and later calls fail as after Close (which then sends nothing
  // either, the destructor's included). For a caller that knows the server is not answering
  // (its wait check said so, SetWaitCheck), where Close would ask it once more and wait for
  // that. The server ends the session itself when it has idled out (§5.7), or when it is
  // asked to by the session's id (Client::EndSession), once it answers again.
  void Abandon();

 private:
  std::shared_ptr<SessionCore> core_;
};

class ClientCore;

class Client {
 public:
  explicit Client(ConnectOptions options);
  ~Client();
  Client(const Client&) = delete;
  Client& operator=(const Client&) = delete;

  const ConnectOptions& options() const;

  // GET /chargewire (§3.1) and GET /chargewire/v1/health (§3.2); no sign-in needed.
  Discovery Discover();
  json::object Health();

  // Sign-in (§4.1). The password and client_certificate grants are repeated by themselves
  // shortly before their token expires, on the next request that does work, so a long-lived
  // session keeps working. Requests that end or stop something never sign in: closes
  // (Session::Close, PreparedStatement::Close, DeleteStatement, an ingest's abort) and cancels
  // (CancelRunning, CancelStatement, closing a split result early) carry the token the client
  // has; a server that was stopped and wakes on a sign-in (§11.2) stays stopped.
  void SignInWithPassword(const std::string& username, const std::string& password);
  // The token_exchange grant: a token from an identity provider the server trusts.
  void SignInWithToken(const std::string& subject_token);
  // The client_certificate grant (§4.4, servers with capability mtls_identity): the TLS
  // client certificate (TlsOptions::cert_file and key_file) is the credential, with no
  // password. The server binds the token to the certificate, so it works only on
  // connections presenting it (every connection this client opens does). Repeated by
  // itself before the token expires, as the password grant is.
  void SignInWithClientCertificate();
  // Browser sign-in (§4.3, servers with capability oauth_browser), in steps: a flow, whose
  // authorize_url the person opens in a browser, then polls until it answers. A poll
  // returns false while the sign-in is pending and true once the client holds the token;
  // a failed sign-in throws Error with status 401 and the flow's error code
  // (access_denied, invalid_credentials, identity_provider_error), an expired or already
  // collected one flow_not_found. `return_to` is for clients in a browser (§4.3.3).
  BrowserSignInFlow StartBrowserSignIn(const std::string& return_to = "");
  bool PollBrowserSignIn(const BrowserSignInFlow& flow);
  // The whole browser sign-in: starts a flow, hands its authorize_url to `open` (which
  // opens a browser or shows the URL), and polls at the server's interval until the person
  // has signed in, for at most `timeout` (Error "timeout", status 0, after it). The token is
  // not renewed by itself: when it expires, sign in again.
  void SignInWithBrowser(const std::function<void(const std::string& authorize_url)>& open,
                         std::chrono::seconds timeout = std::chrono::seconds(300));
  // The identity provider's name the server gives for browser sign-in ("Okta"), or empty
  // (the server names none, or has no browser sign-in).
  static std::string BrowserSignInProviderName(const Discovery& discovery);
  // Uses an access token obtained elsewhere. White space after it (a token read from a file) is
  // dropped; one with a control character within it, which would break the request's header, is
  // refused with Error "client_invalid_token" and never sent.
  void SetAccessToken(const std::string& access_token);
  bool SignedIn() const;
  // The current access token (renewed first when a password or certificate sign-in is
  // about to expire).
  std::string access_token();
  // The current access token as it is, never renewed: sends nothing. Empty when not signed in.
  std::string current_access_token() const;

  // A new session (§5.1) with these options (catalog, schema, autocommit, ...). With lazy
  // connect to a stopped server (ConnectOptions::connect_lazily_when_stopped), created at its
  // first request that does work. {"read_only", true} (§5.8) makes a session that changes
  // nothing: the server must have read-only sessions (Discovery::capabilities lists
  // read_only_sessions), and a session whose answer does not show read_only true is closed
  // and reported as an error (the server's unknown_option, or client_read_only_not_confirmed),
  // at creation or, with lazy connect, at that first request. A session that replaces a lost
  // read-only one is created the same way.
  std::unique_ptr<Session> CreateSession(const json::object& options = {});
  // Ends a session by its id (§5.4), for one that no Session holds any more: a session let
  // go of with Session::Abandon while the server was not answering, ended when the server
  // answers again. As a close: sent with the token the client has (never signs in), on a
  // connection of the client's, and given up after 3 s. A session the server no longer has
  // is ended. Throws Error when the server did not answer in that time, or refused.
  void EndSession(const std::string& session_id);

  // How many connections this client has opened. A session's connection, and a partition
  // stream's, go back to the client when their last response was read to the end, and the
  // next session or stream takes one of those instead of opening a new one; so a client
  // that opens sessions one after another opens one connection.
  uint64_t connections_opened() const;

  // A say in how long this client's calls wait for the server. While a call waits (for an
  // answer to begin, or for more of a result stream), `check` runs on the waiting thread
  // every `every`, with how long the server has sent nothing. It returns "" to wait on, or
  // why to give up: the connection is then closed and the call throws Error
  // client_wait_abandoned (status 0) with that text as its detail. What a caller that knows
  // more than the socket does uses it for: whether the server still answers elsewhere, or
  // whether anyone still wants the answer. Not asked while a connection is being opened
  // (connect_timeout bounds that). May be set from any thread, also while calls wait: those
  // that began to wait under a check ask the new one from their next turn; an empty `check`
  // ends the asking.
  void SetWaitCheck(std::chrono::milliseconds every, std::function<std::string(std::chrono::milliseconds)> check);

 private:
  std::shared_ptr<ClientCore> core_;
};

// GET a JSON document from any http(s) URL with these TLS settings (an OpenID Connect
// discovery document, say). Returns the status and the parsed body (null when it isn't JSON).
std::pair<int, json::value> GetJson(const std::string& url, const TlsOptions& tls,
                                    std::chrono::milliseconds timeout = std::chrono::milliseconds(10000));
// POST an application/x-www-form-urlencoded body (an OAuth token request, say) to any
// http(s) URL; returns the status and the parsed JSON answer (null when it isn't JSON).
std::pair<int, json::value> PostForm(const std::string& url,
                                     const std::vector<std::pair<std::string, std::string>>& fields,
                                     const TlsOptions& tls,
                                     std::chrono::milliseconds timeout = std::chrono::milliseconds(10000));

// Decodes an Arrow schema embedded in JSON (spec §2.2: base64 IPC stream).
std::shared_ptr<arrow::Schema> DecodeSchema(const std::string& base64);
// Reads a complete Arrow IPC stream held in memory into a table.
std::shared_ptr<arrow::Table> ReadStream(const std::string& bytes);

}  // namespace chargewire::client
