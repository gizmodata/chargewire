// Sessions (spec §5): each owns one engine session, its statements, and a strand on
// the engine pool so the engine sees one call at a time.
#pragma once

#include <map>
#include <tuple>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "common.hpp"
#include "ingests.hpp"
#include "statements.hpp"
#include "chargewire/backend.hpp"

namespace chargewire::detail {

using EngineStrand = net::strand<net::thread_pool::executor_type>;  // on EnginePool's threads

class Session {
 public:
  Session(std::string id, Principal owner, EngineStrand strand);

  const std::string& id() const { return id_; }
  const Principal& owner() const { return owner_; }
  EngineStrand& strand() { return strand_; }

  // The engine session. Only touch it on strand(); see Interrupt() and Progress().
  EngineSession& engine();
  void SetEngine(std::unique_ptr<EngineSession> engine);
  // Destroys the engine session. Call on strand(), after Close(). `reason`, when the
  // server ended the session itself (idle eviction, the idle-in-transaction timeout),
  // is told to the engine first (EngineSession::Ending), so it can record why.
  void DestroyEngine(std::string_view reason = {});

  // Safe from any thread while the engine is busy. `reason`: the cancel_reason it is for
  // (EngineSession::Cancel).
  void Interrupt(CancelReason reason);
  // Interrupts the engine only while `statement` is the one running on it, so a late
  // interrupt never reaches the session's next statement. Safe from any thread.
  void InterruptIfRunning(const Statement* statement, CancelReason reason);
  // The statement the engine is running (nullptr when idle). Set on strand().
  void SetRunning(const Statement* statement);
  // Whether `statement` is the one running on the engine. Safe from any thread.
  bool IsRunning(const Statement* statement) const;
  std::optional<double> Progress();
  std::optional<std::chrono::milliseconds> DefaultStatementTimeout();
  // The session's own idle-in-transaction timeout (EngineSession::IdleInTransactionTimeout);
  // nullopt: the server's applies. Safe from any thread.
  std::optional<std::chrono::seconds> IdleInTransactionTimeout();
  // Throws session_ended when the engine ended the session (EngineSession::CheckEnded).
  // Safe from any thread.
  void CheckEnded();

  // The session's options as the session document shows them: the engine's (set_options),
  // and the SDK's own read_only when the backend has read-only sessions (spec §5.8).
  json::object options() const;
  void set_options(json::object options);

  // The read_only option (spec §5.8). OfferReadOnly(): the backend has read-only sessions,
  // so the option is listed. MarkReadOnly(): the engine session is read-only now
  // (EngineSession::SetReadOnly() returned); there is no way to unmark it.
  void OfferReadOnly();
  void MarkReadOnly();
  bool read_only() const;

  // The session's transaction as the engine last reported it (spec §5.2).
  TransactionState transaction() const;
  // Asks the engine for its transaction again. Call on strand(), after work ran in it
  // (or failed); an engine that can't answer keeps the last value.
  void RefreshTransaction();

  // Prepared statements (spec §7). Engine objects: destroy them on strand().
  // Keeps `prepared` under `id` (NewId("p"), chosen before the engine prepared it).
  void AddPrepared(const std::string& id, std::shared_ptr<PreparedStatement> prepared);
  // Throws prepared_not_found.
  std::shared_ptr<PreparedStatement> FindPrepared(const std::string& id) const;
  std::shared_ptr<PreparedStatement> RemovePrepared(const std::string& id);

  // Partitioned ingests (spec §8.3).
  void AddIngest(std::shared_ptr<IngestOperation> ingest);
  // Throws ingest_not_found.
  std::shared_ptr<IngestOperation> FindIngest(const std::string& id) const;
  void RemoveIngest(const std::string& id);
  std::vector<std::shared_ptr<IngestOperation>> Ingests() const;

  // A one-request bulk ingest's body still arriving (spec §8.1). Close() aborts it, so an
  // engine thread waiting for its bytes fails instead of waiting for I/O that a stopping
  // server no longer does (Server::Stop() joins the engine threads after stopping the I/O
  // ones). On a closed session it is aborted at once.
  void AddUpload(const std::shared_ptr<ByteQueue>& upload);
  void RemoveUpload(const ByteQueue* upload);
  // Aborts every one-request bulk ingest body still arriving (its load rolls back);
  // returns how many.
  std::size_t AbortUploads();
  std::size_t UploadCount() const;

  void AddStatement(std::shared_ptr<Statement> statement);
  // Throws statement_not_found.
  std::shared_ptr<Statement> FindStatement(const std::string& id) const;
  void RemoveStatement(const std::string& id);
  std::vector<std::shared_ptr<Statement>> Statements() const;
  // Forgets finished statements: those Forgettable(now, keep), then the oldest finished
  // ones beyond `max_finished` (spec §6.5).
  void ForgetFinished(WallClock::time_point now, std::chrono::seconds keep,
                      std::size_t max_finished);

  // Where a request came from, for Server::Sessions().
  struct Client {
    std::string_view address;
    std::string_view proxy;  // the connection's address when `address` was forwarded; else empty
    std::string_view user_agent;
    std::string_view tls_version;  // empty without TLS
    std::shared_ptr<const ClientCertificate> certificate;
  };
  // Records a request on the session. Throws session_not_found once it is closed (or the
  // session's own error once it was ended): a request that found the session just before
  // an idle sweep (or a KILL) closed it must not go on to run in it.
  void Touch(const Client& client = {});
  // Moves the session's last activity `gap` later (at most to now): time the server did not
  // run (its process stopped, its host asleep) is not time its client was idle.
  void Excuse(Clock::duration gap);
  // Keep an authenticated request active through its response (spec §5.7).
  // Only a response that was sent, or a streamed one that began, starts a new idle window.
  void StartRequest(const Client& client = {});
  void FinishRequest(bool sent);
  // Whether a request on the session is being answered (started, its response not yet
  // sent), not counting requests waiting for the engine strand.
  bool Answering() const;
  // A request queued for the session's engine strand, behind a statement that is running,
  // is not activity until its turn comes: a client that went away while it waited must not
  // keep the session (and a write's transaction) for as long as that statement runs.
  void EnterEngineQueue();
  void LeaveEngineQueue();
  // The latest request's client, and when it came.
  struct LastRequest {
    std::string address;
    std::string proxy;
    std::string user_agent;
    std::string tls_version;
    std::shared_ptr<const ClientCertificate> certificate;
    WallClock::time_point at;
  };
  LastRequest last_request() const;
  WallClock::time_point created_at() const { return created_at_; }

  // Ends the session: cancels its statements and frees their results. Also finishes ending
  // a session End() ended.
  void Close(CancelReason reason);
  // Ends the session for `why` (Server::EndSession): it takes nothing new, and every
  // request naming it gets `why` (Touch). Nothing it runs is cancelled; Close() then tears
  // it down. Returns false when it was already closed or ended.
  bool End(const Error& why);
  // The error End() ended it with.
  std::optional<Error> ended() const;
  // Closes the session if it has been idle since `cutoff`: no request since then or still
  // in flight, no ingest running, and no retained result kept. The check and close hold
  // the same lock as StartRequest(), so a request either starts first (and the session stays) or
  // finds it closed (session_not_found); it never gets a session closed under it, its
  // result stream cut mid-body. Returns whether it closed it. When the session held a
  // transaction open (a SQL BEGIN its client may not know about) and `ended_if_in_transaction`
  // is given, the session is ended with that error instead of only closed (ended() returns
  // it), so its owner's next request learns its transaction was rolled back (session_ended)
  // rather than finding no session (session_not_found) and running its next statement
  // alone in autocommit.
  bool CloseIfIdle(Clock::time_point cutoff, CancelReason reason,
                   const Error* ended_if_in_transaction = nullptr);
  // Ends the session with `why` (session_ended, spec §5.6) if it has held a transaction
  // open with no request since `cutoff` and nothing under way: no request in flight,
  // no statement queued or running, no ingest in progress.
  // One step under the session's lock, as CloseIfIdle() is. Its transaction is rolled
  // back when the engine session goes (DestroyEngine). Returns whether it ended it.
  bool EndIfIdleInTransaction(Clock::time_point cutoff, const Error& why);
  bool closed() const;

 private:
  const std::string id_;
  const Principal owner_;
  EngineStrand strand_;
  const WallClock::time_point created_at_ = WallClock::now();

  mutable std::mutex engine_mutex_;  // guards engine_ lifetime against Interrupt/Progress
  std::unique_ptr<EngineSession> engine_;
  const Statement* running_ = nullptr;  // guarded by engine_mutex_

  mutable std::mutex mutex_;
  json::object options_;
  bool read_only_offered_ = false;
  bool read_only_ = false;  // one-way: set by MarkReadOnly(), never cleared
  TransactionState transaction_ = TransactionState::kNone;
  std::map<std::string, std::shared_ptr<Statement>> statements_;
  std::map<std::string, std::shared_ptr<PreparedStatement>> prepared_;
  std::map<std::string, std::shared_ptr<IngestOperation>> ingests_;
  std::vector<std::shared_ptr<ByteQueue>> uploads_;
  Clock::time_point last_activity_;
  std::size_t active_requests_ = 0;
  std::size_t queued_for_engine_ = 0;  // requests waiting for the strand (EnterEngineQueue)
  LastRequest last_request_;
  bool closed_ = false;      // takes nothing new
  bool torn_down_ = false;   // its statements were cancelled and their results freed
  std::optional<Error> ended_;  // End()'s error

  void TouchLocked(const Client& client);  // mutex_ held
  bool IdleLocked(Clock::time_point cutoff) const;  // mutex_ held
  bool IdleInTransactionLocked(Clock::time_point cutoff) const;  // mutex_ held
  void Teardown(CancelReason reason);              // after closed_ and torn_down_ were set
  void ThrowIfClosedLocked() const;                // mutex_ held
};

// Statements served under another server's ids (spec §6.2, capability result_locations;
// Chargewire-Serve-As): a partition a client reads here with the coordinator's session
// and statement ids is one of this server's statements, for the same principal. Shared by
// every listener of a process (the coordinator registers over one, the client reads over
// another).
class AliasRegistry {
 public:
  struct Target {
    std::weak_ptr<Session> session;  // the statement's own session; gone: the alias is dead
    std::string statement_id;
    std::string principal;      // Principal::name the alias is for
    std::string authority_key;  // and its Principal::authority_key: the same identity, as a session's own (SameIdentity)
  };
  // Partition `partition` (1 or more: 0 is the coordinator's own) of the coordinator's
  // statement `session_id`/`statement_id` is `target`.
  void Add(const std::string& session_id, const std::string& statement_id, int64_t partition, Target target);
  // The statement serving partition `partition` of `session_id`/`statement_id` for
  // `principal` (the same name and authority key the alias was made for: a token of the
  // same user with other claims, a narrower scope say, is someone else here, as for a
  // session), if it is an alias whose session still lives; null otherwise. Without a
  // partition, the lowest one served here (a document read under the coordinator's ids).
  std::optional<std::pair<std::shared_ptr<Session>, std::string>> Resolve(const std::string& session_id,
                                                                         const std::string& statement_id,
                                                                         std::optional<int64_t> partition,
                                                                         const Principal& principal);
  std::size_t size() const;

 private:
  using Key = std::tuple<std::string, std::string, int64_t>;
  static constexpr std::size_t kMost = 100000;  // the oldest go when more are added
  mutable std::mutex mutex_;
  std::map<Key, Target> aliases_;
  std::deque<Key> order_;
};

class SessionRegistry {
 public:
  void Add(std::shared_ptr<Session> session);
  // The caller's session. Unknown ids and other principals' sessions both get
  // session_not_found (spec §9.2); a session that was ended, for its owner, the error it
  // was ended with, as long as it is remembered (Retire).
  std::shared_ptr<Session> Find(const std::string& id, const Principal& principal) const;
  // Any principal's session, or null.
  std::shared_ptr<Session> Get(const std::string& id) const;
  std::shared_ptr<Session> Remove(const std::string& id);
  // Removes an ended session, remembering until `until` that its owner's requests get
  // `why`.
  void Retire(const std::string& id, const Principal& owner, const Error& why, Clock::time_point until);
  // Forgets an ended session: a DELETE of it. Returns whether it was remembered.
  bool ForgetEnded(const std::string& id, const Principal& principal);
  // Forgets ended sessions remembered until before `now`.
  void SweepEnded(Clock::time_point now);
  std::vector<std::shared_ptr<Session>> All() const;
  std::size_t size() const;

 private:
  struct Ended {
    Principal owner;
    Error why;
    Clock::time_point until;
  };
  mutable std::mutex mutex_;
  std::map<std::string, std::shared_ptr<Session>> sessions_;
  std::map<std::string, Ended> ended_;
};

}  // namespace chargewire::detail
