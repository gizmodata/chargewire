#include "sessions.hpp"

#include <algorithm>

#include "ids.hpp"

namespace chargewire {

// Defaults for the optional EngineSession methods: "not implemented" (spec §11).
StatementOutcome EngineSession::Execute(std::string_view, const boost::json::value&) {
  throw Error(ErrorCode::kNotImplemented, "this server does not run SQL");
}

std::unique_ptr<PreparedStatement> EngineSession::Prepare(std::string_view) {
  throw Error(ErrorCode::kNotImplemented, "this server does not support prepared statements");
}

StatementOutcome EngineSession::ExecutePrepared(PreparedStatement&, const Parameters&) {
  throw Error(ErrorCode::kNotImplemented, "this server does not support prepared statements");
}

int64_t EngineSession::Ingest(const IngestTarget&, std::shared_ptr<arrow::RecordBatchReader>) {
  throw Error(ErrorCode::kNotImplemented, "this server does not support bulk ingest");
}

std::shared_ptr<arrow::RecordBatchReader> EngineSession::Metadata(MetadataKind,
                                                                  const MetadataFilter&) {
  throw Error(ErrorCode::kNotImplemented, "this server does not serve this metadata");
}

void EngineSession::Interrupt() {}

std::optional<double> EngineSession::Progress() { return std::nullopt; }

std::optional<std::chrono::milliseconds> EngineSession::DefaultStatementTimeout() {
  return std::nullopt;
}

void EngineSession::SetReadOnly() {
  throw Error(ErrorCode::kNotImplemented, "this engine has no read-only sessions");
}

OptionErrors EngineSession::SetOptions(const boost::json::object& options) {
  OptionErrors errors;
  for (const auto& option : options) {
    errors.emplace(std::string(option.key()),
                   Error(ErrorCode::kUnknownOption, "this server has no session options"));
  }
  return errors;
}

boost::json::object EngineSession::Options() { return {}; }

std::string_view TransactionStateName(TransactionState state) {
  switch (state) {
    case TransactionState::kOpen:
      return "open";
    case TransactionState::kAborted:
      return "aborted";
    case TransactionState::kNone:
      break;
  }
  return "none";
}

void EngineSession::Commit() {
  throw Error(ErrorCode::kNotImplemented, "this server does not support transactions");
}

void EngineSession::Rollback() {
  throw Error(ErrorCode::kNotImplemented, "this server does not support transactions");
}

}  // namespace chargewire

namespace chargewire::detail {

Session::Session(std::string id, Principal owner, EngineStrand strand)
    : id_(std::move(id)),
      owner_(std::move(owner)),
      strand_(std::move(strand)),
      last_activity_(Clock::now()) {}

EngineSession& Session::engine() {
  std::lock_guard lock(engine_mutex_);
  if (!engine_) {
    throw Error(ErrorCode::kSessionNotFound, "the session has ended");
  }
  return *engine_;
}

void Session::SetEngine(std::unique_ptr<EngineSession> engine) {
  std::lock_guard lock(engine_mutex_);
  engine_ = std::move(engine);
}

void Session::DestroyEngine(std::string_view reason) {
  std::unique_ptr<EngineSession> engine;
  std::map<std::string, std::shared_ptr<PreparedStatement>> prepared;
  {
    std::lock_guard lock(mutex_);
    prepared.swap(prepared_);
  }
  prepared.clear();  // prepared statements go before the engine session they belong to
  {
    std::lock_guard lock(engine_mutex_);
    engine = std::move(engine_);
  }
  if (engine && !reason.empty()) engine->Ending(reason);
  // Destroyed outside the lock: closing an engine session can take a while.
}

void Session::Interrupt(CancelReason reason) {
  std::lock_guard lock(engine_mutex_);
  if (engine_) {
    engine_->Cancel(CancelReasonName(reason));
  }
}

void Session::InterruptIfRunning(const Statement* statement, CancelReason reason) {
  std::lock_guard lock(engine_mutex_);
  if (engine_ && running_ == statement) {
    engine_->Cancel(CancelReasonName(reason));
  }
}

void Session::SetRunning(const Statement* statement) {
  std::lock_guard lock(engine_mutex_);
  running_ = statement;
}

bool Session::IsRunning(const Statement* statement) const {
  std::lock_guard lock(engine_mutex_);
  return running_ != nullptr && running_ == statement;
}

std::optional<double> Session::Progress() {
  std::lock_guard lock(engine_mutex_);
  return engine_ ? engine_->Progress() : std::nullopt;
}

std::optional<std::chrono::milliseconds> Session::DefaultStatementTimeout() {
  std::lock_guard lock(engine_mutex_);
  return engine_ ? engine_->DefaultStatementTimeout() : std::nullopt;
}

std::optional<std::chrono::seconds> Session::IdleInTransactionTimeout() {
  std::lock_guard lock(engine_mutex_);
  return engine_ ? engine_->IdleInTransactionTimeout() : std::nullopt;
}

void Session::CheckEnded() {
  std::lock_guard lock(engine_mutex_);
  if (engine_) engine_->CheckEnded();
}

json::object Session::options() const {
  std::lock_guard lock(mutex_);
  json::object options = options_;
  // The SDK's own option (spec §5.8): what the session document says never depends on the
  // engine remembering to report it.
  if (read_only_offered_) {
    options["read_only"] = read_only_;
  } else {
    options.erase("read_only");
  }
  return options;
}

void Session::OfferReadOnly() {
  std::lock_guard lock(mutex_);
  read_only_offered_ = true;
}

void Session::MarkReadOnly() {
  std::lock_guard lock(mutex_);
  read_only_ = true;
}

bool Session::read_only() const {
  std::lock_guard lock(mutex_);
  return read_only_;
}

void Session::set_options(json::object options) {
  std::lock_guard lock(mutex_);
  options_ = std::move(options);
}

TransactionState Session::transaction() const {
  std::lock_guard lock(mutex_);
  return transaction_;
}

void Session::RefreshTransaction() {
  TransactionState now;
  try {
    // Like Execute(), this runs on strand(), which also serializes engine teardown.
    // Do not hold engine_mutex_ while entering the engine: Transaction() may finish
    // an implicit transaction and acquire database locks, while a database callback
    // enumerating sessions takes engine_mutex_ through IsRunning().
    now = engine().Transaction();
  } catch (const std::exception&) {
    return;  // no engine, or it can't tell: keep what it said last
  }
  std::lock_guard lock(mutex_);
  transaction_ = now;
}

void Session::ThrowIfClosedLocked() const {
  if (ended_) throw *ended_;
  if (closed_) {
    throw Error(ErrorCode::kSessionNotFound, "no such session");  // closed since the request found it
  }
}

void Session::AddIngest(std::shared_ptr<IngestOperation> ingest) {
  std::lock_guard lock(mutex_);
  ThrowIfClosedLocked();
  ingests_[ingest->id()] = std::move(ingest);
}

std::shared_ptr<IngestOperation> Session::FindIngest(const std::string& id) const {
  std::lock_guard lock(mutex_);
  auto it = ingests_.find(id);
  if (it == ingests_.end()) {
    throw Error(ErrorCode::kIngestNotFound, "no such ingest in this session");
  }
  return it->second;
}

void Session::RemoveIngest(const std::string& id) {
  std::lock_guard lock(mutex_);
  ingests_.erase(id);
}

void Session::AddUpload(const std::shared_ptr<ByteQueue>& upload) {
  {
    std::lock_guard lock(mutex_);
    if (!closed_) {
      uploads_.push_back(upload);
      return;
    }
  }
  upload->Abort();
}

void Session::RemoveUpload(const ByteQueue* upload) {
  std::lock_guard lock(mutex_);
  std::erase_if(uploads_, [upload](const auto& held) { return held.get() == upload; });
}

std::size_t Session::UploadCount() const {
  std::lock_guard lock(mutex_);
  return uploads_.size();
}

std::size_t Session::AbortUploads() {
  std::vector<std::shared_ptr<ByteQueue>> uploads;
  {
    std::lock_guard lock(mutex_);
    uploads = uploads_;  // each removes itself when its request ends
  }
  for (const auto& upload : uploads) upload->Abort();
  return uploads.size();
}

std::vector<std::shared_ptr<IngestOperation>> Session::Ingests() const {
  std::lock_guard lock(mutex_);
  std::vector<std::shared_ptr<IngestOperation>> out;
  for (const auto& [id, ingest] : ingests_) out.push_back(ingest);
  return out;
}

void Session::AddPrepared(const std::string& id, std::shared_ptr<PreparedStatement> prepared) {
  std::lock_guard lock(mutex_);
  prepared_[id] = std::move(prepared);
}

std::shared_ptr<PreparedStatement> Session::FindPrepared(const std::string& id) const {
  std::lock_guard lock(mutex_);
  auto it = prepared_.find(id);
  if (it == prepared_.end()) {
    throw Error(ErrorCode::kPreparedNotFound, "no such prepared statement in this session");
  }
  return it->second;
}

std::shared_ptr<PreparedStatement> Session::RemovePrepared(const std::string& id) {
  std::lock_guard lock(mutex_);
  auto it = prepared_.find(id);
  if (it == prepared_.end()) {
    throw Error(ErrorCode::kPreparedNotFound, "no such prepared statement in this session");
  }
  auto prepared = std::move(it->second);
  prepared_.erase(it);
  return prepared;
}

void Session::AddStatement(std::shared_ptr<Statement> statement) {
  std::lock_guard lock(mutex_);
  ThrowIfClosedLocked();
  statements_[statement->id()] = std::move(statement);
}

std::shared_ptr<Statement> Session::FindStatement(const std::string& id) const {
  std::lock_guard lock(mutex_);
  auto it = statements_.find(id);
  if (it == statements_.end()) {
    throw Error(ErrorCode::kStatementNotFound, "no such statement in this session");
  }
  return it->second;
}

void Session::RemoveStatement(const std::string& id) {
  std::lock_guard lock(mutex_);
  statements_.erase(id);
}

std::vector<std::shared_ptr<Statement>> Session::Statements() const {
  std::lock_guard lock(mutex_);
  std::vector<std::shared_ptr<Statement>> out;
  for (const auto& [id, statement] : statements_) {
    out.push_back(statement);
  }
  return out;
}

void Session::ForgetFinished(WallClock::time_point now, std::chrono::seconds keep,
                             std::size_t max_finished) {
  std::vector<std::shared_ptr<Statement>> forgotten;  // released outside the lock
  std::lock_guard lock(mutex_);
  std::vector<std::pair<WallClock::time_point, std::string>> finished;
  for (auto it = statements_.begin(); it != statements_.end();) {
    if (it->second->Forgettable(now, keep)) {
      forgotten.push_back(std::move(it->second));
      it = statements_.erase(it);
      continue;
    }
    if (auto at = it->second->finished_at(); at && it->second->Forgettable(now, std::chrono::seconds(0))) {
      finished.emplace_back(*at, it->first);
    }
    ++it;
  }
  if (finished.size() > max_finished) {
    std::sort(finished.begin(), finished.end());
    for (std::size_t i = 0; i < finished.size() - max_finished; ++i) {
      auto it = statements_.find(finished[i].second);
      forgotten.push_back(std::move(it->second));
      statements_.erase(it);
    }
  }
}

void Session::Touch(const Client& client) {
  std::lock_guard lock(mutex_);
  TouchLocked(client);
}

void Session::Excuse(Clock::duration gap) {
  std::lock_guard lock(mutex_);
  last_activity_ = std::min(last_activity_ + gap, Clock::now());
}

void Session::StartRequest(const Client& client) {
  std::lock_guard lock(mutex_);
  TouchLocked(client);
  ++active_requests_;
}

void Session::FinishRequest(bool sent) {
  std::lock_guard lock(mutex_);
  if (sent) last_activity_ = Clock::now();
  --active_requests_;
}

bool Session::Answering() const {
  std::lock_guard lock(mutex_);
  return active_requests_ > queued_for_engine_;
}

void Session::EnterEngineQueue() {
  std::lock_guard lock(mutex_);
  ++queued_for_engine_;
}

void Session::LeaveEngineQueue() {
  std::lock_guard lock(mutex_);
  --queued_for_engine_;
}

void Session::TouchLocked(const Client& client) {
  ThrowIfClosedLocked();
  last_activity_ = Clock::now();
  // Assigned only when they change: a session's requests mostly come over one connection.
  LastRequest& last = last_request_;
  if (last.address != client.address) last.address.assign(client.address);
  if (last.proxy != client.proxy) last.proxy.assign(client.proxy);
  if (last.user_agent != client.user_agent) last.user_agent.assign(client.user_agent);
  if (last.tls_version != client.tls_version) last.tls_version.assign(client.tls_version);
  if (last.certificate != client.certificate) last.certificate = client.certificate;
  last.at = WallClock::now();
}

Session::LastRequest Session::last_request() const {
  std::lock_guard lock(mutex_);
  return last_request_;
}

bool Session::IdleLocked(Clock::time_point cutoff) const {
  // Requests queued for the engine are not activity (EnterEngineQueue). A request that
  // opens a session queues without having started one, so compare rather than subtract.
  if (active_requests_ > queued_for_engine_ || last_activity_ > cutoff) {
    return false;
  }
  for (const auto& [id, ingest] : ingests_) {
    if (!ingest->Finished()) return false;  // an ingest in progress (it expires on its own)
  }
  for (const auto& [id, statement] : statements_) {
    // A retained result keeps the session until it expires. An unattended statement
    // can be cancelled by idle eviction, which also rolls back its transaction (§5.7).
    if (statement->HoldsRetainedResult()) {
      return false;
    }
  }
  return true;
}

bool Session::IdleInTransactionLocked(Clock::time_point cutoff) const {
  if (transaction_ == TransactionState::kNone || active_requests_ > queued_for_engine_ ||
      last_activity_ > cutoff) {
    return false;
  }
  for (const auto& [id, ingest] : ingests_) {
    if (!ingest->Finished()) return false;
  }
  for (const auto& [id, statement] : statements_) {
    // Work under way keeps the session. Retained results can expire independently.
    if (!statement->IsTerminal()) {
      return false;
    }
  }
  return true;
}

bool Session::EndIfIdleInTransaction(Clock::time_point cutoff, const Error& why) {
  {
    std::lock_guard lock(mutex_);
    if (closed_ || !IdleInTransactionLocked(cutoff)) {
      return false;
    }
    closed_ = true;
    ended_ = why;
    torn_down_ = true;
  }
  Teardown(CancelReason::kSessionClosed);
  return true;
}

void Session::Close(CancelReason reason) {
  {
    std::lock_guard lock(mutex_);
    if (torn_down_) {
      return;
    }
    closed_ = true;
    torn_down_ = true;
  }
  Teardown(reason);
}

bool Session::End(const Error& why) {
  std::lock_guard lock(mutex_);
  if (closed_) {
    return false;
  }
  closed_ = true;
  ended_ = why;
  return true;
}

std::optional<Error> Session::ended() const {
  std::lock_guard lock(mutex_);
  return ended_;
}

bool Session::CloseIfIdle(Clock::time_point cutoff, CancelReason reason, const Error* ended_if_in_transaction) {
  {
    std::lock_guard lock(mutex_);
    if (closed_ || !IdleLocked(cutoff)) {
      return false;
    }
    if (ended_if_in_transaction && transaction_ != TransactionState::kNone) {
      ended_ = *ended_if_in_transaction;
    }
    closed_ = true;
    torn_down_ = true;
  }
  Teardown(reason);
  return true;
}

void Session::Teardown(CancelReason reason) {
  // closed_ is set, so nothing is added from here on (AddStatement, AddIngest and
  // AddUpload refuse a closed session): these are all there will be.
  std::vector<std::shared_ptr<Statement>> statements;
  {
    std::lock_guard lock(mutex_);
    for (const auto& [id, statement] : statements_) {
      statements.push_back(statement);
    }
  }
  std::vector<std::shared_ptr<IngestOperation>> ingests;
  std::vector<std::shared_ptr<ByteQueue>> uploads;
  {
    std::lock_guard lock(mutex_);
    for (const auto& [id, ingest] : ingests_) ingests.push_back(ingest);
    ingests_.clear();
    uploads.swap(uploads_);
  }
  for (const auto& ingest : ingests) {
    ingest->Abort(Error(ErrorCode::kStatementCancelled, "the session ended, so its ingest was aborted"));
  }
  for (const auto& upload : uploads) {
    upload->Abort();  // its engine thread's read fails, and the load rolls back
  }
  bool interrupt = false;
  for (const auto& statement : statements) {
    interrupt = statement->RequestCancel(reason) || interrupt;
    statement->Release();
  }
  if (interrupt) {
    Interrupt(reason);
  }
}

bool Session::closed() const {
  std::lock_guard lock(mutex_);
  return closed_;
}

void SessionRegistry::Add(std::shared_ptr<Session> session) {
  std::lock_guard lock(mutex_);
  sessions_[session->id()] = std::move(session);
}

std::shared_ptr<Session> SessionRegistry::Find(const std::string& id,
                                               const Principal& principal) const {
  std::lock_guard lock(mutex_);
  auto it = sessions_.find(id);
  if (it == sessions_.end()) {
    // An ended session's owner learns why (spec §5.6), as long as it is remembered.
    if (auto ended = ended_.find(id); ended != ended_.end() && ended->second.owner.SameIdentity(principal)) {
      throw ended->second.why;
    }
    throw Error(ErrorCode::kSessionNotFound, "no such session");
  }
  if (!it->second->owner().SameIdentity(principal)) {
    throw Error(ErrorCode::kSessionNotFound, "no such session");
  }
  if (auto why = it->second->ended()) {
    throw *why;
  }
  if (it->second->closed()) {
    throw Error(ErrorCode::kSessionNotFound, "no such session");
  }
  // A session keeps the binding of the token that opened it (spec §4.4): every request on
  // it carries a token bound the same way, the same certificate or none. So whatever runs
  // in the session (a scoped token it mints, say) acts under the binding of the request.
  const std::string& bound = it->second->owner().certificate_thumbprint;
  const std::string& presented = principal.certificate_thumbprint;
  if (bound.empty() != presented.empty() || (!bound.empty() && !ConstantTimeEquals(bound, presented))) {
    throw Error(ErrorCode::kCertificateMismatch,
                bound.empty() ? "this session was opened with a token not bound to a client certificate; "
                                "a certificate-bound token opens sessions of its own"
                              : "this session was opened with a token bound to a client certificate; use "
                                "it with a token from that certificate's sign-in");
  }
  return it->second;
}

std::shared_ptr<Session> SessionRegistry::Get(const std::string& id) const {
  std::lock_guard lock(mutex_);
  auto it = sessions_.find(id);
  return it == sessions_.end() ? nullptr : it->second;
}

void SessionRegistry::Retire(const std::string& id, const Principal& owner, const Error& why,
                             Clock::time_point until) {
  std::lock_guard lock(mutex_);
  sessions_.erase(id);
  ended_.insert_or_assign(id, Ended{owner, why, until});
}

bool SessionRegistry::ForgetEnded(const std::string& id, const Principal& principal) {
  std::lock_guard lock(mutex_);
  auto it = ended_.find(id);
  if (it == ended_.end() || !it->second.owner.SameIdentity(principal)) return false;
  ended_.erase(it);
  return true;
}

void SessionRegistry::SweepEnded(Clock::time_point now) {
  std::lock_guard lock(mutex_);
  std::erase_if(ended_, [now](const auto& item) { return item.second.until <= now; });
}

std::shared_ptr<Session> SessionRegistry::Remove(const std::string& id) {
  std::lock_guard lock(mutex_);
  auto it = sessions_.find(id);
  if (it == sessions_.end()) {
    return nullptr;
  }
  auto session = std::move(it->second);
  sessions_.erase(it);
  return session;
}

std::vector<std::shared_ptr<Session>> SessionRegistry::All() const {
  std::lock_guard lock(mutex_);
  std::vector<std::shared_ptr<Session>> out;
  for (const auto& [id, session] : sessions_) {
    out.push_back(session);
  }
  return out;
}

std::size_t SessionRegistry::size() const {
  std::lock_guard lock(mutex_);
  return sessions_.size();
}

}  // namespace chargewire::detail

namespace chargewire::detail {

void AliasRegistry::Add(const std::string& session_id, const std::string& statement_id, int64_t partition,
                        Target target) {
  std::lock_guard lock(mutex_);
  const Key key{session_id, statement_id, partition};
  if (!aliases_.contains(key)) order_.push_back(key);
  aliases_[key] = std::move(target);
  while (order_.size() > kMost) {
    aliases_.erase(order_.front());
    order_.pop_front();
  }
  // Dead ones (their session gone) go when they are met.
  for (auto it = aliases_.begin(); it != aliases_.end();) {
    if (it->second.session.expired()) {
      it = aliases_.erase(it);
    } else {
      ++it;
    }
  }
}

std::optional<std::pair<std::shared_ptr<Session>, std::string>> AliasRegistry::Resolve(const std::string& session_id,
                                                                                      const std::string& statement_id,
                                                                                      std::optional<int64_t> partition,
                                                                                      const Principal& principal) {
  std::lock_guard lock(mutex_);
  auto found = partition ? aliases_.find(Key{session_id, statement_id, *partition})
                         : aliases_.lower_bound(Key{session_id, statement_id, 0});
  if (found == aliases_.end() || std::get<0>(found->first) != session_id || std::get<1>(found->first) != statement_id) {
    return std::nullopt;
  }
  if (found->second.principal != principal.name || found->second.authority_key != principal.authority_key) return std::nullopt;
  auto session = found->second.session.lock();
  if (!session) {
    aliases_.erase(found);
    return std::nullopt;
  }
  return std::make_pair(std::move(session), found->second.statement_id);
}

std::size_t AliasRegistry::size() const {
  std::lock_guard lock(mutex_);
  return aliases_.size();
}

}  // namespace chargewire::detail
