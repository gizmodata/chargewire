# Changelog

All notable changes to the Chargewire protocol and this repository are documented here.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the
project uses [Semantic Versioning](https://semver.org/spec/v2.0.0.html): the protocol
spec's version is the repository's version.

## [Unreleased]

### Added

- C++ client: `ConnectOptions::login_timeout` (off by default) bounds the wait for a server that takes
  the connection and never answers: the discovery request, opening its connection included, and each
  try of a sign-in or a session's creation, from sending it to the end of its answer (those at least
  `min_sign_in_wait`, 2 minutes, since a server may be resuming or busy). It never cuts short a statement, the retries for a resuming server or a
  person's browser sign-in. With it, the two tries a lazy connect (`connect_lazily_when_stopped`) makes to
  reach a server share that time instead of taking twice as long.
- C++ client: `Error::failure()` says why a server could not be reached (host name not found, nothing
  listening, no answer, no TLS, an untrusted, expired, not yet valid or wrong-name certificate, a client
  certificate required or refused, another web server), `Error::answered()` whether the server had
  answered this client before, and `Error::technical()` gives the system's or OpenSSL's own words, for programs that
  explain the error themselves. Codes, statuses and texts are as before.

### Fixed

- C++ client: an answer with no body that also closes the connection (`Content-Length: 0`,
  `Connection: close`) crashed the client.
- C++ client: when a host name has several addresses, one that is dead no longer uses up the whole connect
  timeout: the next is tried after a second (or its share of the timeout, when that is less), without
  giving up the first.
- C++ client: on Windows, a certificate or key file with a non-ASCII letter in its path
  (`C:\Users\Zoë\ca.pem`) could not be read.
- C++ client: a request that ran out of time on a kept-alive connection was sent a second time.
- C++ client: `SetAccessToken` drops white space after the token (one read from a file), and refuses one with
  a line break or another control character within it (`client_invalid_token`), which was sent as it was
  and could add a header line to every request.
- C++ client: a session whose creation broke off after the answer's headers is ended, not left behind.

## [2.7.1] - 2026-12-11

### Fixed

- The C++ SDK slow-reader test keeps its receive window small on macOS loopback so reads remain visible to the sender during the write timeout.

### Changed

- Instrumented builds can scale the finishing query in the graceful-shutdown conformance test.

## [2.7.0] - 2026-12-09

### Fixed

- A server serving TLS no longer keeps a small piece of memory (an OpenSSL BIO, a few hundred
  bytes) for every connection after the connection closes (C++ SDK): the stream took one
  reference more than OpenSSL releases. Found by LeakSanitizer.
- A statement with a timeout (`Chargewire-Statement-Timeout`, or a session's
  `statement_timeout`) no longer stays in memory until its timeout runs out after it has
  ended (C++ SDK): the timeout's timer held the statement and its session even once the
  statement was deleted. It is cancelled when the statement ends.
- A server whose process was stopped, or whose host slept, for longer than
  `session_idle_timeout` no longer ends every session as idle when it resumes (C++ SDK):
  the idle sweep leaves the time it did not run out of each session's idle time.
- The TLS files' reload (C++ SDK) also notices when a file's path leads to another file
  through its symlinks: a Kubernetes Secret volume's update, which swaps a `..data` symlink
  to new files, was missed when the new files had the old ones' size and modification time.
- Refresh the TLS write timeout when each ciphertext send starts. A large response
  can stream for longer than a minute while writes continue to make progress.
- Count the write timeout of a response from the last bytes the client took, on a
  plaintext listener too: a slow reader that keeps reading is not dropped, however long one
  write takes.
- On Windows, that held only for writes of up to a send buffer: an overlapped send of a
  megabyte completes when its last byte is sent, so a slow reader was dropped mid-write
  while it took bytes. The server now writes at most 64 KiB at a time there.

### Added

- The C++ client's TLS options take a CRL file (`crl_file`: the newest CRL of each issuer,
  checked for the whole chain) and a check of the server's certificate
  (`check_server_certificate`, given its URI names and common name), with a callback when a
  server's certificate is refused; a refused handshake fails with `server_certificate_refused`
  and the reason.
- `TokenService::ValidateToEndSession` (C++ SDK): a token refused only because its holder's
  credentials changed (reason `credentials_changed`) may still end the sessions it opened
  (`DELETE /sessions/{id}`), when the token service says so; nothing else works with it. A
  client can then clean up after a password change instead of leaving its sessions until
  they idle out. The default answers no, as before (spec §5.6).
- `Server::EndSession(id, why, once_answered)` (C++ SDK): with `once_answered`, the session
  is torn down only once no request on it is still being answered (up to 30 s), so a
  statement whose own effect ends its session (a user changing their password) still
  answers in full.
- `ServerOptions::write_timeout` (C++ SDK; 60 s as before): how long a client may take
  none of a response before the server drops it.
- `Session::Abandon` (C++ client): lets go of a session without ending it on the server.
  Nothing is sent, the session's connection is closed, and later calls fail as after
  `Close`. For a caller whose wait check has just said the server is not answering, where
  `Close` would ask it once more and wait up to 3 s; the server ends the session itself
  when it has idled out.
- `Client::EndSession` (C++ client): ends a session by its id, for one that no `Session`
  holds any more (one let go of with `Session::Abandon`, ended when the server answers
  again). Sent as a close is: with the token the client has, and given up after 3 s. A
  session the server no longer has counts as ended.
- `Client::SetWaitCheck` (C++ client): a function the client asks, every so often while
  one of its calls waits for the server, whether to wait on (from the client's first
  request on, the discovery document it reads before any other). An answer that says why not
  closes the connection and ends the call with `client_wait_abandoned`. For callers that
  know more than the socket does: that the server no longer answers elsewhere, or that
  nobody wants the answer any more.
- Distributed statements: a statement document may carry engine-provided distribution
  details (`distribution`), a result may be served as partitions held elsewhere
  (`result_locations`, `Chargewire-Serve-As`, `follow_locations`), and a server is told when
  a statement is released so it can clean up remote state.
- Progress observation stays active while pass-through result partitions are being read.

## [2.6.2] - 2026-11-22

### Fixed

- The OpenAPI document, the site and the conformance suite's version carry the release version again: 2.6.1 left them at 2.6.0, so servers built on it named specification 2.6.0 at startup.

## [2.6.1] - 2026-11-22

### Fixed

- A session's idle timeout starts after an in-flight response finishes, so idle eviction cannot cancel a statement between consecutive long polls.
- A request queued behind a running statement (metadata, commit, prepare, session options) no longer keeps the session alive while it waits, so a client that went away meanwhile doesn't hold the session and its transaction for as long as the statement runs (§5.7).
- A streamed response that began restarts the idle window when it ends, so a client that stops reading a long result early keeps its session.
- The health endpoint returns its serving response under Clang 18 with ThreadSanitizer.
- On Windows, stopping the statement worker pool discards queued work and lets running work finish.
- Conformance tests can verify an embedding server’s expression depth cap and disabled autocomplete policy.
- Conformance tests expect a permission denial when the embedding server disables autocomplete.

## [2.6.0] - 2026-11-21

### Added

- The authentication callback can receive the client address and forwarding context. Servers can return `Retry-After` on rate-limited sign-ins and configure a secret header for a trusted reverse proxy.
- Engines can check a partitioned ingest when it opens. The default hook accepts the request.

### Changed

- The SDK gives statement threads a consistent stack size. DuckDB read-only connections apply sequence and table-function checks throughout query evaluation and report cancellation while reading the first batch.
- Dependency builds support configurable CPU targets and use DuckDB 2.0.1.

## [2.5.4] - 2026-11-15

### Fixed

- **A read-only session could advance or set a sequence through a statement that held the
  call itself** (DuckDB reference server and SDK adapter). DuckDB evaluates the arguments of
  table functions while it binds a statement, before a plan exists for the read-only guard to
  refuse, and the adapter's screen of the parser's tree decided by the outer statement in
  several places while DuckDB bound something inside it. Each of these was answered
  `403 read_only` after the sequence had moved (to a value of the reader's choice with
  `setval`), also when the statement was only prepared: `EXPLAIN` of anything but a query
  (`EXPLAIN CALL range(nextval('s'))`, `EXPLAIN INSERT … SELECT`, `UPDATE`, `DELETE`, `MERGE`,
  `COPY`, `PREPARE`, `EXECUTE`); the file name and the options of a `COPY`, under an `EXPLAIN`
  or as a CTE's body; what a `PIVOT` is pivoted on; `json_execute_serialized_sql()` with a
  literal or a bind parameter, and its pragma form; and `json_serialize_plan()`.
  The screen now walks every kind of statement, query, table reference and expression itself
  and refuses a kind it has no rule for; binds a table function or a pragma only when it is
  listed, or is a table macro of a user's that the adapter has read the definition of; and
  refuses under an `EXPLAIN` every kind that is refused without one, except `COPY … TO` and
  `CALL`. `ReadOnlyPolicy` has a second list, `explained_table_functions`, for the functions
  that may be bound (so that `EXPLAIN SELECT * FROM checkpoint()` still shows a plan) and never
  run. The adapter's own queries call DuckDB's functions by their full names
  (`system.main.duckdb_views()`).
  What a user sees change in a read-only session: a table function or pragma that does not
  exist is answered `403 read_only`, not `400 sql_error`; `EXPLAIN` of `LOAD`, `VACUUM`, `BEGIN`,
  `COMMIT`, `DEALLOCATE` and `PREPARE` answered a plan and is refused; `EXPLAIN` of `INSERT`,
  `UPDATE`, `DELETE` and `MERGE` was refused and is refused with other words; and a refused
  write in a CTE no longer aborts the reader's transaction.
- **Switching a session to read-only could silently roll back uncommitted work.** An options
  request that changed nothing (`{"autocommit": false}` to a session in manual commit, as a
  connection pool sends; `{"autocommit": true}` after a SQL `BEGIN`) made the adapter forget the
  work in the open transaction, so the switch was accepted, the work rolled back, and the
  commit that followed answered `204`. An option that has the value it is given now changes
  nothing; a prepared statement's execution counts as work when it fails too; and the switch
  is decided by what DuckDB itself holds as well (a transaction that has changed anything
  refuses it, whatever the adapter noted). A read-only session never rolls back a transaction
  that holds changes.
- A cancel or a session's end that lands while a read-only session's screen reads the views'
  and macros' definitions ends the statement as what it is (`cancelled`, SQLSTATE `57014`),
  not as a `read_only` refusal; a definitions read that fails for another reason (an attached
  catalog that cannot be listed) fails the statement with that error.

### Known, not fixed here

Views and macros are followed as before (the definitions of those a statement names, and of
those these name, as the session's own listing shows them). A read-only session can still
advance or set a sequence through a definition the statement does not lead the adapter to:

- a view or macro the listing does not show the session (hidden by a server's access control,
  granted after the adapter last read the definitions, or created later in a catalog without
  a version, such as a DuckLake);
- a view created `WITH (DEFER_BINDING)`, which `duckdb_columns()` binds when it runs
  (`information_schema.columns`, `SHOW ALL TABLES`, `DESCRIBE`);
- a view with a dot in its name, quoted inside a string argument (`pragma_table_info('"x.bad"')`);
- the argument of a macro whose definition passes it to a table function, and a view named as
  a column (`histogram(view, column)`);
- a macro of a user's named like one of DuckDB's functions, which DuckDB's own text (`SHOW`,
  a pragma's replacement, `information_schema`) binds in its place.

Each needs a view or macro that someone with the right to create one has made. Also as
before: with two attached databases, a statement that is only prepared and moves a sequence
in one of them leaves a transaction whose `COMMIT` answers `422` after it has stored the other
database's part, or discarded it, depending on which database the transaction touched first.

### Added

- Conformance tests: every statement form above in which DuckDB evaluates something while it
  binds, executed and only prepared, with the sequence's value compared before and after and a
  twin that still works; each kind of pending work with each request a client can send between
  the work and the switch to read-only.

The wire protocol is unchanged.

## [2.5.3] - 2026-11-14

### Fixed

- Transaction-state refresh no longer holds the SDK's engine lifetime lock while
  calling the backend. This prevents a lock-order inversion with database callbacks
  that inspect active sessions, and lets monitoring and cancellation proceed while
  the backend finishes an implicit transaction.
- Extension conformance setup waits for accepted `INSTALL` and `LOAD` statements
  to finish instead of treating a still-running statement as an installation failure.
  Terminal errors and the bounded completion deadline still fail the tests.

The wire protocol is unchanged.

## [2.5.2] - 2026-11-14

### Fixed

- The DuckDB reference server rolls back and cleans up a failed internal binding
  transaction without invalidating the shared database. Ordinary writable connections
  and read-only-session enforcement retain their existing behavior.
- Source builds and CI use the same pinned engine with this recovery patch. Installed
  extensions use the configured repository rather than an unshipped build directory.

The wire protocol is unchanged.

## [2.5.1] - 2026-11-14

### Fixed

- The read-only conformance suite respects a server's initial boolean settings and compares
  RESET against a fresh reader's reset value. Embedders can enable progress reporting by
  default without making a valid session setting fail the test.
- Read-only query checks run their writable positive twins before taking the unchanged-state
  snapshot. A writable twin's first use can install a known extension, such as autocomplete
  on Windows; every subsequent read-only query must still leave state unchanged.

The protocol and SDK implementation are unchanged.

## [2.5.0] - 2026-11-14

### Added

- **Read-only sessions** (spec §5.8, capability `read_only_sessions`;
  [#15](https://github.com/gizmodata/chargewire/issues/15)). A session option `read_only`
  (boolean): a session created with it, or switched to it with the options request, changes
  nothing, whatever is sent through it, and nothing sent through it makes it read-write
  again. The server refuses with the existing `403 read_only` (now with `sqlstate` `25006`)
  every request that would change data or definitions (temporary objects too), write files or
  objects with the server's rights, pass SQL text on to another system, change server-wide
  settings, attached catalogs, loaded code or secrets, or ingest; a prepared statement is
  checked at every execution. A server decides by what a statement does (its engine's parser
  and planner), not by its spelling, and MUST refuse what it cannot classify. What is checked
  is what runs: the server inspects the engine's bound, planned statement and executes that
  same one or refuses it, lets no part of a statement execute before that, and never checks one
  planning and runs another; an engine that gives its server no way to do this cannot offer
  read-only sessions. Queries,
  `EXPLAIN`, metadata, the session's own catalog, schema, variables and session settings,
  read-only transactions in both autocommit modes, retained results and cancellation keep
  working. The session document lists `read_only` for every session of a server that has the
  capability. Setting it while a transaction with work in it is open is refused
  (`invalid_option_value`): the client commits or rolls back first. The spec also says what
  read-only is not: access control, or a sandbox for code an administrator installed into the
  engine.
- **Client rules for read-only** (spec §5.8, MUSTs). Servers before this option answer
  `unknown_option` when a session is created with it, but answer `200` to the options request
  (with the refusal in `errors`) and go on writing. So a client sends `read_only: true` in the
  creation request, treats a session as read-only only when the server's answer shows
  `"read_only": true`, never falls back to a read-write session, and creates the session that
  replaces a lost read-only one read-only in its creation request (§5.6; with lazy connect,
  §11.2, the option always goes with the creation). §5.3 says outright that no server may
  accept `read_only` without acting on it.
- C++ SDK: `BackendCapabilities::read_only_sessions` and `EngineSession::SetReadOnly()`. The
  SDK owns the option (parsing, the one-way rule, `read_only` in the session document, the
  refusal of bulk ingest before the body is read, the capability in discovery); the engine
  decides what a statement does and refuses with `ErrorCode::kReadOnly`. A backend without the
  capability never sees the option: the SDK answers `unknown_option`, so an adapter cannot
  accept it and ignore it. `Backend::OpenSession` keeps its signature.
- `chargewire-duckdb` and its adapter (`cpp/src/duckdb`): read-only sessions on DuckDB 2.0, built
  on the spec's rule that what is checked is what runs (`duckdb_read_only.hpp`). DuckDB hands
  the plan it is about to execute to the session's guard, which refuses it or lets that same
  plan run: nothing is planned a second time, and nothing of a statement runs before its plan
  has passed. A plan runs only when DuckDB's planner says it modifies no catalog (the temporary
  one included) and every operator, table function, setting and pragma in it is on an
  allow-list (`ReadOnlyPolicy`), whatever the statement reaches it through (a view, a macro, a
  function that takes SQL text). Around that: every transaction of the session is a `READ
  ONLY` one that the adapter starts, the client's transaction statements are run by the
  adapter, and only listed kinds of statement are handed to DuckDB at all. A `PIVOT` that
  takes its values from the data is refused (DuckDB runs a query for the values before it
  plans the pivot); `PIVOT … ON x IN (…)` is a query. A listed setting works in every spelling
  DuckDB has and is applied to the session only. A prepared statement is planned, checked and
  run anew at each execution in a read-only session. What DuckDB evaluates while it binds,
  before any plan exists (the arguments of table functions, the value of a setting, the
  parameters of a pragma), may hold values only, and `query()` and `query_table()`, which take
  SQL text or a table's name, are refused, also in the definitions of the views and macros a
  statement reaches. A read-only session's transactions are ended by a rollback. The cost is
  the screen, the guard's walk and the transaction around each statement: about 0.05 ms a
  statement on a laptop (0.30 → 0.35 ms for
  `SELECT 1`, 4.33 → 4.36 ms for a query of 200 aggregates). A server that embeds the adapter
  extends the lists (`DuckDBSession::set_read_only_policy`). The guard is the one file that
  uses DuckDB's internal headers, because the v2 C API shows nothing of a bound statement:
  `scripts/build-duckdb.sh` installs them, and `scripts/duckdb-headers.sh` fetches them for
  the pinned commit where DuckDB's own release libraries are used (CI).
- C++ client: `{"read_only", true}` in `Client::CreateSession` and `Session::SetOptions`. A
  session the server does not confirm as read-only is closed and reported as an error
  (`client_read_only_not_confirmed`, or the server's own code), at creation or, with lazy
  connect, at the first request that does work; `SetOptions` throws for this option instead of
  leaving the refusal in its report. On a lazily connected session that has not been created
  yet, `read_only` once asked for is not set back either (the report carries the `read_only`
  error), so one-way holds before any server is there to refuse.
- Conformance: `test_read_only.py` (the option, a server without it, one refusal per write path
  with its twin in a read-write session, every door back to read-write, switching with a
  transaction open, replacement sessions, what a reader keeps) and `test_read_only_duckdb.py`
  (DuckDB's own ways to change something, each refused; what a reader uses, each still
  working: query shapes, the catalog functions, CSV/Parquet/JSON files, and with extensions
  SQLite, DuckLake with time travel, files over HTTP, spatial files, PostgreSQL).
  `CHARGEWIRE_TEST_REQUIRE_READ_ONLY=1` fails a run against a server without the capability
  instead of skipping.

### Changed

- `chargewire-duckdb`: a write that DuckDB refuses because the database is attached read-only
  (`--read-only`) or because the client's own transaction is `READ ONLY` now answers `403
  read_only`, as spec §11 has always said; it answered `400 sql_error` and `422
  execution_error`.
- CI: the C++ job fetches DuckDB's internal headers of the pinned commit
  (`cpp/scripts/duckdb-headers.sh`) next to DuckDB's release libraries.
- CI: the site's check of external links holds a link to a file of this repository on `main`
  to the checkout it builds, so a pull request that adds a file the site links (a new
  conformance test) can pass before it is merged; a path that is not in the tree still fails.

## [2.4.2] - 2026-11-13

### Changed (clarified)

- **An `update` result comes only with `succeeded`** (spec §6.1, §6.2). A statement that
  returns no rows gets its result and its terminal state in one step: a server MUST NOT send a
  statement document that says `queued` or `running` with an `update` result, on any path
  (the answer to a submit or a prepared execution, a status request, a cancel's answer, an
  idempotent replay), and the streamed answer of a statement without rows is the finished
  statement's. The text did not say which state that document is in. Clients need no change:
  one that reads `state` no longer meets a `running` it has to poll past.
- **A cancellation that comes after the work is done changes nothing** (spec §6.8). A statement
  that returns no rows and whose change the engine had made when a cancel, a session cancel or
  its timeout reached it is `succeeded` with its `update` result; a server MUST NOT end it
  `cancelled`.

### Fixed

- C++ SDK: a statement without rows could answer `"state": "running"` together with its final
  result, `{"state": "running", "result": {"kind": "update", "rows_affected": 1}}`
  ([gizmodata/hardcharger#42](https://github.com/gizmodata/hardcharger/issues/42)). Since the
  first release the SDK set such a statement's result, then read the session's options and
  transaction, then set its state; a streamed submit (`Accept: application/vnd.apache.arrow.stream`)
  or a streamed prepared execution is answered at the result, and a status request, a cancel or
  an idempotent replay could read the statement in between. With a server built on the SDK
  (Hardcharger 2.12.0) held to one CPU nearly every streamed `INSERT`, `CREATE TABLE ... AS`,
  `SET`, `BEGIN` and `COMMIT` answered so, with four about 1 in 700. A driver that reads
  `state` then polled a statement that was over: one more request per statement (measured with
  Hardcharger's Python ADBC driver 2.5.0: 3 requests for an `INSERT` instead of 2). The result
  and the state are now set in one step,
  after the session shows what the statement did (spec §5.2), so the answer comes no later
  than before.
- C++ SDK: a cancel, a session cancel or a timeout that arrived in that same window, after
  the engine had done a statement's work, ended the statement `cancelled` (with the
  `statement_cancelled` or `statement_timeout` error), although its change was made and its
  streamed answer had already reported `rows_affected`; the `cancelled` document also still
  carried the `update` result, where a cancelled statement's result is `null` (spec §6.2). Such
  a statement now ends `succeeded`: a cancellation that is too late to stop the work is a
  no-op, as for a statement that has finished. A cancellation that reaches the engine while it
  works stops it as before.

### Added

- Conformance: `test_an_update_result_comes_only_with_succeeded` runs `CREATE TABLE ... AS`,
  `INSERT`, `SET`, `BEGIN` and `COMMIT` on the streamed path 100 times each, with a streamed
  prepared execution, a `respond-async` submit read to its end and an idempotent replay, and
  `test_statement_without_rows_reports_rows_affected` now checks the streamed answer's `state`.
  A server built on the C++ SDK before this release fails them now and then (nearly always on
  one CPU).
- C++ tests: `chargewire-sdk-tests` and the new `chargewire-duckdb-tests` hold the engine thread
  right after a statement's work and read the statement over every path, and send a cancel, a
  session cancel and a timeout there (`cpp/tests/update_outcome.hpp`); CI runs both.

## [2.4.1] - 2026-11-07

### Changed (clarified)

- **Lazy connect: session options and transaction calls before the first request are not work**
  (spec §11.2), as the ADBC (2.2.4) and JDBC (2.2.6) drivers already do. Setting session options
  (`catalog`, `schema`, `autocommit`, a product's session settings or tags) before the first
  request that does work is kept and sent with the session's creation, or set right after it and
  before that request; an option the server refuses fails that first request. A commit or
  rollback before it has nothing to end and sends nothing. The work that signs in is a statement,
  metadata or an ingest. A client decides laziness for each connection, from the discovery
  document it reads as that connection connects, never once for a process or a pool.
- C++ client: on a lazily connected session, `Session::SetOptions` before the first request that
  does work keeps the options for the session's creation (and answers with the options kept),
  and `Session::Commit` and `Session::Rollback` send nothing; in 2.4.0 each of them signed in
  and created the session. Each `Client` already read discovery itself.

## [2.4.0] - 2026-11-07

### Added

- **Lazy connect to a stopped server** (spec §3.1, §11.2). The discovery document gets an
  optional, open `state`: a stand-in answering for a stopped server sends `"stopped"` (and
  SHOULD), and a server never sends it. A client that sees it when it connects SHOULD connect
  lazily: no sign-in and no session until the first request that does work, connection checks
  and closes sending nothing before that, and a wrong credential reported by that first
  request. A connection pool that opens connections on a timer then no longer starts a stopped
  server for nobody. Additive: a client that doesn't know `state` signs in as before.
  `spec/openapi.yaml` describes `state`, and the conformance suite checks that a server doesn't
  send it.
- C++ client: lazy connect, with `ConnectOptions::connect_lazily_when_stopped` (off by default):
  the sign-ins and `Client::CreateSession` send nothing after the one discovery request when the
  server is stopped, and the session's first request that does work signs in and creates it.
  `Discovery::state` reports the discovery document's `state`. The client also reads its
  capabilities from the discovery document it fetched to check the protocol's spelling,
  instead of asking for it a second time.

- C++ client: `Client::current_access_token()` reads the current access token as it is, never
  renewed and without sending anything.

### Changed

- CI builds the C++ SDK and client on Linux (GCC 14) and runs `chargewire-client-tests` and
  `chargewire-sdk-tests` on every pull request and push to main that touches `cpp/`
  (`.github/workflows/cpp.yml`). The site's `check` now reports on every pull request, and runs
  its steps only when the pull request touches what the site is made from.

### Fixed

- **C++ client: closes and cancels never sign in.** The client renews a password or
  client-certificate sign-in shortly before its token expires, on whatever request comes next,
  and that included requests that end or stop something. Closing a session, a prepared
  statement or a statement, aborting an ingest, or cancelling late in a token's life signed in
  just to close: on a server that was stopped and wakes on a sign-in (§11.2), that started it
  again for nobody, or undid a person's Stop. These requests now carry the token the client
  has: `Session::Close`, `PreparedStatement::Close`, `Session::DeleteStatement`, an ingest's
  abort, `Session::CancelRunning`, `Session::CancelStatement` and the cancel sent when a split
  result is closed early (and the destructors that close). Requests that do work renew as before.
- **C++ client: closes give up within seconds on a server that is resuming.**
  `PreparedStatement::Close`, `Session::DeleteStatement` and an ingest's abort retried
  `server_resuming` for up to `resume_timeout` (10 minutes by default); like `Session::Close`
  they now give up after 3 s, and `Session::CancelStatement` after 5 s.
- **C++ client: a 401 or 404 on a close counts as closed.** `PreparedStatement::Close` threw on a
  401 (a token that no longer stands), and `Session::DeleteStatement` on a 401 or a 404 (already
  gone); nothing is left open in either case, so both now return.

## [2.3.0] - 2026-11-06

### Added

- C++ statement progress observers, with bounded observation while Arrow results stream. Observer failures cannot fail queries.
- Reload replaced TLS certificate, key and client CA files for new connections without a restart.

### Fixed

- Reuse idle C++ client connections while retaining the auto-resume policy; discovery and health use separate transports.
- Read Arrow streams into full-size buffers and enlarge socket buffers for efficient transfers.

## [2.2.3] - 2026-11-05

### Fixed

- **A missing catalog or schema set in a transaction no longer aborts it.** Setting the session's
  `catalog` or `schema` option runs `USE`, and in a transaction a `USE` that failed aborted the
  transaction: a mistyped option threw away the work in it, and the answer was a 422 "transaction
  is aborted" that didn't say which catalog was missing. In a transaction the DuckDB backend now
  checks that it exists first and reports a missing one as that option's `invalid_option_value`
  (spec §5.2), as outside a transaction; the transaction stays open. A conformance test covers it.

## [2.2.2] - 2026-11-05

### Fixed

- **The C++ client connects over TLS to a fully qualified host name.** A host written with its
  final dot (`db.example.com.`) names the same host, but certificates and SNI carry names without
  it (RFC 6066 §3); the client sent the dotted name, so every such connection failed with
  "certificate verify failed". It now uses the name without the final dot for SNI and the
  certificate check. A live TLS test connects to `localhost.`.
- **Builds survive a download outage.** The Boost and GoogleTest archives are fetched with retries
  and checked against a pinned SHA-256 (a release build had failed on GitHub answering 504).

## [2.2.1] - 2026-11-05

### Fixed

- **The session shows what a statement did to its transaction as soon as the statement is
  answered.** A statement without rows on the streamed path (`Accept: Arrow`) is answered as soon
  as its outcome is known (spec §6.1), but the SDK read the session's transaction (and options) into
  the session document only afterwards, so a client reading the session at once could see `BEGIN`
  still `"none"` and `COMMIT` still `"open"`. A client that decides from that read whether a lost
  session's statement may run again (§5.7) could then run it alone after a `BEGIN`; the Hardcharger
  CLI did on a busy CI runner. The session is now updated before the outcome is set. A conformance
  test reads the session right after streamed `BEGIN` and `COMMIT`, 200 times. Clients should still
  not trust a `"none"` read right after a statement that can open a transaction, for servers before
  2.2.1. The protocol is unchanged.
- The site's `package-lock.json` is 2.1.0's again with only the package's own version changed: the
  2.2.0 version bump had rewritten five unrelated dependency versions (fixed on main the same day).

## [2.2.0] - 2026-11-05

Protocol version 1 is unchanged: `server_resuming` is an addition (a new error code a
client that doesn't know it reports as it would any 503).

### Added

- **`server_resuming` (spec §11.2): a server that was stopped and is starting again.** A
  server (or a stand-in answering at its address while it is stopped, such as a hosting
  service's auto-resume) answers any request but discovery and health with `503`, code
  `server_resuming`, an integer `Retry-After` and a detail such as "the server is resuming;
  retry after 5 s". The request had no effect, so a client sends the same request again,
  the sign-in included. An answer may be held up to 25 s, so a client's request timeout,
  sign-in included, must be at least 30 s. Clients wait `Retry-After` (3 s when it is
  missing, at least 1 s and at most 60 s) and repeat until a resume deadline, 600 s by default (0: no
  retry), then report the error with its detail. The OpenAPI document requires the code's
  `503`; the conformance suite holds every `server_resuming` answer it receives to a `503`
  with an integer `Retry-After`, never to discovery or health.
- C++ client: sends a request again while the server answers `server_resuming` (spec §11.2),
  every request but discovery and health, the sign-in included, waiting `Retry-After` each
  time (3 s without one, at least 1 s, at most 60 s), until `ConnectOptions::resume_timeout` (600 s by
  default; 0: no retry) and, for a request with a time limit of its own (closing a session,
  a cancel), that limit; then the call throws the `server_resuming` error with the server's
  detail and how long it waited. A request whose body streams (an ingest, Arrow parameters)
  is not sent again (its body is spent): the error is thrown at once. Any other `503` is
  thrown as before. `connect_timeout` bounds the TCP connection and TLS handshake only, as
  it did, so a sign-in held 25 s is answered. Tests: `tests/resuming_test.cc`, against a
  stub server.
- C++ client: `ConnectOptions::on_resuming` hears a wait on a resuming server, at its start
  and about once a second after, with the attempt, the time left before the request is sent
  again, the time spent and the server's detail, so an application can show a countdown
  instead of looking frozen (the Hardcharger CLI does). Returning `false` stops the wait at
  once with the server's error, which is how an application's Ctrl-C reaches a wait of up to
  60 s. An exception it throws is ignored; without it, the client waits as before.

### Fixed

- The tables listing (`GET /chargewire/v1/metadata/tables`, spec §10) leaves out the engine's
  internal tables and views again, as `information_schema.tables` does. 2.1.0 built it from
  `duckdb_tables()` and `duckdb_views()` to name nested schemas by their path, without their
  `internal` filter, so every client's table browser listed DuckDB's own system catalog
  (`information_schema`, `pg_catalog` and the `duckdb_*` views). The protocol is unchanged.
- A session evicted as idle (`session_idle_timeout`, spec §5.7) while it held a transaction
  open is ended with `session_ended` and reason `idle_in_transaction`, so its owner's next
  request learns the transaction was rolled back. The sweep only removed it, so the next
  request got `session_not_found` and a client that replaces lost sessions could run its next
  statement alone in autocommit; since 2.1.0 the sweep also evicts a session whose client
  stopped polling a running statement, which made this more common. A session with no
  transaction open still gets `session_not_found`. The spec now says a client must not run a
  request again after `session_not_found` unless it knows no transaction was open
  (gizmodata/hardcharger#29).

## [2.1.0] - 2026-11-04

Protocol version 1 is unchanged: these are additions, and one change to when a session counts as
idle (§5.7) that a client which waits on or polls its statements does not notice.

### Changed

- **A running statement no longer keeps an idle session alive by itself (spec §5.7).** A
  request waiting on a statement (`Prefer: wait` on a submit or a status request), a read of a
  result, a bulk ingest in progress and an unexpired retained result keep a session, as before;
  a statement that runs with no request waiting on it or reading it does not. A client that is
  there polls its statement and is heard from within `idle_timeout_s`; one whose process was
  killed mid-write kept its session, and with it the write's open transaction, alive for as
  long as the statement ran (a 9-hour `MERGE` on a Hardcharger server, whose uncommitted
  transaction then blocked every later run until an administrator killed the session,
  gizmodata/hardcharger#26). When the idle sweep evicts such a session, the SDK cancels the
  statement (`cancel_reason: session_closed`) and the engine session's destruction rolls the
  transaction back. A client that polls a long statement less often than `idle_timeout_s`
  now loses its session; the SDK's default is 900 s.
- Metadata names a nested schema by its path (spec §10). An engine that nests schemas (DuckDB
  2.0's `CREATE SCHEMA sales.payroll`) lists it as `sales.payroll` in `db-schemas`, `tables`,
  `primary-keys`, `imported-keys`, `exported-keys`, `cross-reference` and the per-field
  `ARROW:FLIGHT:SQL:DB_SCHEMA_NAME`, a part quoted when it contains a dot or a double quote, and
  the schema filters match that text. Before, the reference server listed a nested schema by its
  leaf name alone (two schemas called `payroll`, with no way to tell `sales.payroll` from
  `hr.payroll`, or either from a top-level schema named `"sales.payroll"`). Top-level schemas
  without a dot or quote in their name are listed as before.

### Added

- **An idle-in-transaction timeout (spec §5.7), like PostgreSQL's
  `idle_in_transaction_session_timeout`.** `ServerOptions::idle_in_transaction_timeout` (0, off,
  by default; the reference server's `--idle-in-transaction-timeout-seconds`) ends a session that
  holds a transaction open with nothing running and no request for that long, rolling the
  transaction back; the session's next request gets `session_ended` with the new reason
  `idle_in_transaction` (§5.6, `chargewire::reason::kIdleInTransaction`). An engine sets it per
  session with `EngineSession::IdleInTransactionTimeout()` (nullopt: the server's). The session
  document carries the session's limit as `idle_in_transaction_timeout_s`.
- `EngineSession::Ending(reason)`: the SDK tells the engine why it is destroying a session it
  ended itself (`"idle"`, `"idle_in_transaction"`) right before destroying it, so an engine's
  session log can record it.
- C++ SDK: `ServerOptions::app_endpoints`, an application's own HTTP endpoints beside the
  protocol's on the same listener (the same origin, TLS certificate and tokens): each is a path
  prefix outside `/chargewire` whose handler runs as a coroutine with the request body streamed
  (`AppBody`, never read whole) and an answer that may stream too (`AppResponse::stream`,
  `AppBodyWriter`). A bearer token on such a request is validated as the protocol validates it
  (`AppRequest::principal`), and `AppEndpoint::requires_token` refuses a request without one. A
  CORS preflight stays the server's; the plain handler (GET and HEAD, whole) comes after.
  Hardcharger's web UI relays other servers through one. Test: `tests/app_endpoint_test.cc`.

## [2.0.2] - 2026-11-03

### Changed

- The C++ SDK builds with Arrow C++ 26.0.1 (`cpp/scripts/build-arrow.sh`), Arrow's patch release
  of 2026-11-03, instead of 26.0.0. Among its fixes, reading an invalid map array from an IPC
  stream no longer crashes (apache/arrow GH-54936), and MSVC builds no longer define `__SSE2__`
  globally (GH-51690). Arrow's bundled zstd, LZ4, uriparser and xsimd are unchanged. The
  conformance suite needs pyarrow 26.0.1 or later. The protocol is unchanged (protocol version
  1); the specification changes only its version number.

## [2.0.1] - 2026-10-29

### Fixed

- One version number everywhere. The specification, its OpenAPI document (`info.version`), the
  spec site and the reference server's discovery example still said 1.0.2 after the 2.0.0 release,
  so servers that report the specification's version (Hardcharger's startup banner and
  `versions.json`) showed Chargewire 1.0.2 next to Chargewire 2.0.0 releases. They now say 2.0.1,
  as this changelog's rule has it: the specification's version is the repository's. Protocol
  version 1, the `/chargewire/v1` in every path, is unchanged, and the versioning page now says how
  the two relate.
- The reference server reports the SDK's version from the build instead of a literal that a
  release had to remember to change.

The protocol is renamed Chargewire. Protocol version 1 is unchanged apart from the name: a server
answers clients written for 1.x in their own spelling, and the C++ client talks to servers from
before the rename.

### Changed

- The protocol is now named Chargewire: its paths (`/chargewire`, `/chargewire/v1/...`),
  headers (`Chargewire-*`), error types (`urn:chargewire:error:*`), the SDK's C++
  namespaces, headers and libraries, and the reference server (`chargewire-duckdb`).
  Servers keep answering clients released before the rename, in the spelling they use,
  so those clients need no change; their own test suites pass against this server. The
  C++ client also works with servers from before the rename: when a server has no
  discovery document at `/chargewire` but a pre-rename one, the client speaks that
  server's spelling. It still accepts a base path written for those servers.

### Fixed

- An engine can log how long a cancelled statement ran from the instant its timeout counts
  from. `EngineSession::SetStatementSubmitted()` tells it when the server accepted the
  statement, right before `Execute()` and `ExecutePrepared()`, as `SetStatementId()` tells
  it the id. An engine that started its own clock only when it took the statement up
  undercounted by the time the statement waited for the session's engine thread, so a
  statement its 1 s timeout stopped could log less than 1 s. The method has a default
  that ignores the time, so existing backends need no change.
- Bound Arrow ingest IPC messages and expanded compressed buffers before allocation.
  `max_ingest_message_bytes` defaults to 64 MiB per message and applies to ordinary
  ingest, every partitioned-ingest part, dictionaries and Arrow prepared parameters.
  Oversized input returns HTTP 413 `payload_too_large`; later-part failures abort
  the ingest without committing previously accepted parts.

## [1.0.2] - 2026-10-26

A patch release: bulk ingest into an existing table binds columns by name. Protocol version 1
is unchanged; a client written for 1.0.0 works as before.

### Fixed

- Bulk ingest (§8.1): an upload into an existing table (`append`, or `create_append` when the
  table exists) binds its columns to the table's by name, whatever their order in the stream;
  a column the upload omits takes its default, and a column the table lacks is refused with
  `400` `sql_error`, nothing written. The reference server ran `INSERT INTO … SELECT * FROM
  chargewire_upload()`, so DuckDB bound by position: two columns of one type uploaded the other way
  round were stored crosswise with no error, differently typed ones failed on a cast, and a
  table column could not be left out. Found by a Hardcharger customer whose uploads did not
  follow table order. The spec now states the mapping; conformance has five tests for it
  (`test_ingest.py`), four of which fail on a 1.0.1 server.

## [1.0.1] - 2026-10-20

A patch release: fixes and additions to the C++ SDK, a clarification of §9.2 and §5.7, and
DuckDB 2.0.0 under the reference server. Protocol version 1 is unchanged; a client written for
1.0.0 works as before.

### Security

- **Handles belong to a principal's authority, not only its name** (§9.2). The C++ SDK
  bound a session (and its statements, prepared statements, ingests and retained results)
  to its owner's user name, so any token of that name (a readonly or scoped token of the
  user, one with catalog limits, one from another identity provider) could use a session a
  stronger token of the user had opened, with that token's privileges, by naming its id.
  `Principal` has a new `authority_key`, an opaque value the backend computes from what
  decides the principal's authority, and `Principal::SameIdentity` compares the name and
  it: a token of the same name with another authority gets `404` `session_not_found` on
  every route, like any other principal. Idempotency keys (§6.7) are scoped the same way.
  A backend that leaves `authority_key` empty keeps handles by name, as before; one whose
  credentials can carry different authority for one name must set it (see
  `backend.hpp`). §9.2 now says that a principal is its identity and its authority. Tests:
  `cpp/tests/session_authority_test.cc` (every route, the same authority's new token, an
  unset key, idempotency) and `cpp/tests/sessions_test.cc`.

### Added

- Site: ready for the public launch at `chargewire.gizmodata.com`. One switch, `DOCS_GA`
  (`site/README.md`, "Private preview and GA"), chooses between the private preview and the
  public site: with it there is no preview banner or `noindex`, the build sits at the custom
  domain, and lychee checks `github.com/gizmodata/` links. `site/public/CNAME` names the domain,
  whose DNS points at GitHub Pages. `site.yml` reads the repository variable `DOCS_GA`
  (`DOCS_INDEXABLE` is gone), takes it as the `ga` input of a run started by hand, builds the
  public site on every run and fails if anything of the preview is left in it
  (`site/scripts/check_ga_build.py`). The README's GA checklist has the flip-day steps.

- **C++ SDK: `ServerOptions::trusted_proxies`**, the reverse proxies whose forwarding headers
  name the client (`IpNetwork` blocks, from `ParseIpNetwork("10.0.0.0/8")`, `"fd00::/8"` or a
  bare address; it throws `std::invalid_argument` naming a bad one). When a request's TCP peer
  is in one, its client address is the rightmost `X-Forwarded-For` hop that is not itself a
  trusted proxy (all trusted: the leftmost), or, without `X-Forwarded-For`, the same walk
  over RFC 7239 `Forwarded: for=` (quoted values, `"[v6]:port"`). `X-Forwarded-For` wins
  because the common proxies append to it and pass a client's `Forwarded` on. An unknown,
  obfuscated or malformed hop leaves the TCP peer. Resolved per request (a proxy's
  connection carries many clients). The address feeds `SecurityEvent::peer`,
  `SessionActivity::client_address` and the per-address bound on browser sign-ins, never
  authentication or TLS; the connection's own address is in the new
  `SecurityEvent::proxy` and `SessionActivity::proxy_address` when it differs. Default:
  empty, no proxy trusted. Tests: `cpp/tests/forwarded_test.cc`.

### Changed

- **C++ SDK: an IPv6 peer is written `[2001:db8::7]:5000`** in `SecurityEvent::peer` and
  `SessionActivity::client_address` (it was `2001:db8::7:5000`, ambiguous with an address
  without a port). A forwarded address has no port: `203.0.113.9`, `[2001:db8::7]`.
- **DuckDB 2.0.0.** The reference server and the SDK's DuckDB backend build against DuckDB's
  2.0.0 release commit, `d54cbbe3df` on DuckDB's release branch `v2.0-cyanoptera`, which
  DuckDB's own v2.0.0 build was made from (was `ffe0b8b7a2`, v2.0.0-alpha48624, 94 commits
  earlier). It reports `v2.0.0` (`PRAGMA version`), so `INSTALL` fetches the extensions
  DuckDB publishes for v2.0.0. Between the two, DuckDB marked its whole v2 C API (`duckdb_v2.h`)
  unstable: the header compiles none of it unless `DUCKDB_V2_API_ALLOW_UNSTABLE` is 1. The
  `chargewire_duckdb` CMake target now defines it for everything that links it; a project that
  includes `duckdb_v2.h` without that target defines it itself. Nothing else in the API the
  SDK uses changed shape (2.0.0 adds query-metrics functions).

### Fixed

- **Trusted-proxy address parsing is identical on Windows and Unix.** IPv4 addresses
  must be four decimal octets, including the suffix of an IPv4-mapped IPv6 address;
  abbreviated, octal and hexadecimal forms are refused. A bare network address cannot
  include a port. Windows' permissive system parser previously accepted some of these
  malformed inputs in proxy configuration and forwarding headers.
- **A slow read no longer loses its session** (§5.7). The SDK's idle sweep evicted a
  session whose statement had finished while the client was still reading its unretained
  result (up to `unretained_buffer_bytes` of it goes out after the statement finishes), and
  the stream ended without its end-of-stream marker. A read in progress now keeps its
  session alive, retained or not, and §5.7 says a request in progress counts until its
  response ends.

## [1.0.0] - 2026-10-19

The first stable version of the protocol. From here on version 1 changes only by addition
(spec §12). These shape fixes landed before the tag, so they are not additive changes over
the drafts; nobody depended on the drafts, so none has a fallback.

### Changed

- **Statuses say whose problem it is** (§11). `execution_error` (a statement that failed
  while running: a division by zero, a constraint, a conversion) is `422`, not `500`; the
  new `internal_error` (`500`) is for the server's own faults (DuckDB's internal and fatal
  errors, an exception that isn't a protocol error, a broken invariant). A statement's own
  outcome is never `5xx` and never `408`. `statement_cancelled` and `statement_timeout` are
  `409` (they were "—" in the spec and `500` in the SDK).
- **A statement cancelled by the time its submit is answered is an error response** (§6.1),
  as a failed one already was: `409` with the problem document's new `cancel_reason`
  member, and `Chargewire-Statement-Id` naming the statement (now on a failed statement's error
  response too). Before, the SDK answered `200`/`201` with a `cancelled` document. An
  engine that cancels a statement itself (`statement_cancelled` from the engine) leaves it
  `cancelled` with `cancel_reason: cancelled`, not `failed`.
- **Codes**: a forgotten statement is `statement_not_found` (§6.5 said `not_found`); a
  partition the result doesn't have is the new `partition_not_found`; `not_found` means no
  such endpoint only. `client_certificate_required` is `certificate_required`, the name of
  the TLS alert it stands for. Codes a client makes up for its own failures begin with
  `client_`, which servers never send; the C++ client's are `client_protocol_error`,
  `client_connection_failed`, `client_tls_failed`, `client_session_closed`,
  `client_invalid_argument`, and `client_http_<status>` for an error answer that carries no
  problem document.
- **Open enumerations** (§12): clients accept unknown values of every enumerated field (an
  unknown statement or ingest `state` is not terminal, an unknown `reason` or
  `cancel_reason` is generic), and a request field, header or value that asks for new
  behaviour comes with a capability.
- **Capabilities** (§3.1): a table of them, with what each gates. Result retention is core
  (a server may still decline to retain, and says so in `retained`), so `result_retention`
  is gone; `partitioned_results` is gone, and partitions on other servers are the new
  `result_locations`: a partition's `location` is `null` unless the client sent
  `Chargewire-Result-Locations: remote`. `mtls_identity` is in the example. Discovery has no
  `draft` field.
- **Names for extensions** (§2.7): the protocol's capabilities, session options,
  `server-info` keys, codes and reasons are unprefixed; an implementation's own take its
  prefix. chargewire-duckdb's session option is `duckdb_arrow_lossless_conversion` (was
  `arrow_lossless_conversion`) and its `server-info` key `duckdb_version` (was `engine` and
  `engine_version`).
- **`server-info`** (§10): the naming rule is exact (drop a leading `FLIGHT_SQL_`, then lower
  case), values take their `SqlInfo` type's JSON type, and the version 1 keys are a table
  (`server_name`, `server_version`, `server_arrow_version`, `server_read_only`,
  `sql_identifier_quote_char`, `sql_transactions_supported`). `protocol` and
  `protocol_version` are gone (discovery has them). chargewire-duckdb adds `server_read_only`.
- Partitioned ingest's commit body is `{"part_count": n}` (was `{"parts": n}`, which the
  ingest document uses for its array of parts).
- `session_ended`'s MUST (§5.6) is for the token-related reasons only: after `killed` a
  client may open a new session with the token it has.
- After `invalid_token` with `token_revoked`, `credentials_changed` or `principal_dropped`,
  a client doesn't sign in again on its own (§4.2); it may once without a reason, after
  `token_expired`, or with a reason it doesn't know.
- `problem.title` is a human-readable summary of the code ("Permission denied"); the SDK
  sent the code.
- The spec names no implementation: its examples are generic.

### Added

- **An OpenAPI 3.1 description of the protocol** (`spec/openapi.yaml`): every endpoint of
  version 1 with its parameters, headers, request and response schemas, the problem
  document, and Arrow bodies as `application/vnd.apache.arrow.stream` binary; HTTP bearer
  authentication (`bearerAuth`) everywhere except discovery, health, sign-in and the document
  itself. The specification stays the definition. `spec/scripts/lint-openapi.sh` lints it
  (Redocly CLI 2.57.0's recommended rules, with no warnings, and openapi-spec-validator).
- **Servers can serve it** (spec §3.3, optional capability `openapi`): `GET
  /chargewire/v1/openapi.json` answers the document as JSON without authentication, cacheable
  (`Cache-Control` with `max-age`, `ETag`, `304` on `If-None-Match`); discovery lists the
  capability and the path in its new `links` member (`links.openapi`). Appendix B lists every
  endpoint of version 1, the list the OpenAPI document must match.
- **The SDK serves it**, so `chargewire-duckdb` and every server on `libchargewire` do: the build
  converts `spec/openapi.yaml` to JSON with a small host tool (`cpp/tools/openapi_json.cc`, a
  strict YAML subset that refuses anything it would not read as PyYAML does) and compiles it
  in, so nothing reads YAML at run time. `GET /chargewire/v1/openapi.json` answers it with
  `Cache-Control: public, max-age=3600` and an `ETag`; discovery lists `openapi` and
  `links.openapi`. Unit tests in `cpp/tests/openapi_test.cc`.
- **The conformance suite holds every response to the OpenAPI document**
  (`conformance/tests/openapi_check.py`): status, content type, required headers and the
  JSON body's schema, on every request of every test, so a server and the document can't
  drift apart unnoticed (responses of all 38 operations are checked in a run against
  `chargewire-duckdb`). `test_openapi.py` checks the document against Appendix B and the served
  copy against the published one, and shows the check rejects real responses broken on
  purpose.
- Browser sign-in in the protocol (spec §4.3, capability `oauth_browser`), complete: a
  client creates a flow (`POST /chargewire/v1/auth/oauth/flows`, optional `return_to`) and gets
  `flow_id`, `poll_secret`, `authorize_url`, `poll_interval_s` and `expires_at`; the identity
  provider sends the browser to the server's callback (`GET /chargewire/v1/auth/oauth/callback`, the
  redirect URI operators register); the client collects the server's own access token once by
  polling `POST /chargewire/v1/auth/oauth/flows/{flow_id}` with `{"poll_secret"}` in the body
  (`pending`, `complete`, `failed` with `error.code` `access_denied`, `invalid_credentials` or
  `identity_provider_error`; then `404 flow_not_found`, which a wrong secret also gets). The
  poll secret is never in a URL. Clients in a browser pass a `return_to` path on the server's
  own origin and are sent back to it with the flow id in the URL fragment
  (`#chargewire_oauth_flow=…`); anything else (absolute URLs, `//host`, backslashes, fragments,
  whitespace, non-ASCII) is `400 invalid_return_to`. The server uses `state`, PKCE (S256) and
  an OpenID Connect `nonce` with the provider; flows are bounded (`429 rate_limited` with
  `Retry-After`), expire and are single-use; every answer is `Cache-Control: no-store`, and the
  callback page runs no script (CSP `default-src 'none'`), sends no Referer and can't be framed.
  Discovery describes it in `auth.oauth_browser` (`{"provider": "<name>"}`), and §9.7 lists the
  security rules, phishing by a forwarded authorize URL included. New error codes
  `flow_not_found` (404) and `invalid_return_to` (400). It replaces a separate sign-in port.
- SDK: `BrowserSignInProvider` (`ServerOptions::browser_sign_in`): a server supplies the
  identity provider's authorize URL and the code exchange; the SDK keeps the flows (ids,
  poll secrets as digests compared in constant time, state, PKCE verifiers, nonces, expiry,
  bounds in all and per client address: `max_browser_sign_ins`,
  `max_browser_sign_ins_per_address`, `browser_sign_in_lifetime`), serves the endpoints and
  the callback, applies identity match (§4.4) when the token is collected, and issues the
  token (`auth_method` `oauth_browser`, never certificate-bound). `StatePrefix()` and
  `PublicOrigin()` let a proxy on another origin route the provider's redirects to the server.
- Client library: `Client::StartBrowserSignIn`, `PollBrowserSignIn`, `SignInWithBrowser` and
  `BrowserSignInProviderName`; `PostForm` beside `GetJson`.
- `chargewire-duckdb`: browser sign-in with an OpenID Connect provider (`--oauth-issuer`,
  `--oauth-client-id`, `--oauth-identities`, `--oauth-scopes`, `--oauth-base-url`,
  `--oauth-redirect-uri`, `--oauth-provider-name`, `--oauth-max-flows`; the client secret from
  `CHARGEWIRE_DUCKDB_OAUTH_CLIENT_SECRET`).
- Conformance: `test_oauth_browser.py` (marker `oauth`; 34 tests) against a mock OpenID
  Connect provider (`idp.py`) that checks PKCE, redirect URIs and single-use codes: discovery,
  a whole flow and its token, the authorize URL (state, PKCE, nonce, no secret), the poll
  secret required (wrong, missing, in the URL or a header), single-use flows and callbacks,
  unknown states, callback headers and escaping, refusals at the provider, unauthorized users,
  a foreign nonce, `return_to` redirects (fragment only, on failure too) and 17 rejected
  `return_to` values, the bound on pending flows, and `not_implemented` without the
  capability. The server flags are a template (`CHARGEWIRE_TEST_SERVER_OAUTH_ARGS`). With the
  secret check removed the secret test fails, and with `return_to` unchecked 17 tests fail.
- Spec: `Chargewire-Query-Tag` defined (§2.5): an ASCII JSON object of at most 4,096 bytes that a
  server may record with the statement or ingest. The SDK refuses a malformed one (`400`)
  and hands it to `EngineSession::SetQueryTag()` around each statement, prepared execution
  and ingest (for a partitioned ingest, the opening request's).
- Spec: the statement document's fields as a table (`finished_at`, and a `rows` result while
  the statement runs), the ingest document's (`rows_ingested`), `PATCH` of a session (`200`,
  every option and `errors`), a bad option failing `POST /sessions`, `Retry-After` as
  delta-seconds only, split-result headers that MUST both be present for more than one
  partition, and `Chargewire-` header names kept for the protocol.
- Spec §6.5: expiry applies to reads that start after it; a server MUST deliver a read
  already under way when its result expires in full, end-of-stream marker included
  (deleting the statement or ending its session may still cut it, §6.6). Conformance:
  `test_a_read_under_way_when_its_result_expires_is_delivered_in_full` (chargewire-duckdb's new
  `--result-retention-seconds`; it fails on a server without the SDK fix above).
- Spec: Appendix A is now "Possible future additions" (upload resumption, result
  statistics, push notification, forwarded client certificates, per-partition tokens), each
  additive behind a capability.
- SDK: `Backend::Capabilities()` (`prepared_statements`, `transactions`, `ingest`): discovery
  lists only what the backend has, `sql_transactions_supported` follows it, and the
  endpoints of a missing feature answer `not_implemented`. The default is none.
- SDK: `CodeTitle()`, `ErrorCode::kInternalError`, `kPartitionNotFound`,
  `Error::Cancelled()` and `Error::cancel_reason()`.
- chargewire-duckdb: `--health-check-query SQL`; a health check that hangs is interrupted after
  10 s, and a probe that comes while one runs fails at once instead of queueing.
- C++ client: `User-Agent: chargewire-client-cpp/1.0.0` (the version from CMake), and
  `cancel_reason` read from problem documents.
- Conformance (266 tests with browser sign-in's): another principal's session, statement, retained result,
  prepared statement and ingest are `404 session_not_found` (and its ids `*_not_found` in
  one's own session), with the owner's twin; a forwarded client-certificate header is no
  certificate; unknown request fields are ignored; ids are long random strings; query tags;
  one signal drains (new work `503 server_draining` with `Retry-After`, running work
  finishes, what remains at the end of the grace period is cut); health answers in bounded
  time while its query hangs; metadata follows authorization and a prepared statement is
  authorized at each execution (on a server with privileges, `CHARGEWIRE_TEST_AUTHZ_*`);
  `PATCH` and create of a session; the statement document while running and finished;
  cancelled-at-submit answers; `Cache-Control: no-store` on every result response; status-only
  checks now assert codes; every problem's `title` is for people.
  `conformance/README.md` lists the MUSTs it doesn't test yet.
- **SDK: `EngineSession::SetStatementId()`** tells the engine the id the client holds for
  what it is about to run: the statement's `q_…` around `Execute()` and
  `ExecutePrepared()`, the prepared statement's `p_…` around `Prepare()` (the SDK now
  chooses that id before preparing). An engine that records statements (a query history,
  instrumentation, logs) keys them by the ids clients see in `Chargewire-Statement-Id`, errors
  and prepare answers. `chargewire::NewId(prefix)` makes ids in the SDK's shape (§2.3) for an
  engine's own kinds.
- **The protocol's site** (`site/`, Astro Starlight; future address `chargewire.gizmodata.com`,
  a private GitHub Pages preview until launch): the specification, generated from
  `spec/chargewire.md` with every "§" linked; eleven flows (sign-in by password, token exchange
  and browser, sessions and transactions, the streamed and submit/long-poll/fetch paths,
  retention and resumption, partitioned results, prepared statements, single and partitioned
  ingest, cancel and close, errors mid-stream, graceful shutdown), each with sequence diagrams
  rendered at build time to light and dark SVG and `curl` commands that
  `site/scripts/verify_examples.py` runs against the reference server (60 examples); the
  OpenAPI reference in Swagger UI 5.33.3, bundled, with "Try it out" against a server of the
  reader's choosing; the endpoint list; the conformance page, generated from the suite; the
  implementations; and versioning. `.github/workflows/site.yml` checks the generated pages
  and diagrams, lints the OpenAPI document, builds (failing on broken internal links), checks
  external links with lychee, and deploys to GitHub Pages on pushes to `main`.

### Added (before the 1.0.0 shape fixes)

- The SDK's view of its sessions, for an engine's own SQL (Hardcharger's
  `hardcharger_active_connections()`, `hardcharger_cancel()`, `KILL SESSION`):
  `Server::Sessions()` describes each session as the transport sees it (the latest
  request's address, User-Agent, TLS version and client certificate, the identity that
  certificate maps to, whether the token is bound, the statement it works on and its state,
  submit and start times, partitions, open result streams, ingest bodies arriving, retained
  results and their rows, and why a cancelled statement is unwinding).
  `Server::CancelSession(id, reason)` stops a session's work and keeps the session: its
  statements end cancelled with `cancel_reason` `cancelled` or `killed` (spec §6.2, which
  gains `cancelled`), its result readers get an incomplete stream (§6.6), its open
  partitioned ingests and its ingest bodies still arriving are aborted (nothing written).
  `Server::EndSession(id, error)` ends one: every request naming it, by its owner, gets that
  error at once (`session_ended`, §5.6), nothing new starts in it, and once its running work
  has stopped (it cancels nothing itself) its results are freed and its engine session
  destroyed, on its strand; the registry remembers why for its owner (for at least 15
  minutes, or the idle timeout), and a DELETE of it answers 204.
  `EngineSession::Cancel(reason)` (default: `Interrupt()`) is how the SDK interrupts an
  engine for a cancelled statement, with the cancel_reason, so an engine can record why its
  work stopped.

- The session's transaction (spec §5.2): the session document carries `transaction`,
  `none`, `open` or `aborted`, so a client shows whether a transaction is open, and
  whether a failed or cancelled statement has left it needing a rollback, without
  tracking `BEGIN` and `COMMIT` itself (which it can't do for SQL it doesn't parse, nor for
  errors an engine forgives). `aborted` is what the engine does: DuckDB keeps a
  transaction usable after a syntax error, so the reference server reports `open` there.
  The SDK's `EngineSession::Transaction()` (default `kNone`) is read on the engine thread
  after every statement, ingest, option change, commit and rollback, before the statement
  ends, so a client that reads the session once its result is done sees what it did. The
  DuckDB backend follows `BEGIN`/`START` and `COMMIT`/`END`/`ROLLBACK`/`ABORT` by
  statement type and first keyword, and asks DuckDB whether an open transaction is
  aborted. Conformance: ten tests in `test_sessions.py` (each spelling of begin and end, a
  multi-statement request, an abort until `ROLLBACK`, what the engine reports after a
  syntax, catalog and conversion error and after a cancel, failures outside a
  transaction, and `autocommit` off across commits).
- LZ4_FRAME Arrow buffer compression (spec §8.2), capability `ipc_compression_lz4_frame`.
  `Chargewire-IPC-Compression` is now a list of codecs in the client's order of preference
  (`lz4_frame, zstd`): the server uses the first it supports, skipping names it doesn't
  know; `none`, or no codec it knows, means uncompressed. Each partition's request carries
  its own header. Inside a compressed stream a server may leave a buffer uncompressed
  (Arrow's length -1), and clients must read it. Conformance: both codecs listed;
  lz4_frame results (LZ4 frames present, zstd's absent, equal rows); the preference rules;
  incompressible and null columns under both codecs; each partition gets the codec its
  own request asked for; lz4 uploads, and a partitioned ingest whose parts use lz4, zstd
  and none. The five about results fail on a server without the change.
- Spec §6.10: a server SHOULD size a split result by the result's size, and may hold the
  first batches back, for a bounded time, to see it.

- Why a token stopped working (spec §4.2): when a server refuses a token it issued and
  verified (an expired one, or one it ended because the principal's credentials changed,
  the principal was dropped or disabled, or the token was revoked), the `invalid_token`
  problem document carries a `reason`: `token_expired`, `token_revoked`,
  `credentials_changed` or `principal_dropped`. A token the server can't verify as its own
  gets none, so a reason never tells anyone but the token's holder about its principal.
  The SDK's `Error::InvalidToken(reason, detail)` sends it, and its default token store
  answers `token_expired` for its own tokens up to an hour after they expire (before, an
  expired token was as unknown as a forged one). `chargewire::session_ended_reason` is
  `chargewire::reason`, with `kTokenRevoked`. Conformance:
  `test_an_expired_token_is_refused_until_the_client_signs_in_again` now requires
  `invalid_token` with `reason` `token_expired`, also when creating a session, and no
  reason for the same token altered (it failed on both servers before);
  `test_requests_without_a_valid_token_are_refused` asserts no reason. The drivers read
  `reason` from every problem document already, so they report it unchanged.

- Spec §5.6: `session_ended` has a `token_revoked` reason (the session's token was
  revoked; `token_expired` is now only for a token that expired), and says how the reason
  reaches a client: the session's own token is usually ended with the session, so its next
  request gets `invalid_token` with the same reason first, and `session_ended` reaches a
  client that signed in again. It used to read as if `session_ended` came first.

- Client library: a TLS alert refusing the client certificate is reported as the refusal
  it stands for (spec §4.4), `certificate_revoked` or `client_certificate_required`
  (status 0), and any other TLS failure after the handshake as `tls_failed`; with TLS 1.3
  these alerts arrive on the first read, and were `connection_failed` ("could not
  connect"). The spec's §4.4 says clients should do this. Tests:
  `LiveTls.ARevokedClientCertificateIsReportedAsRevoked`, `LiveTls.MutualTls`.

- CORS with credentials (spec §9.5): the SDK answers an allowed origin, preflights
  included, with `Access-Control-Allow-Credentials: true` beside the origin itself (never
  `*`), so a page there can send requests with `credentials: "include"` and a browser
  presents the user's client certificate for the `client_certificate` grant. Other origins
  still get no CORS headers. Conformance: `test_http.py`'s `own_server` tests (an allowed
  origin's answers and preflight, another origin's), with `CHARGEWIRE_TEST_SERVER_CORS_FLAG`
  naming a server's own flag (Hardcharger: `--cors-origins`).

- SDK: `ServerOptions::plain_handler` lets an application answer GET and HEAD requests
  outside `/chargewire` on the main listener (Hardcharger serves its web UI at `/ui` with it), before
  the server's own 404, with the request's headers (`PlainRequest::Header`). A HEAD answer carries the GET's headers and Content-Length and no
  body. Paths are decided after decoding (`/%77arp`, `//chargewire` are the protocol's and never
  reach it), other methods never do, the health-only port never consults it, and CORS
  headers are added as to every answer. `chargewire-sdk-tests` covers it, over mutual TLS too.
- Mutual TLS that carries identity (spec §4.4, §9.6; capability `mtls_identity`): the
  `client_certificate` grant signs in with the connection's verified client certificate and
  no password. The identity is one configured part of the certificate (SAN e-mail by
  default, SAN URI such as a SPIFFE ID, or subject CN); none or several values, or control
  characters, are refused (`unknown_certificate_identity`). Its tokens are always bound to
  the certificate (RFC 8705 `x5t#S256`): every request with one, partition reads and
  keep-alive connections included, must come over a connection presenting that
  certificate (`certificate_mismatch`). New codes `client_certificate_required`,
  `certificate_revoked`, `certificate_identity_mismatch`.
  A session opened with a bound token keeps the binding: any later request on it needs a
  token bound to the same certificate (`certificate_mismatch`), even one of the same
  principal from a password sign-in; sessions of unbound tokens are unchanged.
- Certificate sign-in is opt-in: the `client_certificate` grant is offered only where the
  server enables it, and answered with `400` `unsupported_grant_type` elsewhere (client CAs
  alone only admit connections). chargewire-duckdb: `--mtls-certificate-sign-in`, with
  `--mtls-admin-identities`. CRLs are checked for every certificate of the chain
  (`X509_V_FLAG_CRL_CHECK_ALL`): a revoked intermediate revokes what it issued, and a CA
  without a CRL fails closed unless `TlsOptions::allow_missing_ca_crls`
  (`--mtls-crl-allow-missing-ca-crls`) lets a CA above the leaf go without. Open connections
  are verified again when a CRL passes its nextUpdate. Identities are printable ASCII from
  every source, and refused values are escaped in details and logs. A session's binding is
  exact: an unbound session takes only unbound tokens too. `ServerOptions::on_security_event`
  reports every certificate refusal (user, token id, thumbprint, peer address);
  `TokenService::Accepted` is told about a token only after every check passed.
- Second review: of several CRLs from one CA the newest is used (CRL Number, else
  thisUpdate), the others reported as superseded; a CRL naming a client CA must be signed by
  it; delta CRLs are refused (OpenSSL would ignore one silently without a Freshest CRL
  extension). A refused CRL file stops startup, and on a reload keeps the last good CRLs.
  SecurityEvents are rate-limited per source (address and certificate: ten a minute in full,
  then one summary with `SecurityEvent::suppressed`, in a bounded LRU), a connection is closed
  after five failed authentications, and a client certificate the handshake refuses is a
  SecurityEvent too (`client_certificate_refused`, with its thumbprint and subject).
- Third review: handshake refusals count against the client's address only (an IPv6
  address by its /64), never the unverified certificate it chose; every client-supplied
  field of a SecurityEvent (subject, detail, user, ...) is cut at 512 bytes, in the record
  and in what the limiter keeps. A CRL reload that failed (the CRL, or the server's key or CA
  mid-rotation) is tried again at the next look. A bound credential (a scoped token sent as
  a password) is exchanged only over its own certificate. URI identities match exactly,
  case included (`CertificateIdentitiesMatch`); e-mail and CN identities ignore ASCII case.
  `chargewire-sdk-tests`: the limiter's unit tests.
- SDK: `TlsOptions::require_client_certificate` (default true), `client_crl_file` (CRLs
  checked at the handshake, reloaded when the file changes, checked every
  `crl_check_interval`, default 5 s; open connections are re-checked at their next request),
  `client_identity_source`, `require_identity_match` (default off: a password or
  token_exchange sign-in over a certificate must be for its identity, decided before the
  password is checked), `on_crl_reload`. `Authenticator::AuthenticateCertificate`,
  `Principal::certificate_thumbprint`, `TokenService::BindsCertificates` (the grant is
  offered only with a token service that keeps the binding), `ClientCertificate`.
- chargewire-duckdb: `--mtls-require-client-cert`, `--mtls-crl-file`, `--mtls-identity-source`,
  `--mtls-admin-identities`, `--mtls-require-identity-match` (Hardcharger's names), and
  `--flag=value` for every flag.
- `libchargewire_client`: `Client::SignInWithClientCertificate()`, renewed before expiry like
  the password grant.
- Conformance: `test_mtls.py` (41 tests, marker `mtls`), with a PKI made by
  `cryptography`; `CHARGEWIRE_TEST_SERVER_MTLS_FLAG` names the server's client-CA flag.

- The C++ client library (`libchargewire_client`, `cpp/include/chargewire/client.hpp`):
  discovery and health, sign-in (password, renewed before its token expires; token
  exchange), sessions and their options, transactions, statements on the streamed path
  (rows read as they arrive, an incomplete stream reported with the statement's own
  error, spec §6.6) and on the status-document path (submit, long-poll, fetch, re-read a
  retained result), bind parameters, prepared statements (JSON or Arrow parameter
  batches), cancellation from another thread (the running statement, or the session's
  when its id isn't known yet), bulk ingest as one chunked Arrow stream, the metadata
  endpoints, TLS with the system's or given roots and host-name checks, and mutual TLS.
  Tested by `cpp/tests/client_test.cc`: unit tests and live tests against chargewire-duckdb.
- The server-info document carries `server_arrow_version` (Flight SQL's
  `FLIGHT_SQL_SERVER_ARROW_VERSION`).
- Partitioned results on one server (spec §6.10, capability `result_partitions`): a
  client sends `Chargewire-Result-Partitions: n` (and `Chargewire-Result-Order: any`) and reads the
  partitions at once over separate connections; `interleaved` partitions rebuild the
  result's order round robin. Without the header a result has one partition, as before.
  `ServerOptions::max_result_partitions` (default 32). Conformance: `test_partitions.py`.
- `libchargewire_client` reads split results: `StatementOptions::result_partitions` and
  `any_order` (sent to servers with `result_partitions`); every partition is read at
  once on its own connection and thread and merged into one `ResultReader` (round robin
  for interleaved results), and a failed partition fails the result with the statement's
  error. `StatementDocument::partition_order`.
- `CHARGEWIRE_STREAM_STATS=1`: the SDK logs each result stream's and statement's stage times.
- Partitioned ingest (spec §8.3, capability `partitioned_ingest`): one ingest opened
  with `POST …/ingests`, fed by up to 256 parts uploaded at once over separate
  connections, and committed atomically with `POST …/commit`; all or nothing (a failed
  or broken part fails the whole ingest), rows in no defined order, every part bound to
  the session and its principal, retried parts answered from their Idempotency-Key,
  and an idle ingest aborted after `ServerOptions::ingest_idle_timeout` (120 s). New
  error codes `ingest_not_found`, `ingest_incomplete`, `ingest_part_exists`,
  `ingest_expired`. The SDK reads every part through one `IngestBatches` reader, so the
  engine inserts from all parts in parallel in one transaction, with each part's body in
  a bounded queue. Conformance: `test_partitioned_ingest.py`.
- `libchargewire_client` sends a large upload as a partitioned ingest:
  `IngestOptions::parts` (default 8) on a server with `partitioned_ingest`, when the
  upload has two batches or more; `parts = 1` keeps one ordered stream. A failed part
  aborts the ingest (`DELETE`), so nothing is written.
- `session_ended` problems always carry `reason` (spec §5.6): `Error::SessionEnded()`
  and the `session_ended_reason` constants (`killed`, `credentials_changed`,
  `principal_dropped`, `token_expired`). Conformance tests for idle eviction and token
  expiry.

- Draft 0.1.0 of the protocol spec (`spec/chargewire.md`): discovery and health,
  token authentication (password, token exchange, browser sign-in), sessions,
  transactions, statements with a one-round-trip streamed path and an async
  submit / poll / fetch path, resumable retained results, partitioned results,
  idempotent submission, cancellation and timeouts, prepared statements with Arrow
  parameter batches, bulk ingest, compression, metadata with Flight SQL's result
  schemas, a problem-document error model, graceful shutdown and versioning rules.
- Server SDK design (`docs/server-sdk.md`): the library owns every safety
  requirement; engines override "not implemented" backend methods.
- GizmoSQL 1.x parity plan (`docs/gizmosql-parity.md`): every Flight SQL operation
  and every 1.x integration test file mapped to Chargewire.
- Arrow IPC spike (`spikes/duckdb-arrow-ipc`): DuckDB 2.0's v2 C API with no DuckDB
  internals, and the IPC done by Arrow C++ (IPC only, no Flight) or nanoarrow, with a
  1,247-case type harness (export, copy, ingest, DuckDB round trip, Arrow JS). Arrow C++
  passes 1,221 cases and fails none of its own; nanoarrow passes 1,144 (no view layouts
  or run-end encoding). The DuckDB and Arrow JS issues found are listed in its README.

- C++ server SDK (`cpp/`, `libchargewire`): HTTP/1.1 and TLS on Boost.Beast with C++20
  coroutines; discovery, health, password sign-in, sessions and options, transactions,
  statements on the streamed and status-document paths, positional and named bind
  parameters, long-poll, retained and resumable results, unretained single reads,
  incomplete-stream signalling, ZSTD results, cancellation, timeouts, idempotent
  submission, CORS allow-list, header limits and graceful drain.
- Reference server `chargewire-duckdb`: DuckDB 2.0 through its v2 C API only.
- Prepared statements (§7) with JSON or Arrow bind parameters (one execution per row),
  streaming bulk ingest (§8: the body flows to the engine through a bounded queue; every
  batch is checked with `ValidateFull()`; sub-microsecond intervals and durations are
  refused rather than truncated), and metadata (§10) with Flight SQL's exact schemas.
- Conformance suite (`conformance/`): 46 black-box tests; fails, never skips, without a
  server.

### Changed (before the 1.0.0 shape fixes)

- SDK: compressed results compress only the buffers worth it. A buffer of 256 KiB or more
  is judged by compressing 48 KiB of it (start, middle, end); lz4_frame wants that sample
  to lose 55% (fast links, where CPU limits), zstd 10%. Buffers not compressed are sent by
  reference behind their -1 length instead of being copied by Arrow's writer, and LZ4
  frames use independent 4 MiB blocks (LZ4F from Arrow's bundled LZ4; `lz4frame.h` is
  vendored). On two c8gn.8xlarge over a 100 Gbit/s LAN, SF10 lineitem in 32 partitions:
  1.00 s uncompressed, 0.99 s with plain lz4_frame, 0.85 s now.
- SDK: a split result holds its first batches back until its size shows: when as many
  batches wait as the client reads partitions at once, it gets that many partitions; when
  it ends first, one per two batches; when a batch has waited 100 ms, one per batch
  waiting. Before, every result of two batches or more got all the partitions asked for.
  Conformance: the empty-partitions test no longer assumes a server makes more
  partitions than batches.
- SDK: accepted connections set TCP_NODELAY. Answers go out in more than one write, and
  Nagle's algorithm held the later ones for the client's delayed ACK: every small request
  (discovery, a status poll, `SELECT 1`) took 40 ms on Linux, over a LAN as on loopback.
  It also made the drivers' `auto` compression see a 40 ms round trip on a LAN and pick
  zstd. Conformance: `test_small_requests_answer_without_waiting_for_acks` (20 discovery
  requests on one connection, median under 20 ms).
- C++ client: `StatementOptions::ipc_compression` (the header's value) replaces
  `accept_zstd`, and every partition's request sends it (partitions 1 and up of a split
  result came back uncompressed before).
- SDK: `Backend::OpenSession(principal, session_id, options)` is given the session's id
  (spec §2.3), the one its client holds, and the DuckDB backend passes it on to
  `NewSession(principal, session_id)`. An engine that shows or takes session ids (a
  sessions table, a command that ends a session, logs) uses that id, so there is one id per
  session and a client finds its own session without translating; Hardcharger used to
  make up a second one.

- With `autocommit` false, a SQL `COMMIT` or `ROLLBACK` now starts the next transaction,
  as the commit and rollback calls do (spec §5.5). The reference server used to leave
  manual-commit mode silently after one.

- TLS servers refuse TLS 1.2 renegotiation (a connection's certificate is fixed at its
  handshake), send the client CA list in the certificate request, and set a session id
  context. Before, every resumed TLS session failed its handshake when client certificates
  were verified (OpenSSL needs a session id context then), so clients turned session reuse
  off. A resumed session keeps the certificate of its first handshake (a bound token checks
  that one, and another certificate cannot be swapped in by resuming), and sessions don't
  resume across a CRL reload: each CRL generation has its own session cache and ticket keys.
  Conformance: two resumption tests, and the revocation test resumes a pre-revocation session.
- Spec §9.4 spells out that metadata leaves out the schemas, tables, views, columns and
  keys a principal holds no privilege on, inside catalogs it may see, and that SQL's own
  catalog listings should follow the same rules.
- DuckDB backend: `DuckDBSession::TablesWithSchemas()` is protected, so a server that
  leaves tables out of the tables metadata describes only the ones it keeps.

- `libchargewire_client` asks for split results by default:
  `StatementOptions::result_partitions` is 8 (was 1). The server decides: a result of
  fewer than two batches still comes as one stream, and a server without
  `result_partitions` ignores the request. `result_partitions = 1` keeps one stream.
- TLS: the SDK's own TLS stream (`TlsStream`) encrypts whole gathered writes (up to
  1 MiB) at once and sends them while it encrypts the next, instead of Asio's
  record-at-a-time `ssl::stream`. A TLS result stream went from about a third of
  plaintext to the same speed on one AWS connection (the flow's 9.5 Gbit/s).
- Result streams are a pipeline: batches are encoded (and zstd-compressed) on an encode
  pool, several at once, and written in order in about 1 MiB writes; an unretained
  result's buffer is bounded by bytes (32 MiB) rather than batch count.
- Uploads are read straight from the connection in 1 MiB pieces (Content-Length or
  chunked framing decoded by the SDK), not through Beast's 64 KB parser reads.
- The DuckDB backend ingests in parallel: `chargewire_upload()` is a parallel table function
  over the SDK's thread-safe `IngestBatches` reader, with batch indexes, so DuckDB's
  batch insert runs on many threads and keeps the upload's order, in one transaction.
- The SDK and `chargewire-duckdb` build on Windows x64 and arm64 (MSVC). `chargewire::StopSignals`
  (`include/chargewire/stop_signals.hpp`) gives a server's main() its stop requests:
  SIGINT/SIGTERM on POSIX, the console's Ctrl+C, Ctrl+Break, close and shutdown events on
  Windows. Platform code is in `src/sdk/platform.cc` (client-gone detection with WSAPoll
  on Windows; no SO_REUSEADDR there, where it lets a second server bind a listening
  port). On Windows DuckDB is linked statically, with the extensions its shared library
  links. The conformance harness stops a server it started with Ctrl+Break on Windows.

- Spec: bind parameters spelled out (§6.1: values never spliced into SQL; positional or
  named; how `null` is typed); response headers (§2.6); `result_not_ready`; more error
  codes (`not_found`, `method_not_allowed`, `payload_too_large`, `headers_too_large`,
  `statement_cancelled`, option errors).

- Server SDK design: Hardcharger targets DuckDB 2.0's v2 C API only (the RBAC plan
  inspector is the one module allowed DuckDB internals), runs as a standalone server,
  and keeps statement execution off HTTP request threads. IPC is done by Arrow C++ built
  with IPC only, not nanoarrow. ADBC client: `gizmodata/chargewire-adbc` (Go).

### Fixed

- The SDK builds with clang against libstdc++ 14: `cpp/tools/openapi_json.cc` (which turns
  `spec/openapi.yaml` into the served JSON at build time) kept a mapping's entries as
  `std::vector<std::pair<std::string, Node>>` inside `Node` itself, and libstdc++ 14 refuses a
  `std::pair` of an incomplete type with a static assertion (GCC and libc++ accepted it). Keys
  and values are now two vectors; the generated document is byte for byte the same.
- A retained result is expired from its `expires_at` on (spec §6.5): the SDK refused new reads
  only after its next sweep, up to 5 seconds later, and served them in the meantime. Found
  by the site's examples; `test_a_result_is_expired_from_its_expires_at_on` reads two results
  0.2 s after they expire.
- An idempotent replay of a submit or execute (spec §6.7) carries `Chargewire-Statement-Id`, as
  every statement response does (§2.6); the SDK left it out. Found by the OpenAPI check.
- Spec §6.10 names the partition read in full (`GET …/statements/{statement_id}/result`),
  as §6.4 does; it wrote `…/result`, where `…` stood for something else than everywhere else.
- SDK: a retained result that expires while it is being read no longer cuts that read.
  The sweep (every 5 s) dropped the result's batches at once, so a read in progress found
  them gone at its next batch and the server ended the body without the end-of-stream
  marker (spec §6.6's signal for a failed statement) for a statement that had succeeded;
  the client saw "incomplete chunked read", and the statement document then said
  `succeeded`. Hardcharger's Windows CI hit it with a 2 s retention polled every 0.5 s.
  Expiry now applies to reads that start afterwards (`410 result_expired`, §6.5); a read
  that has started runs to the end, and the batches (and their quota) are freed when the
  last such read ends. A partition's reads are counted, not flagged, so one of two reads
  of a retained partition ending no longer frees the batches under the other (which would
  then have waited forever), and a response whose stream never starts (the client went
  before the headers were written) still ends its read. Deleting the statement or ending
  its session still ends a read in progress incomplete (§6.6, §6.8). SDK tests:
  `RetainedResult.*` drive the expiry between a read's batches.

- Bulk ingest (spec §8.1): an Arrow type the reference engine can't keep is refused with
  `415 unsupported_arrow_type` before any table is touched; `decimal256` (any precision:
  DuckDB decimals are 128-bit, at most 38 digits) and dense unions, at the top level or
  nested in a list, struct or dictionary, were a `400 sql_error` from inside DuckDB
  ("Unsupported Internal Arrow Type"). The DuckDB backend now lets through only the types
  DuckDB's Arrow scan reads and refuses any other, a type Arrow adds later included.
  Conformance: `test_types_the_engine_cannot_keep_are_refused_with_415` (six columns) and
  `test_a_refused_type_appends_nothing`.

- DuckDB backend: preparing a query no longer runs it. A prepare learned a SELECT's
  result schema by executing it with NULL parameters and dropping the result unread, on
  the claim that this ran nothing; but DuckDB's threads could already have picked the plan
  up, and the drop then waited in `Executor::CancelTasks()` for the whole query (a prepare
  of a long cross join stalled for minutes, about once in 150-1000 prepares with several
  sessions busy). The schema now comes from `duckdb_v2_statement_bind` (nothing runs)
  converted by DuckDB's own Arrow exporter (`duckdb_v2_arrow_exporter_create`), the
  conversion every result uses, under the session's settings (`arrow_lossless_conversion`,
  `produce_arrow_string_view`, `arrow_output_list_view`, `arrow_large_buffer_size`,
  `arrow_output_version`, `TimeZone`). The exporter needs a client context, which the v2
  C API hands out only in callbacks, so the conversion runs in the bind callback of a new
  table function, `chargewire_result_schema()`, bound and never executed (called directly it is
  refused, as `chargewire_upload()` is). Conformance: `test_prepare_describe.py`: 4000 prepares
  of hours-long cross joins in 16 sessions at once, each under a second (failed 5 of 5 runs
  before), and the described schema equal, metadata included, to the executed one for
  every DuckDB type (`test_all_types()` and more) under seven setting combinations.
- DuckDB backend: a prepared `INSERT`, `UPDATE`, `DELETE` or `MERGE` with `RETURNING`
  describes its rows' schema (it answered `result_kind: rows` with no `result_schema`),
  from the same bind and Arrow exporter, never by executing the write. A `RETURNING` of
  one BIGINT column named `Count` binds exactly like a write's changed-rows count, so the
  statement's tokens decide it (a top-level `RETURNING` keyword; one in a string, a
  quoted name, a comment or a CTE doesn't count). Conformance: schema parity with the
  executed `RETURNING` under three setting combinations, the table unchanged by the
  prepares (in an explicit transaction too), and the negative twin, writes without
  `RETURNING` described as updates.
- DuckDB backend: the session option `arrow_lossless_conversion` reported the value last
  set through the option, not the one the session's results use: after SQL `SET SESSION
  arrow_lossless_conversion = true`, or an administrator's plain `SET` (which for this
  setting is DuckDB's `SET GLOBAL`) in the same session, it still said `false`. It is now
  read from the session's own Arrow export whenever the session document's options are
  read again (after the session's SET/USE/ATTACH statements and option changes; another
  session's `SET GLOBAL` shows at the next of those).

- A server stopped during a one-request bulk ingest (`POST …/ingest`) whose body was still
  arriving never finished stopping: `Server::Stop()` joined the engine threads after the
  I/O threads, and the engine thread loading the upload waited for bytes only the stopped
  I/O side could deliver. Closing a session (`Stop()` closes every one) now aborts its
  uploads, as it already aborted partitioned ingests' parts; the load fails and rolls back.
- A statement that failed before its answer started, after it had buffered rows, was
  answered `200` with a `failed` statement document (the answer a statement without rows
  gets) instead of its error response. A streamed request that asks for partitions waits
  up to 5 s for the split decision, so with partitions (the drivers' default) any query
  failing in that time got it. It is now the error response (`500 execution_error`, …),
  as spec §6.1 now says outright; §6.2 adds that a `failed` or `cancelled` document is an
  error whatever the status code. Conformance:
  `test_a_failure_before_the_answer_is_an_error_response`, and the mid-stream test accepts
  only an incomplete stream or the error response, with the statement's own error.
- Conformance: `test_an_idle_session_is_not_found_and_never_recreated` probed every
  1.5 s, and each probe is a request that keeps the session alive, so it found the session
  evicted only if the server's sweep (every 5 s in the SDK) fell in the 0.5 s between a
  probe and the timeout; it failed about 1 run in 40 (macOS, TSan). The silences between
  probes now double (2, 4, 8, 16 s), so one outlasts the timeout plus the sweep interval.

- A JSON bind parameter that is an integer outside the 64-bit range is bound exactly
  (DuckDB backend: HUGEINT, else UHUGEINT; wider is refused with `bad_request`). It was
  read as a double and bound rounded (10^38 - 1 as 1e38). Spec §6.1 now requires exact or
  refused; the SDK hands such integers to the engine as `{"\0integer": "<digits>"}`
  (`chargewire::kWideIntegerKey`). Conformance: `test_integer_parameters_keep_their_exact_value`.
- `GET /chargewire/v1/sessions/{id}` of a session the server ended answers `401`
  `session_ended` with its `reason` (spec §5.2, §5.6), as every other request does; it
  answered `200`, so a client using it as a liveness probe saw a dead session as alive.
  Engines report it with the new `EngineSession::CheckEnded()` (safe from any thread).
- DuckDB backend: the `arrow_lossless_conversion` session option ran a plain `SET`,
  which for that setting changes the instance's default: one session switching it
  changed every other session's HUGEINT, UUID and JSON results (their options still said
  `false`). It is now `SET SESSION`.
- The answer to an upload or a part sent again with its `Idempotency-Key` (§8.1, §8.3) is
  no longer lost on Linux and macOS. The server answers it from the first upload without
  reading the body, and then closed the connection with the body unread, which resets it:
  a client still sending got a broken pipe or a reset instead of the answer, and had to
  send it again, with the same risk each time (chargewire-adbc's
  `TestIntegrationIngestPartAnswerLost` saw a part sent three times; an ingest whose
  retries were all lost would fail). The lingering close that Windows already had (stop
  sending, then read and drop what the client still sends, for up to 2 s) now applies on
  every platform, which also lets clients read a 413, a 431 or an ingest error sent before
  the body was read. No row was ever written twice: the retries were answered from the
  first upload. Conformance: `test_the_answer_to_a_part_sent_again_arrives`,
  `test_the_answer_to_an_upload_sent_again_arrives` (both failed before the fix).
- A request that reached a session as the idle sweep (§5.7) closed it no longer runs in
  the closed session. The sweep checked for idleness and closed the session in two steps,
  so a request could find the session and touch it in between; its statement then ran in
  a session being torn down, and a streamed result was cut mid-body (a Windows
  conformance run: `peer closed connection without sending complete message body`, on a
  `SELECT 1` submitted just as the session went idle). The check and the close are now one
  step under the session's lock, ordered against the request's touch: a request either
  keeps the session alive or gets `404 session_not_found`. A session closed for any reason
  (idle, `KILL SESSION`, `DELETE`) also refuses new statements and ingests from requests
  that found it just before. SDK test: `SessionLifetime.*` in `chargewire-sdk-tests`.

### Documentation

- `cpp/README.md` says `chargewire-duckdb` is for testing and development only: whoever signs in
  is the administrator with all of DuckDB's file, network and extension access, and it has
  no users, access control or file guards. Production use is Hardcharger.

[Unreleased]: https://github.com/gizmodata/chargewire/compare/v2.7.1...HEAD
[2.7.1]: https://github.com/gizmodata/chargewire/compare/v2.7.0...v2.7.1
[1.0.1]: https://github.com/gizmodata/chargewire/compare/v1.0.0...v1.0.1
[1.0.0]: https://github.com/gizmodata/chargewire/releases/tag/v1.0.0
