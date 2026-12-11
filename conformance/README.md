# Chargewire conformance suite

Black-box tests of a Chargewire server: they speak the protocol over HTTP with
[`chargewire.py`](tests/chargewire.py), a few plain calls with nothing hidden, so a failure points at
the protocol rather than at a driver. The suite fails, never skips, when it has no server
to talk to.

```bash
uv venv .venv && uv pip install --python .venv/bin/python -e .
CHARGEWIRE_TEST_SERVER_BINARY=../cpp/build/chargewire-duckdb .venv/bin/python -m pytest -q
```

## Pointing it at a server

| Variable | Default | Meaning |
|---|---|---|
| `CHARGEWIRE_TEST_SERVER_BINARY` | | A server binary to start (taking `--host`, `--port`) |
| `CHARGEWIRE_TEST_SERVER_PASSWORD_ENV` | `CHARGEWIRE_DUCKDB_PASSWORD` | The variable it reads its administrator's password from |
| `CHARGEWIRE_TEST_SERVER_USERNAME` | `chargewire` | That administrator's name |
| `CHARGEWIRE_TEST_SERVER_LOG` | a temporary file | Where the started server's output goes |
| `CHARGEWIRE_TEST_URL`, `CHARGEWIRE_TEST_USERNAME`, `CHARGEWIRE_TEST_PASSWORD` | | A running server instead (then deselect `-m "not mtls and not own_server"`) |

Tests marked `mtls` and `own_server` start servers of their own, with flags that differ
between servers; the defaults are `chargewire-duckdb`'s:

| Variable | Default | Hardcharger's |
|---|---|---|
| `CHARGEWIRE_TEST_SERVER_MTLS_FLAG` | `--tls-client-ca` | `--mtls-ca-cert` |
| `CHARGEWIRE_TEST_SERVER_CORS_FLAG` | `--cors-origin` | `--cors-origins` |
| `CHARGEWIRE_TEST_SERVER_IDLE_FLAG` | `--session-idle-timeout-seconds` | `--session-idle-timeout` |
| `CHARGEWIRE_TEST_SERVER_TOKEN_LIFETIME_FLAG` | `--token-lifetime-seconds` | |
| `CHARGEWIRE_TEST_SERVER_DRAIN_FLAG` | `--drain-seconds` | `--shutdown-grace-period-seconds` |
| `CHARGEWIRE_TEST_SERVER_HEALTH_QUERY_FLAG` | `--health-check-query` | `--health-check-query` |
| `CHARGEWIRE_TEST_SERVER_RETENTION_FLAG` | `--result-retention-seconds` | `--result-retention-seconds` |
| `CHARGEWIRE_TEST_SERVER_OAUTH_ARGS`, `CHARGEWIRE_TEST_SERVER_OAUTH_SECRET_ENV` | see [`test_oauth_browser.py`](tests/test_oauth_browser.py) | see there |

[`test_authorization.py`](tests/test_authorization.py) needs a server with SQL privileges
and the `CHARGEWIRE_TEST_AUTHZ_*` variables its docstring describes; on a server without
privileges (`chargewire-duckdb`) it skips, saying so.

## Read-only sessions

[`test_read_only.py`](tests/test_read_only.py) holds spec §5.8 with SQL any engine has: the
option and what a server without it answers, one refusal per write path (each with its twin
that works in a read-write session), every door back to read-write, replacement sessions, and
what a reader keeps. On a server without the `read_only_sessions` capability these tests skip,
saying so; `CHARGEWIRE_TEST_REQUIRE_READ_ONLY=1` makes that a failure, for the run of a server
that must have it (`chargewire-duckdb`'s own run sets it).

[`test_read_only_duckdb.py`](tests/test_read_only_duckdb.py), marked `duckdb`, is for servers
on DuckDB that read this machine's files (`chargewire-duckdb`, Hardcharger; deselect with `-m
"not duckdb"`): the statements, settings and functions DuckDB has for changing something, each
refused however it is reached, and a long list of what a reader uses, each still working in a
read-only session (queries of every shape, deep plans, `DESCRIBE`/`SHOW`/`SUMMARIZE`,
`EXPLAIN`, the catalog functions, CSV, Parquet and JSON files, every spelling of a reader's
settings). Its tests marked `duckdb_extensions` install an extension from DuckDB's repository
and fail when that is impossible (deselect with `-m "not duckdb_extensions"`): an attached
SQLite database, a DuckLake with time travel, files over HTTP (`httpfs`), spatial files, and
an attached PostgreSQL (`CHARGEWIRE_TEST_POSTGRES`: a throwaway server's connection string;
without it that one test skips). Not covered for want of test data here: Iceberg and Delta
tables, MySQL, full-text search.

The reference server must allow DuckDB's autocomplete queries and report read-only refusals
for attempts to change expression depth. For a server with a global expression depth cap,
set `CHARGEWIRE_TEST_DUCKDB_EXPRESSION_DEPTH_CAPPED=1` to check its SQL error for values
above the cap. In-range changes still require a read-only refusal. Set
`CHARGEWIRE_TEST_DUCKDB_AUTOCOMPLETE_DISABLED=1` when the server disables DuckDB's autocomplete
functions so the suite checks that both read-write and read-only sessions receive that refusal.

Every refusal in both files is checked for its code and for having changed nothing: the rows,
the catalog, the attached databases, the files of a scratch directory, the settings as a second
session sees them, sequences and secrets are compared before and after.

A server the suite starts gets a home directory of its own for the run (`HOME`), removed
afterwards, so nothing a test makes a server do (a persistent secret, an extension installed)
reaches the user's `~/.duckdb`, and nothing is left over from an earlier run.

## Every response against the OpenAPI document

[`openapi_check.py`](tests/openapi_check.py) holds every response the suite receives to
[`spec/openapi.yaml`](../spec/openapi.yaml): `conftest.py` wraps `httpx.Client.send`, so each
request of every test (fixtures included) is checked, and a response that disagrees fails
the test that made it, saying what was wrong. For each response it finds the operation by
method and path and checks:

- the status is documented for the operation (exactly, or by its `4XX`/`5XX` range);
- the content type is one the response documents;
- the required headers are there, and every documented header's value fits its schema;
- a JSON body validates against the response's schema (JSON Schema 2020-12, which OpenAPI
  3.1 schemas are), and a problem document's `status` and `type` agree with the response;
- a `server_resuming` answer (spec §11.2) is a `503` with an integer `Retry-After`, and never
  answers discovery or health (a server that is never stopped and woken never sends one, so
  this holds only servers that do);
- an Arrow body begins like an Arrow IPC stream (the tests read the rest);
- a path or method outside the document gets a `404` or `405` problem document.

The end of a run says how many of the document's operations had responses checked (all 38
against `chargewire-duckdb`). [`test_openapi.py`](tests/test_openapi.py) also checks that the
document is valid OpenAPI 3.1, that it and the spec's Appendix B list the same 38 endpoints
(and that every endpoint a section names is in Appendix B), which endpoints need no token,
the served document (`GET /chargewire/v1/openapi.json`, spec §3.3: unauthenticated, cacheable, the
published document apart from `servers` and `x-` fields), and that the check itself rejects
a real response broken on purpose (a renamed or missing field, an unknown enumeration value,
an undocumented status, content type or missing header, a problem document that disagrees
with its status).

`CHARGEWIRE_TEST_OPENAPI` names another copy of the document to check against. A test that
must see a response the document doesn't describe takes `@pytest.mark.openapi_unchecked`
(none does).

## MUSTs without a test

Every MUST of the spec that a server can be tested for has a test, except these:

| Spec | MUST | Why not yet |
|---|---|---|
| §2.1 | Every operation works over HTTP/1.1 through an ordinary reverse proxy | Needs a proxy in the harness |
| §2.3 | Ids carry at least 128 bits of randomness | A black box can't measure entropy: `test_ids_are_long_random_strings` refuses ids too short or regular to hold it, no more |
| §2.6 | `Retry-After` is delta-seconds on `429` | Tested on `503` (draining); no portable way to make a server rate-limit |
| §4.4 | An identity shown in error details or logs is escaped | Refusing such identities is tested; their escaping in a server's logs is not visible to the suite |
| §4.4 | Tokens a principal derives from a bound token keep the binding | The protocol has no way to derive one (an engine's scoped tokens are its own SQL); Hardcharger tests its own (`test_mtls_identity.py`) |
| §9.3 | Retained results stored outside memory are protected like the source data and deleted on expiry or session end | Storage is outside the protocol |
| §9.5 | `X-Content-Type-Options: nosniff` on every response | Checked on a sample of responses, not all |
| §9.6 | No TLS 1.2 renegotiation to change the certificate | Python's `ssl` can't start a renegotiation |
| §11.2 | `server_resuming` only for a request that had no effect, and an answer held at most 25 s | Stopping a server and waking it is up to a deployment (a hosting service that stops idle servers); the suite has no way to make a server resume |

These MUSTs bind clients, not servers, so a server suite can't test them: §3.1 (use only
listed features), §4.1 (tokens are opaque), §5.6 (a new token after `session_ended` for the
token reasons), §6.1 (check `Content-Type`), §6.2 (a `failed` or `cancelled` document is an
error), §6.6 (an incomplete stream is a failed result), §6.10 (read every partition to its
end, all at once, and never guess a missing `Chargewire-Result-Order`), §8.2 (read buffers left
uncompressed), §8.3 (no reliance on row order after a partitioned ingest), §11.2 (a request
timeout of at least 30 s) and §12 (ignore what is unknown, accept unknown enumeration
values). The drivers' own suites test them.

§2.1's "say so in its documentation" (a base path other than `/chargewire`) and §4.4's "end TLS
at the server" are about documentation and deployment.

Set `CHARGEWIRE_TEST_TIMEOUT_SCALE` to the slowdown factor for instrumented builds. The drain test scales the finishing query's row count and keeps the 30 s grace period.
