# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project aims to follow [Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.11.0] - 2026-12-26

### Added

- PostgreSQL connections accept `sslmode` and `sslrootcert` with both
  implementations. The values override libpq's environment and service files,
  and `verify-full` through an SSH tunnel checks the database's own hostname.
  Without them nothing changes. An existing `sslmode` or `sslrootcert` key was
  ignored before and now takes effect; invalid values, combinations libpq would
  ignore, and use with ClickHouse are refused. `sslrootcert: system` needs the
  CLI implementation.
- `max_result_file_bytes` limits each result file, 256 MiB by default. A larger
  result ends the call with an error and no file is kept. Raise it for
  connections that need larger exports. The old `max_result_bytes`, which
  limited inline results, is still refused.

### Fixed

- The PostgreSQL CLI connector streams results in batches of 1000 rows. `psql`
  collected the whole result in memory before. `psql` 16 and older still do so
  for queries that do not start with `SELECT`, such as `WITH`. They read the
  others through a cursor, which rules out parallel plans: heavy queries ran 1.4
  to 2.6 times slower in a test with `psql` 16, and the server may work for up to
  one more `query_timeout` after a timeout. Use `psql` 17 or newer to avoid both.
- The ClickHouse CLI connector returns long dashes unchanged.
  `clickhouse-client` turned `—`, `–` and `−` into `--` in the query, which
  altered text and made comparisons fail. The query now goes through a private
  temporary file instead of the command line.

### Security

- ClickHouse refuses `generateSerialID`, which advances a counter stored in
  Keeper, and `logTrace`, which writes to the server log. `readonly=1` allows
  both. A column or alias with one of these names, or named `hasColumnInTable`,
  can no longer be queried, in any letter case.
- ClickHouse refuses `DESCRIBE` of a table function. Servers before 26.3 ran
  `url()` or `remote()` there despite `readonly=1`, which could send query data to
  another server. Describe a table or a subquery instead.
- ClickHouse refuses `hasColumnInTable`, which could send data to another server
  in the same way. Query `system.columns` instead. It also refuses
  `viewIfPermitted`, and any function call inside the arguments of `cluster` or
  `clusterAllReplicas` other than `merge`, `numbers` or `view`, because servers
  before 24.3 ran `url()` there. This includes sharding keys such as `rand()` and
  computed cluster names.
- The ClickHouse CLI connector refuses comments with `clickhouse-client` test
  hints. `-- { serverError 395 }` made a query that failed halfway look complete.
  A comment is refused when its first `{...}` contains `echo`, `echoOn` or
  `echoOff` as a word, or `retry`, `error`, `serverError` or `clientError` as a
  word that no quote follows directly. So `{"title": "error rate"}` and
  `{"echo": 1}` are refused, while JSON comments such as those dbt adds keep
  working with a key like `{"error": 1}` or without these words.
- Long dashes could hide a second statement, `INTO OUTFILE` or a refused function
  from the checks of the ClickHouse CLI connector, because `clickhouse-client`
  turned them into comments afterwards. `INTO OUTFILE` could write local files.
- ClickHouse refuses heredoc tags with characters other than letters, digits and
  underscores. Servers before 25.8 accept them, which could hide any clause.
- ClickHouse refuses backslashes in quoted identifiers, because escapes can
  disguise a function name. A column whose name contains a backslash can no
  longer be queried.

## [0.10.0] - 2026-12-24

### Fixed

- ClickHouse accepts more uses of `format` as a column, alias or function
  with native literals and in read-only query plans. Python sends the output
  format for `EXPLAIN AST` in the HTTP header so the plan describes the
  submitted query and the TSV file retains its header.
- The PostgreSQL Python connector works when a role or database sets a
  `client_encoding` that cannot represent the query or that Python lacks.
  Text in a `SQL_ASCII` database must be valid UTF-8 with both implementations;
  read other text with `convert_to(column, 'SQL_ASCII')`.

### Security

- ClickHouse now filters commands before connecting and sends `readonly=1`
  with every user query, including on locked mode-1 profiles. `CHECK TABLE`,
  `CHECK GRANT`, `KILL`, `USE` and `EXPLAIN` of statements that are not reads
  no longer run. Logins locked
  to mode 2 must switch to mode 1. The minimum clickhouse-connect version
  is 0.7.19 for managed result streaming.
- PostgreSQL field notation no longer bypasses the function allow-list.
  `(value).function` and `alias.function` call `function(value)`, which let a
  query run functions the guard refuses in their normal spelling, such as
  `pg_terminate_backend`, `pg_read_file`, `ts_stat` or a user-defined
  `SECURITY DEFINER` function. Reported by Dennis Marchuk.
  A real column can be refused when a visible function has the same name and the
  guard cannot tell where the column comes from, for example after a wildcard in
  a subquery. The error says how to rewrite the query. Functions listed in
  `allowed_functions` need an explicit call.
- PostgreSQL also refuses a call or field that shares its name with a visible
  type of another schema, such as a domain named `lower`, because PostgreSQL can
  read it as a cast. If a login searches another schema before `pg_catalog`,
  types, system views and `=` operators there can no longer replace the built-in
  ones a query uses.
- PostgreSQL queries with more than 10,000 operators and keywords are refused.
  They could crash the server process.
- An `allowed_functions` entry without a schema no longer covers built-in
  PostgreSQL functions. Change `pg_ls_waldir` to `pg_catalog.pg_ls_waldir`.
- PostgreSQL refuses ambiguous custom function names. Sampling methods and
  qualified operator schemas are checked as well. Qualify trusted helpers when
  a catalog overload exists.
  Positive sub-millisecond statement timeouts now use one millisecond.
- PostgreSQL pins `standard_conforming_strings` and `client_encoding` before the
  query is parsed. A role or database default that changed
  either could turn part of a string literal into function calls or separate
  statements, including ones that commit writes. The
  `standard_conforming_strings` case was reported by Dennis Marchuk, who also
  reported that the Python connector could misread strings on an `EUC_JP` database.
- PostgreSQL refuses `table_to_xml`, `schema_to_xml`, `database_to_xml` and
  their schema variants, which run SQL the guard cannot see. SQL/JSON functions
  and `merge_action` are checked for visible routines of the same name, because
  older servers resolve them through `search_path`. The `json_object` and
  `normalize` cases were also reported by Dennis Marchuk.
- On databases that do not use UTF-8, PostgreSQL queries with unquoted non-ASCII
  names, or non-ASCII names that could exceed 63 bytes there, are refused. Such a
  server lowercases or cuts them differently from the guard and could find
  another function. Also reported by Dennis Marchuk.
- ClickHouse line comments now end only at a line feed, as on the server. A
  carriage return could hide a command from the guard.
- ClickHouse refuses `PARALLEL WITH`, which appends statements of any kind, and
  `SETTINGS` clauses, which could turn `readonly` off inside a subquery on some
  server versions. Remove `SETTINGS` from existing queries, or quote an
  identifier with that name.

## [0.9.1] - 2026-12-10

### Added

- Python 3.15 is supported and tested in CI.

### Fixed

- Cancelling an SSH tunnel start whose `ssh` process then fails to spawn no
  longer reports a stray "exception in shielded future" error to the event
  loop's exception handler on Python 3.14 and later.

## [0.9.0] - 2026-11-09

### Changed

- SSH tunnels for both database implementations now inherit OpenSSH's `User`
  and `Port` settings and defaults when `ssh_tunnel.user` or `port` is omitted
  or `null`. Explicit values still override the matching SSH setting. Previously
  an omitted port forced 22; add `port: 22` to retain that route. DBeaver imports
  now write an explicit SSH port, including 22, to preserve the imported route.

## [0.8.0] - 2026-11-09

### Changed

- Runtime configuration loading now uses the same structural rules as
  `validate-config`. Database/SSH mapping ports must be integer YAML values,
  SSH identities must be nonempty strings, and obsolete `password_env` and
  `ssh_password` keys must be removed even from disabled tunnels. Use the
  `password` field instead. The validator retains the inferred-default-database
  warning and reports the first structural error per connection.
- Connection timeouts now require positive whole seconds consistently across
  both databases and implementations. Integer-valued floats such as `10.0`
  normalize to integers; fractional values are refused. PostgreSQL connection
  timeouts are limited to 2,147,483,647 seconds. Query deadlines still accept
  positive fractions, and cancellation includes the time needed for cleanup.
- IPv6 addresses are canonicalized while preserving scope IDs. Explicit ports
  use `[address]:port`; ambiguous bare strings are refused with bracket/mapping
  guidance instead of silently selecting a destination.
- ClickHouse output `FORMAT` clauses and client-side `INTO OUTFILE` are refused
  before connection. The common lexer handles native quotes, encoded literals,
  whitespace, and comments; empty queries and FORMAT combinations outside the
  parser's lexical contract are refused without rewriting SQL. Quote identifiers
  named `FORMAT` or use ASCII syntax as documented.
- PostgreSQL function allowances match exact catalog identifier components and
  case. Schema pins apply only to bare calls; explicitly excluded catalog
  functions cannot be re-enabled. Operator-shadow checks now include implicit
  comparisons in `BETWEEN`, `IN`, `CASE`, `JOIN USING`, and `NATURAL JOIN` while
  retaining conservative name-based matching and actionable guidance.
- Native ClickHouse TLS through SSH requires client 26.1 or newer for remote
  hostname support, with explicit upgrade/Python-connector guidance on older
  clients. Native certificate verification retains its OpenSSL configuration;
  strict verification must be configured there. Custom TLS ports remain outside
  the supported port heuristic.
- Connection metadata uses CSV quoting with a tab delimiter. Consumers should
  parse it with a TSV-aware CSV reader. Result directories use a bounded readable
  prefix plus a hash of the full connection name; previous absolute paths remain
  usable.

### Fixed

- PostgreSQL escaped strings and statement boundaries are checked with native
  parser/scanner behavior, including embedded-NUL refusal. The CLI ignores psql
  startup files so they cannot alter the managed output contract.
- PostgreSQL result cursors preserve original database text for BYTEA, JSON,
  arrays, intervals, infinities, and dates outside Python's usual range, without
  changing unrelated cursors.
- Shared CLI streaming handles oversized rows, UTF-8 chunk boundaries, carriage
  returns, embedded newlines, and trailing empty rows. Child stdin is isolated
  from the protocol transport, stderr is drained concurrently, and repeated
  cancellation retains cleanup until the owned child and stderr reader finish.
- ClickHouse cancellation coordinates queued/running workers, response cleanup,
  private result descriptors, and bounded receive timeouts. Late workers cannot
  recreate removed outputs. Streamed read timeouts keep timeout diagnostics;
  other transport failures become connector errors, and executor shutdown no
  longer masks cancellation.
- SSH startup and active-tunnel cancellation retain subprocess ownership across
  repeated cancellation and reap owned children. Urgent cleanup uses a short
  termination allowance while ordinary shutdown retains its normal grace period.
- SSH host-key certificate and revocation entries accept ordinary whitespace
  variations. IPv6 endpoints are bracketed where forwarding and diagnostic syntax
  requires it, and minimum/intermediate ClickHouse HTTP drivers remain supported.
- ClickHouse TLS selection uses the configured remote port during SSH forwarding,
  and both connectors preserve the remote hostname for TLS identity checks.
- DBeaver imports read SSH credentials from plaintext and decrypted files, support
  plaintext fallback when OpenSSL cannot launch, and honor explicit password
  authentication over stale key paths. Private-key passphrases are omitted from
  account-password fields with SSH-agent guidance.
- DBeaver credentials and backups are written through private sibling temporary
  files before atomic replacement. Symlinked output/backup paths are refused;
  use the real target with `--output`. Microsecond backup names retain rapid
  sequential imports. The guarantee is private, complete replacement rather than
  power-loss durability.
- Partial DBeaver imports retain unselected cluster servers, the existing backend,
  local connection/SSH options, and unavailable credentials only when destination,
  login, and SSH identity still match. Empty passwords are normalized before
  grouping and do not alone trigger secret-preservation checks. Full imports
  remain authoritative; separate database/login identities at one endpoint remain
  separate profiles.
- DBeaver name collisions are checked against intended grouping. The grouping
  exemption applies only when both colliding records are actually selected, so
  selecting one cannot replace another existing profile. Diagnostics include
  display names and source IDs, and the CLI reuses the importer's grouping report.

### Added

- Type checking in pull-request CI, including stacked targets, with the tested
  checker version pinned. CI also exercises minimum/intermediate HTTP-driver
  behavior and package installation smoke checks.
- Regression coverage for database-value fidelity, real oversized pipes,
  cancellation/startup races, late writes, TLS identity, output-clause refusal,
  and partial-import preservation.

## [0.7.0] - 2026-09-29

### Changed

- Both ClickHouse connectors now decide the client-side `readonly=1` and
  `max_execution_time` settings from `system.settings`, read once per server
  with no client-side settings, instead of sending them and dropping
  whichever one the server refused. `system.settings` is readable by every
  login; a setting the profile locks is left out, and a login whose profile
  locks `readonly` at 0 is refused outright with a clear error. The
  clickhouse-connect client is created without settings and receives the
  decided ones with each query.
- The psycopg2 PostgreSQL connector runs every statement inside one explicit
  transaction that starts with `SET TRANSACTION READ ONLY; SET LOCAL
  statement_timeout = ...`, the shape the psql connector already used,
  instead of session-level `set_session(readonly=True, autocommit=True)` and
  `SET statement_timeout`. Behind a transaction pooler such as PgBouncer the
  session-level guards could land on a different server connection than the
  query; the transaction-scoped ones cannot. The startup option
  `default_transaction_read_only=on` is still requested and, as in the CLI,
  dropped only when the server rejects the startup parameter.
- SELECT-shaped statements on that connector are read through a server-side
  cursor in batches of 1000 rows, so a large result streams to the result
  file instead of being loaded into memory first. EXPLAIN and SHOW, which
  cannot be declared as cursors, run on a plain cursor.
- When a query on that connector times out, the worker is told to stop at
  its next fetch or row and is waited for, so the result file is not written
  to after the caller has removed it. The wait is bounded by the connection
  timeout, so a server that stops answering cannot hold the caller. A
  statement already running is left to its server-side `statement_timeout`,
  which is now capped at the hard timeout so the server ends it by the
  caller's deadline.
- The Docker test fixtures run PostgreSQL 17 and ClickHouse 26.3, the
  versions the connectors are used against, instead of PostgreSQL 16 and
  ClickHouse 24.8. The test profile keeps its data on tmpfs, so nothing
  carries over. The dev and prod profiles keep a `postgres_data` volume,
  and a PostgreSQL 16 data directory does not start on 17. That volume
  holds the seeded sample data, which the init scripts recreate on a
  fresh volume; if you added data of your own, carry it over like this.
  With the old image still running, take a dump that drops and recreates
  every object, since the init scripts will have seeded the new database
  before the dump is restored:
  `docker compose --profile dev exec -T postgres pg_dump -U testuser --clean --if-exists testdb > dump.sql`.
  Remove the old container without deleting its volume
  (`docker compose --profile dev rm --stop --force postgres`), then remove
  the volume (`docker volume rm <project>_postgres_data`). Start the new
  image and restore in one transaction with errors fatal:
  `docker compose --profile dev exec -T postgres psql -U testuser -d testdb -v ON_ERROR_STOP=1 --single-transaction < dump.sql`.
  A plain dump restored into the seeded database fails on the existing
  tables and rows and leaves your data out. ClickHouse upgrades its
  `clickhouse_data` volume in place.
- The psql connector's `statement_timeout` is capped at the hard timeout, so
  a statement psql is killed away from at the hard timeout is ended by the
  server by then as well.
- Both CLI connectors now kill and reap their client process when the call
  is cancelled, which is what the hard timeout does. Before, psql or
  clickhouse-client kept running the statement after the caller had
  already returned an error.

## [0.6.0] - 2026-09-29

### Security

- SSH tunnels now verify the bastion's host key. Both implementations
  trusted any key (`StrictHostKeyChecking=no` with no known_hosts file for
  system `ssh`, Paramiko `AutoAddPolicy` with no loaded keys), so a spoofed
  bastion would have received the database credentials. The new
  `ssh_tunnel.host_key_checking` field takes the OpenSSH values and defaults
  to `yes`: the bastion's key must already be in `/etc/ssh/ssh_known_hosts`,
  `~/.ssh/known_hosts`, or the file `ssh_tunnel.known_hosts_file` names.
  `accept-new` is the explicit trust-on-first-use mode: the bastion is
  recorded on first use and refused if its key changes. Since `ssh` only
  warns when it cannot save the key, the tunnel checks the chosen files
  before and after connecting and fails if a new key was not recorded.
  It passes those files to `ssh` explicitly; configure `known_hosts_file`
  to use a custom user file in this mode. A bastion covered only by an
  `@cert-authority` entry is always connected to strictly. `no` restores
  the previous behaviour and records nothing.

### Changed

- Every connector tunnels through the system `ssh`. The Python
  implementations used a Paramiko tunnel, whose host-key handling matched
  names literally, knew no `@revoked` or `@cert-authority` markers, held one
  key per host and type, and could not verify host certificates; each of
  those had to be re-implemented by hand. `ssh` does all of it. Consequences
  for the Python implementations: `ssh` must be installed,
  `ssh_tunnel.password` needs `sshpass` as it already did for the CLI
  implementations, tunnel startup allows 30 seconds instead of 5 for
  interactive prompts, and host certificates and `~/.ssh/config` now apply.
  Paramiko is no longer a dependency.
- README describes the actual enforcement layers (client-side statement
  policy, database-level read-only, timeouts) and no longer counts result
  files as one. The implementation matrix says that the Python PostgreSQL
  path does not stream: psycopg2 loads the result before it is written.
- CI also runs weekly, so drift in unpinned dependencies surfaces without a
  push, and the uv cache key hashes `pyproject.toml` instead of the
  gitignored `uv.lock`.

### Removed

- The `mcp_read_only_sql.utils.ssh_tunnel` module and its `SSHTunnel`
  class (the Paramiko tunnel). `mcp_read_only_sql.utils.ssh_tunnel_cli`
  is the one tunnel.
- An SSH tunnel to a bastion whose host key is not in a known_hosts file
  is refused with an `SSH:` error, as is one whose key changed. Bastions you
  have connected to with `ssh` before are already known; for the others,
  fetch the key with `ssh-keyscan`, check its fingerprint against a trusted
  source, and append it, or set `host_key_checking: accept-new` to trust
  them on first use.
- Dead code: the `json_serializer` module, `format_as_tsv`,
  `HardTimeoutMixin` and the `hard_timeout` decorator,
  `ConnectionTimeoutError`, the connectors' unused `_get_default_port`
  hooks, `ConfigParser.save_config`, two write-only DBeaver importer
  attributes, and two `list_connections` fields that were computed but never
  rendered. None of it was reachable from the server or the CLI.
- Test leftovers: the root `conftest.py` re-export shim (tests import
  `tests.conftest` directly), `tests/conftest_new.py`, the never-registered
  `tests/pytest_plugins.py`, `tests/KNOWN_ISSUES.md` (it described anyio
  teardown errors the suite no longer produces, and the plugin written to
  suppress them), and stale references to a `test_concurrent_queries.py`
  that no longer exists. The test README's Docker instructions name the
  `test` profile, without which no service starts.

### Fixed

- The psql connector no longer drops rows. It parsed psql's output and
  skipped any line equal to `BEGIN`, `SET`, `DO`, `COMMIT` or `ROLLBACK`,
  any line shaped like `(N rows)`, and a trailing empty line, so a row with
  one of those values disappeared and a single-column result whose last row
  was NULL or empty lost that row. psql now runs with `-q` and `--csv` with
  a tab separator, which keeps command tags and the row count off stdout, and
  every line is returned as data. The command string no longer carries its
  own `BEGIN`/`COMMIT` inside `--single-transaction`, which removed two
  warnings per query. psql 12 or newer is required for the CSV mode.
- PostgreSQL values containing a tab or a line break no longer corrupt the
  result. psql's unaligned mode printed them raw, so a tab shifted the
  following columns and a line break split the row; CSV mode quotes such
  values, and the Python connector's formatter now follows the same rules
  (NULL and the empty string are empty, a value containing a tab, a double
  quote or a line break is double-quoted with inner quotes doubled), so both
  implementations produce the same bytes for the same row. The connector
  also strips only the record terminator, so a value ending in a carriage
  return keeps it.
- The Python PostgreSQL connector returns duplicate column names correctly.
  It used a dict cursor, so `SELECT 1 AS a, 2 AS a` came back as `2 2`; it
  now uses a plain tuple cursor like psql does.
- `statement_timeout` is sent as an integer number of milliseconds. A
  fractional `query_timeout` rendered as `2500.0`, which PostgreSQL 11 and
  older reject.
- ClickHouse logins whose profile already enforces `readonly` work again.
  Both connectors send `readonly=1` and `max_execution_time` with every
  query, and such a profile refuses them (`Cannot modify '<setting>' setting
  in readonly mode`; clickhouse-connect refuses them client-side as
  `Setting <name> is readonly`), so every query failed for exactly the logins
  the README recommends. Each connector now finds out once, with a probe that
  does not involve the caller's statement, which settings the login accepts,
  drops only the refused ones, logs that, and remembers the answer. A
  statement is never re-run with weaker settings: its own `SETTINGS` clause
  produces the same refusal text, and re-running it without `readonly=1`
  would run it unguarded. Fixture users `readonly_user` and `readonly2_user`
  cover both profile values.
- The clickhouse-client connector no longer drops a last row that renders
  empty (an empty string in the only column). It held back each line until
  the next arrived and discarded the final one when it was empty.
- clickhouse-client errors no longer start with the `Password for user (x):`
  prompt that `--ask-password` prints to stderr.

## [0.5.1] - 2026-09-25

### Changed

- Narrowed the SDK dependency from `mcp>=2.0.0,<3` to `mcp>=2.2.0,<2.3`.
  Installs resolve the newest version allowed, so mcp 2.1.0 reached users
  untested and hid tool error messages until 0.5.0. The cap now admits only
  the minor the test suite runs against; raise it deliberately after
  testing the next one.

## [0.5.0] - 2026-09-25

### Security

- PostgreSQL queries are now parsed with PostgreSQL's own grammar (`pglast`)
  and checked against an allow-list before execution: only `SELECT`, `EXPLAIN`
  and `SHOW` statement shapes are accepted, `COPY` is refused in every form,
  and every function call must be a `pg_catalog` function PostgreSQL declares
  `IMMUTABLE` or `STABLE` (plus a short reviewed list of read-only volatile
  ones). A read-only transaction alone does not stop `COPY ... TO PROGRAM`,
  `DO` blocks, or calls such as `pg_terminate_backend()`, `pg_read_file()`,
  `lo_export()` or `set_config()`; with a superuser login those reach the
  host. Rejections happen client-side with a message naming the function or
  statement. Both implementations share the guard; ClickHouse is unchanged.
- Bare function and operator names resolve through `search_path`, so a
  `public.length(text)` or `public.@@@` planted by another database user
  would run in place of the catalog one. Before each PostgreSQL query the
  connectors now ask the server whether any bare name the query uses has a
  non-`pg_catalog` definition visible to the session, and refuse the query
  if so. The check is by name, so a visible overload such as
  `public.length(integer)` refuses `length('abc')` too; the error says to
  qualify the call or list the function.
- New per-connection `allowed_functions` list (PostgreSQL only) extends the
  allow-list with bare or schema-qualified function names. A `schema.name`
  entry also permits the bare call, pinned to that schema by the shadow
  check; a bare entry trusts whatever the name resolves to.
- The enforcement matrix no longer claims `COPY ... PROGRAM` was blocked by
  the read-only session; it is blocked by the new guard.

### Fixed

- Tool errors reach the caller again. Since mcp SDK 2.x, any exception other
  than `ToolError` raised inside a tool is treated as a crash and reported as
  the generic `Error executing tool <name>`, hiding the actual reason (unknown
  connection, unreachable host, rejected statement). The operational failure
  types (`ValueError`, the new `ConnectorError`, `TimeoutError`, `OSError`,
  `HardTimeoutError`) are now re-raised as `ToolError`, so the result carries
  the underlying message after the SDK prefix. Programming errors keep the
  SDK's crash handling: generic text to the caller, traceback in the server
  log.
- Connectors and the SSH tunnels raise `ConnectorError` (a `RuntimeError`
  subclass) for driver errors, non-zero client exits, and SSH failures, and
  no longer wrap arbitrary exceptions with a `psql:`/`clickhouse-client:`/
  `SSH:` prefix. Only process-spawn and socket failures (`OSError`) are wrapped;
  anything else propagates as the bug it is.
- Non-string `connection_name`, `username`, `description`, or server `host`
  values in `connections.yaml` are rejected when the config loads, with the
  connection named, instead of failing `list_connections` with a generic
  error.

### Changed

- Dev tooling: pinned `ruff>=0.16,<0.17` in the dev extra (uv.lock is
  gitignored, so CI previously linted with whatever ruff was latest), widened
  the CI lint scope from `src/ tests/` to `ruff check .` to match the
  RELEASING.md gate, and removed the unused `black` dev dependency.
- Adopted ruff 0.16's default rule set (the minor-version pin keeps that
  implicit set deterministic) with two documented opt-outs: `BLE001` (broad
  `except Exception` at MCP tool boundaries is this server's documented
  design) and `TRY004` (raised exception types are observable API behavior,
  out of scope for a lint pass). The code was modernized accordingly, with no
  behavior change: PEP 585/604 annotations (`list[str]`, `X | None`), sorted
  imports, `TimeoutError`/`OSError` instead of their pre-3.11 aliases,
  `contextlib.suppress` for intentional swallow-and-continue cleanup,
  explicit `check=False` on `subprocess.run` calls, combined nested `with`
  statements, and removal of stray shebang lines from modules that are only
  ever imported or invoked via the console script. A dead duplicate
  `except OSError` handler in `utils/ssh_tunnel.py` (unreachable since
  `socket.error`/`IOError` are `OSError` aliases) was dropped. Intentional
  naive-`datetime` uses (backup-filename timestamps, serialization tests) and
  the connectors' local blocking file writes carry per-line `noqa` markers
  instead of blanket ignores.
- Fixed the five `ty check` diagnostics so the documented pre-release type
  gate passes again: typed `list_connections`' row-building dict in
  `server.py`, and the DBeaver dry-run diff preview in
  `config/dbeaver_import.py` now keys its comparison maps only by string
  `connection_name` values (a non-string name could previously crash the
  preview's `sorted()` call).

## [0.4.0] - 2026-08-03

### Changed

- Ported the server from the MCP Python SDK 1.x `FastMCP` API to the 2.x
  `MCPServer` API. `mcp.server.fastmcp.FastMCP` was replaced by
  `mcp.server.mcpserver.MCPServer`; the SDK 2.0.0 release removed
  `mcp.server.fastmcp` outright and ships no compatibility shim, so this is a
  hard cutover rather than an optional upgrade. The tool bodies, their
  signatures, and their docstrings are unchanged.
- Raised the SDK dependency to `mcp>=2.0.0,<3`, replacing the temporary
  `mcp>=1.10.0,<2` pin added in 0.3.1. The upper cap is kept so that the next
  major SDK rewrite cannot silently break fresh installs the way 2.0.0 did when
  it removed `mcp.server.fastmcp`.
- `serverInfo.version` in the `initialize` response now reports this package's
  version (`0.4.0`) instead of the MCP SDK's version. Under 1.x `FastMCP` filled
  that field with the SDK version (for example `1.29.0`), which was never the
  intent; SDK 2 leaves it empty unless the server passes its own version, and it
  is now passed explicitly.
- The advertised tool surface is unchanged. `tools/list` output from the built
  wheel is byte-identical to the 0.3.1 output: the same two tools
  (`list_connections`, `run_query_read_only`) with identical descriptions,
  `inputSchema`, and `outputSchema` — including the `*Arguments` / `*Output`
  schema titles.
- Test-only: the in-process tool-manager helpers now pass the `Context` argument
  that `ToolManager.call_tool` requires in SDK 2 (it was optional in 1.x), and
  the `CallToolResult` error flag is read as `is_error`, the SDK 2 attribute name
  for the unchanged `isError` wire field.

## [0.3.1] - 2026-08-03

### Fixed

- Constrained the MCP Python SDK dependency to `mcp>=1.10.0,<2`. The SDK's 2.0.0 release (2026-07-28) removed `mcp.server.fastmcp`, which this server imports, so any fresh install resolving to 2.x crashed on startup with `ModuleNotFoundError: No module named 'mcp.server.fastmcp'` and the server never connected. The previous floor of `>=1.0.0` was also wrong in the other direction: `mcp.server.fastmcp` only appeared in 1.2.0, and FastMCP only emits `outputSchema` / structured content from 1.10.0, so older 1.x resolves either crashed identically or started with the tools' declared output schemas silently missing. The cap stays until the server is ported to the 2.x API.

### Changed

- Declared the ruff rule set explicitly as `select = ["E4", "E7", "E9", "F"]`, the set this tree is written against. `uv.lock` is not committed here and the dev extra tracks the latest ruff, so ruff 0.16 widening its implicit defaults would otherwise fail the CI lint step on unchanged code. Development-only; no runtime effect.

## [0.3.0] - 2026-06-08

### Added

- SSH tunnels accept configurations without `private_key` or `password`. When
  neither is supplied the Python implementation lets paramiko fall back to
  ssh-agent and `~/.ssh/*` discovery, and the CLI implementation invokes
  system `ssh` with no `-i` flag, so agent-loaded identities and matching
  identity options can be used. The configured SSH host, user, and port are
  still passed explicitly.
- CLI SSH tunnel startup now defaults to 30 seconds to accommodate system
  `ssh` interactive approval flows. Python/Paramiko startup keeps its 5 second
  default; set `ssh_tunnel.ssh_timeout` lower when fail-fast behavior is
  preferred for unreachable bastions.

## [0.2.6] - 2026-06-08

### Fixed

- Resolved the `psql` / `clickhouse-client` CLI binaries through an explicit lookup (env override → `PATH` → OS-aware fallback) instead of relying solely on `PATH`. Homebrew keg-only `libpq` installs on macOS, where `psql` is not symlinked onto `PATH`, now work without manual `PATH` setup. The resolved path can be pinned with `MCP_READ_ONLY_SQL_PSQL_PATH` / `MCP_READ_ONLY_SQL_CLICKHOUSE_CLIENT_PATH`, and is cached per connector.

## [0.2.5] - 2026-04-21

### Added

- Added hot-reload regression tests covering connection add/change/remove flows, invalid live edits, and config changes that happen during a reload attempt.

### Fixed

- Reloaded `connections.yaml` automatically before both `list_connections` and `run_query_read_only`, without requiring an MCP server restart.
- Kept hot-reload state atomic by building connectors from a single file snapshot and only storing a config marker for the exact snapshot that was actually loaded.
- Preserved the last known good connections when live config edits are invalid or the config file is temporarily missing, while continuing to retry reloads on later tool calls.

## [0.2.2] - 2026-04-03

### Added

- Added `ty` as a supported development check for the full packaged `src/` tree.

### Changed

- Added repo-specific `AGENTS.md` guidance covering connector layout, shared timeout and SSH helpers, and the typed development workflow.
- Reworked `RELEASING.md` into an evergreen release checklist with explicit validation, tagging, and publish steps.

### Fixed

- Flushed the final buffered TSV line when PostgreSQL and ClickHouse CLI queries stream results to an output file.
- Hardened DBeaver credential import so missing or non-dictionary decrypted sections are ignored cleanly instead of being treated as valid connection data.

## [0.2.1] - 2026-04-02

### Changed

- Breaking: `run_query_read_only` now always writes successful query results under the managed state directory and returns the TSV file path instead of inline query output.
- Breaking: removed the `file_path` tool parameter and `max_result_bytes` configuration/result-size limit behavior.

### Fixed

- Restored Python connector executor compatibility so non-file query execution no longer passes unexpected positional arguments to synchronous workers or test stubs after the managed result-file refactor.

## [0.1.1] - 2026-03-29

### Added

- Root `CHANGELOG.md` using the Keep a Changelog format and seeded package history.

### Changed

- `project.urls.Changelog` now points to the in-repo changelog instead of the generic GitHub releases page.
- The release flow now treats changelog maintenance as a required step and reuses changelog sections for GitHub release notes.

## [0.1.0] - 2026-03-29

### Added

- Initial PyPI release for `uvx mcp-read-only-sql`.
- Canonical `src/mcp_read_only_sql` package layout and metadata-backed `__version__`.
- Root CLI subcommands for `import-dbeaver`, `validate-config`, `test-connection`, and `test-ssh-tunnel`.
- Package-native bootstrap commands for `--write-sample-config`, `--overwrite`, and `--print-paths`.
- Trusted PyPI publishing with a gated GitHub Actions release workflow and manual `pypi` approval.

### Changed

- Standardized the public CLI around the single `mcp-read-only-sql` command instead of separate top-level helper scripts.
- Kept both Python and external CLI connector modes as supported public workflows.
