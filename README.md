# MCP Read-Only SQL Server

[![Tests](https://github.com/lukleh/mcp-read-only-sql/actions/workflows/test.yml/badge.svg)](https://github.com/lukleh/mcp-read-only-sql/actions/workflows/test.yml)

A secure MCP (Model Context Protocol) server that provides **read-only** SQL access to PostgreSQL and ClickHouse databases with built-in safety features.

> Default layout:
> - Config: `~/.config/lukleh/mcp-read-only-sql/connections.yaml`
> - Credentials: stored in `connections.yaml`
> - State: `~/.local/state/lukleh/mcp-read-only-sql/`
> - Query results: `~/.local/state/lukleh/mcp-read-only-sql/results/`
> - Cache: `~/.cache/lukleh/mcp-read-only-sql/`

## Security

Use a dedicated login with only the read permissions needed for the selected data.
The connectors check the statement before connecting, request database read-only
mode, and enforce timeouts. A timeout limits waiting and cannot undo side effects.
Keep grants consistent on every backend behind a shared endpoint.

Successful query results are written to `state_dir/results` with `0600` permissions instead of being returned inline.

### How Read-Only Is Enforced

- **PostgreSQL (both implementations)** – Every query is parsed with PostgreSQL's own grammar (`pglast`) before it leaves the server. Only `SELECT`, `EXPLAIN` and `SHOW` shapes are accepted, and explicit calls must pass the function allow-list. This refuses the things a read-only transaction alone does not stop, such as `COPY ... TO PROGRAM`, `DO` blocks, and calls like `pg_terminate_backend()` or `pg_read_file()`. The list can be extended per connection with `allowed_functions`.
- **PostgreSQL (Python)** – Every statement runs inside one explicit transaction whose first statement is `SET TRANSACTION READ ONLY; SET LOCAL standard_conforming_strings = on; SET LOCAL statement_timeout = ...`, and the connection uses `client_encoding=UTF8`, so the server splits string literals the way the guard did. Nothing is session state, so the guarantees hold behind a transaction pooler such as PgBouncer. Connections also ask for `default_transaction_read_only=on` at startup and fall back without it when a pooler rejects the option. SELECT-shaped statements are read through a server-side cursor in batches.
- **PostgreSQL (CLI)** – Queries are wrapped in a transaction that issues `SET TRANSACTION READ ONLY;` and pins `client_encoding` and `standard_conforming_strings` in a separate command before the query is parsed. Only a single statement (plus optional trailing semicolon) is forwarded, and all `psql` invocations include `--single-transaction`, `-v ON_ERROR_STOP=1`, and `PGOPTIONS=-c default_transaction_read_only=on` for defence in depth.
- **ClickHouse (both implementations)** – The client accepts read query forms including `SELECT`, `WITH … SELECT`, `SHOW`, `DESCRIBE`, `EXISTS`, and `EXPLAIN` of reads. It refuses unknown commands, writes, administration, backups, restores, and session changes. It also refuses `PARALLEL WITH` and `SETTINGS` clauses at any depth; `SHOW SETTINGS` and `system.settings` still work. Some calls that `readonly=1` lets through are refused too: `generateSerialID` and `logTrace`, which write on the server, `DESCRIBE` of a table function such as `url()` or `remote()`, `hasColumnInTable`, `viewIfPermitted`, and any function call inside the arguments of `cluster()` or `clusterAllReplicas()` other than `merge`, `numbers` or `view`, which can send data to another server on some versions. Write the cluster name literally and omit the sharding key. A column or alias named `generateSerialID`, `logTrace` or `hasColumnInTable`, in any letter case, cannot be queried. Describe a subquery instead, such as `DESCRIBE (SELECT * FROM numbers(3))`, and query `system.columns` instead of `hasColumnInTable`. Heredoc tags may contain only letters, digits and underscores. The CLI implementation also refuses comments with `clickhouse-client` test hints such as `{ serverError 395 }`, which can make a failed query look complete. A comment is refused when its first `{...}` contains `echo`, `echoOn` or `echoOff` as a word, or `retry`, `error`, `serverError` or `clientError` as a word that no quote follows directly: `{"title": "error rate"}` and `{"echo": 1}` are refused, while `{"app": "dbt", "error": 1}` keeps working. Backslashes in quoted names are refused, because escapes could disguise these functions. The client cannot see such calls inside views or SQL user-defined functions. The command check uses tokens so keywords in strings and comments remain data.
- **ClickHouse profiles** – Both implementations send `readonly=1` with every user query, even if the settings probe found mode 1 already locked. A profile locked to 0 or 2 is refused. Switch mode-2 logins to a dedicated mode-1 profile. A locked `max_execution_time` is omitted, and the profile is read again before each query until it allows the setting. Failed queries are never retried with weaker settings. Remove backup, restore, administration and unnecessary external-source privileges as well. See [ClickHouse query permissions](https://clickhouse.com/docs/concepts/features/configuration/settings/permissions-for-queries).

The shared connector base also applies hard timeouts, giving the MCP server deterministic behaviour even if the database misbehaves.

The PostgreSQL CLI ignores psql startup files. Other libpq environment and service
configuration can still supply connection defaults, including startup options;
the explicit read-only transaction and statement policy remain enforced for every
query. ClickHouse CLI retains its normal client configuration so configured CA
certificates and authentication options continue to work. Explicit connection,
output-format, and read-only flags take precedence; review the remaining client
settings as part of the connection configuration.

`connection_timeout` uses positive whole seconds for both database types and
implementations. An integer-valued float such as `10.0` is normalized to `10`;
fractions such as `0.5` are rejected rather than truncated by a client. PostgreSQL
limits this setting to 2,147,483,647 seconds. `query_timeout` may use positive
fractional seconds for the application deadline. PostgreSQL statement timeouts have a one-millisecond minimum so they cannot round down to disabled.

`psql` 16 and older read `SELECT` results through a cursor, which rules out parallel
plans and can make heavy queries slower. The server's statement timeout then applies
to each batch of rows, so it may keep working for up to one more `query_timeout` after
the call has timed out. Use `psql` 17 or newer to avoid both.

`max_result_file_bytes` limits the size of each result file. It is a positive whole
number of bytes and defaults to 268435456 (256 MiB). The limit is checked while the
result is written: a larger result ends the call with an error and no file is
kept. With `psql` the server may still finish its current step, up to `query_timeout`. It replaces the `max_result_bytes` setting removed in 0.2.1, which limited
results returned inline and is still refused.

ClickHouse queries must omit explicit output `FORMAT` clauses, including on
`SHOW` and `EXPLAIN`; the connector selects the managed TSV format. Unsupported
syntax involving `FORMAT` is refused with guidance to remove the output clause
or quote an identifier named `FORMAT`.

A trailing `AS format` alias and calls to `format(...)` work with native
ClickHouse literals. When a possible output clause needs a dialect parse,
the guard treats hex and bit literals as strings in the parser copy only.
Ambiguous uses alongside Unicode quote delimiters or ClickHouse-only
whitespace can still require quoting the identifier as `"format"`.

On PostgreSQL databases that do not use UTF-8, quote names that contain
non-ASCII letters and keep them within 63 bytes, counting 4 for each such
letter. The server could otherwise
read them differently from the guard.

PostgreSQL also checks visible function, operator and type definitions in the
query transaction. PostgreSQL can read `length(value)` as a cast to a type named
`length`, so such a type refuses the call as well. If the login searches another
schema before `pg_catalog`, a type or system view there must not hide a built-in
one the query uses. A visible `public.length(integer)` can cause `length('abc')` to be
refused. Use `pg_catalog.length(...)` or `OPERATOR(pg_catalog.<operator>)`
for explicit calls. Restrict the login's `search_path` to trusted schemas for
implicit comparisons and field references. PostgreSQL can interpret a field as
a function of a row. The guard looks up aliases in the whole query, including
outer queries, CTEs and `UNION`, and checks the table's column metadata before
treating a qualified name as a possible function call. If the source is unclear,
for example after a wildcard projection, and a visible function has the same
name as the column, the query is refused. Give the column another name in a
subquery and use that, or drop the alias if no other table there has a column
of that name.

An `allowed_functions` entry without a schema does not cover built-in functions.
Write `pg_catalog.pg_ls_waldir` rather than `pg_ls_waldir`. Entries never allow
the `alias.function` spelling; call the function as `function(alias)`.

A PostgreSQL query may contain up to 10,000 operators and keywords; longer
chains can crash the parser. Numbers, strings, `NULL` and booleans in lists do
not count, but casts do.
Databases with the `MULE_INTERNAL` encoding are not supported, because
PostgreSQL cannot convert it to UTF-8.

Review inherited and PUBLIC execution rights, security-definer
routines, views, casts and types. Client checks cannot inspect their behavior.

See the [enforcement matrix](READ_ONLY_ENFORCEMENT_MATRIX.md) for the controls
and the tests that exercise them.

## Key Features

- **Read-only enforcement** - Multiple layers of protection against writes
- **Multi-database support** - PostgreSQL and ClickHouse
- **Dual implementations** - Choose between Python (database drivers in the package) or CLI (uses `psql`/`clickhouse-client`)
- **SSH tunnel support** - Tunnels go through the system `ssh` for both implementations: key authentication, password authentication with `sshpass`, agent-loaded identities and host certificates, and `ssh`'s own host-key verification
- **Security built-in** - Timeouts, result size limit, managed result files, session controls
- **DBeaver import** - Import existing connections easily

## Prerequisites

- [uv](https://github.com/astral-sh/uv) for package installs and ephemeral `uvx` runs
- `ssh` (OpenSSH 7.6 or newer) if any connection uses an SSH tunnel; both implementations tunnel through it
- `psql` 12 or newer if you want PostgreSQL connections with `implementation: cli` (its CSV output mode is used)
- `clickhouse-client` if you want ClickHouse connections with `implementation: cli`
- `sshpass` only if you want SSH tunnels with password authentication
- [just](https://github.com/casey/just) is optional and only needed for repo-local contributor workflows

Install the optional CLI binaries with your operating system's package manager or the official PostgreSQL / ClickHouse packages for your environment.

The CLI binaries are located via the override environment variable (`MCP_READ_ONLY_SQL_PSQL_PATH` / `MCP_READ_ONLY_SQL_CLICKHOUSE_CLIENT_PATH`) if set, then `PATH`, then OS-specific fallback locations (e.g. Homebrew keg-only `libpq` on macOS, packaged PostgreSQL directories on Linux). If a binary is installed somewhere not on `PATH`, set the matching variable to its full path.

The SQL package keeps both execution models first-class:

- `implementation: cli` uses the official database client binaries you already trust in operations.
- `implementation: python` stays fully supported when you want a setup with no external database client binaries.

You can verify optional CLI dependencies with:

```bash
psql --version
clickhouse-client --version
sshpass -V
```

## Quick Start

### 1. Install or Run the Server

For the published package, prefer `@latest` with `uvx`:

```bash
uvx mcp-read-only-sql@latest --write-sample-config
```

Or install it once and reuse the command directly:

```bash
uv tool install mcp-read-only-sql
mcp-read-only-sql --write-sample-config
```

When using `uvx` with the published package, prefer
`mcp-read-only-sql@latest` in user-facing docs and MCP client configs. This
avoids reusing a stale cached tool environment after a new release is
published.

For one-off runs from this checkout, use `uvx --from .`:

```bash
uvx --from . mcp-read-only-sql --write-sample-config
```

For a persistent local install from this checkout:

```bash
uv tool install .
mcp-read-only-sql --write-sample-config
```

For checkout-based commands below, you can replace `uvx --from . mcp-read-only-sql`
with `uvx mcp-read-only-sql@latest` once you want to use the published package instead.

That creates:

- `~/.config/lukleh/mcp-read-only-sql/connections.yaml`
- `~/.local/state/lukleh/mcp-read-only-sql/`
- `~/.local/state/lukleh/mcp-read-only-sql/results/`
- `~/.cache/lukleh/mcp-read-only-sql/`

### 2. Choose an Implementation Per Connection

`connections.yaml` supports both implementations side by side:

```yaml
- connection_name: postgres_cli
  type: postgresql
  implementation: cli
  servers:
    - "db.example.com:5432"
  db: analytics
  username: analyst
  password: change_me

- connection_name: clickhouse_python
  type: clickhouse
  implementation: python
  servers:
    - "analytics.example.com:8123"
  db: default
  username: analyst
  password: change_me
```

Use CLI mode when you want the behavior of `psql` or `clickhouse-client`, or when those tools are already part of your operational setup. Use Python mode when you want a package-only setup with no extra system binaries.

### 3. Import or Edit `connections.yaml`

You can edit the generated sample directly, or import a DBeaver workspace.

IPv6 server strings with an explicit port use `[2001:db8::1]:5432`. Use
`[2001:db8::1]` for the database's default port, or a mapping such as
`{host: "2001:db8::1", port: 5432}`. Unambiguous bare literals such as `::1`
also use the default port. Strings such as `2001:db8::1:5432` are rejected:
they can mean either one address or an address plus a port. Older versions
split those strings at the final colon, so bracket legacy endpoints explicitly
when upgrading rather than allowing a silent destination change.

Import a DBeaver workspace with:

```bash
uvx --from . mcp-read-only-sql import-dbeaver \
  ~/Library/DBeaverData/workspace6/General/.dbeaver
```

That writes `connections.yaml` with any decrypted passwords stored directly in the file. The importer writes user-only permissions and keeps timestamped backups when it overwrites an existing file.
When `--only` updates an entry containing multiple cluster servers, existing
servers are retained so an unselected member cannot disappear. Use a full import
to remove obsolete cluster endpoints.
Partial updates that change shared login, database, or SSH
settings are refused; run a full import so affected servers can be regrouped.
An imported cluster member whose name differs from the stored cluster name is
matched only when its endpoint has one compatible existing multi-server cluster;
single-server manual profiles are not renamed or replaced. Ambiguous matches are
refused. Database, available login and SSH route must also match;
a shared network endpoint alone never identifies an existing connection.
An explicit different login or database remains a separate connection; when
credentials are unavailable and endpoint ownership is unclear, the import refuses
to guess which stored entry to update.
Partial imports preserve the existing implementation, connection options not
managed by DBeaver and SSH options such as
`known_hosts_file`, `host_key_checking`, and `ssh_timeout`, and retain stored
credentials when DBeaver cannot supply them and their destination and login are
unchanged. Missing credentials for a changed database or SSH identity cause a safe
refusal, so a stored secret cannot be sent to a different host or account.
Empty or missing imported passwords do not clear stored credentials during a
partial import. Edit the configuration directly to clear them. A full import is
authoritative and can remove manually added settings, so review its dry-run
preview before using it to regroup connections.

Connections that normalize to the same name are accepted only when cluster
merging combines them into one output connection with matching shared settings.
With `--only`, both colliding records must be selected for that exemption.
Distinct output connections must have unique names. With `--no-merge`, duplicate
names are refused even for otherwise matching cluster members. Collision errors
include both DBeaver display names and internal IDs so the entries can be renamed.

The importer refuses symlinked output and backup paths, including unchanged
imports. For a dotfiles-managed configuration, pass its real target explicitly
with `--output`. Writes flush a private sibling temporary file before atomic
replacement; this guarantees private, complete replacement, not durability through
power loss. The final configuration directory is created privately; intermediate
parent directories retain normal umask behavior.

Plaintext DBeaver credential files can be imported even when OpenSSL is unavailable.
Encrypted SSH private-key passphrases are not imported as account passwords: the
importer warns and leaves the passphrase out of `connections.yaml`. Unlock those
keys through `ssh-agent` before connecting.

> `connections.yaml` contains credentials. Keep it private, do not commit it, and restart the MCP process after editing it so changes take effect.

To allow a connection to access multiple databases, add an explicit allowlist:

```yaml
- connection_name: analytics_multi
  type: postgresql
  servers:
    - "analytics.example.com:5432"
  allowed_databases:
    - analytics
    - reporting
  default_database: analytics
  username: analyst
  password: change_me
```

If you only set `db`, that single database is implicitly the allowlist.

For trusted PostgreSQL functions outside the built-in list, prefer
`schema.name` entries under `allowed_functions` and call them explicitly.
A bare call is accepted only when all visible definitions are in the listed
schemas, including any catalog overloads. A bare entry grants only bare calls
in a single visible schema and cannot authorize new catalog functions.
Qualified entries take precedence. Each entry trusts **all overloads** of the
name within its scope. Only grant names in schemas that trusted roles control.

Entries match catalog spelling exactly, including case. PostgreSQL folds unquoted
SQL names to lower case, so use `public.helper` for `public.helper()` and
`Public.Helper` only for an actual quoted `"Public"."Helper"()` function.
Explicitly excluded catalog functions cannot be re-enabled through this setting.

```yaml
- connection_name: analytics
  type: postgresql
  servers:
    - "analytics.example.com:5432"
  db: analytics
  username: analyst
  password: change_me
  allowed_functions:
    - public.customer_segment
    - st_distance
```

### 4. Validate and Test Connections

The package includes management subcommands for connection validation and dry-run testing.

Runtime loading and `validate-config` use the same structural rules. Server ports
must be integer YAML values, and database usernames and SSH hosts must be nonempty
strings. SSH user and port may be omitted or `null`; otherwise the user must be a
nonempty string and the port an integer. Obsolete credential fields must be removed
even from disabled SSH tunnels. Older configurations that loaded despite validator
errors need these corrections before upgrading. Validation reports the first structural error per
connection; environment checks run after the complete configuration loads.

Run the management commands with:

```bash
uvx --from . mcp-read-only-sql validate-config
uvx --from . mcp-read-only-sql test-connection
uvx --from . mcp-read-only-sql test-connection my_postgres
uvx --from . mcp-read-only-sql test-ssh-tunnel
uvx --from . mcp-read-only-sql --print-paths
```

If you are working from a clone, the same helpers are available through `just`:

```bash
just validate
just test-connection
just test-connection my_postgres
just print-paths
```

### 5. Add the MCP Server to Your Client

For Claude Code:

```bash
claude mcp add mcp-read-only-sql -- uvx mcp-read-only-sql@latest
```

For Codex:

```bash
codex mcp add mcp-read-only-sql -- uvx mcp-read-only-sql@latest
```

For manual testing with a different config root:

```bash
uvx mcp-read-only-sql@latest --config-dir /path/to/config-dir --print-paths
```

## MCP Tools

### `run_query_read_only`
Execute read-only SQL queries on configured databases.

```json
{
  "connection_name": "my_postgres",
  "query": "SELECT * FROM users LIMIT 10",
  "database": "analytics",
  "server": "db2.example.com"
}
```

**Parameters:**
- `connection_name` (required): Identifier returned by list_connections
- `query` (required): SQL text that must remain read-only
- `database` (optional): Database to use (must be listed in the connection's allowlist).
- `server` (optional): Hostname to target a specific server. If not provided, uses the first server in the connection's list.

**Returns:** Absolute path to a TSV file created under the server's managed
state directory, typically `~/.local/state/lukleh/mcp-read-only-sql/results/`.
Successful query results are persisted with `0600` permissions and are no
longer returned inline on success.

Result directory names use at most the first 100 sanitized ASCII
characters plus a digest of the full name. A previously returned absolute result
path remains readable after this naming rule changes.

The file holds a header line and one line per row, tab-separated. For
PostgreSQL both implementations follow the quoting rules of `psql --csv`:
NULL and the empty string are empty, and a value containing a tab, a double
quote or a line break is enclosed in double quotes with inner quotes doubled,
so such a row may span several lines. ClickHouse results use ClickHouse's own
`TabSeparatedWithNames` escaping (`\N` for NULL, backslash escapes).

Result files accumulate under `state_dir/results/` until you remove them.
If you do not want to retain old query output, periodically clean
`~/.local/state/lukleh/mcp-read-only-sql/results/`.

### `list_connections`
List all available database connections.

**Returns:** Tab-separated text with columns `name`, `type`, `description`,
`servers`, `database`, `databases`, and `user`. `database` is the default database,
while `databases` lists the allowlisted databases (comma-separated). The `servers`
column lists comma-separated hostnames after resolving SSH/VPN tunnels, so entries
reflect the endpoints the agent should reference.
Fields containing tabs, quotes, or line breaks use CSV quoting with a tab
separator, like PostgreSQL result files. Read the response with a TSV-aware
CSV parser rather than splitting it into physical lines.

## Implementation Matrix

### Database Support by Implementation

| Feature | PostgreSQL CLI | PostgreSQL Python | ClickHouse CLI | ClickHouse Python |
|---------|---------------|-------------------|----------------|-------------------|
| **Protocol** | Native PostgreSQL | Native PostgreSQL | Native ClickHouse | HTTP/HTTPS |
| **Default Port** | 5432 | 5432 | 9000 | 8123 |
| **Supported Ports** | Any PostgreSQL port | Any PostgreSQL port | 9000, 9440 (native + TLS) | 8123 (HTTP), 8443 (HTTPS) |
| **TLS/SSL Support** | ✅ Yes (`sslmode`) | ✅ Yes (`sslmode`) | ✅ Yes (--secure for 9440) | ✅ Yes (HTTPS on 8443) |
| **Read-Only Method** | `SET TRANSACTION READ ONLY` | `SET TRANSACTION READ ONLY` | `--readonly=1` flag | `readonly=1` setting |
| **SSH Key Auth** | ✅ Yes | ✅ Yes | ✅ Yes | ✅ Yes |
| **SSH Password Auth** | ✅ Yes (requires `sshpass`) | ✅ Yes (requires `sshpass`) | ✅ Yes (requires `sshpass`) | ✅ Yes (requires `sshpass`) |
| **Timeout Control** | ✅ Via SQL | ✅ Driver-level | ✅ CLI flags | ✅ Driver-level |
| **Result Streaming** | ✅ Yes (1000 rows at a time; `psql` 16 and older only for queries that start with `SELECT`) | ✅ Yes (server-side cursor, 1000 rows per fetch) | ✅ Yes | ✅ Yes |
| **Binary Required** | `psql` (+ `ssh` for tunnels) | `ssh` for tunnels | `clickhouse-client` (+ `ssh` for tunnels) | `ssh` for tunnels |

### ClickHouse Port Compatibility

| Port | Protocol | CLI Support | Python Support | Notes |
|------|----------|-------------|----------------|-------|
| 8123 | HTTP | ⚠️ Auto-converts to 9000 | ✅ Native support | Default HTTP interface |
| 8443 | HTTPS | ⚠️ Auto-converts to 9440 (--secure) | ✅ Native support | Secure HTTP interface |
| 9000 | Native TCP | ✅ Native support | ⚠️ Auto-converts to 8123 | Default native protocol |
| 9440 | Native TCP (TLS) | ✅ Native support (--secure) | ⚠️ Auto-converts to 8443 (HTTPS) | Secure native protocol |
| Custom (e.g., 2650) | Usually HTTP | ❌ No conversion | ✅ Yes | HAProxy/Load balancers - NO auto-conversion |

**Important Notes:**
- **ClickHouse CLI** (`clickhouse-client`) uses native protocol ports (9000, 9440)
- **ClickHouse Python** (using `clickhouse-connect`) uses HTTP/HTTPS ports (8123, 8443)
- **TLS through SSH** preserves the configured remote database hostname for TLS identity checks while connecting through a local forwarded port. The CLI retains the native client's OpenSSL trust and verification settings; configure strict certificate verification there to require certificate and hostname checks. It requires `clickhouse-client` 26.1 or newer for `--tls-sni-override`; older clients report an upgrade error. The Python path verifies certificates by default with the packaged driver.
- **Custom TLS ports are not supported by the current port heuristic.** Ports 8443 and 9440 select TLS; other custom ports select plaintext. Use a supported TLS port rather than pointing a TLS endpoint at a custom port.
- Port mismatches are automatically handled - see below

**Automatic Port Handling (Bidirectional):**

*ClickHouse Python Implementation:*
- **Direct connections**: Port 9000 → automatically uses port 8123 on the same host
- **SSH tunnels**: Port 9000 → automatically tunnels to remote port 8123
- **SSH tunnels**: Port 9440 → automatically tunnels to remote port 8443

*ClickHouse CLI Implementation:*
- **Direct connections**: Port 8123 → automatically uses port 9000 on the same host
- **SSH tunnels**: Port 8123 → automatically tunnels to remote port 9000
- **SSH tunnels**: Port 8443 → automatically tunnels to remote port 9440

✨ **This means you can use the same configuration for both CLI and Python implementations, regardless of which port you specify (8123 or 9000) - each implementation will automatically convert to the correct protocol port it needs!**

### Choosing an Implementation

**Use CLI implementation when:**
- You have the database CLI tools installed (`psql`, `clickhouse-client`)
- You prefer not to install Python database drivers
- You're connecting to ClickHouse on native ports (9000, 9440)
- You want the exact behavior of the official CLI tools

**Use Python implementation when:**
- You want no database client binaries
- You're connecting to ClickHouse HTTP interface (port 8123, 8443)
- You want more programmatic control over connections

## Configuration Notes

### HAProxy and Custom Ports

When using **HAProxy** or other proxy servers with ClickHouse:

- **HAProxy typically provides HTTP interface** on custom ports (e.g., 2650, 8000, etc.)
- **Custom ports are NOT auto-converted** - the system only converts standard ports (8123, 8443, 9000, 9440)
- **For HAProxy connections**: Use `implementation: python` since HAProxy usually proxies HTTP traffic
- If you get "Unexpected packet" errors with CLI on custom ports, switch to Python implementation

Example HAProxy configuration:
```yaml
- connection_name: clickhouse_haproxy
  type: clickhouse
  servers:
  - haproxy-server:2650  # Custom HAProxy port
  implementation: python  # Use Python for HTTP protocol
  # ... other settings
```

### PostgreSQL TLS

Set `sslmode` to one of libpq's modes: `disable`, `allow`, `prefer`, `require`,
`verify-ca` or `verify-full`. Both implementations use it.

```yaml
- connection_name: analytics
  type: postgresql
  servers:
    - "db.example.com:5432"
  db: analytics
  username: analyst
  password: change_me
  sslmode: verify-full
  sslrootcert: ~/certs/company-ca.crt
```

- Without `sslmode`, libpq decides: `PGSSLMODE` or a service file if set, otherwise `prefer`, which falls back to an unencrypted connection. Only `verify-ca` and `verify-full` protect against somebody intercepting the connection; `verify-full` also checks the hostname.
- A configured value overrides the environment and service files. `require`, `verify-ca` and `verify-full` also turn off GSSAPI encryption, because libpq would use it in place of TLS.
- `sslrootcert` is a CA file, or `system` for the system's trusted roots (needs `verify-full`, `implementation: cli` and `psql` 16 or newer; the Python driver cannot find the system's roots, so give it a file such as `/etc/ssl/cert.pem`). It requires `verify-ca` or `verify-full`, because libpq may ignore it in other modes. Without it libpq uses `PGSSLROOTCERT` or `~/.postgresql/root.crt`.
- Through an SSH tunnel, `verify-full` checks the certificate against the hostname in `servers`, not the local end of the tunnel.
- Both settings are refused for ClickHouse, where the port selects TLS.

### Multiple Servers
When multiple servers are specified in a connection's configuration, the system currently uses only the first server in the list. Load balancing across servers is not implemented.

### SSH Authentication

- **One tunnel**: Both implementations start the system `ssh` for the tunnel, with support for keys, agents, certificates, and `~/.ssh/config`. `ssh_tunnel.private_key` is passed with `-i`; `ssh_tunnel.password` needs `sshpass`
- **SSH agent / identity fallback**: Omit both `private_key` and `password` and `ssh` runs without `-i`, so agent identities and matching identity options are used.
- **OpenSSH Host aliases**: `ssh_tunnel.host` is required and may name a `Host` alias from `~/.ssh/config`. Omit `user` and `port` (or set them to `null`) to inherit OpenSSH's `User` and `Port` settings and defaults. An explicit `user` or `port` overrides that setting independently. Previously an omitted port forced 22; set `port: 22` explicitly to keep that behavior. DBeaver imports write an explicit SSH port, including 22, to preserve the imported route.
- **Timeout behavior**: Tunnel startup defaults to 30 seconds to allow `ssh` interactive approval flows such as hardware tokens or short-lived certificate prompts. Set `ssh_tunnel.ssh_timeout` to a lower value when fail-fast behavior is preferred for unreachable bastions.
- **Cancellation cleanup**: Cancellation and timeout deadlines stop and reap owned SSH processes before returning. Cleanup gives `sshpass` up to 0.25 seconds to forward `SIGTERM` to its SSH child before forcing termination; ordinary tunnel shutdown allows 5 seconds. A hard timeout marks when cancellation begins, so process construction, cleanup, and operating-system reaping can add time before the call returns.
- **Host-key verification**: `ssh` verifies the bastion's host key, and by default the key must already be known: `ssh_tunnel.host_key_checking` takes the OpenSSH `StrictHostKeyChecking` values and defaults to `yes`. A bastion you have connected to with `ssh` before is already known. To provision one you have not, fetch its key with `ssh-keyscan -p <port> <host>`, compare the fingerprint (`ssh-keygen -lf` on the output) with one you got from the bastion's operator or console, and only then append the line to `~/.ssh/known_hosts`; `ssh-keyscan` itself does not verify anything, so appending it unseen is trust on first use, which is what `accept-new` does with a safety check. `ssh_tunnel.known_hosts_file` can point at another file; `/etc/ssh/ssh_known_hosts` is read as well. `accept-new` is the explicit trust-on-first-use mode: the bastion is recorded on first use and refused if its key changes, and because `ssh` only warns when it cannot write the file, the tunnel passes known_hosts files explicitly and checks that a first-use key was saved. It uses `ssh_tunnel.known_hosts_file` when set, otherwise the standard user and global files. This mode overrides `UserKnownHostsFile` and `GlobalKnownHostsFile` from `~/.ssh/config`; set `ssh_tunnel.known_hosts_file` to use a custom file. `HostKeyAlias` and `HostName` still apply. A bastion covered only by an `@cert-authority` entry is always connected to strictly, so a valid host certificate connects and a raw key is refused rather than recorded. `no` restores the previous behaviour: every key is trusted and none is recorded. A changed key surfaces as an `SSH:` error naming host key verification; remove the stale line from the file once you have confirmed the new key.

For example, keep the bastion's hostname, login, and port together in `~/.ssh/config`:

```sshconfig
Host production-bastion
    HostName bastion.example.com
    User deploy
    Port 2222
```

Then add this to the database connection in `connections.yaml`:

```yaml
ssh_tunnel:
  host: production-bastion
```

The tunnel uses `deploy@bastion.example.com` on port 2222. Changes to the alias's
user or port also apply to the tunnel, without duplicating them in the connection.
