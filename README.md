# MCP Read-Only SQL Server

[![Tests](https://github.com/lukleh/mcp-read-only-sql/actions/workflows/test.yml/badge.svg)](https://github.com/lukleh/mcp-read-only-sql/actions/workflows/test.yml)

Lets an AI assistant such as Claude Code or Codex query your PostgreSQL and ClickHouse databases with
**read-only** SQL. It is an MCP (Model Context Protocol) server.

Ask, for example:

- "Which tables hold orders, and how are they related?"
- "Compare last week's sign-ups with the week before."

What it offers:

- Many databases in one config file, which it can import from DBeaver.
- Connections through an SSH tunnel.
- Your installed `psql` and `clickhouse-client`, or bundled Python drivers that need no client.
- Results saved to files, so a large result does not fill the assistant's context.
- Several layers of read-only checks, a timeout and a size limit for every query.

## Security

Give the server a dedicated database login that can only read the data you want to share. The server
checks every query before it connects, asks the database for read-only mode, and applies timeouts, but
these checks are a filter and not a privilege boundary. They cannot see what views, casts, types and
existing functions do, and a timeout cannot undo a side effect.

[How read-only is enforced](https://github.com/lukleh/mcp-read-only-sql/blob/main/READ_ONLY_ENFORCEMENT_MATRIX.md) describes the layers and their limits.

## Quick start

You need [uv](https://github.com/astral-sh/uv).

1. Write a sample config to `~/.config/lukleh/mcp-read-only-sql/connections.yaml`:

   ```bash
   uvx mcp-read-only-sql@latest --write-sample-config
   ```

   `@latest` matters: without it, `uvx` can keep running an old cached release.

2. Edit the file: keep the example closest to your database, fill it in, and delete the others. The
   comments describe the settings, and the sections below add what they do not say. The file holds
   passwords, so keep it private. Changes apply to the next tool call, without a restart.
   After an invalid edit the server keeps the old settings, so to revoke access, change the login in
   the database.

3. Check it:

   ```bash
   uvx mcp-read-only-sql@latest test-connection
   ```

4. Add the server to your MCP client:

   ```bash
   claude mcp add mcp-read-only-sql -- uvx mcp-read-only-sql@latest
   ```

   ```bash
   codex mcp add mcp-read-only-sql -- uvx mcp-read-only-sql@latest
   ```

`uvx mcp-read-only-sql@latest --help` lists the other options and commands.

## Implementations

`implementation: cli` (the default) runs the official database clients. `implementation: python` uses
the bundled drivers and needs no database client.

| Needed for | Program |
|---|---|
| PostgreSQL with `cli` | `psql` 12 or newer; 17 or newer is better, see below |
| ClickHouse with `cli` | `clickhouse-client` |
| SSH tunnels | `ssh` from OpenSSH 7.6 or newer |
| SSH tunnels with a password | `sshpass` |
| DBeaver import with saved passwords | `openssl` |

`psql` 16 and older use a cursor for queries that start with `SELECT`. That rules out parallel plans, and PostgreSQL can
keep working for up to one more `query_timeout` after the call has timed out.

## Results

A query returns the path of a tab-separated file in `~/.local/state/lukleh/mcp-read-only-sql/results/`.
**The files stay there until you delete them.** Only your user can read them.

- PostgreSQL: quoted like `psql --csv`. NULL and the empty string are both empty.
- ClickHouse: `TabSeparatedWithNames`, with `\N` for NULL and backslash escapes.

## Configuration notes

### ClickHouse ports

`clickhouse-client` speaks the native protocol and the Python driver speaks HTTP. The standard ports
are converted to the one the implementation needs: 8123 and 9000, and with TLS 8443 and 9440.

Other ports are used as they are and always without TLS. A proxy such as HAProxy usually serves HTTP,
so use `implementation: python` there. "Unexpected packet" errors from `cli` are a sign of this.

The Python driver verifies TLS certificates. For `cli`, verification depends on the configuration of
`clickhouse-client`, so turn on strict certificate and hostname checks there.

### PostgreSQL TLS

Without `sslmode`, libpq decides, and its default `prefer` falls back to an unencrypted connection.
Only `verify-ca` and `verify-full` protect against somebody intercepting the connection, and only
`verify-full` checks the hostname. Through an SSH tunnel it checks the hostname in `servers`.

### Several servers

Keep the grants the same on all `servers` of a connection, and on all servers behind a shared address
such as a load balancer.

### SSH tunnels

Tunnels use the system `ssh`, so `~/.ssh/config` applies and `host` can be an alias from it. Leave out
`user` and `port` to take them from there, and `private_key` and `password` to use the agent.

### Extra PostgreSQL functions

`allowed_functions` adds functions to the built-in list of harmless ones. Each entry trusts **all
overloads** of the name, so only list functions in schemas that trusted roles control.

Prefer `schema.name`, spelled as in the catalog: PostgreSQL stores unquoted names in lower case.

### Import from DBeaver

```bash
uvx mcp-read-only-sql@latest import-dbeaver ~/Library/DBeaverData/workspace6/General/.dbeaver --dry-run
```

Without `--dry-run` it writes `connections.yaml`, with the decrypted passwords in it, and keeps a backup.

- A full import replaces the file, including settings you added by hand.
- `--only` updates the named connections and keeps your other settings. It also keeps servers that are
  gone from DBeaver and stored credentials that DBeaver does not have. To remove those, run a full
  import or edit the file.

## Development

Both implementations stay fully supported.

[tests/README.md](https://github.com/lukleh/mcp-read-only-sql/blob/main/tests/README.md) describes the test suite, and
[RELEASING.md](https://github.com/lukleh/mcp-read-only-sql/blob/main/RELEASING.md) the
releases. `just` lists shortcuts for common tasks.

## License

MIT
