# MCP Read-Only SQL Server

[![Tests](https://github.com/lukleh/mcp-read-only-sql/actions/workflows/test.yml/badge.svg)](https://github.com/lukleh/mcp-read-only-sql/actions/workflows/test.yml)

An MCP (Model Context Protocol) server that runs **read-only** SQL on PostgreSQL and ClickHouse,
directly or through an SSH tunnel.

## Security

Give the server a dedicated database login that can only read the data you want to share. The server
checks every query before it connects, asks the database for read-only mode, and applies timeouts, but
these checks are a filter and not a privilege boundary. They cannot see what views, casts, types and
existing functions do, and a timeout cannot undo a side effect.

[How read-only is enforced](READ_ONLY_ENFORCEMENT_MATRIX.md) describes the layers and their limits.

## Quick start

You need [uv](https://github.com/astral-sh/uv).

1. Write a sample config to `~/.config/lukleh/mcp-read-only-sql/connections.yaml`:

   ```bash
   uvx mcp-read-only-sql@latest --write-sample-config
   ```

   `@latest` matters: without it, `uvx` can keep running an old cached release.

2. Edit the file. Its comments describe the settings, and the sections below add what they do not
   say. It holds passwords, so keep it private. Changes apply to the next tool call, without a restart.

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
| ClickHouse with `cli` | `clickhouse-client`; 26.1 or newer for TLS through an SSH tunnel |
| SSH tunnels | `ssh` from OpenSSH 7.6 or newer |
| SSH tunnels with a password | `sshpass` |

If a client is not on `PATH`, set `MCP_READ_ONLY_SQL_PSQL_PATH` or
`MCP_READ_ONLY_SQL_CLICKHOUSE_CLIENT_PATH`.

`psql` 16 and older read results through a cursor. That rules out parallel plans, and the server can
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
`clickhouse-client`.

### PostgreSQL TLS

Without `sslmode`, libpq decides, and its default `prefer` falls back to an unencrypted connection.
Only `verify-ca` and `verify-full` protect against somebody intercepting the connection, and only
`verify-full` checks the hostname. Through an SSH tunnel it checks the hostname in `servers`.

`require`, `verify-ca` and `verify-full` also turn off GSSAPI encryption, because libpq would use it
in place of TLS. `sslrootcert: system` needs `cli`; give the Python driver a file such as
`/etc/ssl/cert.pem`.

### Several servers

Only the first server in `servers` is used, unless a query names another one. There is no load
balancing or failover. Keep the grants the same on all of them.

### SSH tunnels

- Tunnels use the system `ssh`, so `~/.ssh/config` applies and `host` can be an alias from it. Leave
  out `user` and `port` to take them from there, and `private_key` and `password` to use the agent.
- The bastion's key must already be in `known_hosts`. To add a new one, compare the fingerprint of
  the `ssh-keyscan` output with one from the bastion's operator first; `ssh-keyscan` does not verify
  anything.
- `host_key_checking: accept-new` ignores `UserKnownHostsFile` and `GlobalKnownHostsFile` from
  `~/.ssh/config`. Set `known_hosts_file` to use another file.
- A tunnel may take 30 seconds to start, so that you can approve a hardware key. Set `ssh_timeout`
  lower to fail faster.

### Extra PostgreSQL functions

`allowed_functions` adds functions to the built-in list of harmless ones. Each entry trusts **all
overloads** of the name, so only list functions in schemas that trusted roles control.

- Prefer `schema.name`. An entry without a schema works only for a bare call to a name that exists in
  a single visible schema, and never for built-in functions; write `pg_catalog.pg_ls_waldir`.
- Use the spelling in the catalog. PostgreSQL stores unquoted names in lower case.
- Entries do not allow the `alias.function` spelling. Call `function(alias)`.

### Import from DBeaver

```bash
uvx mcp-read-only-sql@latest import-dbeaver ~/Library/DBeaverData/workspace6/General/.dbeaver --dry-run
```

Without `--dry-run` it writes `connections.yaml`, with the decrypted passwords in it, and keeps a backup.

- A full import replaces the file, including settings you added by hand.
- `--only` updates the named connections and keeps your other settings. It keeps stored credentials
  that DBeaver does not have, and servers that are gone from DBeaver.
- Passphrases of SSH keys are not imported. Load those keys into `ssh-agent`.

## Development

[tests/README.md](tests/README.md) describes the test suite, and [RELEASING.md](RELEASING.md) the
releases. `just` lists shortcuts for common tasks.

## License

MIT
