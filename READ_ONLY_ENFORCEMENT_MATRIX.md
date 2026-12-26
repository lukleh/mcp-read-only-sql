# How read-only is enforced

Every query passes three layers, in both implementations:

1. **A check before connecting.** It refuses everything it does not know to be a read.
2. **The database's read-only mode**, in case the check misses something.
3. **Timeouts** for connecting and for each query.

None of them replaces a login that can only read. Review what it inherits, what `PUBLIC` may execute,
and `SECURITY DEFINER` functions, because the check cannot look inside functions, views, casts or types.

`tests/test_e2e_read_only.py` proves this against real databases, and
`tests/test_security_readonly_integration.py` tests the second layer alone.

## PostgreSQL

### Why the check is needed

A read-only transaction does not stop everything. For a role with the matching privilege, all of these
succeed inside `SET TRANSACTION READ ONLY`: `COPY ... TO PROGRAM`, `COPY ... TO '/path'`, `lo_export()`,
`pg_read_file()`, `pg_terminate_backend()`, `pg_reload_conf()`, `set_config()`, replication-slot
functions, `DO` blocks, `LOCK TABLE`, `ANALYZE`, `REINDEX`, `CLUSTER`, `CHECKPOINT`, `NOTIFY`, `LOAD`,
`DISCARD PLANS`, and a first `SET TRANSACTION READ WRITE`.

So the check parses the query with PostgreSQL's own grammar and accepts only `SELECT`, `EXPLAIN` and
`SHOW`, and only calls to functions on an allow-list.

### Why settings are sent with every query

The read-only mode, the timeout and the string settings are set inside the query's own transaction. A
connection pooler such as PgBouncer can hand each transaction to another server connection, so
settings of the session would not be reliable.

`client_encoding` and `standard_conforming_strings` are fixed so that the server splits strings the
way the check did. The CLI sends them in a separate command, because PostgreSQL parses a whole command
string before it runs any of it.

`psql` ignores its startup files here. Other libpq settings, such as environment variables and service
files, still supply connection defaults.

### Names that mean something else

PostgreSQL finds unqualified names through `search_path`, so another user's `public.length(text)`
could run in place of the built-in one. It also reads `alias.name` as the call `name(alias)` when there is no
such column, and `name(value)` as a cast when a type has that name. The server therefore looks up the names
in the same transaction, before the query runs.

This check is deliberately strict and sometimes refuses a harmless query. The error says which name is
the problem and how to write it. To avoid most of these cases, give the login a `search_path` with
only trusted schemas.

PostgreSQL 13 and older also resolve names inside some built-in SQL functions this way, and the check
does not cover that.

### Limits

- Queries with more than 10,000 operators and keywords are refused, because longer chains crash the
  parser.
- On databases that do not use UTF-8, quote names with non-ASCII letters and keep them within 63
  bytes, counting 4 for each such letter. `MULE_INTERNAL` databases are not supported.

## ClickHouse

Every query is sent with `readonly=1`. A login whose profile locks `readonly` to 0 or 2 is refused;
give it a profile with 1. If the profile locks `max_execution_time`, the server does not send its own
timeout. A refused query is never repeated with weaker settings.

`readonly=1` does not stop everything either:

- `generateSerialID` and `logTrace` write on the server.
- `hasColumnInTable` can connect to another server.
- Older servers run table functions such as `url()` and `remote()` in some places: in `DESCRIBE` before
  26.3, and inside `cluster()` or `viewIfPermitted()` before 24.3.
- Backups, and cancelling one's own queries, are
  [allowed by ClickHouse](https://clickhouse.com/docs/concepts/features/configuration/settings/permissions-for-queries).
- [`CHECK TABLE`](https://clickhouse.com/docs/sql-reference/statements/check-table) can restore missing checksums.

The check refuses all of these, but it cannot see them inside views and SQL user-defined functions. Take
backup, restore, administration and external-source privileges away from the login as well.

`SETTINGS` and `FORMAT` clauses are refused too, because they could undo `readonly` or break the result
file. The error messages describe the other refusals and what to write instead.

`clickhouse-client` keeps its normal configuration, so that its certificates and sign-in options work.
Review it as part of the setup.
