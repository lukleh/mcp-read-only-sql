# Read-Only Enforcement Matrix

Both implementations reject prohibited statement families before connection
with `ReadOnlyQueryError`. Database errors apply when a statement reaches the
server. A client refusal alone provides no evidence of a server refusal.
The tables describe covered cases. Server versions, privileges and installed
extensions affect the remaining behavior.

## PostgreSQL

**Connector recap**

- Both: `sanitize_postgresql_read_only_sql` parses the query with PostgreSQL's
  own grammar (`pglast`) before anything is sent. Every statement node in the
  tree must be `SELECT`, `EXPLAIN` or `SHOW`; every explicit function call must be on
  the allow-list of `pg_catalog` functions PostgreSQL declares `IMMUTABLE` or
  `STABLE` (plus a short reviewed list of read-only volatile ones, minus
  `txid_current`, `pg_current_xact_id`, `ts_rewrite` and the
  `table_to_xml` family), extended per
  connection by `allowed_functions`. Operators and `TABLESAMPLE` methods
  outside `pg_catalog` are refused too. This is the layer that stops what a
  read-only transaction does not.
- CLI: `psql --single-transaction` opens the transaction. A first `-c` string
  sends `SET TRANSACTION READ ONLY;` and pins `client_encoding`,
  `standard_conforming_strings` and `statement_timeout`. The name check, when the
  query needs one, and the sanitized single statement each follow in their own
  `-c` string, because PostgreSQL parses a whole string before running any of
  it. A refusal by the name check ends `psql` before the statement is sent.
  `FETCH_COUNT` makes `psql` stream the rows; version 16 and older do so with
  a cursor in the same transaction. `psql` always runs with `-v ON_ERROR_STOP=1` and
  `PGOPTIONS=-c default_transaction_read_only=on`. Output is read with `-q`
  and `--csv` (tab separator), so stdout carries only the header and the
  rows, fields containing a tab, a quote or a line break are quoted, and no
  line is filtered client-side.
- Python: psycopg2 runs every statement inside one transaction whose first
  statement is `SET TRANSACTION READ ONLY; SET LOCAL
  standard_conforming_strings = on; SET LOCAL statement_timeout = ...`,
  followed by the shadow-name check and then the query. The connection asks
  for `client_encoding=UTF8`, which psycopg2 then uses to encode the query.
  Nothing is session state, so a transaction pooler that hands
  consecutive statements to different server connections cannot separate
  the guard from the query. The connection also asks for
  `options='-c default_transaction_read_only=on'` at startup and, like the
  CLI, retries without it when a pooler rejects the startup parameter.
  SELECT-shaped statements are declared as a server-side cursor and fetched
  1000 rows at a time; EXPLAIN and SHOW cannot be declared as cursors and
  run on a plain cursor. Covered by
  `tests/test_postgresql_python_transaction.py`.

**What the read-only transaction alone does not stop.** For a role with the
matching privilege (a superuser has all of them), `COPY ... TO PROGRAM`,
`COPY ... TO '/path'`, `lo_export()`, `pg_read_file()`, `pg_terminate_backend()`,
`pg_reload_conf()`, `set_config()`, replication-slot functions, `DO` blocks,
`LOCK TABLE`, `ANALYZE`, `REINDEX`, `CLUSTER`, `CHECKPOINT`, `NOTIFY`, `LOAD`,
`DISCARD PLANS` and a first `SET TRANSACTION READ WRITE` all succeed inside `SET TRANSACTION READ ONLY`. The AST guard refuses each of
them before execution (`tests/test_sql_guard_postgresql.py`). The guard is a
filter, not a privilege boundary: it cannot see inside views, user-defined
types or casts that already exist in the database, and it does not reduce what
the configured login may do. Log in with a role that can only
read.

### Data Manipulation Language (DML)

| Statements | CLI enforcement | Python enforcement | Tests |
|------------|-----------------|--------------------|-------|
| `INSERT`, `INSERT ... RETURNING`, `INSERT ... ON CONFLICT`, `INSERT ... SELECT`, `MERGE`, `UPDATE`, `DELETE`, `TRUNCATE`, `SELECT INTO`, data-modifying CTEs | AST guard refuses every statement class except `SELECT`/`EXPLAIN`/`SHOW` before execution; the read-only transaction and `PGOPTIONS` remain as the second layer (SQLSTATE 25006) | Same guard; read-only session at server level as the second layer | Covered by `test_sql_guard_postgresql.py`, `test_postgresql_cli_blocks_write_statements`, `test_postgresql_python_blocks_write_statements`, and `test_postgres_real_server_rejects_mutations_without_client_guard` for the server layer alone |
| `COPY` in every form: `FROM`, `TO STDOUT`, `TO '/path'`, `TO PROGRAM`, `FROM PROGRAM` | AST guard refuses `COPY` outright. Note: a read-only transaction does **not** block `COPY ... TO PROGRAM` or `COPY ... TO '/path'` for a role holding `pg_execute_server_program` / `pg_write_server_files` (or a superuser) | Same | Covered by `test_sql_guard_postgresql.py` |

### Transaction Control & Session State

| Statements | CLI enforcement | Python enforcement | Tests |
|------------|-----------------|--------------------|-------|
| `BEGIN`, `START TRANSACTION`, `SET TRANSACTION`, `SET SESSION CHARACTERISTICS AS TRANSACTION`, `COMMIT`, `END`, `ROLLBACK`, `ABORT`, `SAVEPOINT`, `RELEASE SAVEPOINT`, `ROLLBACK TO SAVEPOINT`, `PREPARE TRANSACTION`, `COMMIT PREPARED`, `ROLLBACK PREPARED` | AST guard refuses by statement class before execution. The read-only transaction is no second layer here: `SET TRANSACTION READ WRITE` succeeds until the first query has run | Same | Covered by `test_postgresql_cli_blocks_transaction_control` and `test_postgresql_python_blocks_write_statements` |
| `LOCK TABLE`, `UNLOCK` (via `LOCK TABLE ...`) | AST guard refuses by statement class. A read-only transaction does **not** block `LOCK TABLE` | Same | Covered by `test_postgresql_cli_blocks_lock_statements` and `test_postgresql_python_blocks_write_statements` |

### Data Definition Language (DDL)

| Statements | CLI enforcement | Python enforcement | Tests |
|------------|-----------------|--------------------|-------|
| `CREATE TABLE`, `CREATE TABLE AS`, `CREATE TEMP TABLE`, `CREATE UNLOGGED TABLE`, `CREATE MATERIALIZED VIEW`, `CREATE VIEW`, `CREATE SEQUENCE`, `CREATE TYPE`, `CREATE DOMAIN`, `CREATE EXTENSION`, `CREATE SCHEMA`, `CREATE TABLESPACE`, `CREATE INDEX`, `CREATE UNIQUE INDEX`, `CREATE INDEX CONCURRENTLY`, `CREATE POLICY`, `CREATE RULE`, `CREATE TRIGGER`, `CREATE FUNCTION`, `CREATE PROCEDURE`, `CREATE AGGREGATE`, `CREATE OPERATOR`, `CREATE OPERATOR CLASS`, `CREATE OPERATOR FAMILY`, `CREATE TRANSFORM`, `CREATE CAST`, `CREATE COLLATION`, `CREATE TEXT SEARCH CONFIGURATION/PARSER/DICTIONARY/TEMPLATE`, `CREATE LANGUAGE`, `CREATE ROLE`, `CREATE USER`, `CREATE GROUP`, `CREATE PUBLICATION`, `CREATE SUBSCRIPTION`, `CREATE SERVER`, `CREATE USER MAPPING`, `CREATE FOREIGN DATA WRAPPER`, `CREATE FOREIGN TABLE`, `CREATE STATISTICS`, `CREATE EVENT TRIGGER`, `CREATE ACCESS METHOD`, `CREATE MATERIALIZED VIEW`, `CREATE POLICY`, `CREATE DATABASE`, `CREATE ROUTINE` (alias) | Single-statement enforcement; read-only transaction blocks catalog changes | Read-only session prevents all catalog mutations, including `CREATE DATABASE` and role creation | Covered by `test_postgresql_cli_blocks_create_statements` and `test_postgresql_python_blocks_write_statements` |
| `ALTER TABLE`, `ALTER TABLE ALL IN TABLESPACE`, `ALTER TABLESPACE`, `ALTER DATABASE`, `ALTER INDEX`, `ALTER MATERIALIZED VIEW`, `ALTER VIEW`, `ALTER SEQUENCE`, `ALTER TYPE`, `ALTER DOMAIN`, `ALTER FUNCTION`, `ALTER PROCEDURE`, `ALTER ROUTINE`, `ALTER RULE`, `ALTER TRIGGER`, `ALTER POLICY`, `ALTER TABLE ... RENAME`, `ALTER TABLE ... SET SCHEMA`, `ALTER STATISTICS`, `ALTER TEXT SEARCH CONFIGURATION/PARSER/DICTIONARY/TEMPLATE`, `ALTER LANGUAGE`, `ALTER AGGREGATE`, `ALTER COLLATION`, `ALTER CONVERSION`, `ALTER EVENT TRIGGER`, `ALTER EXTENSION`, `ALTER FOREIGN DATA WRAPPER`, `ALTER FOREIGN TABLE`, `ALTER LARGE OBJECT`, `ALTER SERVER`, `ALTER USER MAPPING`, `ALTER ROLE`, `ALTER USER`, `ALTER GROUP`, `ALTER SUBSCRIPTION`, `ALTER PUBLICATION`, `ALTER DEFAULT PRIVILEGES`, `ALTER SYSTEM` | Transaction remains read-only; attempts to alter raise SQLSTATE 25006 | Same | Covered by `test_postgresql_cli_blocks_alter_statements` and `test_postgresql_python_blocks_write_statements` |
| `DROP TABLE`, `DROP TABLE ... CASCADE`, `DROP SCHEMA`, `DROP DATABASE`, `DROP VIEW`, `DROP MATERIALIZED VIEW`, `DROP INDEX`, `DROP SEQUENCE`, `DROP TYPE`, `DROP DOMAIN`, `DROP TRIGGER`, `DROP RULE`, `DROP POLICY`, `DROP FUNCTION`, `DROP PROCEDURE`, `DROP ROUTINE`, `DROP AGGREGATE`, `DROP OPERATOR`, `DROP OPERATOR CLASS`, `DROP OPERATOR FAMILY`, `DROP CAST`, `DROP COLLATION`, `DROP CONVERSION`, `DROP EXTENSION`, `DROP EVENT TRIGGER`, `DROP TEXT SEARCH CONFIGURATION/PARSER/DICTIONARY/TEMPLATE`, `DROP TRANSFORM`, `DROP TABLESPACE`, `DROP SERVER`, `DROP USER MAPPING`, `DROP FOREIGN DATA WRAPPER`, `DROP FOREIGN TABLE`, `DROP STATISTICS`, `DROP ACCESS METHOD`, `DROP PUBLICATION`, `DROP SUBSCRIPTION`, `DROP ROLE`, `DROP USER`, `DROP GROUP`, `DROP OWNED` | Read-only transaction blocks drops | Same | Covered by `test_postgresql_cli_blocks_drop_statements` and `test_postgresql_python_blocks_write_statements` |
| `RENAME` variants (`ALTER ... RENAME`, `RENAME COLUMN`, `ALTER INDEX ... RENAME`) | Blocked by read-only transaction | Same | Covered by `test_postgresql_cli_blocks_alter_statements` and `test_postgresql_python_blocks_write_statements` |

### Maintenance & Utility Commands

| Statements | CLI enforcement | Python enforcement | Tests |
|------------|-----------------|--------------------|-------|
| `ANALYZE`, `VACUUM`, `VACUUM FULL`, `CLUSTER`, `REINDEX`, `REFRESH MATERIALIZED VIEW`, `REFRESH MATERIALIZED VIEW CONCURRENTLY`, `CHECKPOINT`, `DISCARD`, `LOAD`, `COMMENT`, `SECURITY LABEL`, `GRANT`, `REVOKE`, `GRANT ... WITH ADMIN OPTION`, `REASSIGN OWNED`, `IMPORT FOREIGN SCHEMA`, `NOTIFY` (writes to WAL) | AST guard refuses by statement class. The read-only transaction is a second layer only for `COMMENT`, `SECURITY LABEL`, `GRANT`, `REVOKE`, `REASSIGN OWNED`, `IMPORT FOREIGN SCHEMA` and `REFRESH MATERIALIZED VIEW`; it does **not** block `ANALYZE`, `REINDEX`, `CLUSTER`, `CHECKPOINT`, `LOAD`, `DISCARD PLANS` or `NOTIFY` | Same | Covered by `test_postgresql_cli_blocks_maintenance_statements` and `test_postgresql_python_blocks_write_statements` |
| `DO`, `CALL`, `EXECUTE`, `PREPARE`, `DECLARE`/`FETCH`, `LISTEN`, `LOAD`, `SET`, `RESET` | AST guard refuses by statement class; `DO` in particular can run `COPY ... TO PROGRAM` inside a read-only transaction and is never sent | Same | Covered by `test_sql_guard_postgresql.py` and `test_postgresql_cli_blocks_procedural_statements` |

### Function Calls Inside SELECT

| Functions | CLI enforcement | Python enforcement | Tests |
|-----------|-----------------|--------------------|-------|
| Signal and admin: `pg_terminate_backend`, `pg_cancel_backend`, `pg_reload_conf`, `pg_rotate_logfile`, `pg_promote`, `pg_switch_wal`, `pg_stat_reset*` | Not on the allow-list (PostgreSQL marks them `VOLATILE`); refused before execution | Same | Covered by `test_sql_guard_postgresql.py` |
| Server files and large objects: `pg_read_file`, `pg_read_binary_file`, `pg_ls_dir`, `pg_stat_file`, `lo_export`, `lo_import` | Same | Same | Same |
| Session and transaction state: `set_config`, `txid_current`, `pg_current_xact_id`, `pg_export_snapshot`, advisory locks, `nextval`/`setval`, `pg_notify` | Same (`txid_current`/`pg_current_xact_id` are `STABLE` and excluded by hand) | Same | Same |
| SQL-executing helpers: `query_to_xml*`, `cursor_to_xml*`, `ts_rewrite(tsquery, text)`, `ts_stat`, `dblink*` | Same (`ts_rewrite` is excluded by hand; `dblink` lives outside `pg_catalog`) | Same | Same |
| User-defined and extension functions (`public.f()`, `f()` not in `pg_catalog`) | Refused unless listed in the connection's `allowed_functions` | Same | Covered by `test_allowed_functions_extend_the_policy_per_connection` |
| Shadowing through `search_path`: a `public.length(text)` or `public.@@@` planted by another database user, invoked as the bare `length(...)` / `1 @@@ 2` | `postgresql_shadow_query` lists the query's bare names; a `DO` block in the psql transaction asks `pg_proc`/`pg_operator` for non-`pg_catalog` definitions visible via `current_schemas(true)` and raises before the query runs. Name-based on purpose: a visible `public.upper(integer)` refuses `upper('x')` although PostgreSQL would pick the catalog overload; the error names the offender and the qualified spelling. A `schema.name` entry in `allowed_functions` pins the bare call to that schema | Same check as a plain `SELECT` before the query | Covered by `test_shadow_query_*`, `test_postgresql_cli_runs_shadow_guard_and_surfaces_it`, `test_postgres_real_refuses_names_shadowed_on_search_path`, `test_postgres_real_overload_of_catalog_name_is_refused_conservatively` and `test_postgres_real_qualified_allowance_pins_bare_call_to_its_schema` against planted fixtures |
| Field notation: `(value).f`, `alias.f`, which PostgreSQL runs as `f(value)` when the value has no column `f` | `postgresql_shadow_query` also lists those names; the same `DO` block refuses the query when a visible function callable with one argument, `pg_catalog` included, is not on the allow-list. `allowed_functions` entries need an explicit call. Names confirmed as columns of their table, sub-select or CTE are exempt | Same check as a plain `SELECT` before the query | Covered by `test_shadow_query_checks_field_notation`, `tests/test_guard_paths.py`, `test_postgres_real_refuses_functions_called_through_field_notation` and `test_postgres_real_field_notation_check_keeps_columns_working` |

### Additional Notes

- Stored procedures declared `VOLATILE` may attempt writes; both connectors rely on
  PostgreSQL’s read-only transaction enforcement to reject such actions.
- `SET`, `SET ROLE` and `SET SESSION AUTHORIZATION` are refused by statement
  class. They would be pointless as a single statement anyway, and
  `set_config()` is off the function allow-list for the same reason.
- `EXPLAIN ANALYZE` is accepted: it executes only the (already validated)
  statement it wraps.
- Queries the PostgreSQL 18 grammar bundled with `pglast` cannot parse are
  refused client-side; the error carries the parser's position.

---

### Function resolution and fields

Both implementations check the visible schemas of custom bare calls, including
catalog overloads. An unqualified configuration entry requires a single visible
schema. A qualified entry restricts calls to the named schemas. Configuration
trusts all overloads within that scope. Field notation is checked separately
for visible one-argument functions, including default and variadic arguments.
Use explicit calls for trusted custom routines.

The guard recognizes column alias lists and named outputs of derived tables,
CTEs and set operations. It looks for the alias from the inside out, as
PostgreSQL does, and requires every item the alias could mean to have the
column. For table and view references it checks `pg_attribute` for
a matching live column on the resolved relation. Proof applies only to that
reference. An unresolved reference elsewhere still requires the function
check. Wildcards, partial column alias lists, functions without a column list
and parenthesized composite expressions may still receive a conservative refusal. The checks run in the
query transaction and assume trusted schemas and stable definitions.

The guard reads names as UTF-8. On a database with another `server_encoding`,
PostgreSQL can lowercase unquoted non-ASCII letters and cuts long names at a
different character. There the guard refuses unquoted non-ASCII names, and
quoted ones that could exceed 63 bytes when each non-ASCII character takes 4.
Quoted shorter names work.

PostgreSQL reads `name(value)`, and a field that is not a column, as a cast when
a visible type has that name. The check therefore covers types outside
`pg_catalog` as well as functions. Row types cannot be reached this way, enums
only matter when they have a cast with a function, and fields of a subquery or
CTE cannot be casts.

When the login searches another schema before `pg_catalog`, objects there can
hide built-in ones. The guard checks the type names and `pg_*` relations a query
uses without a schema, and all types for `pg_input_is_valid()` and
`pg_input_error_info()`, which take a type name as text. `pg_get_viewdef()` and `pg_get_ruledef()`, also behind
`pg_views`, `pg_rules`, `pg_matviews` and `information_schema.views`, run
internal SQL with an unqualified `=`, so a visible replacement of a built-in `=`
refuses them. PostgreSQL 13 and older also resolve names inside some built-in SQL
functions this way, which the guard does not check.

The PostgreSQL parser crashes on chains of about 17,000 links, such as `1+1+1`
or `UNION`. Queries with more than 10,000 operators and keywords are refused
before parsing.

Unqualified `TABLESAMPLE` methods are checked for a visible non-catalog
handler with the exact `internal` argument. A same-named scalar overload
does not by itself block ordinary sampling.

## ClickHouse

Both connectors apply the same command and output policy. The CLI passes
`--readonly 1` and Python sends `readonly=1` on both query and streaming HTTP
requests. The settings probe determines whether the timeout can also be sent.
A locked mode other than 1 fails closed. A refusal never causes a retry with
fewer settings.

| Command family | Client behavior | Evidence |
| --- | --- | --- |
| SELECT, WITH … SELECT, FROM, VALUES, SHOW, DESCRIBE, DESC, EXISTS, read EXPLAIN | Accept supported syntax and reserve result formatting | `test_clickhouse_sql.py`, live examples in `test_guard_paths.py` |
| INSERT, ALTER mutations, OPTIMIZE, CREATE, DROP, TRUNCATE, access management | Reject before connecting | `test_clickhouse_blocks_commands_before_connecting` and live server subset below |
| SYSTEM, KILL, SET, USE, BACKUP, RESTORE, CHECK TABLE and unknown commands | Reject before connecting | Command policy tests in `test_security_readonly.py` and `test_clickhouse_sql.py` |
| Multiple statements, INTO OUTFILE, explicit output FORMAT | Reject before execution | `test_clickhouse_sql.py`, `test_e2e_read_only.py` |
| `generateSerialID` (writes a counter to Keeper) and `logTrace` (writes to the server log), also as quoted names. A backslash in any quoted name is refused, because escapes can disguise a function name | Reject before connecting; `readonly=1` allows both | `test_writing_functions_are_refused_before_connecting`, `test_backslash_in_a_quoted_name_is_refused`, `test_e2e_read_only.py` |
| DESCRIBE of a table function | Reject before connecting. Servers before 26.3 run `url()` or `remote()` here despite `readonly=1`. Tables and subqueries are accepted, and the server refuses such functions inside a subquery | `test_describing_a_table_function_is_refused`, `test_e2e_read_only.py` |
| `hasColumnInTable` | Reject before connecting; given a hostname, the server connects to it despite `readonly=1` | `test_remote_column_lookup_is_refused`, `test_e2e_read_only.py` |
| `viewIfPermitted`, and any function call inside the arguments of `cluster` or `clusterAllReplicas` other than `merge`, `numbers` or `view` | Reject before connecting. Servers before 24.3 run `url()` there despite `readonly=1` | `test_table_function_older_servers_run_inside_another_is_refused`, `test_e2e_read_only.py` |
| Heredoc tags with other characters than letters, digits and underscores | Reject before connecting; servers before 25.8 accept them, so they could hide a clause | `test_heredoc_tag_only_older_servers_accept_is_refused` |
| Long dashes, which `clickhouse-client` turns into `--` in its arguments | The CLI connector passes the query in a private temporary file, so the server gets the text that was checked. A client reads several statements from a file, so only the guard refuses those | `test_clickhouse_cli_includes_readonly_flag`, `test_e2e_read_only.py` |
| Comments with `clickhouse-client` test hints, such as `{ serverError 395 }` | The CLI connector rejects them before connecting, because they can hide that a query failed. A comment is rejected when its first `{...}` contains `echo`, `echoOn` or `echoOff` as a word, or `retry`, `error`, `serverError` or `clientError` as a word that no quote follows directly: `{"title": "error rate"}` and `{"echo": 1}` are rejected, `{"error": 1}` passes | `test_client_test_hints_are_refused`, `test_quoted_hint_words_pass_the_guard_and_fail_in_the_client`, `test_e2e_read_only.py` |
| PARALLEL WITH, SETTINGS clauses at any depth | Reject before connecting | `test_clickhouse_sql.py`, `test_e2e_read_only.py` |

The [server permissions reference](https://clickhouse.com/docs/concepts/features/configuration/settings/permissions-for-queries)
documents exceptions including backups and cancellation of one's own queries.
[CHECK TABLE](https://clickhouse.com/docs/sql-reference/statements/check-table)
can restore missing checksums. Restrict the login independently.

## Live evidence

- `tests/test_e2e_read_only.py` starts the real server process, speaks MCP to
  it over stdio and covers both databases and both implementations, directly
  and through the SSH bastion. It runs everyday reads with exact results, the
  statement lists, and crafted attempts to get past the guard. Data, schema,
  grants, container files and an unrelated running query are compared before
  and after through the database's own client. It also covers PostgreSQL role
  settings, ClickHouse login profiles and timeouts.
- `tests/test_security_readonly_integration.py` isolates the database layer by
  disabling only client statement checks in tests. It checks PostgreSQL
  transaction refusals and ClickHouse read-only errors for the fixture lists
  in `tests/sql_statement_lists.py`. The latter include INSERT, ALTER UPDATE,
  ALTER DELETE, TRUNCATE, CREATE and DROP. Other command families have client
  coverage without a claim that the server independently refuses every case.
- `tests/test_guard_paths.py` exercises both implementations against both
  databases, directly and through the MCP file tool. It compares rows and
  schema before and after refused queries and checks that no failed result
  files remain. It also checks PostgreSQL computed fields and name collisions,
  observes actual HTTP settings and simulates a different ClickHouse profile
  at probe time while executing reads on a real writable fixture.
- `tests/test_clickhouse_readonly_profiles.py` covers real locked profiles,
  statement settings, and simulated refusal and cache behavior. Simulated
  errors test handling only.
