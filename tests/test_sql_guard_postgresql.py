"""Unit tests for the PostgreSQL AST read-only policy in ``sql_guard``."""

import subprocess
import sys

import pytest
from pglast import ast, parser, visitors

from mcp_read_only_sql.utils.sql_guard import (
    PG_CATALOG_ALLOWED_FUNCTIONS,
    SHADOW_GUARD_PREFIX,
    ReadOnlyQueryError,
    postgresql_shadow_guard_block,
    postgresql_shadow_query,
    postgresql_statement_is_select,
    sanitize_postgresql_read_only_sql,
)
from tests.sql_statement_lists import (
    POSTGRESQL_DDL_ALTER_STATEMENTS,
    POSTGRESQL_DDL_CREATE_STATEMENTS,
    POSTGRESQL_DDL_DROP_STATEMENTS,
    POSTGRESQL_DML_STATEMENTS,
    POSTGRESQL_LOCK_STATEMENTS,
    POSTGRESQL_MAINTENANCE_STATEMENTS,
    POSTGRESQL_PROCEDURAL_STATEMENTS,
    POSTGRESQL_TRANSACTION_STATEMENTS,
)

ALLOWED_QUERIES = [
    "SELECT 1",
    "SELECT 1;",
    "select count(*), max(id), string_agg(name, ',') from users where id > 1",
    "SELECT length('a;b'), lower(name), now(), date_trunc('day', created_at) FROM users",
    "SELECT pg_catalog.length('x'), pg_size_pretty(pg_relation_size('users'))",
    "SELECT * FROM users u JOIN orders o ON o.user_id = u.id ORDER BY 1 LIMIT 5",
    "SELECT row_number() OVER (PARTITION BY x ORDER BY y), lag(y) OVER () FROM t",
    "WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT * FROM r",
    "SELECT * FROM generate_series(1, 3) AS g(n), unnest(ARRAY[1, 2]) AS u(v)",
    "SELECT * FROM users TABLESAMPLE SYSTEM (10)",
    "SELECT * FROM users TABLESAMPLE BERNOULLI (10)",
    "SELECT * FROM users TABLESAMPLE pg_catalog.system (10)",
    "SELECT * FROM users ORDER BY id USING <, name USING OPERATOR(pg_catalog.>)",
    "SELECT 1 UNION SELECT 2 EXCEPT SELECT 3",
    "VALUES (1, 'a'), (2, 'b')",
    "TABLE users",
    "SELECT 'x'::text, CAST(1 AS bigint), 1 OPERATOR(pg_catalog.+) 2, 'a' ~ 'b'",
    "SELECT current_setting('server_version'), current_user, pg_backend_pid()",
    "SELECT * FROM pg_stat_activity WHERE state = 'active'",
    "SELECT * FROM users -- trailing comment",
    "/* leading */ SELECT 1",
    "SELECT 'INSERT INTO users VALUES (1); COMMIT' AS sample_text",
    "SELECT json_agg(u), jsonb_build_object('a', 1), to_char(now(), 'YYYY')",
    "SELECT random(), gen_random_uuid(), clock_timestamp(), pg_is_in_recovery()",
    "SELECT pg_sleep(0.01)",
    "SELECT (SELECT max(id) FROM users) AS m, EXISTS (SELECT 1 FROM orders)",
    "SELECT * FROM (SELECT 1) AS sub, LATERAL (SELECT 2) AS l",
    "EXPLAIN SELECT * FROM users",
    "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) SELECT * FROM users",
    "SHOW search_path",
    "SELECT xmlelement(name foo, 'bar'), xpath('/a', '<a/>'::xml)",
    "SELECT * FROM XMLTABLE('/r' PASSING xml '<r/>' COLUMNS a text)",
    'SELECT "Mixed_Case_Column" FROM "Mixed_Case_Table"',
]

# Statement shapes a read-only transaction alone does not stop.
BLOCKED_READ_ONLY_TRANSACTION_ESCAPES = [
    "COPY (SELECT 1) TO PROGRAM 'id'",
    "COPY (SELECT 1) TO '/tmp/out.txt'",
    "COPY users TO STDOUT",
    "COPY (SELECT 1) TO STDOUT",
    "DO $$ BEGIN PERFORM 1; END $$",
    "SELECT pg_terminate_backend(1)",
    "SELECT pg_cancel_backend(1)",
    "SELECT pg_reload_conf()",
    "SELECT pg_rotate_logfile()",
    "SELECT lo_export(1, '/tmp/x')",
    "SELECT lo_import('/etc/passwd')",
    "SELECT pg_read_file('/etc/passwd')",
    "SELECT pg_ls_dir('.')",
    "SELECT set_config('role', 'postgres', true)",
    "SELECT pg_create_physical_replication_slot('s')",
    "SELECT pg_drop_replication_slot('s')",
    "SELECT query_to_xml('SELECT 1', true, true, '')",
    "SELECT ts_rewrite('a'::tsquery, 'SELECT 1')",
    "SELECT txid_current()",
    "SELECT pg_current_xact_id()",
    "SELECT pg_advisory_lock(1)",
    "SELECT nextval('seq')",
    "SELECT dblink_exec('conn', 'SELECT 1')",
    "SELECT public.my_function()",
    "SELECT my_function()",
    "SELECT * FROM my_set_returning_function()",
    "SELECT PG_TERMINATE_BACKEND(1)",
    "SELECT pg_catalog.pg_terminate_backend(1)",
    "SELECT 1 OPERATOR(public.===) 2",
    "SELECT * FROM users TABLESAMPLE system_rows (10)",
    "SELECT * FROM users TABLESAMPLE public.system (10)",
    'SELECT * FROM users TABLESAMPLE "System" (10)',
    "SELECT 1 OPERATOR(pg_catalog.public.===) 2",
    "SELECT * FROM users ORDER BY id USING OPERATOR(public.<<<)",
    "SELECT * FROM users ORDER BY id USING OPERATOR(myschema.<)",
    "SELECT 1 FOR UPDATE",
    "SELECT 1 FOR SHARE",
    "SELECT 1 INTO new_table",
    "WITH d AS (DELETE FROM users RETURNING id) SELECT * FROM d",
    "WITH i AS (INSERT INTO users (id) VALUES (1) RETURNING id) SELECT 1",
    "EXPLAIN DELETE FROM users",
    "EXPLAIN ANALYZE INSERT INTO users (id) VALUES (1)",
    "SET search_path = public",
    "SET transaction_read_only = off",
    "RESET ALL",
    "LOAD 'auto_explain'",
    "LISTEN chan",
    "DECLARE c CURSOR FOR SELECT 1",
    "FETCH ALL FROM c",
    "PREPARE p AS SELECT 1",
    "EXECUTE p",
    "SELECT 1; SELECT 2",
]


@pytest.mark.security
@pytest.mark.parametrize("query", ALLOWED_QUERIES)
def test_allows_read_only_queries(query):
    assert sanitize_postgresql_read_only_sql(query) == query.strip()


@pytest.mark.security
@pytest.mark.parametrize("query", BLOCKED_READ_ONLY_TRANSACTION_ESCAPES)
def test_blocks_read_only_transaction_escapes(query):
    with pytest.raises(ReadOnlyQueryError) as exc_info:
        sanitize_postgresql_read_only_sql(query)
    assert "read-only" in str(exc_info.value).lower()


@pytest.mark.security
@pytest.mark.parametrize(
    "query",
    POSTGRESQL_DML_STATEMENTS
    + POSTGRESQL_TRANSACTION_STATEMENTS
    + POSTGRESQL_LOCK_STATEMENTS
    + POSTGRESQL_DDL_CREATE_STATEMENTS
    + POSTGRESQL_DDL_ALTER_STATEMENTS
    + POSTGRESQL_DDL_DROP_STATEMENTS
    + POSTGRESQL_MAINTENANCE_STATEMENTS
    + POSTGRESQL_PROCEDURAL_STATEMENTS,
)
def test_blocks_every_enumerated_write_statement(query):
    with pytest.raises(ReadOnlyQueryError):
        sanitize_postgresql_read_only_sql(query)


@pytest.mark.security
def test_hidden_payloads_in_literals_and_comments_are_inert():
    query = (
        "SELECT 'pg_terminate_backend(1)' AS s, "
        "'COPY x TO PROGRAM ''id''' AS c -- pg_reload_conf()\n"
        "/* DO $$ BEGIN END $$ */"
    )
    assert sanitize_postgresql_read_only_sql(query) == query


@pytest.mark.security
def test_unparseable_sql_is_rejected_before_reaching_the_server():
    with pytest.raises(ReadOnlyQueryError) as exc_info:
        sanitize_postgresql_read_only_sql("SELEC 1")
    assert "parse" in str(exc_info.value).lower()


@pytest.mark.parametrize(
    "query",
    [
        r"SELECT E'it\'s;ok' AS value",
        r"SELECT E'it\'s;ok' AS value; -- trailing comment",
        r"SELECT E'\\;literal' AS value",
        "SELECT $$it's;ok$$ AS value; /* ; */",
    ],
)
def test_postgresql_lexer_recognizes_escaped_literal_boundaries(query):
    assert sanitize_postgresql_read_only_sql(query) == query
    assert postgresql_statement_is_select(query)
    assert postgresql_shadow_query(query) is None


@pytest.mark.parametrize(
    "query",
    [
        r"SELECT E'it\'s;ok'; SELECT 2",
        "SELECT 1;;",
        ";SELECT 1",
        "/* comment only */",
        ";",
        "SELECT 1\x00; SELECT 2",
        "SELECT 'before\x00after'",
        "SELECT 1 -- comment\x00; SELECT 2",
    ],
)
def test_postgresql_lexer_does_not_accept_extra_statement_boundaries(query):
    with pytest.raises(ReadOnlyQueryError):
        sanitize_postgresql_read_only_sql(query)


@pytest.mark.security
def test_allowed_functions_extend_the_policy_per_connection():
    with pytest.raises(ReadOnlyQueryError):
        sanitize_postgresql_read_only_sql("SELECT public.my_helper(1)")
    assert (
        sanitize_postgresql_read_only_sql(
            "SELECT public.my_helper(1)", ["public.my_helper"]
        )
        == "SELECT public.my_helper(1)"
    )
    assert (
        sanitize_postgresql_read_only_sql("SELECT my_helper(1)", ["my_helper"])
        == "SELECT my_helper(1)"
    )
    # A schema-qualified allowance also covers the usual bare call, which
    # resolves through search_path.
    assert (
        sanitize_postgresql_read_only_sql("SELECT my_helper(1)", ["public.my_helper"])
        == "SELECT my_helper(1)"
    )
    # A bare allowance does not cover a schema-qualified call to another schema,
    # and a qualified allowance does not cover a different schema.
    with pytest.raises(ReadOnlyQueryError):
        sanitize_postgresql_read_only_sql("SELECT other.my_helper(1)", ["my_helper"])
    with pytest.raises(ReadOnlyQueryError):
        sanitize_postgresql_read_only_sql(
            "SELECT other.my_helper(1)", ["public.my_helper"]
        )


@pytest.mark.security
@pytest.mark.parametrize(
    "query",
    [
        'SELECT "public.helper"()',
        'SELECT public."other.helper"()',
        'SELECT "public.helper".other()',
    ],
)
def test_qualified_allowance_does_not_flatten_quoted_function_names(query):
    with pytest.raises(ReadOnlyQueryError):
        sanitize_postgresql_read_only_sql(query, ["public.helper"])


@pytest.mark.security
def test_qualified_allowances_preserve_catalog_spelling_and_schema_dots():
    query = 'SELECT "SafeSchema"."MixedCase"()'
    assert sanitize_postgresql_read_only_sql(query, ["SafeSchema.MixedCase"]) == query
    assert postgresql_shadow_query(query, ["SafeSchema.MixedCase"]) is None
    with pytest.raises(ReadOnlyQueryError):
        sanitize_postgresql_read_only_sql('SELECT "SafeSchema.MixedCase"()', ["SafeSchema.MixedCase"])

    # Entries have always split at the last dot, so a dotted schema remains
    # supported without authorizing a differently partitioned function name.
    query = 'SELECT "schema.with.dot".helper()'
    assert sanitize_postgresql_read_only_sql(query, ["schema.with.dot.helper"]) == query
    with pytest.raises(ReadOnlyQueryError):
        sanitize_postgresql_read_only_sql(
            'SELECT schema."with.dot.helper"()', ["schema.with.dot.helper"]
        )


@pytest.mark.security
@pytest.mark.parametrize("name", ["nextval", "txid_current"])
def test_qualified_allowance_does_not_authorize_catalog_function(name):
    query = f"SELECT public.{name}('value')"
    assert sanitize_postgresql_read_only_sql(query, [f"public.{name}"]) == query
    with pytest.raises(ReadOnlyQueryError):
        sanitize_postgresql_read_only_sql(
            f"SELECT pg_catalog.{name}('value')", [f"public.{name}"]
        )


@pytest.mark.security
@pytest.mark.parametrize("name", ["txid_current", "pg_current_xact_id", "ts_rewrite"])
@pytest.mark.parametrize("call_schema", ["", "pg_catalog."])
@pytest.mark.parametrize("allowed_schema", ["", "pg_catalog.", "public."])
def test_excluded_catalog_functions_cannot_be_reenabled(name, call_schema, allowed_schema):
    with pytest.raises(ReadOnlyQueryError):
        sanitize_postgresql_read_only_sql(
            f"SELECT {call_schema}{name}()", [f"{allowed_schema}{name}"]
        )


@pytest.mark.security
def test_function_rejection_names_the_config_key():
    with pytest.raises(ReadOnlyQueryError) as exc_info:
        sanitize_postgresql_read_only_sql("SELECT pg_reload_conf()")
    message = str(exc_info.value)
    assert "pg_reload_conf()" in message
    assert "allowed_functions" in message


@pytest.mark.security
def test_side_effecting_catalog_functions_are_absent_from_the_allow_list():
    for name in (
        "pg_terminate_backend",
        "pg_cancel_backend",
        "pg_reload_conf",
        "pg_rotate_logfile",
        "lo_export",
        "lo_import",
        "pg_read_file",
        "pg_read_binary_file",
        "pg_ls_dir",
        "pg_stat_file",
        "set_config",
        "pg_create_physical_replication_slot",
        "pg_create_logical_replication_slot",
        "pg_drop_replication_slot",
        "query_to_xml",
        "cursor_to_xml",
        "ts_rewrite",
        "ts_stat",
        "txid_current",
        "pg_current_xact_id",
        "pg_advisory_lock",
        "pg_try_advisory_lock",
        "nextval",
        "setval",
        "pg_notify",
        "pg_switch_wal",
        "pg_promote",
        "pg_stat_reset",
        "pg_export_snapshot",
        "pg_logical_emit_message",
    ):
        assert name not in PG_CATALOG_ALLOWED_FUNCTIONS, name
    for name in ("length", "count", "now", "current_setting", "pg_relation_size"):
        assert name in PG_CATALOG_ALLOWED_FUNCTIONS, name


@pytest.mark.security
def test_shadow_query_is_skipped_when_nothing_resolves_through_search_path():
    assert postgresql_shadow_query("SELECT 1") is None
    assert postgresql_shadow_query("SELECT pg_catalog.length('x')") is None
    assert postgresql_shadow_query("SELECT 1 OPERATOR(pg_catalog.+) 2") is None
    assert postgresql_shadow_query("SELECT CASE WHEN true THEN 1 ELSE 2 END") is None


@pytest.mark.security
@pytest.mark.parametrize(
    ("query", "operators"),
    [
        ("SELECT 5 BETWEEN 1 AND 10", "ARRAY['<=', '>=']"),
        ("SELECT 5 BETWEEN SYMMETRIC 1 AND 10", "ARRAY['<=', '>=']"),
        ("SELECT 5 NOT BETWEEN 1 AND 10", "ARRAY['<', '>']"),
        ("SELECT 5 NOT BETWEEN SYMMETRIC 1 AND 10", "ARRAY['<', '>']"),
        ("SELECT 1 FROM a JOIN b USING (id)", "ARRAY['=']"),
        ("SELECT 1 FROM a JOIN b USING (id) AS joined", "ARRAY['=']"),
        ("SELECT 1 FROM a NATURAL LEFT JOIN b", "ARRAY['=']"),
        ("SELECT CASE 1 WHEN 2 THEN true ELSE false END", "ARRAY['=']"),
        ("SELECT 1 IN (SELECT 2)", "ARRAY['=']"),
        ("SELECT 1 NOT IN (SELECT 2)", "ARRAY['=']"),
        ("SELECT 1 <= ALL (SELECT 2)", "ARRAY['<=']"),
        ("SELECT 1 >= ANY (SELECT 2)", "ARRAY['>=']"),
    ],
)
def test_shadow_query_covers_synthesized_and_sublink_operators(query, operators):
    shadow = postgresql_shadow_query(query)
    assert shadow is not None
    assert operators + "::pg_catalog.name[]" in shadow


@pytest.mark.security
def test_sublink_operator_qualification_is_checked():
    query = "SELECT 1 OPERATOR(pg_catalog.<=) ALL (SELECT 2)"
    assert sanitize_postgresql_read_only_sql(query) == query
    assert postgresql_shadow_query(query) is None
    with pytest.raises(ReadOnlyQueryError, match="Operator public.<="):
        sanitize_postgresql_read_only_sql("SELECT 1 OPERATOR(public.<=) ALL (SELECT 2)")


@pytest.mark.security
def test_shadow_query_lists_bare_functions_and_operators():
    sql = postgresql_shadow_query(
        "SELECT length(a), count(*) FROM t WHERE 1 @@@ 2 AND a ~~ 'x' "
        "ORDER BY a USING <<<"
    )
    assert sql is not None
    assert "ARRAY['count', 'length']::pg_catalog.name[]" in sql
    assert "ARRAY['<<<', '@@@', '~~']::pg_catalog.name[]" in sql
    assert "pg_catalog.current_schemas(true)" in sql
    # The check itself must not depend on search_path resolution.
    assert " = " not in sql
    assert "OPERATOR(pg_catalog.=)" in sql


@pytest.mark.security
def test_shadow_query_pins_qualified_allowances_and_checks_bare_ones():
    sql = postgresql_shadow_query("SELECT my_helper(1)", ["my_helper"])
    assert sql and "count(DISTINCT n.oid)" in sql
    # A schema.name entry keeps the bare call in the check, pinned to that schema.
    sql = postgresql_shadow_query("SELECT my_helper(1)", ["public.my_helper"])
    assert sql is not None
    assert "ARRAY['my_helper']::pg_catalog.name[]" in sql
    assert (
        "AND NOT (p.proname OPERATOR(pg_catalog.=) 'my_helper' "
        "AND n.nspname OPERATOR(pg_catalog.=) 'public')"
    ) in sql
    # The qualified call itself never goes through search_path.
    assert postgresql_shadow_query("SELECT public.my_helper(1)", ["public.my_helper"]) is None


@pytest.mark.security
def test_shadow_query_quotes_names():
    sql = postgresql_shadow_query("SELECT \"it's\"(1)", ["it's"])
    assert sql and "it''s" in sql
    sql = postgresql_shadow_query("SELECT length(1) AS x, \"o'k\"(1)", ["o'k", "zzz"])
    assert sql is not None and "'length'" in sql and "o''k" in sql
    sql = postgresql_shadow_query("SELECT \"o'k\"(1)", ["my schema.o'k"])
    assert sql is not None and "'o''k'" in sql and "'my schema'" in sql


@pytest.mark.security
def test_bare_allowance_does_not_authorize_explicit_catalog_calls():
    with pytest.raises(ReadOnlyQueryError, match="allow-list"):
        sanitize_postgresql_read_only_sql("SELECT pg_catalog.nextval('s')", ["nextval"])


@pytest.mark.security
def test_shadow_guard_block_raises_with_the_marker():
    block = postgresql_shadow_guard_block("SELECT 'x' AS shadow")
    assert block.startswith("DO $readonly_guard$")
    assert f"RAISE EXCEPTION '{SHADOW_GUARD_PREFIX} %" in block


@pytest.mark.security
def test_sampling_checks_only_visible_handler_signatures():
    sql = postgresql_shadow_query("SELECT * FROM users TABLESAMPLE SYSTEM (10)")
    assert sql and "pg_catalog.internal" in sql and "pg_catalog.pg_function_is_visible" in sql
    assert postgresql_shadow_query("SELECT * FROM users TABLESAMPLE pg_catalog.system (10)") is None


@pytest.mark.security
@pytest.mark.parametrize("projection", ["u.*", "(u).*"])
def test_wildcard_alias_is_not_proof_of_a_column(projection):
    query = f"SELECT s.review_label FROM (SELECT {projection} AS review_label FROM users u) s"
    sql = postgresql_shadow_query(query)
    assert sql and "'review_label'" in sql


@pytest.mark.security
@pytest.mark.parametrize("scope", ["table", "schema", "database"])
@pytest.mark.parametrize("kind", ["xml", "xmlschema", "xml_and_xmlschema"])
@pytest.mark.parametrize("prefix", ["", "pg_catalog."])
def test_xml_export_functions_that_run_sql_are_refused(scope, kind, prefix):
    with pytest.raises(ReadOnlyQueryError, match="excluded"):
        sanitize_postgresql_read_only_sql(f"SELECT {prefix}{scope}_to_{kind}('x', true, false, '')")


@pytest.mark.security
@pytest.mark.parametrize(("expression", "name"), [
    ("json_value('{}', '$.a')", "json_value"),
    ("json_query('{}', '$.a')", "json_query"),
    ("json_exists('{}', '$.a')", "json_exists"),
    ("json('{}')", "json"),
    ("json_scalar(1)", "json_scalar"),
    ("json_serialize('{}')", "json_serialize"),
    ("json_array(1)", "json_array"),
    ("json_array((SELECT 1) ORDER BY 1)", "json_array"),
    ("json_object()", "json_object"),
    ("json_object(42)", "json_object"),
    ("JSON_OBJECT /* c */ (42)", "json_object"),
    ("'ž', json_object(42)", "json_object"),
    ("normalize('a')", "normalize"),
    ("json_arrayagg(1)", "json_arrayagg"),
    ("json_objectagg('k': 1)", "json_objectagg"),
    ("merge_action()", "merge_action"),
])
def test_sql_json_syntax_is_checked_for_older_servers(expression, name):
    """Before these names became syntax, search_path resolved them."""
    sql = postgresql_shadow_query(f"SELECT {expression}")
    assert sql and f"ARRAY['{name}']::pg_catalog.name[]" in sql


@pytest.mark.security
@pytest.mark.parametrize(
    "query",
    [
        "SELECT (1).danger",
        "SELECT ('x'::text).danger.length",
        "SELECT (ARRAY['x'])[1].danger",
        "SELECT e.danger FROM unnest(ARRAY['x']) AS e",
        "SELECT unnest.danger FROM unnest(ARRAY['x'])",
        "SELECT 1 FROM t ORDER BY (t.a).danger",
        "EXPLAIN ANALYZE SELECT (1).danger",
        # Decoys: another item of the same name does have the column.
        (
            "SELECT unnest.danger, (SELECT 1 FROM (SELECT 1 AS danger) AS unnest) "
            "FROM unnest(ARRAY['x'])"
        ),
        (
            "SELECT e.danger, (SELECT 1 FROM (SELECT 1 AS danger) AS e) "
            "FROM unnest(ARRAY['x']) AS e"
        ),
        "SELECT e.danger FROM (SELECT 1 AS other) AS e",
        "SELECT e.danger FROM (SELECT 1 AS danger) AS e(renamed)",
        "WITH c AS (SELECT 1 AS other) SELECT c.danger FROM c",
        "WITH c(renamed) AS (SELECT 1 AS danger) SELECT c.danger FROM c",
        "SELECT u.danger FROM a JOIN b USING (id) AS u",
        "SELECT (WITH w AS (SELECT a.danger AS x) SELECT w.x FROM w, (SELECT 1 AS danger) a) FROM t AS a(y)",
    ],
)
def test_shadow_query_checks_field_notation(query):
    """Names that may be calls stay in the check, whatever decoys the query has."""
    sql = postgresql_shadow_query(query)
    assert sql is not None and "'danger'" in sql


@pytest.mark.security
@pytest.mark.parametrize(
    "query",
    [
        "SELECT danger FROM t",
        "SELECT s.danger FROM (SELECT 1 AS danger) AS s",
        "WITH c(danger) AS (SELECT 1) SELECT x.danger FROM c AS x(danger)",
        "SELECT s.danger FROM (SELECT 1 AS danger UNION ALL SELECT 2) AS s",
        "WITH c AS (SELECT 1 AS danger), d AS (SELECT c.danger FROM c) SELECT d.danger FROM d",
        "SELECT e.danger FROM pg_catalog.unnest(ARRAY['x']) AS e(danger)",
        "SELECT (SELECT s.danger) FROM (SELECT 1 AS danger) AS s",
    ],
)
def test_shadow_query_skips_certain_columns(query):
    assert postgresql_shadow_query(query) is None


@pytest.mark.security
def test_shadow_guard_block_tag_is_absent_from_the_names_it_checks():
    """A quoted name must not be able to close the block early."""
    sql = postgresql_shadow_query('SELECT (1)."$readonly_guard$ $readonly_guard_$ x"')
    block = postgresql_shadow_guard_block(sql)
    tag = block.split()[1]
    assert tag not in sql and block.count(tag) == 2 and block.endswith(tag)


@pytest.mark.security
@pytest.mark.parametrize("call", ["json_object('{a,1}'::text[])", "normalize('a')"])
def test_written_catalog_prefix_needs_no_shadow_check(call):
    sql = postgresql_shadow_query(f"SELECT pg_catalog.{call}")
    assert sql is None or f"'{call.split('(')[0]}'" not in sql


def test_syntax_older_servers_reject_needs_no_shadow_check():
    assert postgresql_shadow_query("SELECT JSON_OBJECT('k': 1)") is None


@pytest.mark.security
@pytest.mark.parametrize("schema", ["normalize", "json_object", "NORMALIZE . pg_catalog"])
@pytest.mark.parametrize("allowed", [(), ("lower",), ("public.lower",)])
def test_keyword_used_as_a_schema_name_is_not_the_catalog(schema, allowed):
    query = f"SELECT {schema}.lower('x')"
    with pytest.raises(ReadOnlyQueryError, match="allow-list"):
        sanitize_postgresql_read_only_sql(query, allowed)


@pytest.mark.parametrize("schema", ["normalize", "json_object"])
def test_exception_for_a_schema_named_like_a_keyword(schema):
    assert postgresql_shadow_query(f"SELECT {schema}.lower('x')", [f"{schema}.lower"]) is None


@pytest.mark.security
@pytest.mark.parametrize(("call", "name"), [("json('{}')", "json"), ("json_value('{}', '$.a')", "json_value")])
def test_allowed_functions_apply_to_sql_json_syntax(call, name):
    sql = postgresql_shadow_query(f"SELECT {call}", [f"public.{name}"])
    assert sql and f"p.proname OPERATOR(pg_catalog.=) '{name}'" in sql and "'public'" in sql
    sql = postgresql_shadow_query(f"SELECT {call}", [name])
    assert sql and "count(DISTINCT n.oid)" in sql


def test_field_check_skips_routines_sql_cannot_reach_through_a_field():
    sql = postgresql_shadow_query("SELECT x.system FROM (SELECT * FROM users) x")
    assert sql and "p.proargtypes[0] OPERATOR(pg_catalog.<>) 'pg_catalog.internal'" in sql


@pytest.mark.security
@pytest.mark.parametrize("name", [
    "Éprobe",
    "éprobe",
    '"' + "é" * 30 + 'abc_secret"',
    'U&"' + r"\00e9" * 32 + '"',
    'u&"' + r"\00e9" * 32 + '"',
    '"' + "\u00e9" * 32 + '"',
    # 25 characters are 50 bytes in UTF-8, 75 in EUC_JP and 100 in EUC_TW.
    '"' + "\u00e9" * 25 + '"',
])
def test_names_other_server_encodings_can_change_are_checked(name):
    """PostgreSQL lowercases and cuts names in the server's encoding."""
    sql = postgresql_shadow_query(f"SELECT 1 AS {name}")
    assert sql and "('server_encoding') OPERATOR(pg_catalog.<>) 'UTF8'" in sql


@pytest.mark.parametrize("query", [
    'SELECT 1 AS "příjem"',
    "SELECT 'žluťoučký' AS name -- příjem",
    "SELECT 1 AS " + "a" * 80,
    'SELECT 1 AS "abc' + "\u00e9" * 15 + '"',
    r'SELECT 1 AS U&"p\0159\00edjem"',
])
def test_names_every_server_encoding_reads_alike_need_no_check(query):
    assert postgresql_shadow_query(query) is None


@pytest.mark.security
def test_shadow_query_quotes_table_names():
    """The table name is data for to_regclass, whatever it contains."""
    sql = postgresql_shadow_query('SELECT x.danger FROM "My""s"."t\'s" AS x')
    assert sql and """to_regclass('"My""s"."t''s"'), ARRAY['danger']""" in sql


class _Unqualified(visitors.Visitor):
    """Collect names in the guard's own SQL that search_path would resolve."""

    def __init__(self):
        super().__init__()
        self.found = []

    def _check(self, names):
        if names and names[0].sval != "pg_catalog":
            self.found.append(".".join(str(name.sval) for name in names))

    def visit_FuncCall(self, ancestors, node):
        self._check(node.funcname)

    def visit_A_Expr(self, ancestors, node):
        self._check(node.name)

    def visit_TypeName(self, ancestors, node):
        self._check(node.names)

    def visit_RangeVar(self, ancestors, node):
        if node.schemaname != "pg_catalog":
            self.found.append(node.relname)

    def visit_SubLink(self, ancestors, node):
        if node.testexpr is not None:
            self._check(node.operName or [ast.String("=")])

    def visit_CaseExpr(self, ancestors, node):
        if node.arg is not None:
            self.found.append("CASE =")

    def visit_JoinExpr(self, ancestors, node):
        if node.usingClause or node.isNatural:
            self.found.append("JOIN =")


@pytest.mark.security
def test_the_check_itself_uses_no_name_that_search_path_resolves():
    """A planted operator or function must not be able to blind the check."""
    query = (
        "SELECT t.a, (t).b, public.t.c, lower(t.d), review_label(t), pinned(1), 'x'::text, "
        "pg_get_viewdef(1), 1 @@@ 2, json_array(1) AS \u00e9 FROM t "
        "TABLESAMPLE SYSTEM (1), pg_tables, (SELECT * FROM t) s WHERE s.e = 1"
    )
    sql = postgresql_shadow_query(query, ["review_label", "public.pinned"])
    assert sql and sql.count("UNION ALL SELECT pg_catalog.translate") == 10
    unqualified = _Unqualified()
    unqualified(parser.parse_sql(sql)[0].stmt)
    assert unqualified.found == []
    block = postgresql_shadow_guard_block("SELECT 'x' AS shadow")
    unqualified(parser.parse_sql(block[block.index("SELECT") : block.index("IF shadows")].replace("INTO shadows ", ""))[0].stmt)
    assert unqualified.found == []


@pytest.mark.security
@pytest.mark.parametrize(("query", "name", "checked"), [
    ("SELECT lower('A')", "lower", True),
    ("SELECT pg_catalog.lower('A')", "lower", False),
    ("SELECT count(*) FROM t", "count", False),
    ("SELECT rank() OVER ()", "rank", False),
    ("SELECT left('abc', 1)", "left", False),
    ("SELECT json_scalar(1)", "json_scalar", True),
    ("SELECT (t).danger FROM t", "danger", True),
])
def test_calls_that_can_be_casts_are_checked_against_types(query, name, checked):
    """PostgreSQL reads name(value) as a cast when a visible type has that name."""
    sql = postgresql_shadow_query(query) or ""
    types = [part for part in sql.split("UNION ALL") if "pg_catalog.pg_type t " in part]
    assert bool(types) is checked
    assert (f"'{name}'" in sql) or not checked


@pytest.mark.security
@pytest.mark.parametrize(("query", "hidden"), [
    ("SELECT name::text FROM t", "ARRAY['text']"),
    ("SELECT CAST(1 AS bigint)", None),
    ("SELECT 'x'::pg_catalog.text", None),
    ("SELECT r.a FROM pg_catalog.json_to_record('{}') AS r(a uuid)", "ARRAY['uuid']"),
    ("SELECT name::json FROM t", "ARRAY['json']"),
    ("SELECT 'ž', json '1'", "ARRAY['json']"),
    ("SELECT name::pg_catalog.json FROM t", None),
    ("SELECT pg_catalog.pg_input_is_valid('1', 'text')", "WHERE n.nspname"),
    ("SELECT (t.id).pg_get_viewdef FROM t", "'='"),
    ("SELECT s.pg_get_viewdef FROM (SELECT * FROM t) s", "'='"),
    ("SELECT 1 FROM pg_tables", "ARRAY['pg_tables']"),
    ("SELECT 1 FROM pg_catalog.pg_tables", None),
    ("SELECT 1 FROM pg_catalog.pg_views", "'='"),
    ("SELECT 1 FROM information_schema.views", "'='"),
    ("SELECT pg_catalog.pg_get_ruledef(1)", "'='"),
])
def test_built_in_names_that_another_schema_could_hide_are_checked(query, hidden):
    sql = postgresql_shadow_query(query)
    if hidden is None:
        assert sql is None
    else:
        assert sql and hidden in sql and "hide what this query needs" in sql


@pytest.mark.security
@pytest.mark.parametrize("query", [
    "SELECT 1" + "+1" * 200_000,
    "SELECT 1" + "::int" * 200_000,
    "SELECT 1" + " UNION ALL SELECT 1" * 50_000,
    "SELECT 1 FROM t" + " CROSS JOIN t" * 100_000,
    "SELECT a" + " AT LOCAL" * 50_000,
], ids=["operators", "casts", "unions", "joins", "at-local"])
def test_chains_that_would_crash_the_parser_are_refused(query):
    """In another process, because without the limit it dies of a signal."""
    code = (
        "import sys\n"
        "from mcp_read_only_sql.utils import sql_guard as guard\n"
        "query = sys.stdin.read()\n"
        "for name in ('sanitize_postgresql_read_only_sql', 'postgresql_shadow_query', 'postgresql_statement_is_select'):\n"
        "    try: getattr(guard, name)(query)\n"
        "    except guard.ReadOnlyQueryError as error: print(error)\n"
    )
    done = subprocess.run(
        [sys.executable, "-c", code], input=query, capture_output=True, text=True, timeout=60, check=False
    )
    assert done.returncode == 0, done.stderr[-500:]
    assert done.stdout.count("too many to check") == 3


@pytest.mark.parametrize("query", [
    "SELECT 1 WHERE 1 IN (1" + ", 1" * 50_000 + ")",
    "VALUES (1, 'a')" + ", (2, 'b')" * 20_000,
    "SELECT 1 WHERE 1 IN (-1" + ", -2" * 20_000 + ")",
    "VALUES (NULL, true, -1)" + ", (NULL, false, -1)" * 10_000,
    "SELECT " + ", ".join(f"t.column_{n}" for n in range(1_600)) + " FROM t",
    "SELECT 1" + "+1" * 2_000,
], ids=["in-list", "rows", "negative-numbers", "null-rows", "columns", "short-chain"])
def test_long_lists_are_accepted(query):
    assert sanitize_postgresql_read_only_sql(query) == query


@pytest.mark.security
def test_the_check_stays_small_for_wide_queries():
    """The psql connector passes it as one argument, which Linux limits to 128 KiB."""
    query = "SELECT " + ", ".join(f"t.column_number_{n:05}" for n in range(1_600)) + " FROM t"
    sql = postgresql_shadow_query(query)
    assert sql and len(sql) < 1.5 * len(query)
