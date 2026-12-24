"""Read-only guarantees through MCP and both live connector implementations."""

from http.client import HTTPConnection
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pytest
from mcp.server.mcpserver import Context
from mcp.server.mcpserver.exceptions import ToolError

from mcp_read_only_sql.connectors.postgresql.cli import PostgreSQLCLIConnector
from mcp_read_only_sql.connectors.postgresql.python import PostgreSQLPythonConnector
from mcp_read_only_sql.utils.sql_guard import ReadOnlyQueryError
from tests.conftest import make_connection
from tests.test_clickhouse_readonly_profiles import READONLY1_PROFILE, _connector
from tests.test_run_query_file_output import build_stub_server, make_runtime_paths
from tests.test_security_readonly_integration import (
    POSTGRES_BASE_CONFIG,
    _build_clickhouse_connector,
    _build_postgres_connector,
)

pytestmark = [
    pytest.mark.docker,
    pytest.mark.security,
    pytest.mark.anyio,
    pytest.mark.usefixtures("docker_check"),
]


@pytest.mark.parametrize("implementation", ["cli", "python"])
@pytest.mark.parametrize("vendor", ["postgresql", "clickhouse"])
async def test_mcp_guard_preserves_data_schema_and_files(
    implementation, vendor, tmp_path
):
    if vendor == "postgresql":
        connector = _build_postgres_connector(implementation)
        rows = "SELECT * FROM users ORDER BY id"
        schema = (
            "SELECT column_name, data_type FROM information_schema.columns "
            "WHERE table_schema = 'public' AND table_name = 'users' ORDER BY ordinal_position"
        )
        reads = [
            ("WITH t AS (SELECT u.id FROM users u) SELECT count(*) AS n FROM t", "n"),
            (
                "SELECT (u).email AS login FROM users u ORDER BY u.id LIMIT 1",
                "login",
            ),
            (
                (
                    "SELECT u.id, count(o.id) FROM users u LEFT JOIN orders o ON u.id=o.user_id "
                    "GROUP BY u.id ORDER BY u.id"
                ),
                "id",
            ),
            ('SELECT t."$readonly_guard$" FROM (SELECT 1 AS "$readonly_guard$") t', "1"),
            ("SHOW transaction_read_only", "\non"),
            ("EXPLAIN SELECT * FROM users", "Scan"),
        ]
        denied = [
            ("UPDATE users SET username = 'review_marker' WHERE id = 1", "UPDATE"),
            ("ALTER TABLE users ADD COLUMN review_marker integer", "AlterTable"),
            ("SELECT u.review_label FROM users u", "public.review_label"),
            ("SELECT (u).review_label FROM users u", "public.review_label"),
        ]
    else:
        connector = _build_clickhouse_connector(implementation)
        rows = "SELECT * FROM events ORDER BY event_id"
        schema = "DESCRIBE TABLE events"
        reads = [
            ("WITH t AS (SELECT user_id FROM events) SELECT count() AS n FROM t", "n"),
            ("SELECT 'DROP TABLE' AS `delete` FROM events LIMIT 1", "DROP TABLE"),
            ("SHOW CREATE TABLE events", "MergeTree"),
            ("EXPLAIN PLAN SELECT * FROM events", "ReadFrom"),
            ("SELECT getSetting('readonly') AS mode", "1"),
        ]
        denied = [
            ("INSERT INTO events (user_id) VALUES (7)", "read-only"),
            ("ALTER TABLE events ADD COLUMN review_marker UInt8", "read-only"),
            ("KILL QUERY WHERE 0", "read-only"),
            ("BACKUP TABLE events TO Disk('backups', 'snapshot')", "read-only"),
            ("RESTORE TABLE events FROM Disk('backups', 'snapshot')", "read-only"),
        ]

    paths = make_runtime_paths(tmp_path)
    server = build_stub_server(connector, paths)

    async def call(query):
        return await server.mcp._tool_manager.call_tool(
            "run_query_read_only",
            {"connection_name": connector.name, "query": query},
            Context(mcp_server=server.mcp, subscriptions=server.mcp._subscriptions),
            convert_result=False,
        )

    before = await connector.execute_query(rows), await connector.execute_query(schema)
    assert all(len(data.splitlines()) > 1 for data in before)
    for query, expected in reads:
        assert expected in await connector.execute_query(query)
        result = Path(await call(query))
        assert expected in result.read_text(encoding="utf-8")
    files = set(paths.results_dir.rglob("*.tsv"))
    assert len(files) == len(reads)
    for query, reason in denied:
        with pytest.raises(ReadOnlyQueryError, match=reason):
            await connector.execute_query(query)
        with pytest.raises(ToolError, match=reason):
            await call(query)
        assert set(paths.results_dir.rglob("*.tsv")) == files
    assert await connector.execute_query(rows) == before[0]
    assert await connector.execute_query(schema) == before[1]


@pytest.mark.parametrize(
    "connector_type", [PostgreSQLCLIConnector, PostgreSQLPythonConnector]
)
async def test_postgres_function_identity(connector_type):
    def configured(*names):
        return connector_type(
            make_connection({**POSTGRES_BASE_CONFIG, "allowed_functions": list(names)})
        )

    # The fixture function really is callable, and a qualified grant enables it.
    explicit = "SELECT public.review_label(u) FROM users u LIMIT 1"
    assert "reviewed" in await configured("public.review_label").execute_query(explicit)
    bare = "SELECT review_label(u) FROM users u LIMIT 1"
    assert "reviewed" in await configured("review_label").execute_query(bare)
    with pytest.raises(ReadOnlyQueryError, match="review_helper"):
        await configured("review_helper").execute_query("SELECT review_helper()")
    for grant in ("public.md5", "missing.md5", "md5"):
        with pytest.raises(ReadOnlyQueryError, match="md5"):
            await configured(grant).execute_query("SELECT md5('x')")
    assert "shadowed" in await configured("public.md5").execute_query(
        "SELECT public.md5('x')"
    )


@pytest.mark.parametrize("implementation", ["cli", "python"])
async def test_clickhouse_locked_probe_writable_backend(
    implementation, monkeypatch, tmp_path
):
    """Simulate only the probe response. The actual query runs on a writable fixture."""
    from mcp_read_only_sql.connectors.clickhouse.settings import decide_client_settings

    monkeypatch.setattr(
        f"mcp_read_only_sql.connectors.clickhouse.{implementation}.decide_client_settings",
        lambda rows, timeout: decide_client_settings(READONLY1_PROFILE, timeout),
    )
    connector = _build_clickhouse_connector(implementation)
    query = "SELECT getSetting('readonly') AS mode"
    assert (await connector.execute_query(query)).splitlines() == ["mode", "1"]
    output = tmp_path / "mode.tsv"
    await connector.execute_query_to_file(query, output)
    assert output.read_text().splitlines() == ["mode", "1"]


@pytest.mark.parametrize("query", ["SELECT 1", "EXPLAIN AST SELECT 1"])
async def test_http_locked_profile_transmits_readonly(monkeypatch, tmp_path, query):
    """Observe actual request targets after driver setting validation."""
    targets = []
    original = HTTPConnection.putrequest

    def record(self, method, url, *args, **kwargs):
        targets.append(parse_qs(urlsplit(url).query).get("readonly"))
        return original(self, method, url, *args, **kwargs)

    monkeypatch.setattr(HTTPConnection, "putrequest", record)
    connector = _connector("python", "readonly_user", "readonlypass")
    await connector.execute_query(query)
    assert targets[-1] == ["1"]
    targets.clear()
    await connector.execute_query_to_file(query, tmp_path / "result.tsv")
    assert targets[-1] == ["1"]


@pytest.mark.parametrize("implementation", ["cli", "python"])
async def test_real_columns_win_over_computed_fields(implementation, tmp_path):
    connector = _build_postgres_connector(implementation)
    for query in (
        "SELECT c.review_label AS n FROM public.review_columns c",
        "SELECT 1 AS n FROM users TABLESAMPLE SYSTEM (100) LIMIT 1",
        "SELECT public.review_columns.review_label AS n FROM public.review_columns",
        "SELECT t.review_label AS n FROM (SELECT review_label FROM review_columns) t",
        "SELECT c.review_label AS n FROM review_columns c JOIN users u ON c.review_label=u.id",
        "SELECT v.upper AS n FROM (VALUES (1)) AS v(upper)",
        "SELECT s.md5 AS n FROM (SELECT 1 AS md5) s",
        "WITH t AS (SELECT 1 AS review_label) SELECT t.review_label AS n FROM t",
        "WITH t(md5) AS (VALUES (1)) SELECT t.md5 AS n FROM t",
    ):
        assert (await connector.execute_query(query)).splitlines() == ["n", "1"]
        output = tmp_path / "read.tsv"
        await connector.execute_query_to_file(query, output)
        assert output.read_text().splitlines() == ["n", "1"]

    # Nested queries: PostgreSQL finds the column, and so must the guard.
    for query in (
        "SELECT 1 AS n FROM review_columns c WHERE EXISTS (SELECT 1 FROM users u WHERE u.id = c.review_label)",
        "SELECT 1 AS n FROM users u WHERE u.id = 1 AND EXISTS (SELECT 1 FROM orders o WHERE u.username <> 'x')",
        "SELECT l.n FROM review_columns c CROSS JOIN LATERAL (SELECT c.review_label AS n) l",
        "SELECT x.n FROM review_columns c JOIN LATERAL (SELECT c.review_label AS n) x ON c.review_label = x.n",
        "WITH a AS (SELECT c.review_label FROM review_columns c), b AS (SELECT a.review_label FROM a) SELECT b.review_label AS n FROM b",
        "WITH a AS (SELECT 1 AS review_label) SELECT q.n FROM (SELECT a.review_label AS n FROM a) q",
        "WITH RECURSIVE a AS (SELECT 1 AS review_label UNION ALL SELECT a.review_label + 1 FROM a WHERE a.review_label < 1) SELECT a.review_label AS n FROM a",
        "SELECT s.review_label AS n FROM (SELECT 1 AS review_label UNION SELECT 1) s",
        (
            "SELECT (WITH w AS (SELECT c.review_label AS x) SELECT w.x FROM w, users c LIMIT 1) AS n "
            "FROM review_columns c"
        ),
        "SELECT e.review_label AS n FROM unnest(ARRAY[1]) AS e(review_label)",
        "SELECT x.review_label AS n FROM jsonb_to_recordset('[{\"review_label\": 1}]') AS x(review_label int)",
    ):
        assert (await connector.execute_query(query)).splitlines() == ["n", "1"], query

    # Evidence about one alias cannot grant the same name elsewhere.
    for query in (
        "SELECT c.review_label, u.review_label FROM review_columns c CROSS JOIN users u",
        "SELECT c.review_label, (SELECT c.review_label FROM users c LIMIT 1) FROM review_columns c",
        "SELECT c.review_label FROM review_columns c(renamed)",
        "SELECT public.users.review_label FROM public.users",
        "SELECT c.review_label FROM (SELECT review_label AS renamed FROM review_columns) c",
        "WITH review_columns AS (SELECT id FROM users) SELECT c.review_label FROM review_columns c",
        "SELECT c.review_label, (u).review_label FROM review_columns c CROSS JOIN users u",
        # A CTE does not hide a table named with its schema.
        "WITH users AS (SELECT 1 AS review_label) SELECT u.review_label FROM public.users u",
        # A later CTE is not visible here, so this is the table.
        "WITH a AS (SELECT users.review_label FROM users), users AS (SELECT 1 AS review_label) SELECT * FROM a",
        # A table without an alias answers only to its own name.
        "SELECT u.review_label FROM users u, review_columns LIMIT 1",
        # An alias hides the table name.
        "SELECT review_columns.review_label FROM users review_columns, review_columns c",
        # Four parts name a table, whatever alias matches the first part.
        "SELECT testdb.public.users.review_label FROM public.users, (SELECT 1 AS review_label) testdb",
        # The nearest item wins over an outer one that has the column.
        "SELECT (SELECT c.review_label FROM users c LIMIT 1) FROM review_columns c",
        # Without LATERAL a subquery skips its neighbour and finds the outer c.
        "SELECT (SELECT s.n FROM review_columns c, (SELECT c.review_label AS n) s LIMIT 1) FROM users c",
        # A CTE skips the FROM clause next to it, so this c is the outer one.
        "SELECT (WITH w AS (SELECT c.review_label AS x) SELECT w.x FROM w, review_columns c LIMIT 1) FROM users c",
        # An aliased join hides its names from outside, not from its own parts.
        (
            "SELECT (SELECT j.n FROM (users c CROSS JOIN LATERAL (SELECT c.review_label AS n) l) AS j LIMIT 1) "
            "FROM review_columns c"
        ),
        # A JOIN USING alias is a name of its own.
        "SELECT (SELECT c.review_label FROM users a JOIN users b USING (id) AS c LIMIT 1) FROM review_columns c",
        # A function without an alias is named after itself.
        "SELECT (SELECT unnest.review_label FROM unnest(ARRAY[1])) FROM review_columns AS unnest",
        "SELECT s.review_label FROM (SELECT u AS other FROM users u UNION SELECT u AS review_label FROM users u) s",
    ):
        with pytest.raises(ReadOnlyQueryError, match="public.review_label"):
            await connector.execute_query(query)


@pytest.mark.parametrize("implementation", ["cli", "python"])
async def test_explain_ast_preserves_query_and_tsv_header(implementation, tmp_path):
    connector = _build_clickhouse_connector(implementation)
    query = "/* plan */ EXPLAIN AST SELECT format('value {}', 1)"
    result = await connector.execute_query(query)
    output = tmp_path / "ast.tsv"
    await connector.execute_query_to_file(query, output)
    for text in (result, output.read_text()):
        assert text.splitlines()[0] == "explain"
        assert "Function format" in text
        assert "Identifier Native" not in text
        assert "Identifier TabSeparatedWithNames" not in text


@pytest.mark.parametrize("implementation", ["cli", "python"])
async def test_refusals_say_what_to_change(implementation):
    """Each refusal names its cause and advice; following it for functions and columns works."""
    def configured(*names):
        connector = _build_postgres_connector(implementation)
        return type(connector)(
            make_connection({**POSTGRES_BASE_CONFIG, "allowed_functions": list(names)})
        )

    async def refusal(query, *names):
        with pytest.raises(ReadOnlyQueryError) as caught:
            await configured(*names).execute_query(query)
        return str(caught.value)

    # A bare entry never covers a built-in function; the message names the entry that does.
    call = "SELECT count(*) >= 0 AS ok FROM pg_ls_waldir()"
    assert "add it as schema.name to allowed_functions" in await refusal(call)
    message = await refusal(call, "pg_ls_waldir")
    assert "pg_catalog.pg_ls_waldir" in message and "need the entry pg_catalog.<name>" in message
    assert await configured("pg_catalog.pg_ls_waldir").execute_query(call) == "ok\nt"
    assert "pg_read_file" in await refusal("SELECT pg_read_file('/etc/hostname')", "pg_read_file")

    # A qualified entry wins over a bare one with the same name.
    label = "SELECT review_label(u) AS n FROM users u LIMIT 1"
    message = await refusal(label, "review_label", "other.review_label")
    assert "public.review_label" in message and "Write the function with its schema" in message

    message = await refusal("SELECT review_helper()", "review_helper")
    assert "more than one schema" in message and "allowed_functions and in the call" in message

    # A real column behind a wildcard: the advice returns the column, not the function.
    message = await refusal("SELECT s.username FROM (SELECT * FROM users WHERE id = 1) s")
    assert "public.username(users)" in message and "another name in a subquery" in message
    expected = "username\n" + (await configured().execute_query(
        "SELECT username FROM users WHERE id = 1"
    )).splitlines()[1]
    renamed = "SELECT s.name AS username FROM (SELECT username AS name FROM users WHERE id = 1) s"
    assert await configured().execute_query(renamed) == expected

    message = await refusal("SELECT 1 @@@ 2")
    assert "public.@@@" in message and "OPERATOR(pg_catalog" in message
    # Several causes are all reported.
    message = await refusal("SELECT md5('x'), 1 @@@ 2, s.username FROM (SELECT * FROM users) s")
    assert all(name in message for name in ("public.md5", "public.@@@", "public.username"))


@pytest.mark.parametrize("implementation", ["cli", "python"])
async def test_nested_references_cannot_reach_builtin_functions(implementation):
    """No planted function is needed: pg_read_file(text) is built in."""
    connector = _build_postgres_connector(implementation)
    for query in (
        "SELECT a.pg_read_file FROM unnest(ARRAY['PG_VERSION']) AS a",
        (
            "SELECT (WITH w AS (SELECT a.pg_read_file AS x) SELECT w.x FROM w, (SELECT 1 AS pg_read_file) a) "
            "FROM unnest(ARRAY['PG_VERSION']) AS a"
        ),
        (
            "EXPLAIN ANALYZE SELECT 1 FROM unnest(ARRAY['PG_VERSION']) AS a, LATERAL "
            "(WITH w AS (SELECT a.pg_read_file AS x) SELECT w.x FROM w, (SELECT 1 AS pg_read_file) a) z"
        ),
    ):
        with pytest.raises(ReadOnlyQueryError, match="pg_catalog.pg_read_file"):
            await connector.execute_query(query)
