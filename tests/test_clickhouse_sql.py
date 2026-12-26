"""ClickHouse client output policy respects lexical SQL boundaries."""

import shutil
import subprocess

import pytest
from mcp.server.mcpserver import Context
from mcp.server.mcpserver.exceptions import ToolError

from mcp_read_only_sql.connectors.clickhouse.cli import ClickHouseCLIConnector
from mcp_read_only_sql.connectors.clickhouse.python import ClickHousePythonConnector
from mcp_read_only_sql.connectors.clickhouse.sql import (
    refuse_client_hints,
    sanitize_clickhouse_read_only_sql,
)
from mcp_read_only_sql.utils.sql_guard import ReadOnlyQueryError
from tests.test_run_query_file_output import build_stub_server, make_runtime_paths


@pytest.mark.parametrize(
    "query",
    [
        "SELECT 1 FORMAT JSON", "SELECT 1 format /* comment */ JSON;",
        "SELECT count() FROM t FORMAT CSV SETTINGS x=1",
        "SELECT 1 // comment\nFORMAT JSON", "SELECT 1 FORMAT `JSON`",
        'SELECT 1 FORMAT "JSON"',
        "SELECT 1 AS settings FORMAT JSON", "SELECT 1 AS limit FORMAT JSON",
        "WITH 1 AS settings SELECT settings FORMAT JSON",
        "SELECT 1 AS `format` FORMAT JSON",
        "DESCRIBE TABLE system.one FORMAT JSON",
        "DESC system.one FORMAT JSONEachRow",
        "SHOW TABLES FORMAT JSON", "SHOW DATABASES FORMAT JSON",
        "EXPLAIN SELECT 1 FORMAT JSON", "EXPLAIN AST SELECT 1 FORMAT JSON",
        "EXPLAIN PLAN SELECT 1 FORMAT JSON",
        "SELECT 1 UNION ALL SELECT 2 FORMAT JSON",
        "(SELECT 1) FORMAT JSON",
        "VALUES (1) FORMAT JSON",
        "SELECT 1 FORMAT JSON; -- trailing comment",
        "SELECT 1 FORMAT JSON; /* trailing comment */",
        "SELECT 1 FORMAT JSON; // trailing comment",
        "SELECT 1 FORMAT JSON // trailing comment\n;",
        "SELECT formatDateTime(toDateTime('2024-01-02'), '%Y') AS format FORMAT JSON",
    ],
)
def test_explicit_format_is_refused(query):
    with pytest.raises(ReadOnlyQueryError, match="FORMAT"):
        sanitize_clickhouse_read_only_sql(query)


@pytest.mark.parametrize(
    "query",
    [
        "SELECT 'FORMAT JSON' AS x", "SELECT 1 AS format", "SELECT format FROM t",
        "SELECT x + format AS y FROM t", "SELECT format('x')",
        "SELECT `FORMAT`, \"FORMAT JSON\" FROM t", "SELECT $sql$FORMAT JSON; x$sql$",
        "SELECT 'it\\'s;ok'", "SELECT 1; // FORMAT JSON",
        "SELECT 1 /* FORMAT /* JSON */ inner */", "SELECT 1 # FORMAT JSON\n",
        "SELECT * FROM t ORDER BY format DESC", "SELECT 1 AS $format",
        "SELECT format JSON FROM (SELECT 1 AS format)",
        "SELECT formatDateTime(toDateTime('2024-01-02 03:04:05'), '%Y') AS format",
        "SELECT formatDateTime(toDateTime('2024-01-02'), format) FROM (SELECT '%Y' AS format)",
        "SELECT 1 AS format; -- trailing comment",
        "SELECT 1 AS format; /* trailing comment */",
        "SELECT 1 AS format; -- first comment\n/* second comment */",
        "SELECT 1 AS format; // trailing comment",
        "SELECT 1 AS format // trailing comment\n;",
        "SELECT 1 AS format; #! trailing comment",
        "SELECT 1 AS format; # trailing comment",
        "SELECT format('x'), 'last string'; // trailing comment",
        "SELECT format('x'), $str$quoted;value$str$; // trailing comment",
        "SELECT 1 AS format, 2 AS `year`; // trailing comment",
    ],
)
def test_data_comments_and_identifiers_are_preserved(query):
    assert sanitize_clickhouse_read_only_sql(query) == query.strip()


@pytest.mark.parametrize(
    "query",
    [
        "SELECT 1 AS format; -- comment\nSELECT 2",
        "SELECT 1 AS format; /* comment */ SELECT 2",
        "SELECT 1 AS format; // comment\nSELECT 2",
        "SELECT 1 AS format;; -- comment",
    ],
)
def test_trailing_comments_do_not_hide_additional_statements(query):
    with pytest.raises(ReadOnlyQueryError, match="Multiple SQL statements"):
        sanitize_clickhouse_read_only_sql(query)


@pytest.mark.parametrize("space", ["\u180e", "\u200b", "\u200c", "\u200d", "\u2060", "\ufeff"])
@pytest.mark.parametrize("prefix", ["SELECT 1", "SELECT 1 FROM system.one"])
def test_native_whitespace_cannot_hide_output_format(space, prefix):
    with pytest.raises(ReadOnlyQueryError, match="FORMAT"):
        sanitize_clickhouse_read_only_sql(f"{prefix} FORMAT{space}JSON")


@pytest.mark.parametrize("query", [
    "SELECT ‘--’ FORMAT JSON",
    "SELECT “--” FROM (SELECT 1 AS “--”) FORMAT JSON",
])
def test_unicode_quotes_cannot_hide_output_format(query):
    with pytest.raises(ReadOnlyQueryError, match="FORMAT"):
        sanitize_clickhouse_read_only_sql(query)


def test_unicode_quote_cannot_hide_additional_statement():
    with pytest.raises(ReadOnlyQueryError, match="Multiple SQL statements"):
        sanitize_clickhouse_read_only_sql("SELECT ‘'’; SELECT 2 -- '")


@pytest.mark.parametrize("query", [
    "/* comment */", "-- comment", "// comment", "# comment",
    "\u180e", "\u200b", "\u200c", "\u200d", "\u2060", "\ufeff",
    "\u200b /* comment */",
])
def test_comment_or_native_whitespace_only_is_empty(query):
    with pytest.raises(ReadOnlyQueryError, match="Query must not be empty"):
        sanitize_clickhouse_read_only_sql(query)


@pytest.mark.parametrize("query", [
    "SELECT ‘;’", "SELECT “;” FROM t",
    'SELECT ‘--’ AS "format"',
    "SELECT '‘--’\u200b' AS format",
    'SELECT "‘x’" AS format FROM t',
    "SELECT 1 AS format; -- \u200b ‘x’",
    "SELECT 1 AS format /* \u200b ‘x’ */",
])
def test_native_syntax_outside_parser_or_inside_ascii_quotes_is_preserved(query):
    assert sanitize_clickhouse_read_only_sql(query) == query


@pytest.mark.anyio
@pytest.mark.parametrize("connector_class", [ClickHouseCLIConnector, ClickHousePythonConnector])
@pytest.mark.parametrize(
    "query",
    [
        "SELECT 1 FORMAT JSON", "DESCRIBE TABLE system.one FORMAT JSON",
        "DESC system.one FORMAT JSONEachRow", "SHOW TABLES FORMAT JSON",
        "EXPLAIN AST SELECT 1 FORMAT JSON",
        "SELECT 1 FORMAT\u200bJSON", "SELECT ‘--’ FORMAT JSON",
        "SELECT “--” FROM (SELECT 1 AS “--”) FORMAT JSON",
    ],
)
async def test_format_is_refused_before_connecting(
    connector_class, query, clickhouse_config, monkeypatch
):
    connector = connector_class(clickhouse_config)

    def unexpected(*args, **kwargs):
        raise AssertionError("rejected queries must not connect")

    monkeypatch.setattr(connector, "_get_ssh_tunnel", unexpected)
    with pytest.raises(ReadOnlyQueryError, match="FORMAT"):
        await connector.execute_query(query)


@pytest.mark.parametrize(
    "suffix",
    [
        "INTO OUTFILE '/tmp/query.tsv'", "into/**/outfile '/tmp/query.tsv' TRUNCATE",
        "INTO -- comment\nOUTFILE '/tmp/query.tsv' APPEND",
        "INTO /* outer /* nested */ comment */ OUTFILE '/tmp/query.tsv' AND STDOUT",
        "INTO // comment\nOUTFILE '/tmp/query.tsv' COMPRESSION 'gzip'",
        "INTO #! comment\nOUTFILE $file$/tmp/query.tsv$file$",
        'INTO OUTFILE "/tmp/query.tsv"', "INTO OUTFILE `/tmp/query.tsv`",
        "INTO OUTFILE X'2f746d702f71756572792e747376'",
        "INTO OUTFILE x'2f746d702f71756572792e747376' TRUNCATE",
        "INTO OUTFILE b'01110000'", "INTO OUTFILE B'01110000' APPEND",
        "INTO /* comment */ OUTFILE X'70' AND STDOUT",
        "INTO OUTFILE ‘/tmp/query.tsv’", "INTO OUTFILE “/tmp/query.tsv”",
    ],
)
def test_outfile_variants_are_refused(suffix):
    with pytest.raises(ReadOnlyQueryError, match="INTO OUTFILE"):
        sanitize_clickhouse_read_only_sql("SELECT 1 " + suffix)


@pytest.mark.parametrize("space", ["\u180e", "\u200b", "\u200c", "\u200d", "\u2060", "\ufeff"])
@pytest.mark.parametrize("literal", ["'/tmp/query.tsv'", "X'70'", "b'01110000'", "‘/tmp/query.tsv’", "$x$/tmp/query.tsv$x$"])
@pytest.mark.parametrize("position", ["keyword", "operand"])
def test_clickhouse_unicode_whitespace_does_not_hide_outfile(space, literal, position):
    query = (
        f"SELECT 1 INTO{space}OUTFILE {literal}"
        if position == "keyword" else f"SELECT 1 INTO OUTFILE{space}{literal}"
    )
    with pytest.raises(ReadOnlyQueryError, match="INTO OUTFILE"):
        sanitize_clickhouse_read_only_sql(query)


@pytest.mark.parametrize("space", ["\u180e", "\u200b", "\u200c", "\u200d", "\u2060", "\ufeff"])
def test_clickhouse_unicode_whitespace_keeps_identifier_alias(space):
    query = f"SELECT into{space}outfile FROM (SELECT 1 AS into)"
    assert sanitize_clickhouse_read_only_sql(query) == query


@pytest.mark.parametrize(
    "query",
    [
        "SELECT 'INTO OUTFILE'", 'SELECT "INTO", `OUTFILE` FROM t',
        "SELECT 'it\\'s INTO OUTFILE; text'", "SELECT $sql$INTO OUTFILE '/tmp/x'$sql$",
        "SELECT 1 AS into", "SELECT 1 /* INTO OUTFILE */", "SELECT 1 // INTO OUTFILE",
        "SELECT into outfile FROM (SELECT 1 AS into)",
        "SELECT X'494e544f204f555446494c45' AS value",
        "SELECT b'01110000' AS value",
        "SELECT ‘INTO OUTFILE’ AS value", "SELECT “INTO OUTFILE” FROM t",
    ],
)
def test_outfile_text_inside_data_and_comments_is_preserved(query):
    assert sanitize_clickhouse_read_only_sql(query) == query


@pytest.mark.parametrize("query", ["SELECT X'not-hex'", "SELECT B'012'", "SELECT X'41", "SELECT ‘open"])
def test_malformed_literal_forms_are_refused(query):
    with pytest.raises(ReadOnlyQueryError):
        sanitize_clickhouse_read_only_sql(query)


def test_local_client_accepts_outfile_identifier_alias(tmp_path):
    binary = shutil.which("clickhouse-local")
    if binary is None:
        pytest.skip("clickhouse-local is unavailable")
    query = "SELECT into outfile FROM (SELECT 1 AS into)"
    assert sanitize_clickhouse_read_only_sql(query) == query
    result = subprocess.run(
        [binary, "--path", str(tmp_path / "local"), "--format", "TabSeparatedWithNames", "--query", query],
        capture_output=True, text=True, timeout=15, check=True,
    )
    assert result.stdout.splitlines() == ["outfile", "1"]


@pytest.mark.anyio
@pytest.mark.parametrize("connector_class", [ClickHouseCLIConnector, ClickHousePythonConnector])
@pytest.mark.parametrize("literal_kind", ["string", "hex", "binary", "unicode"])
async def test_outfile_is_refused_before_connecting(
    connector_class, literal_kind, clickhouse_config, monkeypatch, tmp_path
):
    target = tmp_path / "existing.txt"
    target.write_text("original\n", encoding="utf-8")
    connector = connector_class(clickhouse_config)

    def unexpected(*args, **kwargs):
        raise AssertionError("a local file query must not connect or spawn")

    monkeypatch.setattr(connector, "_get_ssh_tunnel", unexpected)
    path = str(target)
    literal = {
        "string": f"'{path}'",
        "hex": f"X'{path.encode().hex()}'",
        "binary": "b'" + "".join(f"{byte:08b}" for byte in path.encode()) + "'",
        "unicode": f"‘{path}’",
    }[literal_kind]
    with pytest.raises(ReadOnlyQueryError, match="INTO OUTFILE"):
        await connector.execute_query(f"SELECT 'replacement' INTO OUTFILE {literal} TRUNCATE")
    assert target.read_text(encoding="utf-8") == "original\n"


@pytest.mark.anyio
async def test_mcp_outfile_refusal_preserves_local_file(clickhouse_config, tmp_path):
    connector = ClickHouseCLIConnector(clickhouse_config)
    paths = make_runtime_paths(tmp_path)
    server = build_stub_server(connector, paths)
    target = tmp_path / "existing.txt"
    target.write_text("original\n", encoding="utf-8")
    with pytest.raises(ToolError, match="INTO OUTFILE"):
        await server.mcp._tool_manager.call_tool(
            "run_query_read_only",
            {
                "connection_name": connector.name,
                "query": f"SELECT 'replacement' INTO OUTFILE '{target}' TRUNCATE",
            },
            Context(mcp_server=server.mcp, subscriptions=server.mcp._subscriptions),
            convert_result=False,
        )
    assert target.read_text(encoding="utf-8") == "original\n"
    assert list(paths.results_dir.rglob("*.tsv")) == []


@pytest.mark.docker
@pytest.mark.usefixtures("docker_check")
@pytest.mark.anyio
@pytest.mark.parametrize("connector_class", [ClickHouseCLIConnector, ClickHousePythonConnector])
async def test_real_format_column_alias_keeps_tsv(connector_class, clickhouse_config, tmp_path):
    connector = connector_class(clickhouse_config)
    output = tmp_path / "result.tsv"
    output.touch(mode=0o600)
    await connector.execute_query_to_file("SELECT format JSON FROM (SELECT 1 AS format)", output)
    assert output.read_text(encoding="utf-8").splitlines() == ["JSON", "1"]


@pytest.mark.docker
@pytest.mark.usefixtures("docker_check")
@pytest.mark.anyio
@pytest.mark.parametrize("connector_class", [ClickHouseCLIConnector, ClickHousePythonConnector])
async def test_real_client_keeps_managed_output_control(
    connector_class, clickhouse_config, tmp_path
):
    output = tmp_path / "result.tsv"
    output.touch(mode=0o600)
    connector = connector_class(clickhouse_config)
    await connector.execute_query_to_file("SELECT 1 AS one", output)
    assert output.read_text(encoding="utf-8").splitlines() == ["one", "1"]
    with pytest.raises(ReadOnlyQueryError, match="INTO OUTFILE"):
        await connector.execute_query(f"SELECT 2 INTO OUTFILE '{output}' TRUNCATE")
    assert output.read_text(encoding="utf-8").splitlines() == ["one", "1"]


@pytest.mark.docker
@pytest.mark.usefixtures("docker_check")
@pytest.mark.anyio
@pytest.mark.parametrize("connector_class", [ClickHouseCLIConnector, ClickHousePythonConnector])
@pytest.mark.parametrize(
    ("query", "expected"),
    [
        (
            "SELECT formatDateTime(toDateTime('2024-01-02 03:04:05'), '%Y') AS format",
            ["format", "2024"],
        ),
        (
            (
                "SELECT formatDateTime(toDateTime('2024-01-02'), format) AS year "
                "FROM (SELECT '%Y' AS format)"
            ),
            ["year", "2024"],
        ),
        ("SELECT x'41' AS format", ["format", "A"]),
        ("SELECT ‘native’ AS format", ["format", "native"]),
        ("SELECT format('value {}', x'41') AS result", ["result", "value A"]),
        ("SELECT format FROM (SELECT b'01000001' AS format)", ["format", "A"]),
        ("SELECT 1 AS format; -- trailing comment", ["format", "1"]),
        ("SELECT 1 AS format; /* trailing comment */", ["format", "1"]),
        ("SELECT 1 AS format; // trailing comment", ["format", "1"]),
        ("SELECT 1 AS format // trailing comment\n;", ["format", "1"]),
    ],
)
async def test_real_format_identifiers_and_trailing_comments_keep_tsv(
    connector_class, query, expected, clickhouse_config, tmp_path
):
    connector = connector_class(clickhouse_config)
    output = tmp_path / "result.tsv"
    output.touch(mode=0o600)

    await connector.execute_query_to_file(query, output)

    assert output.read_text(encoding="utf-8").splitlines() == expected


@pytest.mark.parametrize("query", [
    "BACKUP TABLE events TO Disk('backups', 'snapshot')",
    "RESTORE TABLE events FROM Disk('backups', 'snapshot')",
    "/* comment */ KILL QUERY WHERE 0",
    "EXPLAIN AST INSERT INTO events SELECT 1",
    "EXPLAIN PLAN indexes=1 DELETE FROM events WHERE 1",
    "WITH t AS (SELECT 1) INSERT INTO events SELECT * FROM t",
    "WITH (SELECT 1) AS x DROP TABLE events",
    "WITH x AS (SELECT 1) ALTER TABLE events DELETE WHERE 1",
    "EXPLAIN SYNTAX WITH t AS (SELECT 1) INSERT INTO events SELECT * FROM t",
    "CHECK TABLE events", "SET readonly = 0", "USE other", "UNRECOGNIZED SELECT 1",
    "SELECT 1\x00",
])
def test_command_policy_rejects_non_reads(query):
    with pytest.raises(ReadOnlyQueryError):
        sanitize_clickhouse_read_only_sql(query)


@pytest.mark.parametrize("query", [
    "SELECT 'RESTORE', 'BACKUP', 1 AS delete, 2 AS insert",
    "WITH 1 AS x FROM events SELECT x", "WITH 1 AS insert SELECT insert",
    "EXPLAIN TABLE OVERRIDE mysql('h', 'd', 't', 'u', 'p') PARTITION BY id", "EXPLAIN CURRENT TRANSACTION",
    "WITH 1 AS x SELECT x", "WITH t AS (SELECT 1) SELECT * FROM t",
    "EXPLAIN PIPELINE graph=1, compact=0 SELECT 1", "EXPLAIN ANALYZE SELECT 1",
    "EXPLAIN QUERY TREE WITH x AS (SELECT 1) SELECT * FROM x",
    "EXPLAIN WHATIF empirical=0 SELECT 1", "EXPLAIN SUBSTRAIT SELECT 1",
    "EXPLAIN SYNTAX SELECT 1 AS format", "EXPLAIN AST SELECT format('a')",
    "(SELECT 1) UNION ALL (SELECT 2)", "SHOW CREATE TABLE events",
    "EXISTS TABLE events", "DESCRIBE TABLE events", "FROM events SELECT count()",
])
def test_native_read_commands_are_preserved(query):
    assert sanitize_clickhouse_read_only_sql(query) == query


@pytest.mark.parametrize("query", [
    "SELECT x'41' AS format FORMAT JSON",
    "SELECT format('value {}', x'41') FORMAT JSON",
    "SELECT format FROM (SELECT b'01000001' AS format) FORMAT JSON",
    "EXPLAIN AST SELECT format('a') FORMAT TabSeparated",
    "SELECT ‘native’ AS format FORMAT JSON",
    "SELECT 1 AS format FORMAT /* comment */ `CSV`",
])
def test_output_format_after_a_legitimate_format_identifier_is_refused(query):
    with pytest.raises(ReadOnlyQueryError, match="FORMAT"):
        sanitize_clickhouse_read_only_sql(query)


@pytest.mark.security
@pytest.mark.parametrize("comment", ["--", "// ", "# ", "#!"])
@pytest.mark.parametrize("command", [
    "KILL QUERY WHERE 1", "BACKUP TABLE t TO Memory('b')",
    "REVOKE SELECT ON *.* FROM u", "RESTORE TABLE t FROM Memory('b')",
])
def test_carriage_return_does_not_end_a_line_comment(comment, command):
    with pytest.raises(ReadOnlyQueryError, match="read-only"):
        sanitize_clickhouse_read_only_sql(f"{comment} x\rSELECT 1\n{command}")


@pytest.mark.security
@pytest.mark.parametrize(("query", "reason"), [
    ("SELECT 1 INTO -- x\ry\n OUTFILE '/tmp/x'", "INTO OUTFILE"),
    ("SELECT 1 -- x\r'\n; SELECT 2 -- '", "Multiple SQL statements"),
    ("SELECT 1 -- x\r'\n FORMAT JSON -- '", "FORMAT"),
    ("-- x\rSELECT 1", "must not be empty"),
])
def test_carriage_return_cannot_hide_output_or_statements(query, reason):
    with pytest.raises(ReadOnlyQueryError, match=reason):
        sanitize_clickhouse_read_only_sql(query)


@pytest.mark.security
@pytest.mark.parametrize("query", [
    "SELECT 1 PARALLEL WITH ALTER DATABASE d MODIFY COMMENT 'x'",
    "SELECT 1 parallel/**/with REVOKE SELECT ON *.* FROM u",
    "SHOW TABLES PARALLEL WITH UNDROP TABLE t",
    "EXPLAIN SELECT 1 PARALLEL WITH BACKUP TABLE t TO Memory('b')",
    "SELECT 1 PARALLEL WITH SELECT 2",
])
def test_parallel_with_is_refused(query):
    with pytest.raises(ReadOnlyQueryError, match="PARALLEL WITH"):
        sanitize_clickhouse_read_only_sql(query)


@pytest.mark.security
@pytest.mark.parametrize("query", [
    "SELECT * FROM (SELECT getSetting('readonly') SETTINGS readonly=0)",
    "SELECT * FROM (SELECT 1 settings `readonly` = 0)",
    "SELECT 1 SETTINGS rows = 1", "SELECT 1 SETTINGS range, rows, readonly = 0",
    'SELECT * FROM (SELECT 1 SETTINGS "readonly" = 0)',
    "SELECT * FROM (SELECT 1 SETTINGS/**/max_threads = 1, readonly = 0)",
    "SELECT * FROM (SELECT 1 SETTINGS allow_ddl)",
    "SELECT * FROM (SELECT 1 SETTINGS limit=5, readonly=0)",
    "SELECT * FROM (SELECT 1 SETTINGS limit, readonly=0)",
    "SELECT * FROM (SELECT 1 SETTINGS offset = 0, readonly=0)",
    "SELECT * FROM (SELECT 1 SETTINGS final, readonly=0)",
    "SELECT * FROM (SELECT 1 SETTINGS final, allow_ddl)",
    "SELECT * FROM (SELECT 1 SETTINGS limit, allow_ddl)",
    "SELECT * FROM (SELECT 1 SETTINGS offset, allow_ddl)",
    "SELECT * FROM (SELECT 1 SETTINGS any, desc, a.b, `readonly`=0)",
    "SELECT * FROM (SELECT 1 SETTINGS desc=1, readonly=0)",
    "SELECT * FROM (SELECT 1. SETTINGS readonly=0)",
    "SELECT * FROM (SELECT 1e5. SETTINGS readonly=0)",
    "SHOW TABLES WHERE (SELECT 1 SETTINGS readonly=0) = 1",
    "SHOW TABLES WHERE (SELECT 1 AS create SETTINGS readonly=0) = 1",
    "WITH a AS (SELECT 1 SETTINGS readonly=0) SELECT * FROM a",
    "SELECT 1 SETTINGS max_threads = 1",
])
def test_settings_clause_is_refused(query):
    with pytest.raises(ReadOnlyQueryError, match="SETTINGS"):
        sanitize_clickhouse_read_only_sql(query)


@pytest.mark.parametrize("query", [
    "SELECT s.name FROM system.settings s WHERE s.changed",
    "SELECT name FROM system.settings WHERE changed",
    "SHOW SETTINGS LIKE 'max%'", "SHOW SETTINGS PROFILES",
    "SHOW CREATE SETTINGS PROFILE default",
    "SHOW CHANGED SETTINGS ILIKE '%thread%'", "SELECT s.1 FROM t",
    "SELECT * FROM settings FINAL", "SELECT * FROM settings LIMIT 5 OFFSET 1",
    "SELECT sum(a) OVER (ORDER BY settings ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t",
    "SELECT sum(a) OVER (ORDER BY settings RANGE UNBOUNDED PRECEDING) FROM t",
    "SELECT a FROM t ORDER BY settings DESC, a", "SELECT a FROM t WHERE settings AND a = 1",
    "SELECT CASE WHEN a THEN settings END, a FROM t",
    "SELECT settings FROM t", "SELECT settings, 1 FROM t", "SELECT 1 AS settings",
    "SELECT * FROM t WHERE settings = 'a' ORDER BY settings DESC",
    "SELECT settings['x'] FROM t", "SELECT 'SETTINGS readonly=0'",
    "SELECT `settings` x FROM t", "SELECT 1 -- SETTINGS readonly=0",
    "SELECT parallel FROM t", "SELECT 'PARALLEL WITH DROP TABLE t'",
    "SELECT parallel, count() FROM t GROUP BY parallel WITH TOTALS",
    "SELECT parallel FROM t ORDER BY parallel WITH FILL",
    "-- note\r\nSELECT 1", "SELECT 1, -- note\r\n 2", "SELECT 1\r\nFROM t\r\n",
])
def test_settings_parallel_and_crlf_reads_are_preserved(query):
    assert sanitize_clickhouse_read_only_sql(query) == query.strip()


@pytest.mark.anyio
@pytest.mark.parametrize("connector_class", [ClickHouseCLIConnector, ClickHousePythonConnector])
@pytest.mark.parametrize("query", [
    "SELECT generateSerialID('s')",
    "SELECT GENERATESERIALID('s')",
    "SELECT generateSerialID /* c */ -- c\n ('s')",
    "SELECT `generateSerialID`('s')",
    "SELECT \"generateSerialID\"('s')",
    "SELECT “generateSerialID”('s')",
    "SELECT * FROM t WHERE x IN (SELECT generateSerialID('s'))",
    "WITH generateSerialID('s') AS n SELECT n",
    "EXPLAIN SELECT generateSerialID('s')",
    "DESCRIBE (SELECT generateSerialID('s'))",
    "SELECT * APPLY generateSerialID FROM t",
    "SELECT logTrace('message')",
])
async def test_writing_functions_are_refused_before_connecting(
    connector_class, query, clickhouse_config, monkeypatch
):
    connector = connector_class(clickhouse_config)

    def unexpected(*args, **kwargs):
        raise AssertionError("rejected queries must not connect")

    monkeypatch.setattr(connector, "_get_ssh_tunnel", unexpected)
    with pytest.raises(ReadOnlyQueryError, match="writes on the server"):
        await connector.execute_query(query)


@pytest.mark.parametrize("query", [
    "DESCRIBE TABLE url('http://h/', 'CSV')",
    "DESCRIBE url('http://h/', 'CSV')",
    "desc /* c */ table -- c\n url /* c */ ('http://h/')",
    "DESC `url`('http://h/')",
    "DESCRIBE TABLE “url”('http://h/')",
    "DESCRIBE remote('h', 'd', 't')",
    "DESCRIBE TABLE s3('http://h/')",
    "DESCRIBE TABLE FUNCTION url('http://h/')",
    "DESCRIBE TABLE view(SELECT 1)",
    "(DESCRIBE TABLE url('http://h/'))",
    "EXPLAIN DESCRIBE TABLE url('http://h/')",
])
def test_describing_a_table_function_is_refused(query):
    with pytest.raises(ReadOnlyQueryError, match="DESCRIBE of a table function"):
        sanitize_clickhouse_read_only_sql(query)


@pytest.mark.parametrize("query", [
    "SELECT hasColumnInTable('h', 'd', 't', 'c')",
    "SELECT hasColumnInTable('h', 'u', 'p', 'd', 't', 'c')",
    "SELECT `hasColumnInTable` /* c */ ('h', (SELECT any(x) FROM t), 'd', 't', 'c')",
    # The number of arguments is not visible in these.
    "SELECT hasColumnInTable()('h', 'd', 't', 'c')",
    "SELECT hasColumnInTable(untuple(('h', 'd', 't', 'c')))",
    "WITH ('h', 'd', 't', 'c') AS z SELECT hasColumnInTable(z.*)",
    "SELECT hasColumnInTable('d', 't', 'c')",
])
def test_remote_column_lookup_is_refused(query):
    with pytest.raises(ReadOnlyQueryError, match="hasColumnInTable is not allowed"):
        sanitize_clickhouse_read_only_sql(query)


@pytest.mark.parametrize("tag", ["$-$", "$a b$", "$\u00e9$", "$'$", "$\n$"])
@pytest.mark.parametrize("hidden", [
    "SELECT {tag} ' {tag}, logTrace('m') -- '",
    "SELECT * FROM (SELECT {tag} ' {tag} AS a, 1 AS r SETTINGS readonly = 0) -- '",
])
def test_heredoc_tag_only_older_servers_accept_is_refused(tag, hidden):
    with pytest.raises(ReadOnlyQueryError, match="heredoc tags"):
        sanitize_clickhouse_read_only_sql(hidden.format(tag=tag))


def test_heredoc_after_a_number_is_refused():
    with pytest.raises(ReadOnlyQueryError, match="Separate a number"):
        sanitize_clickhouse_read_only_sql("SELECT 1$$ ' $$, logTrace('m') -- '")


@pytest.mark.parametrize("query", [
    "SELECT * FROM cluster('c', url('http://h/', 'CSV'))",
    "SELECT * FROM `cluster`('c', `url`('http://h/', 'CSV'))",
    "SELECT * FROM clusterAllReplicas('c', (remote('h', 'd', 't')))",
    "SELECT * FROM cluster('c', merge('d', 't'), url('http://h/'))",
    "SELECT * FROM viewIfPermitted(SELECT 1 a ELSE url('http://h/', 'CSV'))",
    "SELECT * FROM cluster('c', db.t, rand())",
])
def test_table_function_older_servers_run_inside_another_is_refused(query):
    with pytest.raises(ReadOnlyQueryError, match="viewIfPermitted, and any function call"):
        sanitize_clickhouse_read_only_sql(query)


@pytest.mark.parametrize("query", [
    # ClickHouse reads all of these as generateSerialID, logTrace or a remote
    # hasColumnInTable: \N is nothing, and "\x7Z" wraps around to "o".
    r"SELECT `generate\x53erialID`('s')",
    r"SELECT `generate\NSerialID`('s')",
    r'SELECT "generate\NSerialID"(\'s\')',
    r"SELECT `l\x7ZgTrace`('message')",
    r"SELECT * APPLY `log\NTrace` FROM t",
    r"SELECT `hasColumnIn\NTable`('h', 'd', 't', 'c')",
    # Refused without working out what the name would be.
    r"SELECT `a\\b` FROM t",
])
def test_backslash_in_a_quoted_name_is_refused(query):
    with pytest.raises(ReadOnlyQueryError, match="Backslashes in quoted"):
        sanitize_clickhouse_read_only_sql(query)


def test_backslash_in_a_string_and_doubled_quote_in_a_name_are_allowed():
    query = r"SELECT `a``b`, 'generate\NSerialID' FROM t WHERE x LIKE '100\%'"
    assert sanitize_clickhouse_read_only_sql(query) == query


@pytest.mark.parametrize("query", [
    "DESCRIBE TABLE t", "DESC t", "DESCRIBE db.t", "DESCRIBE TABLE `db`.`t(1)`",
    "DESCRIBE table", "DESCRIBE TABLE t -- url(1)",
    "DESCRIBE (SELECT max(x) FROM t)", "DESCRIBE TABLE (SELECT * FROM numbers(3))",
    "SELECT x FROM t ORDER BY x DESC LIMIT (1)",
    "SELECT 'hasColumnInTable(1)'",
    "SELECT $tag$ it's $tag$, $$ ' $$, $x FROM t WHERE a = '$-$' AND b = '$-$'",
    "SELECT count() FROM cluster('c', db.t)",
    "SELECT max(x) FROM clusterAllReplicas('c', 'db', 't')",
    "SELECT * FROM clusterAllReplicas('c', merge(currentDatabase(), '^t'))",
    "SELECT * FROM cluster('c', view(SELECT max(x) FROM t))",
    "SELECT cluster, max(x) FROM system.clusters GROUP BY cluster",
    "SELECT 'generateSerialID(1)', $x$logTrace('m')$x$ -- generateSerialID(1)",
])
def test_similar_reads_are_still_allowed(query):
    assert sanitize_clickhouse_read_only_sql(query) == query


@pytest.mark.anyio
@pytest.mark.parametrize("query", [
    "SELECT 1 -- { serverError 395 }",
    "SELECT 1 -- note {serverError TIMEOUT_EXCEEDED}",
    "SELECT /* x { error 395 } */ 1",
    "SELECT 1 # { clientError 62 }",
    "-- { echoOn }\nSELECT 1",
    "SELECT 1 /* { echo } */",
    "SELECT 1 -- { retry 3 until serverError 60 }",
    "SELECT 1 /* a /* { serverError 1 } */ */",
    # The client ignores these three, but they are refused too: only a quote
    # directly after retry, error, serverError or clientError lets a word pass.
    'SELECT 1 /* {"title": "error rate by host"} */',
    'SELECT 1 /* {"cmd": "echo hi"} */',
    'SELECT 1 /* {"echo": 1} */',
    # The client reads this one as an echo hint.
    'SELECT 1 /* { echo"" } */',
])
async def test_client_test_hints_are_refused(query, clickhouse_config, monkeypatch):
    connector = ClickHouseCLIConnector(clickhouse_config)

    def unexpected(*args, **kwargs):
        raise AssertionError("rejected queries must not connect")

    monkeypatch.setattr(connector, "_get_ssh_tunnel", unexpected)
    with pytest.raises(ReadOnlyQueryError, match="test hints.*no quote follows directly"):
        await connector.execute_query(query)


@pytest.mark.parametrize("query", [
    'SELECT 1 /* {"app": "dbt", "node_id": "model.x"} */',
    'SELECT 1 /* {"error": 1, "retry": 2} */',
    "SELECT 1 -- error in the last run, see serverError",
    "SELECT '-- { serverError 395 }', `{ echoOn }` FROM t",
    "SELECT {error:UInt8} AS x",
])
def test_other_comments_and_text_are_not_hints(query):
    refuse_client_hints(query)


@pytest.mark.parametrize("query", [
    'SELECT 1 -- { error"" 395 }',
    "SELECT 1 -- { serverError'' 395 }",
])
def test_quoted_hint_words_pass_the_guard_and_fail_in_the_client(query):
    """Pin that a hint word directly followed by a quote is not refused here.

    The guard lets it pass so that JSON keys such as {"error": 1} work. The
    client still reads these two as hints, but it cannot parse a quoted error
    code and fails with "Could not parse error code" whether or not the query
    succeeded (checked with clickhouse-client 25.9), so no failure is hidden.
    """
    refuse_client_hints(query)
