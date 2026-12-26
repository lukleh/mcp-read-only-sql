"""max_result_file_bytes stops a query instead of keeping part of its result."""

import asyncio
from pathlib import Path

import pytest
from mcp.server.mcpserver import Context
from mcp.server.mcpserver.exceptions import ToolError

from mcp_read_only_sql.config import Connection
from mcp_read_only_sql.connectors.clickhouse.cli import ClickHouseCLIConnector
from mcp_read_only_sql.connectors.clickhouse.python import ClickHousePythonConnector
from mcp_read_only_sql.connectors.postgresql.cli import PostgreSQLCLIConnector
from mcp_read_only_sql.connectors.postgresql.python import PostgreSQLPythonConnector
from mcp_read_only_sql.errors import ConnectorError
from mcp_read_only_sql.utils.result_limit import LimitedWriter
from tests.conftest import FakeCLIProcess
from tests.test_limits import build_connector, ensure_cli_available
from tests.test_run_query_file_output import (
    StubConnector,
    build_stub_server,
    make_runtime_paths,
)


def make_config(db_type="postgresql", **options):
    return Connection({
        "connection_name": "limited", "type": db_type, "servers": ["localhost"],
        "db": "testdb", "username": "tester", **options,
    })


async def run_tool(connector, tmp_path, query="SELECT 1"):
    """Run the MCP tool and return the path it reports."""
    server = build_stub_server(connector, make_runtime_paths(tmp_path))
    return await server.mcp._tool_manager.call_tool(
        "run_query_read_only", {"connection_name": connector.name, "query": query},
        Context(mcp_server=server.mcp, subscriptions=server.mcp._subscriptions),
        convert_result=False,
    )


def result_files(tmp_path):
    results = make_runtime_paths(tmp_path).results_dir
    return [path for path in results.rglob("*") if path.is_file()]


def test_writer_counts_utf8_bytes_and_never_passes_the_limit():
    written = []
    writer = LimitedWriter(written.append, 5)
    writer.write("žž")
    writer.write(b"x")
    with pytest.raises(ConnectorError, match=r"max_result_file_bytes \(5 bytes\)"):
        writer.write("y")
    assert written == ["žž", b"x"]


def test_default_and_custom_limit():
    assert make_config().max_result_file_bytes == 256 * 1024 * 1024
    assert make_config(max_result_file_bytes=1).max_result_file_bytes == 1


@pytest.mark.parametrize("value", [0, -1, 1.5, True, "1GB", None])
def test_invalid_limit_is_refused(value):
    with pytest.raises(ValueError, match="max_result_file_bytes"):
        make_config(max_result_file_bytes=value)


@pytest.mark.anyio
@pytest.mark.parametrize(("db_type", "connector_class"), [
    ("postgresql", PostgreSQLCLIConnector), ("clickhouse", ClickHouseCLIConnector),
])
@pytest.mark.parametrize(("limit", "fits"), [(11, True), (10, False)])
async def test_cli_result_file_is_whole_or_absent(
    db_type, connector_class, limit, fits, tmp_path, monkeypatch
):
    connector = connector_class(make_config(db_type, max_result_file_bytes=limit))
    connector._decided_settings = {("localhost", 9000): {"readonly": 1, "max_execution_time": 1}}
    monkeypatch.setattr(connector, "_resolve_binary", lambda name: name)
    processes = []

    async def fake_exec(*cmd, **kwargs):
        processes.append(FakeCLIProcess(["value\n", "first\n"]))
        return processes[-1]

    monkeypatch.setattr(asyncio, "create_subprocess_exec", fake_exec)
    if fits:
        assert Path(await run_tool(connector, tmp_path)).read_text() == "value\nfirst"
        return
    with pytest.raises(ToolError, match="max_result_file_bytes"):
        await run_tool(connector, tmp_path)
    assert result_files(tmp_path) == []
    assert len(processes) == 1 and processes[0].returncode == -9, "the client must be stopped"


@pytest.mark.anyio
async def test_default_file_writer_is_limited(tmp_path):
    connector = StubConnector(make_config(max_result_file_bytes=5))
    with pytest.raises(ToolError, match="max_result_file_bytes"):
        await run_tool(connector, tmp_path)
    assert result_files(tmp_path) == []


LIVE_CASES = [
    ("postgresql", PostgreSQLPythonConnector, "python"),
    ("postgresql", PostgreSQLCLIConnector, "cli"),
    ("clickhouse", ClickHousePythonConnector, "python"),
    ("clickhouse", ClickHouseCLIConnector, "cli"),
]


@pytest.mark.docker
@pytest.mark.usefixtures("docker_check")
@pytest.mark.anyio
@pytest.mark.parametrize(("db_type", "connector_class", "implementation"), LIVE_CASES)
async def test_live_result_over_the_limit_leaves_no_file(
    db_type, connector_class, implementation, tmp_path
):
    ensure_cli_available(db_type, implementation)
    rows = "generate_series(1, 5000)" if db_type == "postgresql" else "numbers(5000)"
    query = f"SELECT repeat('x', 1000) AS value FROM {rows}"
    connector = build_connector(db_type, implementation, max_result_file_bytes=1_000_000)
    assert isinstance(connector, connector_class)
    with pytest.raises(ToolError, match="max_result_file_bytes"):
        await run_tool(connector, tmp_path, query)
    assert result_files(tmp_path) == []
    with pytest.raises(ConnectorError, match="max_result_file_bytes"):
        await connector.execute_query(query)

    connector = build_connector(db_type, implementation, max_result_file_bytes=6_000_000)
    result = Path(await run_tool(connector, tmp_path, query)).read_text()
    assert result.splitlines() == ["value", *["x" * 1000] * 5000]


@pytest.mark.docker
@pytest.mark.usefixtures("docker_check")
@pytest.mark.anyio
@pytest.mark.parametrize("implementation", ["python", "cli"])
async def test_live_explain_ast_is_limited(implementation, tmp_path):
    """The Python connector reads EXPLAIN AST in a way of its own."""
    ensure_cli_available("clickhouse", implementation)
    query = "EXPLAIN AST SELECT 1, 2, 3"
    connector = build_connector("clickhouse", implementation, max_result_file_bytes=20)
    with pytest.raises(ConnectorError, match="max_result_file_bytes"):
        await connector.execute_query(query)
    with pytest.raises(ToolError, match="max_result_file_bytes"):
        await run_tool(connector, tmp_path, query)
    assert result_files(tmp_path) == []


@pytest.mark.docker
@pytest.mark.usefixtures("docker_check")
@pytest.mark.anyio
async def test_live_psql_streams_instead_of_collecting_the_result():
    """The limit is hit by early rows although later rows would time out.

    repeat() adds the name check, which must not stop psql from streaming.
    """
    ensure_cli_available("postgresql", "cli")
    connector = build_connector(
        "postgresql", "cli", max_result_file_bytes=1_000_000, query_timeout=5
    )
    with pytest.raises(ConnectorError, match="max_result_file_bytes"):
        await connector.execute_query(
            "SELECT repeat('x', 1000), pg_sleep(CASE WHEN g > 3000 THEN 1 ELSE 0 END) "
            "FROM generate_series(1, 4000) g"
        )
