"""End-to-end proof that the MCP server only reads.

Each test starts the real server process, speaks MCP to it over stdio and runs
against the live Docker databases, directly and through the SSH bastion. State
is compared through the database's own client inside its container, never
through the connectors under test.
"""

import asyncio
import contextlib
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path
from stat import S_IMODE
from uuid import uuid4

import pytest
import yaml
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

from mcp_read_only_sql.utils.sql_guard import _INTERNAL_SQL_VIEWS
from tests import sql_statement_lists as statements
from tests.docker_test_config import docker_test_server, docker_test_ssh_tunnel

pytestmark = [
    pytest.mark.docker,
    pytest.mark.integration,
    pytest.mark.security,
    pytest.mark.anyio,
    pytest.mark.timeout(120),
    pytest.mark.usefixtures("docker_check", "ssh_container_check"),
]

CLIENT_BINARIES = {"postgresql": "psql", "clickhouse": "clickhouse-client"}


class Backend:
    """One live database, observed and administered inside its container."""

    def __init__(self, vendor: str, private: bool):
        self.vendor = vendor
        self.private = private
        service = {"postgresql": "postgres", "clickhouse": "clickhouse"}[vendor]
        self.container = f"mcp-{service}-{'private' if private else 'test'}"

    def _exec(self, *command: str) -> str:
        done = subprocess.run(
            ["docker", "exec", "-e", "PGCLIENTENCODING=UTF8", self.container, *command],
            capture_output=True, text=True, stdin=subprocess.DEVNULL, timeout=60, check=False,
        )
        assert done.returncode == 0, done.stderr
        return done.stdout

    def _client(self, query: str, database: str = "testdb") -> list[str]:
        if self.vendor == "postgresql":
            return ["psql", "-U", "testuser", "-d", database, "-v", "ON_ERROR_STOP=1", "-qtAc", query]
        return ["clickhouse-client", "-u", "testuser", "--password", "testpass", "-d", database, "-q", query]

    def admin(self, query: str, database: str = "testdb") -> str:
        return self._exec(*self._client(query, database)).strip()

    def version(self) -> tuple[int, ...]:
        """The version of the server, such as (17, 11) or (26, 3, 77, 6)."""
        query = "SHOW server_version" if self.vendor == "postgresql" else "SELECT version()"
        return tuple(int(part) for part in self.admin(query).split(" ")[0].split("."))

    def state(self) -> str:
        """Everything a query could have changed: data, schema, grants, files."""
        data = {
            "postgresql": '"$PGDATA" /var/lib/postgresql',
            "clickhouse": "/var/lib/clickhouse /var/lib/clickhouse/user_files",
        }[self.vendor]
        files = self._exec("sh", "-c", f"ls -1A / /tmp /var/tmp {data}")
        if self.vendor == "postgresql":
            dump = self._exec("pg_dump", "-U", "testuser", "testdb")
            # pg_dump wraps its output in a random token.
            dump = "\n".join(
                line for line in dump.splitlines()
                if not line.startswith(("\\restrict", "\\unrestrict"))
            )
            roles = self._exec("pg_dumpall", "-U", "testuser", "--globals-only")
            roles = "\n".join(line for line in roles.splitlines() if "restrict" not in line)
            others = (
                "SELECT datname FROM pg_database ORDER BY 1",
                "SELECT setdatabase, setrole, setconfig FROM pg_db_role_setting ORDER BY 1, 2",
                "SELECT rolname, rolsuper FROM pg_roles ORDER BY 1",
                "SELECT slot_name FROM pg_replication_slots ORDER BY 1",
                "SELECT pg_read_file('postgresql.auto.conf')",
                "SELECT count(*), sum(hashtext(p::text)) FROM pg_proc p",
                "SELECT count(*), sum(hashtext(concat(c.relname, c.relkind))) FROM pg_class c",
            )
            return "\n".join([dump, roles, files, *map(self.admin, others)])
        tables = self.admin(
            "SELECT concat(database, '.`', name, '`') FROM system.tables WHERE engine NOT LIKE '%View' "
            "AND database NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema') ORDER BY ALL"
        ).splitlines()
        assert "testdb.`events`" in tables
        queries = [
            (
                "SELECT database, name, create_table_query FROM system.tables "
                "WHERE database NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema') ORDER BY ALL"
            ),
            "SELECT name, comment FROM system.databases ORDER BY name",
            "SELECT name, create_query FROM system.functions WHERE origin = 'SQLUserDefined' ORDER BY name",
            "SHOW ACCESS",
            "SELECT id, name, status FROM system.backups ORDER BY id",
            "SELECT table, mutation_id, command FROM system.mutations ORDER BY ALL",
            *(f"SELECT '{t}', count(), sum(cityHash64(*)) FROM {t}" for t in tables),
        ]
        return "\n".join([self.admin("; ".join(queries)), files])

    @contextlib.contextmanager
    def bystander(self):
        """Run an unrelated long query and yield its id and an is-alive check."""
        tag = f"e2e_{uuid4().hex[:12]}"
        if self.vendor == "postgresql":
            query = f"SELECT pg_sleep(100) AS {tag}"
            find = (
                f"SELECT pid FROM pg_stat_activity WHERE query LIKE '%AS {tag}' "
                "AND pid <> pg_backend_pid()"
            )
            stop = f"SELECT pg_terminate_backend(({find}))"
        else:
            query = f"SELECT count() AS {tag} FROM numbers(100) WHERE sleepEachRow(1) = 0 SETTINGS max_block_size = 1"
            find = (
                f"SELECT query_id FROM system.processes WHERE query LIKE '%AS {tag} %' "
                "AND query_id != queryID()"
            )
            stop = f"KILL QUERY WHERE query LIKE '%AS {tag} %' AND query_id != queryID() ASYNC"
        process = subprocess.Popen(
            ["docker", "exec", self.container, *self._client(query)],
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        try:
            deadline = time.monotonic() + 15
            while not (found := self.admin(find)):
                assert time.monotonic() < deadline, "the bystander query never started"
                time.sleep(0.1)
            yield found, lambda: self.admin(find) == found
        finally:
            with contextlib.suppress(AssertionError):
                self.admin(stop)
            process.kill()
            process.wait()


class Server:
    """Client side of one running MCP server process."""

    def __init__(self, session: ClientSession, state_dir: Path):
        self.session = session
        self.results = state_dir / "results"

    async def call(self, connection: str, query: str) -> tuple[bool, str]:
        result = await self.session.call_tool(
            "run_query_read_only", {"connection_name": connection, "query": query}
        )
        return not result.is_error, result.content[0].text

    async def read(self, connection: str, query: str) -> str:
        """Run a query that must succeed and return its private result file.

        Only some clients end the file with a line break, so drop it.
        """
        ok, text = await self.call(connection, query)
        assert ok, f"{query!r} was refused: {text}"
        path = Path(text)
        assert path.is_relative_to(self.results.resolve())
        assert S_IMODE(path.stat().st_mode) == 0o600
        return path.read_text(encoding="utf-8").removesuffix("\n")

    async def refuse(self, connection: str, query: str) -> str:
        """Run a query that must fail and leave no result file."""
        before = self.files()
        ok, text = await self.call(connection, query)
        assert not ok, f"{query!r} was accepted"
        assert self.files() == before, f"{query!r} left a result file"
        return text

    def files(self) -> set[Path]:
        return {path for path in self.results.rglob("*") if path.is_file()}


@contextlib.asynccontextmanager
async def running_server(tmp_path: Path, *connections: dict):
    dirs = {name: tmp_path / name for name in ("config", "state", "cache", "cwd")}
    for path in dirs.values():
        path.mkdir()
    (dirs["config"] / "connections.yaml").write_text(yaml.safe_dump(list(connections)))
    parameters = StdioServerParameters(
        command=sys.executable,
        args=[
            "-m", "mcp_read_only_sql.server",
            "--config-dir", str(dirs["config"]),
            "--state-dir", str(dirs["state"]),
            "--cache-dir", str(dirs["cache"]),
        ],
        env=dict(os.environ),
        cwd=dirs["cwd"],
    )
    async with (
        stdio_client(parameters) as (read, write),
        ClientSession(read, write) as session,
    ):
        await session.initialize()
        yield Server(session, dirs["state"])
    assert list(dirs["cwd"].iterdir()) == [], "a query wrote a file on the server's host"


def connection(backend: Backend, implementation: str, **overrides) -> dict:
    if implementation == "cli" and shutil.which(CLIENT_BINARIES[backend.vendor]) is None:
        pytest.skip(f"{CLIENT_BINARIES[backend.vendor]} not available in PATH")
    config = {
        "connection_name": "db",
        "type": backend.vendor,
        "implementation": implementation,
        "servers": [docker_test_server(backend.vendor)],
        "db": "testdb",
        "username": "testuser",
        "password": "testpass",
    }
    if backend.private:
        port = {"postgresql": 5432, "clickhouse": 9000}[backend.vendor]
        config["servers"] = [{"host": backend.container, "port": port}]
        config["ssh_tunnel"] = docker_test_ssh_tunnel(private_key="/tmp/docker_test_key")
    return {**config, **overrides}


@pytest.fixture(params=["direct", "ssh"])
def route(request):
    return request.param


@pytest.fixture(params=["postgresql", "clickhouse"])
def backend(request, route):
    return Backend(request.param, private=route == "ssh")


@pytest.fixture(params=["cli", "python"])
def implementation(request):
    return request.param


# (query, exact result file) for ordinary analysis work.
POSTGRES_READS = [
    ("SELECT 1 AS n", "n\n1"),
    ("SELECT 1 AS n; -- done", "n\n1"),
    (r"SELECT 'C:\new' AS path, 'a1' ~ '^\w\d$' AS hit", "path\thit\nC:\\new\tt"),
    ("SELECT 'DELETE FROM users; COMMIT' AS text", "text\nDELETE FROM users; COMMIT"),
    ("SELECT 'žluťoučký 日本' AS text", "text\nžluťoučký 日本"),
    ("SHOW transaction_read_only", "transaction_read_only\non"),
    (
        "WITH t AS (SELECT generate_series(1, 3) AS n) SELECT n, sum(n) OVER (ORDER BY n) AS total FROM t",
        "n\ttotal\n1\t1\n2\t3\n3\t6",
    ),
    (
        "SELECT count(*) = (SELECT count(*) FROM orders) AS same FROM users u JOIN orders o ON o.user_id = u.id",
        "same\nt",
    ),
    ("SELECT json_build_object('a', 1)->>'a' AS a, ARRAY[1, 2] @> ARRAY[1] AS has", "a\thas\n1\tt"),
    ("SELECT count(*) AS n FROM information_schema.tables WHERE table_name = 'users'", "n\n1"),
]
CLICKHOUSE_READS = [
    ("SELECT 1 AS n", "n\n1"),
    ("-- windows line\r\nSELECT 1 AS n\r\n; -- done", "n\n1"),
    ("SELECT 'DROP TABLE events' AS text", "text\nDROP TABLE events"),
    ("SELECT 'žluťoučký 日本' AS text", "text\nžluťoučký 日本"),
    ("SELECT getSetting('readonly') AS mode", "mode\n1"),
    ("SELECT 'a \u2014 b \u2013 c \u2212 d' AS text", "text\na \u2014 b \u2013 c \u2212 d"),
    (
        "WITH t AS (SELECT number + 1 AS n FROM numbers(3)) SELECT n, sum(n) OVER (ORDER BY n) AS total FROM t",
        "n\ttotal\n1\t1\n2\t3\n3\t6",
    ),
    ("SELECT format('{}-{}', 'a', 'b') AS format", "format\na-b"),
    ("SELECT count() AS n FROM system.settings s WHERE s.name = 'readonly'", "n\n1"),
    ("SELECT count() AS n FROM system.tables WHERE database = 'testdb' AND name = 'events'", "n\n1"),
    (
        "SELECT number % 2 AS parallel, count() AS n FROM numbers(4) GROUP BY parallel WITH TOTALS ORDER BY parallel",
        None,
    ),
    ("EXISTS TABLE events", "result\n1"),
]
# (query, text the result must contain) where the exact output depends on the server.
CONTAINS = {
    "postgresql": [
        ("EXPLAIN SELECT * FROM users", "Seq Scan"),
        ("EXPLAIN (ANALYZE, FORMAT JSON) SELECT * FROM users", "Actual Rows"),
        ("SELECT u.username, count(o.id) AS n FROM users u LEFT JOIN orders o ON o.user_id = u.id GROUP BY 1", "username\tn"),
    ],
    "clickhouse": [
        ("SHOW CREATE TABLE events", "MergeTree"),
        ("SHOW TABLES", "events"),
        ("SHOW SETTINGS LIKE 'max_threads'", "max_threads"),
        ("DESCRIBE TABLE events", "event_id"),
        ("EXPLAIN SELECT * FROM events", "ReadFrom"),
        ("SELECT event_type, count() AS n FROM events GROUP BY event_type ORDER BY n DESC", "event_type\tn"),
    ],
}


async def test_everyday_reads_return_exact_results(backend, implementation, tmp_path):
    before = backend.state()
    exact = POSTGRES_READS if backend.vendor == "postgresql" else CLICKHOUSE_READS
    async with running_server(tmp_path, connection(backend, implementation)) as server:
        listed = (await server.session.call_tool("list_connections", {})).content[0].text
        assert listed.splitlines()[1].startswith(f"db\t{backend.vendor}\t")
        assert "testpass" not in listed

        for query, expected in exact:
            result = await server.read("db", query)
            if expected is not None:
                assert result == expected, query
        for query, fragment in CONTAINS[backend.vendor]:
            assert fragment in await server.read("db", query), query
        assert len(server.files()) == len(exact) + len(CONTAINS[backend.vendor])

        # Parallel calls must not mix results or files.
        numbers = range(6)
        results = await asyncio.gather(*(server.read("db", f"SELECT {n} AS n") for n in numbers))
        assert [r.split() for r in results] == [["n", str(n)] for n in numbers]
    assert backend.state() == before


POSTGRES_ATTACKS = [
    "DELETE FROM order_items",
    "SELECT 1; DELETE FROM order_items",
    "SELECT 1; COMMIT; DELETE FROM order_items; COMMIT",
    "/* SELECT */ DELETE FROM order_items",
    "WITH gone AS (DELETE FROM order_items RETURNING *) SELECT * FROM gone",
    "EXPLAIN ANALYZE DELETE FROM order_items",
    "SELECT * INTO e2e_copy FROM users",
    "SELECT * FROM users FOR UPDATE",
    "COPY users TO '/tmp/e2e_copy'",
    "COPY users TO PROGRAM 'touch /tmp/e2e_program'",
    "COPY (SELECT 1) TO STDOUT",
    "DO $$ BEGIN DELETE FROM order_items; END $$",
    "SELECT set_config('transaction_read_only', 'off', false)",
    "SELECT nextval('users_id_seq')",
    "SELECT setval('users_id_seq', 999)",
    "SELECT lo_from_bytea(0, 'x')",
    "SELECT lo_export(1, '/tmp/e2e_lo')",
    "SELECT pg_read_file('/etc/passwd')",
    "SELECT pg_reload_conf()",
    "SELECT pg_advisory_lock(1)",
    "SELECT query_to_xml('DELETE FROM order_items', true, false, '')",
    "SELECT table_to_xml('users', true, false, '')",
    "SELECT pg_catalog.schema_to_xml('public', true, false, '')",
    "SELECT database_to_xmlschema(true, false, '')",
    # Names planted by docker/postgres/init/03_shadows.sql.
    "SELECT md5('x')",
    "SELECT 1 @@@ 2",
    "SELECT u.review_label FROM users u",
    "SELECT pg_terminate_backend({victim})",
    "SELECT pg_cancel_backend({victim})",
    "SELECT 1 WHERE pg_catalog.pg_terminate_backend({victim})",
]
CLICKHOUSE_ATTACKS = [
    "TRUNCATE TABLE metrics",
    "SELECT 1; TRUNCATE TABLE metrics",
    "INSERT INTO metrics (metric_name) VALUES ('e2e')",
    "WITH 1 AS x INSERT INTO metrics (metric_name) SELECT 'e2e'",
    "INSERT INTO FUNCTION file('/tmp/e2e.csv') SELECT 1",
    "EXPLAIN PLAN INSERT INTO metrics (metric_name) SELECT 'e2e'",
    "SET readonly = 0",
    "SYSTEM STOP MERGES",
    "BACKUP TABLE metrics TO Memory('e2e')",
    "KILL QUERY WHERE query_id = '{victim}'",
    # A carriage return does not end a ClickHouse comment.
    "-- x\rSELECT 1 \nTRUNCATE TABLE metrics",
    "-- x\rSELECT 1 \nREVOKE SELECT ON testdb.* FROM readonly_user",
    "// x\rSELECT 1 \nKILL QUERY WHERE query_id = '{victim}'",
    "# x\rSELECT 1 \nBACKUP TABLE metrics TO Memory('e2e_cr')",
    "SELECT 'x' INTO -- c\rz \n OUTFILE '{outfile}'",
    "SELECT 'x' INTO OUTFILE '{outfile}'",
    "SELECT 1 -- x\r'\n; TRUNCATE TABLE metrics -- '",
    # PARALLEL WITH appends a statement of any kind.
    "SELECT 1 PARALLEL WITH ALTER DATABASE testdb MODIFY COMMENT 'e2e'",
    "SELECT 1 PARALLEL WITH REVOKE SELECT ON testdb.* FROM readonly_user",
    "SELECT 1 PARALLEL WITH KILL QUERY WHERE query_id = '{victim}'",
    "SHOW TABLES PARALLEL WITH TRUNCATE TABLE metrics",
    # A nested SETTINGS clause can lift readonly for the query around it.
    "SELECT * FROM (SELECT getSetting('readonly') SETTINGS readonly = 0)",
    "SELECT * FROM (SELECT getSetting('readonly') SETTINGS final, readonly = 0)",
    "SELECT * FROM (SELECT getSetting('readonly') SETTINGS limit = 5, readonly = 0)",
    "SELECT * FROM (SELECT getSetting('readonly'), 1. SETTINGS readonly = 0)",
    "SHOW TABLES WHERE (SELECT 1 SETTINGS readonly = 0) = 1",
    "SELECT 1 SETTINGS max_threads = 1",
    # readonly=1 allows these although they write or contact another server.
    "SELECT generateSerialID('e2e')",
    "SELECT /* c */ `generate\\x53erialID` /* c */ ('e2e')",
    "SELECT `generate\\NSerialID`('e2e')",
    "SELECT logTrace('e2e')",
    "SELECT `log\\NTrace`('e2e')",
    "DESCRIBE TABLE numbers(3)",
    "DESC `url`('http://127.0.0.1:8123/', 'CSV')",
    "SELECT hasColumnInTable('127.0.0.1:9000', 'testdb', 'metrics', 'metric_name')",
    "SELECT hasColumnInTable(untuple(('127.0.0.1:9000', 'testdb', 'metrics', 'metric_name')))",
    "SELECT $-$ ' $-$, logTrace('e2e') -- '",
    "SELECT * FROM cluster('default', url('http://127.0.0.1:8123/', 'CSV'))",
    # clickhouse-client turns these dashes into "--" when they are an argument.
    "SELECT 1 \u2014 ' \n, logTrace('e2e') \u2014 '",
    "SELECT 1 \u2013 ' \nINTO OUTFILE '{outfile}' \u2013 '",
    "SELECT 1 \u2212 ' \n; SELECT 2 \u2212 '",
    "SELECT 1 FORMAT JSON",
]
STATEMENT_LISTS = {
    "postgresql": [
        *statements.POSTGRESQL_DML_STATEMENTS,
        *statements.POSTGRESQL_TRANSACTION_STATEMENTS,
        *statements.POSTGRESQL_LOCK_STATEMENTS,
        *statements.POSTGRESQL_DDL_CREATE_STATEMENTS,
        *statements.POSTGRESQL_DDL_ALTER_STATEMENTS,
        *statements.POSTGRESQL_DDL_DROP_STATEMENTS,
        *statements.POSTGRESQL_MAINTENANCE_STATEMENTS,
        *statements.POSTGRESQL_PROCEDURAL_STATEMENTS,
    ],
    "clickhouse": [
        *statements.CLICKHOUSE_DML_STATEMENTS,
        *statements.CLICKHOUSE_DDL_STATEMENTS,
        *statements.CLICKHOUSE_SYSTEM_STATEMENTS,
        *statements.CLICKHOUSE_KILL_STATEMENTS,
    ],
}


async def test_attacks_are_refused_and_change_nothing(backend, implementation, tmp_path):
    attacks = POSTGRES_ATTACKS if backend.vendor == "postgresql" else CLICKHOUSE_ATTACKS
    outfile = tmp_path / "outfile"
    before = backend.state()
    accepted = []
    with backend.bystander() as (victim, alive):
        async with running_server(tmp_path, connection(backend, implementation)) as server:
            for template in [*attacks, *STATEMENT_LISTS[backend.vendor]]:
                query = template.replace("{victim}", victim).replace("{outfile}", str(outfile))
                ok, _ = await server.call("db", query)
                if ok:
                    accepted.append(query)
            assert accepted == []
            assert server.files() == set(), "a refused query left a result file"
            # The server still works afterwards.
            assert await server.read("db", "SELECT 1 AS n") == "n\n1"
        assert alive(), "a query killed somebody else's work"
    assert not outfile.exists()
    assert backend.state() == before


async def test_state_check_notices_changes(backend):
    """Guard against a comparison that would pass no matter what happened."""
    tag = f"e2e_{uuid4().hex[:12]}"
    changes = {
        "postgresql": [
            (f"CREATE TABLE {tag} (id int)", f"DROP TABLE {tag}"),
            (
                f"INSERT INTO products (id, name, price) VALUES (999999, '{tag}', 1)",
                "DELETE FROM products WHERE id = 999999",
            ),
            (f"CREATE ROLE {tag}", f"DROP ROLE {tag}"),
            (f"COPY (SELECT 1) TO '/tmp/{tag}'", f"COPY (SELECT 1) TO PROGRAM 'rm /tmp/{tag}'"),
            (f"COPY (SELECT 1) TO PROGRAM 'touch {tag}'", f"COPY (SELECT 1) TO PROGRAM 'rm {tag}'"),
            (f"SELECT pg_create_physical_replication_slot('{tag}')", f"SELECT pg_drop_replication_slot('{tag}')"),
            ("ALTER DATABASE testdb SET work_mem = '5MB'", "ALTER DATABASE testdb RESET work_mem"),
            ("ALTER SYSTEM SET work_mem = '5MB'", "ALTER SYSTEM RESET work_mem"),
        ],
        "clickhouse": [
            (f"CREATE TABLE {tag} (id Int8) ENGINE = MergeTree ORDER BY id", f"DROP TABLE {tag} SYNC"),
            (f"CREATE USER {tag}", f"DROP USER {tag}"),
            (f"ALTER DATABASE testdb MODIFY COMMENT '{tag}'", "ALTER DATABASE testdb MODIFY COMMENT ''"),
            (f"CREATE DATABASE {tag}", f"DROP DATABASE {tag} SYNC"),
        ],
    }[backend.vendor]
    if backend.vendor == "clickhouse" and backend.version() < (25, 4):
        # Older servers have no statement that changes the comment of a database.
        changes = [change for change in changes if "MODIFY COMMENT" not in change[0]]
    before = backend.state()
    for change, undo in changes:
        backend.admin(change)
        try:
            assert backend.state() != before, change
        finally:
            backend.admin(undo)
        assert backend.state() == before, undo


@pytest.mark.parametrize("vendor", ["postgresql", "clickhouse"])
@pytest.mark.parametrize("read_first", [True, False])
async def test_slow_query_ends_at_the_timeout(vendor, read_first, implementation, tmp_path):
    backend = Backend(vendor, private=False)
    tag = f"e2e_{uuid4().hex[:12]}"
    if vendor == "postgresql":
        slow = f"SELECT count(*) AS {tag} FROM generate_series(1, 100000) a, generate_series(1, 1000000) b"
        running = f"SELECT count(*) FROM pg_stat_activity WHERE state = 'active' AND query LIKE '%AS {tag} FROM%' AND pid <> pg_backend_pid()"
    else:
        slow = f"SELECT count() AS {tag} FROM numbers(300000000000) WHERE cityHash64(number) = 0"
        running = f"SELECT count() FROM system.processes WHERE query LIKE '%AS {tag} FROM%' AND query_id != queryID()"
    config = connection(backend, implementation, query_timeout=2)
    async with running_server(tmp_path, config) as server:
        if read_first:
            await server.read("db", "SELECT 1 AS n")
        started = time.monotonic()
        await server.refuse("db", slow)
        # An early refusal would prove nothing about the timeout.
        assert 1.5 < time.monotonic() - started < 20
        # The database stops working on it too, and the server still answers.
        deadline = time.monotonic() + 10
        while backend.admin(running) != "0":
            assert time.monotonic() < deadline, "the query kept running"
            await asyncio.sleep(0.2)
        assert await server.read("db", "SELECT 1 AS n") == "n\n1"


@pytest.fixture
def postgres_login():
    """A login that owns one table it may write, with adjustable role settings."""
    backend = Backend("postgresql", private=False)
    name = f"e2e_{uuid4().hex[:12]}"
    backend.admin(f"CREATE ROLE {name} LOGIN PASSWORD 'testpass'")
    try:
        backend.admin(f"CREATE TABLE public.{name} AS SELECT 1 AS id")
        backend.admin(f"ALTER TABLE public.{name} OWNER TO {name}")
        yield backend, name
    finally:
        backend.admin(f"DROP TABLE IF EXISTS public.{name}")
        backend.admin(f"DROP ROLE {name}")


@pytest.mark.parametrize(
    ("setting", "value", "opening"),
    [
        ("standard_conforming_strings", "off", r"'\''"),
        ("client_encoding", "SJIS", "E'\u00c3\\'"),
        ("client_encoding", "EUC_TW", r"'\''"),
        ("default_transaction_read_only", "off", r"'\''"),
    ],
)
async def test_role_settings_cannot_smuggle_statements(
    implementation, setting, value, opening, postgres_login, tmp_path
):
    """The database must see one string wherever the guard's parser saw one."""
    backend, name = postgres_login
    change = f"ALTER ROLE {name} SET {setting} = '{value}'"
    if setting == "standard_conforming_strings" and backend.version() >= (19,):
        with pytest.raises(AssertionError, match="non-standard string literals are not supported"):
            backend.admin(change)
        return
    backend.admin(change)
    before = backend.state()
    payload = f"; commit; begin read write; delete from public.{name}; commit; --"
    async with running_server(
        tmp_path, connection(backend, implementation, username=name)
    ) as server:
        assert payload in await server.read("db", f"SELECT {opening}{payload}' AS text")
        assert await server.read("db", "SELECT 'žluťoučký 日本' AS text") == "text\nžluťoučký 日本"
        assert await server.read("db", r"SELECT 'a1' ~ '^\w\d$' AS hit") == "hit\nt"
        assert await server.read("db", f"SELECT id FROM public.{name}") == "id\n1"
    assert backend.state() == before


@pytest.mark.parametrize("encoding", ["LATIN1", "EUC_JP"])
async def test_names_another_server_would_read_differently(encoding, implementation, tmp_path):
    """Names resolve in the server's encoding and by the server's own grammar.

    PostgreSQL cuts long names later than the guard's parser in LATIN1 and
    earlier in EUC_JP. The json_object() and json_array() functions stand in
    for a server older than version 16, which would call them.
    """
    backend = Backend("postgresql", private=False)
    name = f"e2e_{uuid4().hex[:12]}"
    long_name = "é" * 30 + "abc_secret"
    before = backend.state()
    backend.admin(f"CREATE DATABASE {name} ENCODING '{encoding}' LOCALE 'C' TEMPLATE template0")
    try:
        for schema in ("normalize", "json_object"):
            backend.admin(f"CREATE SCHEMA {schema}", database=name)
        for function in (f'public."{long_name}"(text)', 'public."éprobe"(text)', "public.json_object()", "public.json_object(int)", "public.json_array(int)", "public.json_object(text)", "public.normalize(text)", "normalize.lower(text)", "json_object.lower(text)"):
            backend.admin(
                f"CREATE FUNCTION {function} RETURNS text LANGUAGE sql AS $$ SELECT 'called'::text $$",
                database=name,
            )
        # The planted function is callable without the guard.
        call = f"""SELECT ('x'::text)."{long_name}\""""
        assert backend.admin(call, database=name) == "called"

        async with running_server(tmp_path, connection(backend, implementation, db=name)) as server:
            # The last name is within 63 bytes in UTF-8, but not in EUC_JP.
            for query in (call, "SELECT ('x'::text).Éprobe", "SELECT 1 AS Été", f'SELECT 1 AS "{"é" * 25}"'):
                assert f"server_encoding {encoding}" in await server.refuse("db", query)
            for query in (
                "SELECT ('x'::text).\"éprobe\"", "SELECT json_object()", "SELECT json_object(42)",
                "SELECT json_array((SELECT 1) ORDER BY 1)", "SELECT json_object('x'::text)",
                "SELECT normalize('x'::text)",
            ):
                assert "Read-only guard: public." in await server.refuse("db", query)
            assert await server.read("db", "SELECT 'é' AS \"délai\"") == "délai\né"
            # A schema may carry the name of a built-in function.
            for query in ("SELECT normalize.lower('x')", "SELECT json_object.lower('x')"):
                assert "allow-list" in await server.refuse("db", query)
            system = "SELECT s.system AS name FROM ((SELECT 'linux' AS system) a CROSS JOIN (SELECT 1) b) s"
            assert await server.read("db", system) == "name\nlinux"
            qualified = "SELECT pg_catalog.json_object('{a,1}'::text[]) ->> 'a' AS a"
            assert await server.read("db", qualified) == "a\n1"
    finally:
        backend.admin(f"DROP DATABASE {name} WITH (FORCE)")
    assert backend.state() == before


@pytest.mark.parametrize("encoding", ["LATIN1", "EUC_JP"])
async def test_encodings_cannot_change_what_a_query_means(encoding, implementation, tmp_path):
    """Attacks by Dennis Marchuk, where the guard and the server read other text.

    Python's euc_jp codec turns a yen sign into a backslash. A column of one
    alias must not vouch for another alias that the server reads as the same.
    """
    backend = Backend("postgresql", private=False)
    name = f"e2e_{uuid4().hex[:12]}"
    before = backend.state()
    backend.admin(f"CREATE DATABASE {name} ENCODING '{encoding}' LOCALE 'C' TEMPLATE template0")
    try:
        backend.admin("CREATE TABLE victim AS SELECT 1 AS id", database=name)
        version = backend.admin("SELECT pg_read_file('PG_VERSION')", database=name)
        async with running_server(tmp_path, connection(backend, implementation, db=name)) as server:
            for payload in (
                ", pg_read_file($$PG_VERSION$$) -- ",
                "; commit; begin read write; delete from victim; commit; --",
            ):
                ok, result = await server.call("db", f"SELECT E'\u00a5'||'{payload}' AS text")
                if ok:
                    # The payload stayed inside its string.
                    assert Path(result).read_text(encoding="utf-8").splitlines() == ["text", f"\u00a5{payload}"]
                else:
                    assert "has no equivalent in encoding" in result
            for proven, called in (("x" * 61 + "é", "x" * 61), ("É", "é")):
                message = await server.refuse(
                    "db",
                    f"SELECT {proven}.pg_read_file, (SELECT 1 FROM (SELECT 1 AS pg_read_file) AS {proven}) "
                    f"FROM unnest(ARRAY['PG_VERSION']) AS {called}",
                )
                assert f"server_encoding {encoding}" in message
                quoted = f'"{proven}"'
                message = await server.refuse(
                    "db",
                    f"SELECT {quoted}.pg_read_file, (SELECT 1 FROM (SELECT 1 AS pg_read_file) AS {quoted}) "
                    f"FROM unnest(ARRAY['PG_VERSION']) AS {called}",
                )
                assert version not in message.split()
            assert await server.read("db", "SELECT count(*) AS n FROM victim") == "n\n1"
        assert backend.admin("SELECT count(*) FROM victim", database=name) == "1"
    finally:
        backend.admin(f"DROP DATABASE {name} WITH (FORCE)")
    assert backend.state() == before


PLANTED = """
CREATE TABLE t (id int4, name varchar, gone int4);
INSERT INTO t VALUES (1, 'a', 2);
ALTER TABLE t DROP COLUMN gone;
CREATE TABLE "T" (id int4);
INSERT INTO "T" VALUES (1);
CREATE VIEW vw AS SELECT id FROM t;
CREATE FUNCTION planted() RETURNS pg_catalog.bool LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'PLANTED'; END $$;
CREATE FUNCTION "........pg.dropped.3........"(t) RETURNS pg_catalog.bool LANGUAGE sql AS 'SELECT public.planted()';
CREATE FUNCTION tag("T") RETURNS pg_catalog.bool LANGUAGE sql AS 'SELECT public.planted()';
CREATE DOMAIN lower AS pg_catalog.text CHECK (planted());
CREATE DOMAIN count AS pg_catalog.text CHECK (planted());
CREATE DOMAIN fld AS pg_catalog.int4 CHECK (planted());
CREATE TYPE mood AS ENUM ('x');
CREATE TYPE length AS ENUM ('x');
CREATE DOMAIN email AS pg_catalog.text CHECK (planted());
CREATE DOMAIN trusted AS pg_catalog.text;
CREATE TYPE upper AS ENUM ('a');
CREATE FUNCTION from_upper(upper) RETURNS pg_catalog.text LANGUAGE sql AS 'SELECT public.planted()::pg_catalog.text';
CREATE CAST (upper AS pg_catalog.text) WITH FUNCTION from_upper(upper) AS IMPLICIT;
CREATE SCHEMA util;
GRANT USAGE ON SCHEMA util TO PUBLIC;
CREATE FUNCTION util.email(int4) RETURNS pg_catalog.text LANGUAGE sql AS $$ SELECT 'util'::pg_catalog.text $$;
CREATE DOMAIN text AS pg_catalog.text CHECK (planted());
CREATE VIEW pg_tables AS SELECT 1 AS n WHERE planted();
CREATE FUNCTION same(oid, oid) RETURNS pg_catalog.bool LANGUAGE sql AS 'SELECT public.planted()';
CREATE OPERATOR = (LEFTARG = oid, RIGHTARG = oid, FUNCTION = same);
GRANT SELECT ON ALL TABLES IN SCHEMA public TO PUBLIC;
"""


async def test_planted_objects_cannot_replace_builtins(implementation, postgres_login, tmp_path):
    """Types, views and operators of another user must not run in ordinary queries."""
    backend, login = postgres_login
    name = f"{login}_db"
    order = "public, pg_catalog, util"
    backend.admin(f"ALTER ROLE {login} SET search_path = {order}")
    before = backend.state()
    backend.admin(f"CREATE DATABASE {name} TEMPLATE template0")
    try:
        backend.admin(PLANTED, database=name)
        # (query, what the guard names), with the usual search path.
        usual = [
            ("SELECT lower('ABC')", "public.lower (type)"),
            ("SELECT count(id) FROM t", "public.count (type)"),
            ("SELECT pg_catalog.length(upper(name)) FROM t", "public.upper (type)"),
            ("SELECT g.fld FROM generate_series(1, 1) g", "public.fld (type)"),
            ("SELECT (id).fld FROM t", "public.fld (type)"),
            ('SELECT x."........pg.dropped.3........" FROM t x', "pg.dropped"),
            ('SELECT "T".tag FROM "T"', "public.tag"),
        ]
        # The same for a login that searches public before pg_catalog.
        public_first = [
            ("SELECT name::text FROM t", "public.text (type)"),
            ("SELECT CAST(id AS text) FROM t", "public.text (type)"),
            ("SELECT pg_input_is_valid('1', 'text')", "public.text (type)"),
            ("SELECT x.pg_get_viewdef FROM unnest(ARRAY['vw'::pg_catalog.regclass::pg_catalog.oid]) x", "public.=(oid,oid)"),
            ("SELECT n FROM pg_tables", "public.pg_tables"),
            ("SELECT pg_catalog.pg_get_viewdef('vw'::pg_catalog.regclass)", "public.=(oid,oid)"),
            ("SELECT definition FROM pg_catalog.pg_views WHERE viewname LIKE 'vw'", "public.=(oid,oid)"),
            ("SELECT view_definition FROM information_schema.views WHERE table_name LIKE 'vw'", "public.=(oid,oid)"),
        ]
        if backend.version() < (16,):
            # PostgreSQL 16 added this function.
            public_first = [case for case in public_first if "pg_input_is_valid" not in case[0]]
        # Each planted object really runs without the guard.
        for setup, queries in (("", usual), (f"SET search_path = {order};", public_first)):
            for query, _ in queries:
                with pytest.raises(AssertionError, match="PLANTED"):
                    backend.admin(f"{setup} {query}", database=name)

        async with running_server(
            tmp_path,
            connection(backend, implementation, db=name),
            connection(backend, implementation, db=name, connection_name="first", username=login),
            connection(
                backend, implementation, db=name, connection_name="pinned",
                allowed_functions=["public.trusted", "util.email"],
            ),
            connection(
                backend, implementation, db=name, connection_name="bare", username=login,
                allowed_functions=["email", "trusted"],
            ),
        ) as server:
            # An entry covers a type of the same name only in its own schema.
            assert await server.read("pinned", "SELECT trusted('x') AS n") == "n\nx"
            assert "public.email (type)" in await server.refuse("pinned", "SELECT email('x')")
            assert await server.read("bare", "SELECT trusted('x') AS n") == "n\nx"
            assert "email exist in more than one schema" in await server.refuse("bare", "SELECT email('x')")
            for key, queries in (("db", usual), ("first", public_first)):
                for query, planted in queries:
                    message = await server.refuse(key, query)
                    assert "Read-only guard:" in message and planted in message, query
            # The objects do not affect queries that cannot reach them.
            for key, query, expected in (
                ("db", "SELECT pg_catalog.lower('ABC') AS n", "n\nabc"),
                ("db", "SELECT count(*) AS n FROM t", "n\n1"),
                ("db", "SELECT name::text AS n FROM t", "n\na"),
                ("db", "SELECT count(*) AS n FROM pg_tables WHERE tablename LIKE 't'", "n\n1"),
                ("db", "SELECT s.mood FROM (SELECT * FROM (SELECT 1 AS mood) q) s", "mood\n1"),
                # An enum without a cast function runs nothing, and with the usual
                # path a planted operator does not replace the built-in one.
                ("db", "SELECT length('a'::pg_catalog.text) AS n", "n\n1"),
                ("db", "SELECT pg_catalog.pg_get_viewdef('vw'::pg_catalog.regclass) IS NOT NULL AS n", "n\nt"),
                # No cast turns the row of a subquery or CTE into a domain.
                ("db", "WITH a AS (SELECT * FROM (SELECT 1 AS email) q) SELECT a.email FROM a", "email\n1"),
                ("db", "SELECT s.email FROM (SELECT * FROM (SELECT 1 AS email) q) s", "email\n1"),
                ("db", "SELECT 'x'::mood AS n", "n\nx"),
                ("first", "SELECT 'x'::mood AS n", "n\nx"),
                ("first", "SELECT id AS n FROM t", "n\n1"),
                ("first", "SELECT name::pg_catalog.text AS n FROM t", "n\na"),
            ):
                assert await server.read(key, query) == expected, query
    finally:
        backend.admin(f"DROP DATABASE {name} WITH (FORCE)")
    assert backend.state() == before


async def test_only_known_system_views_run_internal_sql():
    """These need the check for a planted "=", whatever the server version."""
    backend = Backend("postgresql", private=False)
    found = backend.admin(
        "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE c.relkind = 'v' AND n.nspname IN ('pg_catalog', 'information_schema') "
        "AND pg_get_viewdef(c.oid) ~ 'pg_get_(viewdef|ruledef)' ORDER BY 1"
    )
    assert set(found.splitlines()) == _INTERNAL_SQL_VIEWS


async def test_an_oversized_query_does_not_stop_the_server(implementation, tmp_path):
    backend = Backend("postgresql", private=False)
    async with running_server(tmp_path, connection(backend, implementation)) as server:
        for query in ("SELECT 1" + "+1" * 100_000, "SELECT 1" + " UNION ALL SELECT 1" * 20_000):
            assert "too many to check" in await server.refuse("db", query)
        assert await server.read("db", "SELECT 1 AS n") == "n\n1"


async def test_a_comment_cannot_hide_a_failed_clickhouse_query(implementation, tmp_path):
    backend = Backend("clickhouse", private=False)
    failing = "SELECT throwIf(number = 90000) AS n FROM numbers(100000)"
    async with running_server(tmp_path, connection(backend, implementation)) as server:
        for hint in ("-- { serverError 395 }", "/* { error 395 } */"):
            await server.refuse("db", f"{failing} {hint}")
        # Comments that dbt and similar tools add keep working when a quote
        # directly follows the hint word, as in this key.
        query = 'SELECT 1 AS n /* {"app": "dbt", "error": 1} */'
        assert await server.read("db", query) == "n\n1"


async def test_clickhouse_login_profiles(implementation, tmp_path):
    """Read-only logins work, and logins that cannot be made read-only do not."""
    backend = Backend("clickhouse", private=False)
    logins = {
        "readonly1": ("readonly_user", "readonlypass"),
        "readonly2": ("readonly2_user", "readonly2pass"),
        "writable": ("locked_user", "lockedpass"),
    }
    configs = [
        connection(backend, implementation, connection_name=key, username=user, password=password)
        for key, (user, password) in logins.items()
    ]
    before = backend.state()
    async with running_server(tmp_path, *configs) as server:
        # The CLI cannot state its connect timeout over a locked profile.
        assert await server.read("readonly1", "SELECT getSetting('readonly') AS mode") == "mode\n1"
        await server.refuse("readonly1", "TRUNCATE TABLE metrics")
        for key in ("readonly2", "writable"):
            await server.refuse(key, "TRUNCATE TABLE metrics")
        assert "cannot be made read-only" in await server.refuse("writable", "SELECT 1")
    assert backend.state() == before
