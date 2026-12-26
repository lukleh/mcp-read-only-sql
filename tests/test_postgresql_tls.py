"""PostgreSQL sslmode and sslrootcert reach libpq in both implementations."""

import os
import shutil
import socket
import ssl
import subprocess
from contextlib import asynccontextmanager, contextmanager
from threading import Event, Thread

import pytest

from mcp_read_only_sql.config import Connection
from mcp_read_only_sql.connectors.postgresql.cli import PostgreSQLCLIConnector
from mcp_read_only_sql.connectors.postgresql.python import PostgreSQLPythonConnector
from mcp_read_only_sql.connectors.postgresql.tls import libpq_tls_parameters
from mcp_read_only_sql.errors import ConnectorError

CONNECTORS = {"cli": PostgreSQLCLIConnector, "python": PostgreSQLPythonConnector}
SSL_REQUEST = bytes.fromhex("0000000804d2162f")


def make_connection(**options) -> Connection:
    return Connection({
        "connection_name": "tls", "type": "postgresql",
        "servers": [{"host": "127.0.0.1", "port": 5432}], "db": "it's a = db",
        "username": "reader", "password": "FAKE-probe",
        "connection_timeout": 2, "query_timeout": 3, **options,
    })


@pytest.fixture(autouse=True)
def isolated_libpq_environment(monkeypatch, tmp_path):
    for name in list(os.environ):
        if name.startswith("PG"):
            monkeypatch.delenv(name)
    monkeypatch.setenv("HOME", str(tmp_path))


@pytest.fixture(params=["cli", "python"])
def implementation(request):
    if request.param == "cli" and shutil.which("psql") is None:
        pytest.skip("psql is unavailable")
    return request.param


@pytest.fixture
def certificate(tmp_path):
    cert, key = tmp_path / "server.crt", tmp_path / "server.key"
    subprocess.run(
        ["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
         "-subj", "/CN=database.example", "-addext", "subjectAltName=DNS:database.example",
         "-keyout", str(key), "-out", str(cert)],
        capture_output=True, check=True, timeout=10,
    )
    return cert, key


@contextmanager
def fake_server(certificate=None):
    """Answer the SSL request and record what the client then sends.

    Without a certificate the server declines TLS and asks for a cleartext
    password, as somebody intercepting the connection could.
    """
    stop = Event()
    received: list[bytes] = []
    listener = socket.create_server(("127.0.0.1", 0))
    listener.settimeout(0.05)
    context = None
    if certificate:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(*certificate)

    def handle(client):
        data = client.recv(4096)
        while len(data) == 8 and data != SSL_REQUEST:
            client.sendall(b"N")  # A GSSAPI encryption request
            data = client.recv(4096)
        if data == SSL_REQUEST:
            if context:
                client.sendall(b"S")
                with context.wrap_socket(client, server_side=True) as secure:
                    if data := secure.recv(4096):
                        received.append(data)
                return
            client.sendall(b"N")
            data = client.recv(4096)
        if data:
            received.append(data)
            client.sendall(b"R\x00\x00\x00\x08\x00\x00\x00\x03")
            received.append(client.recv(4096))

    def serve():
        while not stop.is_set():
            try:
                client, _ = listener.accept()
            except TimeoutError:
                continue
            with client:
                client.settimeout(2)
                try:
                    handle(client)
                except OSError:
                    pass  # The client rejected the certificate or gave up.

    thread = Thread(target=serve, daemon=True)
    thread.start()
    try:
        yield listener.getsockname()[1], received
    finally:
        stop.set()
        thread.join(timeout=5)
        listener.close()
        assert not thread.is_alive()


@pytest.mark.anyio
@pytest.mark.parametrize("sslmode", ["require", "verify-ca", "verify-full"])
async def test_password_is_not_sent_when_the_server_declines_tls(
    implementation, sslmode, certificate
):
    options = {"sslmode": sslmode}
    if sslmode != "require":
        options["sslrootcert"] = str(certificate[0])
    with fake_server() as (port, received):
        connector = CONNECTORS[implementation](make_connection(
            servers=[{"host": "127.0.0.1", "port": port}], **options
        ))
        with pytest.raises(ConnectorError, match="does not support SSL"):
            await connector.execute_query("SELECT 1")
    assert received == []


@pytest.mark.anyio
async def test_default_and_environment_behaviour_are_unchanged(implementation, monkeypatch):
    with fake_server() as (port, received):
        connector = CONNECTORS[implementation](make_connection(
            servers=[{"host": "127.0.0.1", "port": port}], db="testdb"
        ))
        with pytest.raises(ConnectorError):
            await connector.execute_query("SELECT 1")
        # libpq's own default falls back to plaintext.
        assert any(b"FAKE-probe" in data for data in received)
        received.clear()
        monkeypatch.setenv("PGSSLMODE", "require")
        with pytest.raises(ConnectorError, match="does not support SSL"):
            await connector.execute_query("SELECT 1")
    assert received == []


@pytest.mark.anyio
async def test_configuration_overrides_environment_and_service_file(
    implementation, monkeypatch, tmp_path
):
    service = tmp_path / "pg_service.conf"
    service.write_text("[weak]\nsslmode=disable\n")
    monkeypatch.setenv("PGSERVICEFILE", str(service))
    monkeypatch.setenv("PGSERVICE", "weak")
    monkeypatch.setenv("PGSSLMODE", "disable")
    with fake_server() as (port, received):
        connector = CONNECTORS[implementation](make_connection(
            servers=[{"host": "127.0.0.1", "port": port}], sslmode="require"
        ))
        with pytest.raises(ConnectorError, match="does not support SSL"):
            await connector.execute_query("SELECT 1")
    assert received == []


@pytest.mark.anyio
@pytest.mark.parametrize("matches", [True, False])
async def test_tunnel_checks_the_certificate_against_the_database_host(
    implementation, certificate, monkeypatch, matches
):
    connector = CONNECTORS[implementation](make_connection(
        servers=[{"host": "database.example" if matches else "other.example", "port": 5432}],
        sslmode="verify-full", sslrootcert=str(certificate[0]),
    ))
    with fake_server(certificate) as (port, received):
        @asynccontextmanager
        async def tunnel(server=None):
            yield port

        monkeypatch.setattr(connector, "_get_ssh_tunnel", tunnel)
        with pytest.raises(ConnectorError) as info:
            await connector.execute_query("SELECT 1")
    # The startup packet is sent only after the certificate was accepted.
    assert bool(received) is matches
    if matches:
        assert b"database\x00it's a = db\x00" in received[0]
    else:
        assert 'does not match host name "other.example"' in str(info.value)


def test_unset_sslmode_adds_no_parameters():
    connection = make_connection()
    assert (connection.sslmode, connection.sslrootcert) == (None, None)
    assert libpq_tls_parameters(connection, "db.example", tunnelled=True) == {}


@pytest.mark.parametrize("sslmode", ["disable", "allow", "prefer"])
def test_weaker_modes_leave_gssapi_encryption_to_libpq(sslmode):
    parameters = libpq_tls_parameters(make_connection(sslmode=sslmode), "db", tunnelled=False)
    assert parameters == {"sslmode": sslmode}


def test_encrypted_mode_does_not_let_gssapi_replace_tls():
    parameters = libpq_tls_parameters(
        make_connection(sslmode="verify-full", sslrootcert="~/ca.crt"), "db", tunnelled=False
    )
    assert parameters == {
        "sslmode": "verify-full", "sslrootcert": os.path.expanduser("~/ca.crt"),
        "gssencmode": "disable",
    }


@pytest.mark.parametrize(("options", "message"), [
    ({"sslmode": "verify_full"}, "'sslmode' must be one of"),
    ({"sslmode": "REQUIRE"}, "'sslmode' must be one of"),
    ({"sslmode": True}, "'sslmode' must be one of"),
    ({"sslmode": None}, "'sslmode' must be one of"),
    ({"sslrootcert": "/ca.crt"}, "requires sslmode"),
    ({"sslmode": "require", "sslrootcert": "/ca.crt"}, "requires sslmode"),
    ({"sslmode": "verify-full", "sslrootcert": " "}, "non-empty path"),
    ({"sslmode": "verify-full", "sslrootcert": None}, "non-empty path"),
    ({"sslmode": "verify-ca", "sslrootcert": "system"}, "requires sslmode 'verify-full'"),
    ({"sslmode": "verify-full", "sslrootcert": "system", "implementation": "python"}, "requires implementation 'cli'"),
    ({"sslmode": "require", "servers": [{"host": "/run/postgresql", "port": 5432}]}, "Unix socket"),
    ({"sslmode": "require", "servers": [{"host": "@pg", "port": 5432}]}, "Unix socket"),
    ({"type": "clickhouse", "sslmode": "require"}, "only supported for postgresql"),
    ({"type": "clickhouse", "sslrootcert": "/ca.crt"}, "only supported for postgresql"),
])
def test_settings_libpq_would_ignore_are_refused(options, message):
    with pytest.raises(ValueError, match=message):
        make_connection(**options)


def test_system_roots_are_accepted():
    connection = make_connection(sslmode="verify-full", sslrootcert="system")
    assert connection.sslrootcert == "system"
