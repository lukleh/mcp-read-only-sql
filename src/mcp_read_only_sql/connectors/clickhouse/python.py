import asyncio
import functools
import logging
import math
import os
from contextlib import asynccontextmanager, closing, suppress
from io import IOBase
from pathlib import Path
from threading import Event, Lock
from typing import cast

import clickhouse_connect
from clickhouse_connect.driver import httpclient
from clickhouse_connect.driver.client import Client
from clickhouse_connect.driver.exceptions import ClickHouseError
from urllib3.exceptions import HTTPError, ReadTimeoutError

from ...config import Connection
from ...errors import ConnectorError
from ...utils.ssh_tunnel_cli import CLISSHTunnel
from ...utils.tsv_formatter import format_tsv_line, write_tsv_text_line
from ..base import BaseConnector
from .settings import PROBE_QUERY, decide_client_settings, refuses_sent_setting
from .sql import is_explain_ast, sanitize_clickhouse_read_only_sql

logger = logging.getLogger(__name__)


def _use_ast_header(client: Client, query: str) -> bool:
    # EXPLAIN AST absorbs a trailing FORMAT into the statement being
    # explained. This HTTP client belongs to one operation, after its probe.
    if not is_explain_ast(query):
        return False
    cast(httpclient.HttpClient, client).headers["X-ClickHouse-Format"] = "TabSeparatedWithNames"
    return True


class _QueryCancellation:
    """Own output and response resources across cancellation of an executor job."""

    def __init__(self, output: IOBase | None = None):
        self._cancelled = Event()
        self._lock = Lock()
        self._started = False
        self._output = output
        self._resources: list = []

    def start(self) -> None:
        with self._lock:
            self.check()
            self._started = True

    def check(self) -> None:
        if self._cancelled.is_set():
            raise TimeoutError("ClickHouse: query cancelled")

    def watch(self, resource) -> None:
        with self._lock:
            self._resources.append(resource)
        if self._cancelled.is_set():
            with suppress(Exception):
                resource.close()
            self.check()

    def cancel(self) -> None:
        with self._lock:
            self._cancelled.set()
            # A queued job cannot be using this handle. Running workers retain
            # their own handle until finally, so cancellation cannot cause fd reuse.
            if not self._started and self._output is not None:
                self._output.close()

    def close_resources(self) -> None:
        with self._lock:
            resources = list(reversed(self._resources))
        for resource in resources:
            with suppress(Exception):
                resource.close()


def _consume_outcome(future: asyncio.Future) -> None:
    if not future.cancelled():
        future.exception()


def _open_result_output(path: str) -> IOBase:
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        os.fchmod(fd, 0o600)
        return os.fdopen(fd, "wb")
    except BaseException:
        os.close(fd)
        raise


class ClickHousePythonConnector(BaseConnector):
    """ClickHouse connector using clickhouse-connect (supports both HTTP and native protocols)"""

    def __init__(self, connection: Connection):
        super().__init__(connection)
        # Client-side settings decided for each server from its
        # ``system.settings``, keyed by the selected server (see _open_client).
        self._decided_settings: dict[tuple[str, int], dict[str, object]] = {}

    @asynccontextmanager
    async def _get_ssh_tunnel(self, server: str | None = None):
        """Override SSH tunnel to ensure we tunnel to correct HTTP/HTTPS port for clickhouse-connect"""
        if not self.ssh_config:
            yield None
            return

        # Get the server to connect to
        selected_server = self._select_server(server)

        # Map native ports to HTTP/HTTPS ports for SSH tunnel
        remote_port = selected_server.port
        remote_host = selected_server.host
        if remote_port == 9000:
            logger.debug(
                "Changing SSH tunnel remote port from 9000 to 8123 for clickhouse-connect"
            )
            remote_port = 8123
        elif remote_port == 9440:
            logger.debug(
                "Changing SSH tunnel remote port from 9440 to 8443 for clickhouse-connect"
            )
            remote_port = 8443
        # Ports 8123 and 8443 stay as-is

        tunnel = CLISSHTunnel(self.ssh_config, remote_host, remote_port)
        local_port = await tunnel.start()
        try:
            yield local_port
        finally:
            await tunnel.stop()

    async def execute_query(
        self, query: str, database: str | None = None, server: str | None = None
    ) -> str:
        """Execute a read-only query using clickhouse-connect and return TSV"""
        return await self._run_executor_query(
            self._execute_sync_query, query, database=database, server=server
        )

    async def execute_query_to_file(
        self,
        query: str,
        output_path: Path,
        database: str | None = None,
        server: str | None = None,
    ) -> None:
        """Execute a read-only query using clickhouse-connect and stream TSV to a file."""
        await self._run_executor_query(
            self._execute_sync_query_to_file,
            query,
            database=database,
            server=server,
            output_path=str(output_path),
        )

    async def _run_executor_query(
        self,
        worker,
        query: str,
        database: str | None = None,
        server: str | None = None,
        *,
        output_path: str | None = None,
    ):
        """Resolve connection settings and run a synchronous worker in the executor."""
        sanitized_query = sanitize_clickhouse_read_only_sql(query)
        selected_server = self._select_server(server)
        original_port = (
            selected_server.port
        )  # Track the original port for protocol detection

        total_timeout = self.connection_timeout + self.query_timeout

        try:
            async with self._get_ssh_tunnel(server) as local_port:
                # Use SSH tunnel port if available
                if local_port:
                    host = "127.0.0.1"
                    port = local_port
                    # Pass original port so we know if HTTPS is needed
                    is_ssh_tunnel = True
                else:
                    host = selected_server.host
                    port = selected_server.port
                    is_ssh_tunnel = False

                # Use specified database or configured database (validated)
                db_name = self._resolve_database(database)
                # Run synchronous clickhouse-connect in executor with timeout
                loop = asyncio.get_event_loop()
                worker_args = [
                    host,
                    port,
                    db_name,
                    sanitized_query,
                    original_port,  # Pass original port for protocol detection
                    is_ssh_tunnel,
                ]
                if output_path is not None:
                    worker_args.append(output_path)
                output = None
                if output_path is not None:
                    output = _open_result_output(output_path)
                cancellation = _QueryCancellation(output)
                job = functools.partial(
                    worker,
                    *worker_args,
                    server_key=(selected_server.host, selected_server.port),
                    cancellation=cancellation,
                    output_handle=output,
                )

                def run_job():
                    try:
                        cancellation.start()
                        return job()
                    finally:
                        if output is not None:
                            output.close()

                try:
                    future = loop.run_in_executor(None, run_job)
                except BaseException:
                    if output is not None:
                        output.close()
                    raise
                try:
                    done, _ = await asyncio.wait({future}, timeout=total_timeout)
                    if done:
                        return await future
                    self._stop_worker(cancellation, future)
                    raise TimeoutError
                except asyncio.CancelledError:
                    self._stop_worker(cancellation, future)
                    raise

        except TimeoutError as e:
            # Preserve specific SSH and response-read timeout diagnostics.
            if "SSH:" in str(e) or "ClickHouse:" in str(e):
                raise
            # Otherwise it's a query timeout from asyncio.wait_for
            raise TimeoutError(
                f"ClickHouse: Operation exceeded combined timeout of {total_timeout} seconds"
            )
        except ClickHouseError as e:
            # ClickHouse-specific database errors get prefixed
            logger.error(f"ClickHouse database error: {e}")
            raise ConnectorError(f"ClickHouse: {e}")
        # Let other exceptions (programming errors) propagate unchanged

    def _stop_worker(self, cancellation: _QueryCancellation, future: asyncio.Future) -> None:
        """Request cleanup; blocked reads remain bounded by the receive timeout."""
        cancellation.cancel()
        future.add_done_callback(_consume_outcome)
        try:
            close_future = asyncio.get_running_loop().run_in_executor(None, cancellation.close_resources)
        except RuntimeError:
            # Executor shutdown must not replace caller cancellation. The
            # running worker still closes its response, client and output in
            # finally blocks; resources arriving after cancel close in watch().
            logger.debug("ClickHouse: cleanup deferred to worker during executor shutdown")
            return
        close_future.add_done_callback(_consume_outcome)

    def _resolve_client_endpoint(
        self, port: int, original_port: int | None, is_ssh_tunnel: bool
    ) -> tuple[str, int]:
        """Map configured ClickHouse ports onto the HTTP(S) client endpoint."""
        config_port = original_port if original_port is not None else port

        if config_port == 8123:
            interface = "http"
            if not is_ssh_tunnel:
                port = 8123
        elif config_port == 8443:
            interface = "https"
            if not is_ssh_tunnel:
                port = 8443
        elif config_port == 9000:
            interface = "http"
            if not is_ssh_tunnel:
                port = 8123
                logger.debug("Switching from native port 9000 to HTTP port 8123")
        elif config_port == 9440:
            interface = "https"
            if not is_ssh_tunnel:
                port = 8443
                logger.debug(
                    "Switching from secure native port 9440 to HTTPS port 8443"
                )
        else:
            interface = "http"
            logger.debug(f"Unknown port {config_port}, assuming HTTP protocol")

        return interface, port

    def _create_client(
        self,
        host: str,
        port: int,
        database: str,
        original_port: int | None,
        is_ssh_tunnel: bool,
        *,
        server_host_name: str | None = None,
    ):
        """Create a configured clickhouse-connect client for this endpoint.

        No client-side settings are attached: they are decided per server
        and passed with each query (see _open_client).
        """
        interface, resolved_port = self._resolve_client_endpoint(
            port, original_port, is_ssh_tunnel
        )
        # Drivers without URI host formatting require IPv6 brackets here.
        # Drivers with native support need the bare host for
        # NO_PROXY matching, so only adapt drivers missing that capability.
        if ":" in host and not host.startswith("[") and not hasattr(httpclient, "format_uri_host"):
            host = f"[{host}]"
        return clickhouse_connect.get_client(
            interface=interface,
            host=host,
            port=resolved_port,
            database=database,
            username=self.username,
            password=self.password,
            connect_timeout=self.connection_timeout,
            send_receive_timeout=max(1, math.ceil(min(self.query_timeout, self.hard_timeout))),
            server_host_name=server_host_name if interface == "https" else None,
            query_limit=0,  # No limit on query result size (we handle it ourselves)
        )

    def _open_client(
        self,
        host: str,
        port: int,
        database: str,
        original_port: int | None,
        is_ssh_tunnel: bool,
        server_key: tuple[str, int] | None,
        cancellation: _QueryCancellation | None = None,
    ) -> tuple[Client, dict[str, object]]:
        """Always attach readonly=1, even if a different backend answers the probe."""
        client_options = {}
        if is_ssh_tunnel and server_key is not None and original_port in (8443, 9440):
            client_options["server_host_name"] = server_key[0]
        client = self._create_client(
            host, port, database, original_port, is_ssh_tunnel, **client_options
        )
        if cancellation is not None:
            cancellation.watch(client)
        # clickhouse-connect otherwise silently drops a setting that matches
        # a locked profile. Forward this constant unchanged on every HTTP
        # request. Copy the set so other clients retain normal validation.
        if isinstance(client, httpclient.HttpClient):
            client.valid_transport_settings = client.valid_transport_settings | {"readonly"}
        settings = self._decided_settings.get(server_key)
        if settings is not None:
            return client, settings

        try:
            rows = client.query(PROBE_QUERY, column_oriented=False).result_rows
            settings = decide_client_settings(rows, self.query_timeout)
        except Exception:
            client.close()
            raise
        if len(settings) < 2:
            logger.warning(
                "ClickHouse: the profile of user %s locks the client-side %s "
                "setting; continuing without it",
                self.username,
                {"readonly", "max_execution_time"} - set(settings),
            )
        # A locked timeout may be unlocked later, and leaving it out causes no
        # error that would tell us.
        if server_key is not None and "max_execution_time" in settings:
            self._decided_settings[server_key] = settings
        return client, settings

    def _forget_if_refused(
        self,
        server_key: tuple[str, int] | None,
        settings: dict[str, object],
        exc: ClickHouseError,
    ) -> None:
        """Drop the remembered answer when the server refuses a setting it reported changeable."""
        if refuses_sent_setting(settings, str(exc)):
            self._decided_settings.pop(server_key, None)

    def _execute_sync_query(
        self,
        host: str,
        port: int,
        database: str,
        query: str,
        original_port: int | None = None,
        is_ssh_tunnel: bool = False,
        output_path: str | None = None,
        *,
        server_key: tuple[str, int] | None = None,
        cancellation: _QueryCancellation | None = None,
        output_handle: IOBase | None = None,
    ) -> str:
        """Execute query synchronously and return TSV output."""
        if output_path is not None:
            self._execute_sync_query_to_file(
                host,
                port,
                database,
                query,
                original_port,
                is_ssh_tunnel,
                output_path,
                server_key=server_key,
                cancellation=cancellation,
                output_handle=output_handle,
            )
            return ""

        client = None
        try:
            if cancellation is not None:
                cancellation.check()
            client, settings = self._open_client(
                host, port, database, original_port, is_ssh_tunnel, server_key, cancellation
            )
            if cancellation is not None:
                cancellation.check()

            chunks: list[str] = []
            output = self._limited(chunks.append)

            # Execute query and get result
            try:
                if _use_ast_header(client, query):
                    output.write(
                        client.raw_query(query, settings=settings).decode("utf-8").removesuffix("\n")
                    )
                    return "".join(chunks)
                result = client.query(
                    query, column_oriented=False, settings=settings or None
                )
            except ClickHouseError as exc:
                self._forget_if_refused(server_key, settings, exc)
                raise

            if cancellation is not None:
                cancellation.check()

            # Get column names and data
            columns = (
                list(result.column_names) if hasattr(result, "column_names") else []
            )
            data = result.result_rows if hasattr(result, "result_rows") else []

            wrote_content = False

            if columns:
                wrote_content = write_tsv_text_line(
                    output, format_tsv_line(columns), wrote_content
                )

            for row in data:
                if cancellation is not None:
                    cancellation.check()
                if columns and isinstance(row, dict):
                    values = [row.get(col) for col in columns]
                elif isinstance(row, (list, tuple)):
                    values = list(row)
                else:
                    values = [row]

                if columns and len(values) != len(columns):
                    if len(values) < len(columns):
                        values.extend([None] * (len(columns) - len(values)))
                    else:
                        values = values[: len(columns)]

                wrote_content = write_tsv_text_line(
                    output, format_tsv_line(values), wrote_content
                )

            return "".join(chunks)
        finally:
            if client:
                client.close()

    def _execute_sync_query_to_file(
        self,
        host: str,
        port: int,
        database: str,
        query: str,
        original_port: int | None = None,
        is_ssh_tunnel: bool = False,
        output_path: str = "",
        *,
        server_key: tuple[str, int] | None = None,
        cancellation: _QueryCancellation | None = None,
        output_handle: IOBase | None = None,
    ) -> None:
        """Execute query synchronously and stream raw TSV output to a file."""
        client = None
        try:
            if cancellation is not None:
                cancellation.check()
            client, settings = self._open_client(
                host, port, database, original_port, is_ssh_tunnel, server_key, cancellation
            )
            if cancellation is not None:
                cancellation.check()

            # The HTTP client returns a file-like response; cast for closing().
            try:
                fmt = None if _use_ast_header(client, query) else "TabSeparatedWithNames"
                raw_stream = cast(
                    IOBase,
                    client.raw_stream(
                        query, fmt=fmt, settings=settings or None
                    ),
                )
            except ClickHouseError as exc:
                self._forget_if_refused(server_key, settings, exc)
                raise
            if cancellation is not None:
                cancellation.watch(raw_stream)
                cancellation.check()
            # The async boundary opens the managed file before dispatch. A late
            # worker can only write its existing descriptor, never recreate a path
            # the server has already unlinked after a failed call.
            handle = output_handle
            if handle is None:
                handle = _open_result_output(output_path)
            output = self._limited(handle.write)
            with closing(handle), closing(raw_stream) as stream:
                while True:
                    if cancellation is not None:
                        cancellation.check()
                    try:
                        chunk = stream.read(64 * 1024)
                    except ReadTimeoutError as exc:
                        raise TimeoutError("ClickHouse: response stream timed out") from exc
                    except (HTTPError, OSError) as exc:
                        # raw_stream() returns a response whose later reads
                        # bypass the driver's ClickHouseError translation.
                        raise ConnectorError(f"ClickHouse: response stream failed: {exc}") from exc
                    if not chunk:
                        break
                    if isinstance(chunk, str):
                        chunk = chunk.encode("utf-8")
                    if cancellation is not None:
                        cancellation.check()
                    output.write(chunk)
        finally:
            if client:
                client.close()
