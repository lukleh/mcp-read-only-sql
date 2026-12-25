import logging
from abc import ABC, abstractmethod
from collections.abc import Callable
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from ..config import Connection, Server
from ..utils.result_limit import LimitedWriter
from ..utils.ssh_tunnel_cli import CLISSHTunnel
from ..utils.timeout_wrapper import with_hard_timeout

logger = logging.getLogger(__name__)


class BaseConnector(ABC):
    """Base class for database connectors"""

    # Default SSH tunnel startup allowance (used when not in Connection config)
    DEFAULT_SSH_TIMEOUT = CLISSHTunnel.DEFAULT_SSH_TIMEOUT

    def __init__(self, connection: Connection):
        """
        Initialize connector with validated Connection object.

        Args:
            connection: Validated Connection object
        """
        self.connection = connection
        self.name = connection.name
        self.servers = connection.servers
        self.database = connection.database
        self.allowed_databases = connection.allowed_databases
        self.username = connection.username
        self.password = connection.password
        self.ssh_config = connection.ssh_tunnel
        self.ssh_tunnel = None

        # Timeouts and limits
        self.query_timeout = connection.query_timeout
        self.connection_timeout = connection.connection_timeout
        self.max_result_file_bytes = connection.max_result_file_bytes
        if self.ssh_config and self.ssh_config.ssh_timeout:
            self.ssh_timeout = self.ssh_config.ssh_timeout
        else:
            self.ssh_timeout = self.DEFAULT_SSH_TIMEOUT
        # Hard timeout is the sum of all component timeouts
        self.hard_timeout = (
            self.ssh_timeout + self.connection_timeout + self.query_timeout
        )

    @asynccontextmanager
    async def _get_ssh_tunnel(self, server: str | None = None):
        """
        Context manager for SSH tunnel

        Args:
            server: Optional server specification to tunnel to
        """
        if self.ssh_config:
            if self.ssh_config.password and self.ssh_config.private_key:
                logger.info(
                    "SSH tunnel configuration includes both key and password; defaulting to key-based authentication."
                )
            selected_server = self._select_server(server)
            tunnel = CLISSHTunnel(
                self.ssh_config, selected_server.host, selected_server.port
            )
            local_port = await tunnel.start()
            try:
                yield local_port
            finally:
                await tunnel.stop()
        else:
            yield None

    def _select_server(self, server: str | None = None) -> Server:
        """
        Select a server from the configured list.

        Args:
            server: Optional server hostname. If None or empty, uses the first server
                   in the list.

        Returns:
            Server object

        Raises:
            ValueError: If specified server is not found in configured servers
        """
        if not self.servers:
            raise ValueError(f"Connection '{self.name}' has no servers configured")

        # If no server specified, use first one (default behavior)
        if server is None:
            return self.servers[0]

        # Parse the server specification (hostnames only)
        server_str = server.strip()
        if not server_str:
            return self.servers[0]

        requested_host = server_str

        # Direct host match (supports IPv6 literals containing colons)
        for srv in self.servers:
            if srv.host == requested_host:
                return srv

        if ":" in server_str:
            raise ValueError(
                f"Server specification '{server_str}' must be a hostname without port"
            )

        # Allow SSH display host to map back to localhost-style canonical hosts
        if self.ssh_config:
            ssh_host = self.ssh_config.host
            local_hosts = {"localhost", "127.0.0.1", "::1"}
            if requested_host == ssh_host:
                for srv in self.servers:
                    if srv.host in local_hosts:
                        return srv

        # No match found
        available_hosts: list[str] = []
        local_hosts = {"localhost", "127.0.0.1", "::1"}
        for srv in self.servers:
            display_host = srv.host
            if self.ssh_config and srv.host in local_hosts and self.ssh_config.host:
                display_host = self.ssh_config.host
            if display_host not in available_hosts:
                available_hosts.append(display_host)

        raise ValueError(
            f"Server '{server}' not found in connection '{self.name}'. "
            f"Available servers: {', '.join(available_hosts)}"
        )

    def _limited(self, write: Callable[[Any], object]) -> LimitedWriter:
        """Wrap one result's output so it cannot exceed the configured size."""
        return LimitedWriter(write, self.max_result_file_bytes)

    def _resolve_database(self, database: str | None = None) -> str:
        """Resolve and validate database selection for this connection."""
        return self.connection.resolve_database(database)

    async def execute_query_with_timeout(
        self, query: str, database: str | None = None, server: str | None = None
    ) -> str:
        """
        Execute a query with hard timeout protection.

        This method wraps the actual execute_query implementation with a hard timeout
        to prevent the MCP server from hanging indefinitely.

        Args:
            query: SQL query to execute
            database: Optional database to use (overrides configured database)
            server: Optional server hostname

        Returns TSV string on success, raises exception on error.
        """
        # Call the actual implementation with hard timeout
        result = await with_hard_timeout(
            self.execute_query(query, database, server),
            self.hard_timeout,
            f"execute_query({query[:50]}...)",
        )
        return result

    async def execute_query_to_file_with_timeout(
        self,
        query: str,
        output_path: Path,
        database: str | None = None,
        server: str | None = None,
    ) -> None:
        """
        Execute a query and stream TSV output to an existing managed file.

        Args:
            query: SQL query to execute
            output_path: Existing output path prepared by the server
            database: Optional database to use (overrides configured database)
            server: Optional server hostname
        """
        await with_hard_timeout(
            self.execute_query_to_file(query, output_path, database, server),
            self.hard_timeout,
            f"execute_query_to_file({query[:50]}...)",
        )

    @abstractmethod
    async def execute_query(
        self, query: str, database: str | None = None, server: str | None = None
    ) -> str:
        """
        Execute a read-only query and return TSV results (implementation-specific)

        Args:
            query: SQL query to execute
            database: Optional database to use (overrides configured database)
            server: Optional server hostname
        """

    async def execute_query_to_file(
        self,
        query: str,
        output_path: Path,
        database: str | None = None,
        server: str | None = None,
    ) -> None:
        """
        Execute a read-only query and write TSV results to an existing file.

        Subclasses should override this to stream results directly when possible.
        """
        result = await self.execute_query(query, database, server)
        self._limited(
            lambda text: output_path.write_text(text, encoding="utf-8")
        ).write(result)

    async def test_connection(self) -> bool:
        """Test if connection is working"""
        try:
            await self.execute_query("SELECT 1")
            return True
        except Exception:
            return False
