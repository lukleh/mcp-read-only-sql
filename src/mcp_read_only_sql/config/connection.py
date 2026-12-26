"""Connection configuration classes with validation."""

import math
import os
from dataclasses import dataclass
from ipaddress import IPv6Address
from typing import Any, Optional

# Default values
DEFAULT_IMPLEMENTATION = "cli"
DEFAULT_QUERY_TIMEOUT = 120
DEFAULT_CONNECTION_TIMEOUT = 10
DEFAULT_MAX_RESULT_FILE_BYTES = 256 * 1024 * 1024
# libpq sslmode values, and the ones that never fall back to plaintext
SSLMODE_VALUES = ("disable", "allow", "prefer", "require", "verify-ca", "verify-full")
ENCRYPTED_SSLMODES = ("require", "verify-ca", "verify-full")
# OpenSSH StrictHostKeyChecking values accepted for ssh_tunnel.host_key_checking
HOST_KEY_CHECKING_VALUES = ("yes", "accept-new", "no")
DEFAULT_HOST_KEY_CHECKING = "yes"


def _normalize_positive_timeout(value: Any, field_name: str) -> float:
    """Validate numeric timeout values used at runtime."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"Field '{field_name}' must be a positive number")
    try:
        finite = math.isfinite(value)
    except OverflowError:
        finite = False
    if not finite or value <= 0:
        raise ValueError(f"Field '{field_name}' must be a positive number")
    return value


def _normalize_connection_timeout(value: Any, db_type: str) -> int:
    """Use whole seconds supported consistently by all client implementations."""
    timeout = _normalize_positive_timeout(value, "connection_timeout")
    if timeout != int(timeout):
        raise ValueError(
            "Field 'connection_timeout' must be a positive whole number of "
            f"seconds for {db_type}"
        )
    if db_type == "postgresql" and timeout > 2**31 - 1:
        raise ValueError("Field 'connection_timeout' must not exceed 2147483647 seconds for postgresql")
    return int(timeout)


def _normalize_database_list(value: Any, field_name: str) -> list[str]:
    """Normalize a database list field to a deduplicated list of names."""
    if value is None:
        return []
    if not isinstance(value, list):
        raise ValueError(f"'{field_name}' must be a non-empty list of database names")
    cleaned: list[str] = []
    for item in value:
        if not isinstance(item, str):
            raise ValueError(f"'{field_name}' entries must be strings")
        name = item.strip()
        if not name:
            raise ValueError(f"'{field_name}' entries must be non-empty strings")
        if name not in cleaned:
            cleaned.append(name)
    if not cleaned:
        raise ValueError(f"'{field_name}' must contain at least one database name")
    return cleaned


def _normalize_function_list(value: Any, db_type: str) -> list[str]:
    """Normalize the PostgreSQL ``allowed_functions`` field to a list of names."""
    if value is None:
        return []
    if db_type != "postgresql":
        raise ValueError("'allowed_functions' is only supported for postgresql")
    if not isinstance(value, list):
        raise ValueError("'allowed_functions' must be a list of function names")
    cleaned: list[str] = []
    for item in value:
        if not isinstance(item, str) or not item.strip():
            raise ValueError("'allowed_functions' entries must be non-empty strings")
        name = item.strip()
        if name not in cleaned:
            cleaned.append(name)
    return cleaned


def _normalize_max_result_file_bytes(value: Any) -> int:
    """Validate the size limit of one result file."""
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(
            "Field 'max_result_file_bytes' must be a positive whole number of bytes"
        )
    return value


def _normalize_tls(
    config: dict[str, Any], db_type: str, implementation: str, servers: "list[Server]"
) -> tuple[str | None, str | None]:
    """Validate ``sslmode`` and ``sslrootcert``, refusing any libpq would ignore."""
    for field in ("sslmode", "sslrootcert"):
        if field in config and db_type != "postgresql":
            raise ValueError(f"'{field}' is only supported for postgresql")

    sslmode = None
    if "sslmode" in config:
        sslmode = config["sslmode"]
        if not isinstance(sslmode, str) or sslmode not in SSLMODE_VALUES:
            raise ValueError(
                "Field 'sslmode' must be one of " + ", ".join(SSLMODE_VALUES)
            )
        if sslmode in ENCRYPTED_SSLMODES and any(
            server.host.startswith(("/", "@")) for server in servers
        ):
            raise ValueError(
                f"sslmode '{sslmode}' cannot be used with a Unix socket; "
                "libpq does not encrypt socket connections"
            )

    sslrootcert = None
    if "sslrootcert" in config:
        sslrootcert = config["sslrootcert"]
        if not isinstance(sslrootcert, str) or not sslrootcert.strip():
            raise ValueError("Field 'sslrootcert' must be a non-empty path or 'system'")
        # Weaker modes skip verification, "require" does so when the file is missing.
        if sslmode not in ("verify-ca", "verify-full"):
            raise ValueError("'sslrootcert' requires sslmode 'verify-ca' or 'verify-full'")
        if sslrootcert == "system":
            if sslmode != "verify-full":
                raise ValueError("sslrootcert 'system' requires sslmode 'verify-full'")
            if implementation == "python":
                # Its bundled OpenSSL looks for the roots under /tmp, where they
                # are missing and any local user could supply them.
                raise ValueError(
                    "sslrootcert 'system' requires implementation 'cli'; for 'python' "
                    "give the path of a CA file, such as /etc/ssl/cert.pem or "
                    "/etc/ssl/certs/ca-certificates.crt"
                )
        else:
            sslrootcert = os.path.expanduser(sslrootcert)
    return sslmode, sslrootcert


@dataclass
class Server:
    """Database server configuration"""

    host: str
    port: int

    def __post_init__(self) -> None:
        if not isinstance(self.host, str) or not self.host.strip():
            raise ValueError("Server field 'host' must be a non-empty string")
        if self.host.startswith("[") and self.host.endswith("]"):
            self.host = str(IPv6Address(self.host[1:-1]))
        elif ":" in self.host:
            self.host = str(IPv6Address(self.host))
        if isinstance(self.port, bool) or not isinstance(self.port, int):
            raise ValueError("Server port must be an integer")
        if not 1 <= self.port <= 65535:
            raise ValueError("Server port must be between 1-65535")

    @classmethod
    def from_dict(
        cls, data: Any, db_type: str = "", implementation: str = "cli"
    ) -> "Server":
        """
        Create Server from dict or string with validation.

        Args:
            data: Either a dict {"host": "...", "port": ...} or string "host:port" or "host"
            db_type: Database type for default port selection
            implementation: Implementation mode for default port selection
        """
        if isinstance(data, dict):
            if "host" not in data:
                raise ValueError("Server configuration missing required field 'host'")
            if "port" not in data:
                raise ValueError("Server configuration missing required field 'port'")
            host = data["host"]
            if not isinstance(host, str) or not host.strip():
                raise ValueError("Server field 'host' must be a non-empty string")
            return cls(host=host, port=data["port"])

        # Handle string format: "host:port" or "host"
        if isinstance(data, str):
            host = data
            port = None
            if data.startswith("["):
                address, closing, tail = data.partition("]")
                if not closing or (tail and not tail.startswith(":")):
                    raise ValueError(f"Invalid bracketed server address: {data}")
                host = address[1:]
                IPv6Address(host)
                if tail:
                    port = int(tail[1:])
            elif data.count(":") > 1:
                IPv6Address(data)
                # Some literals also parse as the legacy unbracketed host:port
                # form. Never silently choose a different destination.
                prefix, _, suffix = data.rpartition(":")
                if suffix.isdecimal():
                    try:
                        IPv6Address(prefix)
                    except ValueError:
                        pass
                    else:
                        raise ValueError(
                            f"Ambiguous IPv6 endpoint '{data}'; use [address] for the default port, "
                            "[address]:port for an explicit port, or a host/port mapping"
                        )
            elif ":" in data:
                host, port_str = data.rsplit(":", 1)
                port = int(port_str)
            if port is None:
                if db_type == "postgresql":
                    port = 5432
                elif db_type == "clickhouse":
                    port = 9000 if implementation == "cli" else 8123
                else:
                    raise ValueError(
                        f"Cannot determine default port for server '{data}' without database type"
                    )
            return cls(host=host, port=port)

        raise ValueError(f"Invalid server format: {data}. Must be dict or string")


@dataclass
class SSHTunnelConfig:
    """SSH tunnel configuration with validation."""

    host: str
    # None leaves these values to OpenSSH's configuration and defaults.
    port: int | None = None
    user: str | None = None
    private_key: str | None = None
    password: str | None = None
    ssh_timeout: int | None = None
    # OpenSSH StrictHostKeyChecking value: yes (default) requires the
    # bastion's key to be known already, accept-new records it on first use
    # and refuses a changed one, no trusts everything (legacy behaviour).
    host_key_checking: str = DEFAULT_HOST_KEY_CHECKING
    # Where known keys are read from and new ones recorded. None means the
    # SSH default, ~/.ssh/known_hosts.
    known_hosts_file: str | None = None

    def __post_init__(self):
        """Validate SSH tunnel configuration."""
        for name in ("host", "user"):
            value = getattr(self, name)
            if name == "user" and value is None:
                continue
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"SSH tunnel '{name}' must be a non-empty string")
        if self.port is not None and (
            isinstance(self.port, bool) or not isinstance(self.port, int) or not 1 <= self.port <= 65535
        ):
            raise ValueError("SSH tunnel port must be an integer between 1-65535")
        # When neither private_key nor password is supplied, fall back to
        # agent-loaded identities. This supports setups like Skotty where
        # short-lived certs live only in ssh-agent.
        if self.ssh_timeout is not None and self.ssh_timeout <= 0:
            raise ValueError("SSH tunnel timeout must be a positive integer")
        if self.host_key_checking not in HOST_KEY_CHECKING_VALUES:
            raise ValueError(
                "SSH tunnel 'host_key_checking' must be one of "
                + ", ".join(HOST_KEY_CHECKING_VALUES)
            )

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Optional["SSHTunnelConfig"]:
        """Create SSHTunnelConfig from dict with validation."""
        for field in ("password_env", "ssh_password"):
            if field in data:
                raise ValueError(
                    f"Field '{field}' is no longer supported; put the SSH password in 'password'"
                )
        if not data.get("enabled", True):
            return None

        # Required fields
        if "host" not in data:
            raise ValueError("SSH tunnel configuration missing required field 'host'")

        password = data.get("password")

        # Expand private key path if present
        private_key = data.get("private_key")
        if private_key:
            private_key = os.path.expanduser(private_key)

        # Optional SSH timeout override
        ssh_timeout = data.get("ssh_timeout")
        if ssh_timeout is not None:
            try:
                ssh_timeout = int(ssh_timeout)
            except (TypeError, ValueError):
                raise ValueError("SSH tunnel timeout must be an integer value")

        host_key_checking = data.get("host_key_checking", DEFAULT_HOST_KEY_CHECKING)
        if not isinstance(host_key_checking, str):
            raise ValueError(
                "SSH tunnel 'host_key_checking' must be one of "
                + ", ".join(HOST_KEY_CHECKING_VALUES)
            )

        known_hosts_file = data.get("known_hosts_file")
        if known_hosts_file is not None:
            if not isinstance(known_hosts_file, str) or not known_hosts_file.strip():
                raise ValueError(
                    "SSH tunnel 'known_hosts_file' must be a non-empty path"
                )
            known_hosts_file = os.path.expanduser(known_hosts_file)

        return cls(
            host=data["host"],
            port=data.get("port"),
            user=data.get("user"),
            private_key=private_key,
            password=password,
            ssh_timeout=ssh_timeout,
            host_key_checking=host_key_checking,
            known_hosts_file=known_hosts_file,
        )


class Connection:
    """
    Validated database connection configuration.

    This class loads and validates all connection parameters,
    including validation of inline passwords.
    """

    def __init__(self, config: dict[str, Any]):
        """
        Initialize and validate connection configuration.

        Args:
            config: Raw configuration dict from YAML

        Raises:
            ValueError: If configuration is invalid or incomplete
        """
        # Required fields
        if "connection_name" not in config:
            raise ValueError(
                "Connection configuration missing required field 'connection_name'"
            )
        if "type" not in config:
            raise ValueError("Connection configuration missing required field 'type'")
        if "servers" not in config or not config["servers"]:
            raise ValueError(
                "Connection configuration missing required field 'servers' (must be non-empty list)"
            )
        if not isinstance(config["servers"], list):
            raise ValueError("Field 'servers' must be a non-empty list")
        if (
            "db" not in config
            and "default_database" not in config
            and "allowed_databases" not in config
            and "databases" not in config
        ):
            raise ValueError(
                "Connection configuration missing required field 'db' or 'allowed_databases'"
            )
        if "username" not in config:
            raise ValueError(
                "Connection configuration missing required field 'username'"
            )

        for field_name in ("connection_name", "username"):
            value = config[field_name]
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"Field '{field_name}' must be a non-empty string")

        # Validate type
        db_type = config["type"]
        if db_type not in ("postgresql", "clickhouse"):
            raise ValueError(
                f"Invalid database type: '{db_type}'. Must be 'postgresql' or 'clickhouse'"
            )

        # Validate implementation
        implementation = config.get("implementation", DEFAULT_IMPLEMENTATION)
        if implementation not in ("python", "cli"):
            raise ValueError(
                f"Invalid implementation: '{implementation}'. Must be 'python' or 'cli'"
            )

        if "password_env" in config:
            raise ValueError(
                "Field 'password_env' is no longer supported; put the database password in 'password'"
            )
        if "max_result_bytes" in config:
            raise ValueError(
                "Field 'max_result_bytes' is no longer supported; successful query results are now written to managed files. "
                "Use 'max_result_file_bytes' to limit the size of a result file"
            )

        password = config.get("password", "")

        # Parse database allowlist/defaults
        if "allowed_databases" in config and "databases" in config:
            raise ValueError("Use only one of 'allowed_databases' or 'databases'")

        default_db = config.get("default_database")
        db_field = config.get("db")
        if db_field is not None and not isinstance(db_field, str):
            raise ValueError("Field 'db' must be a string database name")
        if default_db is not None and not isinstance(default_db, str):
            raise ValueError("Field 'default_database' must be a string database name")

        allowed_raw = config.get("allowed_databases", config.get("databases"))
        allowed_databases = (
            _normalize_database_list(allowed_raw, "allowed_databases")
            if allowed_raw is not None
            else []
        )

        if db_field and default_db and db_field.strip() != default_db.strip():
            raise ValueError(
                "'db' and 'default_database' must match when both are provided"
            )

        if default_db is None:
            if db_field:
                default_db = db_field
            elif allowed_databases:
                default_db = allowed_databases[0]
        default_db = (default_db or "").strip()

        if not default_db:
            raise ValueError(
                "Connection configuration missing required field 'db' or 'default_database'"
            )

        if not allowed_databases:
            allowed_databases = [default_db]
        elif default_db not in allowed_databases:
            raise ValueError(
                "'default_database' must be included in 'allowed_databases'"
            )

        # Parse servers
        servers = []
        for idx, server_data in enumerate(config["servers"]):
            try:
                servers.append(Server.from_dict(server_data, db_type, implementation))
            except ValueError as e:
                raise ValueError(f"Server #{idx+1}: {e}")

        # Parse SSH tunnel if present
        ssh_tunnel = None
        if "ssh_tunnel" in config and config["ssh_tunnel"] is not None:
            ssh_config_data = dict(config["ssh_tunnel"])

            try:
                ssh_tunnel = SSHTunnelConfig.from_dict(ssh_config_data)
            except ValueError as e:
                raise ValueError(f"SSH tunnel configuration error: {e}")

        # Store validated values
        self._name = config["connection_name"]
        self._db_type = db_type
        self._servers = servers
        self._database = default_db
        self._default_database_inferred = not bool(config.get("default_database") or db_field)
        self._allowed_databases = allowed_databases
        self._username = config["username"]
        self._password = password
        self._implementation = implementation
        self._ssh_tunnel = ssh_tunnel
        self._query_timeout = _normalize_positive_timeout(
            config.get("query_timeout", DEFAULT_QUERY_TIMEOUT),
            "query_timeout",
        )
        self._connection_timeout = _normalize_connection_timeout(
            config.get("connection_timeout", DEFAULT_CONNECTION_TIMEOUT),
            db_type,
        )
        self._max_result_file_bytes = _normalize_max_result_file_bytes(
            config.get("max_result_file_bytes", DEFAULT_MAX_RESULT_FILE_BYTES)
        )
        self._sslmode, self._sslrootcert = _normalize_tls(
            config, db_type, implementation, servers
        )
        description = config.get("description")
        if description is None:
            description = ""
        if not isinstance(description, str):
            raise ValueError("Field 'description' must be a string")
        self._description = description
        self._allowed_functions = _normalize_function_list(
            config.get("allowed_functions"), db_type
        )

    @property
    def name(self) -> str:
        """Connection name (unique identifier)"""
        return self._name

    @property
    def db_type(self) -> str:
        """Database type: 'postgresql' or 'clickhouse'"""
        return self._db_type

    @property
    def servers(self) -> list[Server]:
        """List of database servers"""
        return self._servers

    @property
    def database(self) -> str:
        """Default database name"""
        return self._database

    @property
    def default_database_inferred(self) -> bool:
        """Whether the first allowlisted database supplied the default."""
        return self._default_database_inferred

    @property
    def allowed_databases(self) -> list[str]:
        """Allowed database names for this connection"""
        return list(self._allowed_databases)

    @property
    def allowed_functions(self) -> list[str]:
        """Extra PostgreSQL functions the read-only guard accepts for this connection"""
        return list(self._allowed_functions)

    def resolve_database(self, database: str | None = None) -> str:
        """Resolve and validate the database name against the allowlist."""
        if database is None:
            return self._database
        candidate = str(database).strip()
        if not candidate:
            return self._database
        if candidate not in self._allowed_databases:
            allowed = ", ".join(self._allowed_databases)
            raise ValueError(
                f"Database '{candidate}' is not allowed for connection '{self.name}'. "
                f"Allowed databases: {allowed}"
            )
        return candidate

    @property
    def username(self) -> str:
        """Database username"""
        return self._username

    @property
    def password(self) -> str:
        """Database password."""
        return self._password

    @property
    def implementation(self) -> str:
        """Implementation mode: 'python' or 'cli'"""
        return self._implementation

    @property
    def ssh_tunnel(self) -> SSHTunnelConfig | None:
        """SSH tunnel configuration (None if not configured)"""
        return self._ssh_tunnel

    @property
    def query_timeout(self) -> float:
        """Query timeout in seconds"""
        return self._query_timeout

    @property
    def connection_timeout(self) -> float:
        """Connection timeout in seconds"""
        return self._connection_timeout

    @property
    def max_result_file_bytes(self) -> int:
        """Largest result file a query may produce, in bytes"""
        return self._max_result_file_bytes

    @property
    def sslmode(self) -> str | None:
        """PostgreSQL sslmode (None leaves it to libpq's environment and default)"""
        return self._sslmode

    @property
    def sslrootcert(self) -> str | None:
        """PostgreSQL CA file, or 'system' (None leaves it to libpq)"""
        return self._sslrootcert

    @property
    def description(self) -> str:
        """Connection description (optional)"""
        return self._description

    def __repr__(self) -> str:
        return f"Connection(name={self.name!r}, type={self.db_type!r}, servers={len(self.servers)})"
