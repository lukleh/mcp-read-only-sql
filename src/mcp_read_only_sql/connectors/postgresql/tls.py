"""TLS parameters shared by both PostgreSQL connectors."""

from ...config import Connection
from ...config.connection import ENCRYPTED_SSLMODES


def libpq_tls_parameters(
    connection: Connection, server_host: str, *, tunnelled: bool
) -> dict[str, str]:
    """libpq parameters for the configured ``sslmode``; empty when it is unset.

    They belong in the connection string: a libpq service file overrides
    environment variables such as PGSSLMODE.
    """
    if connection.sslmode is None:
        return {}
    parameters = {"sslmode": connection.sslmode}
    if connection.sslrootcert is not None:
        parameters["sslrootcert"] = connection.sslrootcert
    if connection.sslmode in ENCRYPTED_SSLMODES:
        # libpq otherwise prefers GSSAPI encryption and then ignores sslmode.
        parameters["gssencmode"] = "disable"
    if tunnelled:
        # Connect to the local end of the tunnel, but check the certificate
        # against the database's own name.
        parameters["host"] = server_host
        parameters["hostaddr"] = "127.0.0.1"
    return parameters
