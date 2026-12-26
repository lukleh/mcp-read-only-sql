"""Size limit applied while a query result is written."""

from collections.abc import Callable
from typing import Any

from ..errors import ConnectorError


class LimitedWriter:
    """Pass output on to ``write`` until the result would exceed ``max_bytes``.

    The chunk that would cross the limit is never written, and the error stops
    the client, so a cut-off result cannot be mistaken for a complete one.
    """

    def __init__(self, write: Callable[[Any], object], max_bytes: int):
        self._write = write
        self._max_bytes = max_bytes
        self._written = 0

    def write(self, data: str | bytes) -> None:
        self._written += len(data.encode("utf-8") if isinstance(data, str) else data)
        if self._written > self._max_bytes:
            raise ConnectorError(
                f"Result is larger than max_result_file_bytes ({self._max_bytes} bytes); "
                "reading was stopped and no result was kept. Select fewer rows or "
                "columns, or raise max_result_file_bytes for this connection"
            )
        self._write(data)
