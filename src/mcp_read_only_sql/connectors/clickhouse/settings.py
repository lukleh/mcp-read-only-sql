"""Client-side ClickHouse settings, decided from ``system.settings``.

Always send readonly=1 on the actual request, even if the probe sees a
locked read-only login. The probe and query may reach different backends.
Only the timeout can be omitted for a locked setting.

A statement is never re-run with weaker settings than the ones it was first
sent with. A refusal that names one of the sent settings only forgets the
remembered decision, so the next statement reads ``system.settings`` again.
"""

from __future__ import annotations

import re
from collections.abc import Iterable

from ...errors import ConnectorError

# Sent without any client-side settings, so it reports the profile itself.
PROBE_QUERY = (
    "SELECT name, value, readonly FROM system.settings "
    "WHERE name IN ('readonly', 'max_execution_time')"
)

# Client validation, profile constraints, and server read-only mode.
_REFUSED = re.compile(
    r"Setting (\w+) (?:is (?:unknown or )?readonly|should not be changed)"
    r"|Cannot modify '(\w+)' setting in readonly mode"
)


def client_settings(query_timeout: float) -> dict[str, object]:
    """The settings the connectors want to send with each statement."""
    return {"readonly": 1, "max_execution_time": query_timeout}


def decide_client_settings(
    rows: Iterable[Iterable[object]], query_timeout: float
) -> dict[str, object]:
    """The settings to send, from ``PROBE_QUERY``'s rows (name, value, readonly).

    A profile locked to any other mode cannot meet this policy.
    """
    facts: dict[str, tuple[str, bool]] = {}
    for row in rows:
        fields = [str(field) for field in row]
        if len(fields) >= 3:
            facts[fields[0]] = (fields[1], fields[2] == "1")
    readonly_value, readonly_locked = facts.get("readonly", ("0", False))
    _, timeout_locked = facts.get("max_execution_time", ("0", False))

    settings = client_settings(query_timeout)
    if readonly_locked and readonly_value != "1":
        raise ConnectorError(
            "ClickHouse: this login cannot be made read-only: its profile "
            f"locks readonly at {readonly_value}. Require readonly=1."
        )
    if timeout_locked:
        del settings["max_execution_time"]
    return settings


def refused_setting(message: str) -> str | None:
    """Name of the setting a read-only refusal names, or None otherwise."""
    match = _REFUSED.search(message)
    if match is None:
        return None
    return match.group(1) or match.group(2)


def refuses_sent_setting(settings: dict[str, object], message: str) -> bool:
    """Whether ``message`` refuses one of the settings the connector sent.

    False when it names a setting the connector did not send: that refusal
    came from the statement's own SETTINGS clause.
    """
    name = refused_setting(message)
    return name is not None and name in settings
