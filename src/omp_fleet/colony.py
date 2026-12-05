"""Colony identity — belonging and reporting chain for spawned sessions.

Every session spawned on a colony carries a :class:`ColonyIdentity` so it
knows who it is (name, host, role) and where its queen's brain lives. The
helpers below speak to the empire brain over its HTTP API using only the
stdlib (``urllib.request``), wrapped in :func:`asyncio.to_thread` so the
async callers never block the fleet event loop.
"""

from __future__ import annotations

import asyncio
import json
import logging
import urllib.request
from dataclasses import dataclass
from typing import Any

logger = logging.getLogger(__name__)

DEFAULT_BRAIN_URL = "http://localhost:9876"
_REQUEST_TIMEOUT = 10.0


@dataclass
class ColonyIdentity:
    """Who this session is and where it reports.

    ``name`` is the colony this session belongs to (e.g. ``echo-c1``),
    ``host_name`` the machine it runs on, ``role`` its job in the colony and
    ``brain_url`` the queen's brain it registers with and reports to.
    """

    name: str
    host_name: str = "local"
    role: str = "worker"
    brain_url: str = DEFAULT_BRAIN_URL


def _request(method: str, url: str, payload: dict[str, Any] | None = None) -> dict[str, Any]:
    """Perform a synchronous JSON request and return the decoded response."""
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    req.add_header("Accept", "application/json")
    if data is not None:
        req.add_header("Content-Type", "application/json")
    with urllib.request.urlopen(req, timeout=_REQUEST_TIMEOUT) as resp:
        body = resp.read().decode("utf-8")
    return json.loads(body) if body else {}


def _base(brain_url: str) -> str:
    return brain_url.rstrip("/")


async def register_with_brain(
    brain_url: str,
    agent_name: str,
    colony: str | ColonyIdentity,
) -> dict[str, Any]:
    """Register ``agent_name`` as a member of ``colony`` with the brain.

    POSTs to ``{brain_url}/brain/register``. Accepts either a colony name or
    a full :class:`ColonyIdentity` so callers can forward their identity.
    """
    if isinstance(colony, ColonyIdentity):
        payload: dict[str, Any] = {
            "agent_name": agent_name,
            "colony": colony.name,
            "host_name": colony.host_name,
            "role": colony.role,
        }
    else:
        payload = {"agent_name": agent_name, "colony": colony}
    url = f"{_base(brain_url)}/brain/register"
    return await asyncio.to_thread(_request, "POST", url, payload)


async def report_to_brain(
    brain_url: str,
    agent_name: str,
    goal_id: str | None,
    type: str,
    path: str,
    summary: str = "",
) -> dict[str, Any]:
    """Report an artifact produced by ``agent_name`` to the brain.

    POSTs to ``{brain_url}/brain/report``.
    """
    payload = {
        "agent_name": agent_name,
        "goal_id": goal_id,
        "type": type,
        "path": path,
        "summary": summary,
    }
    url = f"{_base(brain_url)}/brain/report"
    return await asyncio.to_thread(_request, "POST", url, payload)


async def get_context_from_brain(brain_url: str, agent_name: str) -> dict[str, Any]:
    """Fetch the context the brain holds for ``agent_name``.

    GETs ``{brain_url}/brain/context/{agent_name}``.
    """
    url = f"{_base(brain_url)}/brain/context/{agent_name}"
    return await asyncio.to_thread(_request, "GET", url)


async def set_context_in_brain(
    brain_url: str,
    agent_name: str,
    key: str,
    value: Any,
) -> dict[str, Any]:
    """Store a key/value in the brain's context for ``agent_name``.

    PUTs to ``{brain_url}/brain/context/{agent_name}``.
    """
    payload = {"key": key, "value": value}
    url = f"{_base(brain_url)}/brain/context/{agent_name}"
    return await asyncio.to_thread(_request, "PUT", url, payload)
