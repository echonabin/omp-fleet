"""omp ``task`` extension — remote colony delegation for subagents.

This extension shadows omp's built-in ``task`` tool. Tasks carrying a
``colony`` field are routed to a remote worker colony through the fleet's
:class:`~omp_fleet.fleet_manager.FleetManager` (which drives the remote omp
over :class:`~omp_fleet.omprpc.SshRpcClient`). Tasks without a ``colony``
fall back to the native ``task`` tool via ``ctx.invokeTool``.

The owning process injects the live fleet manager once at startup::

    from omp_fleet.task_extension import init_fleet, create_extension
    init_fleet(fleet)

``create_extension(pi)`` returns the tool definition to register.
"""

from __future__ import annotations

import asyncio
import logging

import uuid
from typing import Any, Awaitable

logger = logging.getLogger(__name__)

# ── Fleet manager singleton ───────────────────────────────

_fleet_manager: Any | None = None


def init_fleet(fleet: Any) -> None:
    """Bind the process-wide :class:`FleetManager` used by the task tool."""
    global _fleet_manager
    _fleet_manager = fleet


def get_fleet() -> Any | None:
    """Return the bound fleet manager, or ``None`` when not initialized."""
    return _fleet_manager


# ── Tool schema ───────────────────────────────────────────
# Dict form (Zod-compatible): omp's schema builder accepts this shape.
# Mirrors the native ``task`` tool and adds the ``colony`` field.

TASK_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "context": {
            "type": "string",
            "description": (
                "Short context shared by every task in this call, e.g. the "
                "overall goal or the files involved."
            ),
        },
        "tasks": {
            "type": "array",
            "description": "One or more subagent tasks to run.",
            "items": {
                "type": "object",
                "properties": {
                    "agent": {
                        "type": "string",
                        "description": "Agent type to run the task (e.g. 'task', 'explore').",
                    },
                    "task": {
                        "type": "string",
                        "description": "The instruction for the subagent.",
                    },
                    "solutionSpace": {
                        "type": "string",
                        "description": (
                            "Where the work may happen, e.g. a repo, module or "
                            "directory the subagent should stay within."
                        ),
                    },
                    "colony": {
                        "type": "string",
                        "description": (
                            "Remote worker colony (fleet host) to run this task "
                            "on. When omitted the task runs locally through the "
                            "native task tool."
                        ),
                    },
                },
                "required": ["task"],
            },
        },
    },
    "required": ["tasks"],
}

_TASK_DESCRIPTION = (
    "Delegate work to subagents. Each task runs as its own agent and returns a "
    "result. Tasks that set a `colony` are dispatched to that remote worker "
    "colony through the fleet; the rest run locally. Use `colony` to fan work "
    "out across machines."
)


# ── Param helpers ─────────────────────────────────────────


def _field(obj: Any, name: str, default: Any = None) -> Any:
    """Read a field from a dict-or-object task item."""
    if isinstance(obj, dict):
        return obj.get(name, default)
    return getattr(obj, name, default)


def _tasks_of(params: Any) -> list[Any]:
    tasks = _field(params, "tasks")
    return list(tasks) if tasks else []


async def _emit(on_update: Any, payload: dict[str, Any]) -> None:
    """Forward a progress payload, tolerating sync or async callbacks."""
    if on_update is None:
        return
    try:
        result = on_update(payload)
        if isinstance(result, Awaitable):
            await result
    except Exception:  # progress must never break the task
        logger.debug("onUpdate callback failed", exc_info=True)


def _cancelled(signal: Any) -> bool:
    return signal is not None and getattr(signal, "aborted", False)


# ── Result extraction ─────────────────────────────────────


async def _session_text(session: Any) -> str:
    """Return the last assistant text produced by a settled session."""
    try:
        messages = await session.get_messages()
    except Exception:
        return ""
    for msg in reversed(messages):
        if msg.get("role") != "assistant":
            continue
        for block in msg.get("content", []):
            if block.get("type") == "text" and block.get("text"):
                return block["text"]
    return ""


async def _wait_for_settle(
    session: Any, timeout: float, signal: Any
) -> str:
    """Wait until a session finishes its current turn.

    The initial prompt is delivered by ``fleet.spawn``; this waits for that
    turn to settle rather than re-sending it. Returns a status string.
    """
    loop = asyncio.get_event_loop()
    deadline = loop.time() + timeout
    while True:
        if _cancelled(signal):
            raise asyncio.CancelledError()
        status = getattr(getattr(session, "info", None), "status", "idle")
        if status in ("idle", "done", "error", "killed"):
            return "error" if status == "error" else "completed"
        if loop.time() >= deadline:
            return "timeout"
        await asyncio.sleep(1.0)


# ── Remote path ───────────────────────────────────────────


async def _run_remote_task(
    task: Any,
    on_update: Any,
    signal: Any,
    timeout: float = 600.0,
) -> dict[str, Any]:
    """Spawn one task on its colony and wait for the result."""
    fleet = get_fleet()
    colony = _field(task, "colony")
    agent = _field(task, "agent", "task") or "task"
    task_text = _field(task, "task", "") or ""
    solution_space = _field(task, "solutionSpace")

    entry: dict[str, Any] = {
        "agent": agent,
        "colony": colony,
        "task": task_text,
        "solutionSpace": solution_space,
    }

    if fleet is None:
        entry.update(status="error", error="fleet manager not initialized")
        return entry

    name = f"task-{colony}-{uuid.uuid4().hex[:8]}"
    await _emit(on_update, {"type": "remote_start", "session": name, "colony": colony, "agent": agent})

    try:
        spawn = await fleet.spawn(
            name=name,
            role="worker",
            task=task_text,
            host=colony,
        )
    except Exception as exc:  # spawn must not abort the whole batch
        logger.exception("Remote spawn failed for colony %s", colony)
        entry.update(status="error", error=str(exc), session=name)
        return entry

    if getattr(spawn, "status", None) == "error":
        entry.update(status="error", error=getattr(spawn, "error", None), session=name)
        return entry

    session = fleet.get_session(name)
    if session is None:
        entry.update(status="error", error="session vanished after spawn", session=name)
        return entry

    entry["session"] = name
    entry["session_id"] = getattr(spawn, "session_id", None)

    try:
        status = await _wait_for_settle(session, timeout, signal)
    except asyncio.CancelledError:
        entry.update(status="aborted")
        raise

    entry["status"] = status
    if status == "completed":
        entry["result"] = await _session_text(session)
    elif status == "timeout":
        entry["error"] = f"timed out after {timeout:.0f}s"

    await _emit(
        on_update,
        {"type": "remote_end", "session": name, "colony": colony, "status": entry["status"]},
    )
    return entry


async def _run_remote(
    tasks: list[Any], on_update: Any, signal: Any
) -> list[dict[str, Any]]:
    """Fan remote tasks out across their colonies concurrently."""
    return list(
        await asyncio.gather(
            *(_run_remote_task(t, on_update, signal) for t in tasks)
        )
    )


# ── Local fallback / merge ────────────────────────────────


async def _invoke_native(ctx: Any, context: Any, tasks: list[Any]) -> Any:
    """Call the native ``task`` tool, tolerating a sync or async host API."""
    native = ctx.invokeTool({"context": context, "tasks": tasks})
    if isinstance(native, Awaitable):
        native = await native
    return native


async def _run_local(ctx: Any, context: Any, tasks: list[Any]) -> list[Any]:
    """Invoke the native ``task`` tool for the local-only items."""
    return _native_results(await _invoke_native(ctx, context, tasks))


def _native_results(result: Any) -> list[Any]:
    """Normalize a native task result into a flat list of entries."""
    if isinstance(result, dict) and isinstance(result.get("results"), list):
        return list(result["results"])
    if result is None:
        return []
    return [result]


# ── Extension factory ─────────────────────────────────────


def create_extension(pi: Any) -> dict[str, Any]:
    """Build the ``task`` tool definition that shadows omp's built-in."""

    async def execute(
        tool_call_id: str,
        params: Any,
        on_update: Any,
        ctx: Any,
        signal: Any,
    ) -> dict[str, Any]:
        tasks = _tasks_of(params)
        context = _field(params, "context", "")

        local_tasks = [t for t in tasks if not _field(t, "colony")]
        remote_tasks = [t for t in tasks if _field(t, "colony")]

        # Pure-local: delegate straight to the native task tool.
        if not remote_tasks:
            return await _invoke_native(ctx, context, local_tasks)

        # Pure-remote: no native invocation needed.
        if not local_tasks:
            remote = await _run_remote(remote_tasks, on_update, signal)
            return {"results": remote}

        # Mixed: run both paths concurrently.
        local_coro = _run_local(ctx, context, local_tasks)
        remote_coro = _run_remote(remote_tasks, on_update, signal)
        local_results, remote_results = await asyncio.gather(local_coro, remote_coro)
        return {"results": remote_results + local_results}

    return {
        "name": "task",
        "description": _TASK_DESCRIPTION,
        "parameters": TASK_SCHEMA,
        "execute": execute,
    }


# "default export" for hosts that read a module-level factory.
default = create_extension
