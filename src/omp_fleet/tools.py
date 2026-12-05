"""MCP tool implementations for omp-fleet.

Each function is an async handler that takes (arguments, request_id) and returns a dict.
Registered as MCP tools in the McpServer.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from typing import Any

from .fleet_manager import FleetManager, PipelineStep

# ── Tool schemas ──────────────────────────────────────────

SPAWN_SCHEMA = {
    "type": "object",
    "properties": {
        "name": {"type": "string", "description": "Unique name for this agent session"},
        "role": {"type": "string", "description": "Role for the agent (architect, backend-dev, frontend-dev, reviewer, optimizer)"},
        "task": {"type": "string", "description": "Initial task/prompt for the agent"},
        "model": {"type": "string", "description": "Model preset key (architect, worker, fast). Defaults to role default."},
        "thinking": {"type": "string", "description": "Thinking level override (off, minimal, low, medium, high, xhigh, max)"},
        "cwd": {"type": "string", "description": "Working directory for the session"},
        "host": {"type": "string", "description": "Target host for swarm deployment (default: auto-select least-loaded)"},
        "system_prompt": {"type": "string", "description": "Additional system prompt context"},
    },
    "required": ["name", "task"],
}

STATUS_SCHEMA = {
    "type": "object",
    "properties": {
        "name": {"type": "string", "description": "Session name (omit for all sessions)"},
    },
}

RESULT_SCHEMA = {
    "type": "object",
    "properties": {
        "name": {"type": "string", "description": "Session name"},
        "include_messages": {"type": "boolean", "description": "Include full message history"},
    },
    "required": ["name"],
}

STEER_SCHEMA = {
    "type": "object",
    "properties": {
        "name": {"type": "string", "description": "Session name"},
        "message": {"type": "string", "description": "Steering message to inject"},
    },
    "required": ["name", "message"],
}

KILL_SCHEMA = {
    "type": "object",
    "properties": {
        "name": {"type": "string", "description": "Session name to kill"},
    },
    "required": ["name"],
}

LIST_SCHEMA = {
    "type": "object",
    "properties": {},
}

PARALLEL_SCHEMA = {
    "type": "object",
    "properties": {
        "tasks": {
            "type": "array",
            "description": "List of tasks to spawn in parallel",
            "items": {
                "type": "object",
                "properties": {
                    "name": {"type": "string"},
                    "role": {"type": "string"},
                    "task": {"type": "string"},
                    "model": {"type": "string"},
                    "thinking": {"type": "string"},
                },
                "required": ["name", "task"],
            },
        },
        "wait_all": {"type": "boolean", "description": "Wait for all tasks to complete (default true)"},
        "timeout_seconds": {"type": "number", "description": "Max wait time in seconds (default 600)"},
    },
    "required": ["tasks"],
}

PIPELINE_SCHEMA = {
    "type": "object",
    "properties": {
        "steps": {
            "type": "array",
            "description": "Pipeline steps in dependency order",
            "items": {
                "type": "object",
                "properties": {
                    "name": {"type": "string", "description": "Step name (use ${name} in later steps to reference output)"},
                    "role": {"type": "string"},
                    "task": {"type": "string", "description": "Task. Use ${step_name} to reference previous step outputs."},
                    "model": {"type": "string"},
                    "depends_on": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": "Names of steps this depends on",
                    },
                },
                "required": ["name", "role", "task"],
            },
        },
        "timeout_seconds": {"type": "number", "description": "Max total time (default 1200)"},
    },
    "required": ["steps"],
}

REVIEW_SCHEMA = {
    "type": "object",
    "properties": {
        "producer_name": {"type": "string", "description": "Name for the producer agent"},
        "producer_role": {"type": "string", "description": "Role for the producer"},
        "producer_task": {"type": "string", "description": "Task for the producer"},
        "reviewer_name": {"type": "string", "description": "Name for the reviewer agent"},
        "reviewer_role": {"type": "string", "description": "Role for reviewer (default: reviewer)"},
        "max_iterations": {"type": "integer", "description": "Max review iterations (default 3)"},
    },
    "required": ["producer_name", "producer_role", "producer_task", "reviewer_name"],
}

MESSAGE_SCHEMA = {
    "type": "object",
    "properties": {
        "from_agent": {"type": "string", "description": "Sending agent name"},
        "to_agent": {"type": "string", "description": "Receiving agent name (omit for broadcast)"},
        "message": {"type": "string", "description": "Message content"},
    },
    "required": ["from_agent", "message"],
}

SYNC_PUSH_SCHEMA = {
    "type": "object",
    "properties": {
        "name": {"type": "string", "description": "Session name to push files to"},
        "paths": {
            "type": "array",
            "items": {"type": "string"},
            "description": "File/directory paths to push (relative to orchestrator cwd)",
        },
        "exclude": {
            "type": "array",
            "items": {"type": "string"},
            "description": "Glob patterns to exclude",
        },
    },
    "required": ["name", "paths"],
}

SYNC_PULL_SCHEMA = {
    "type": "object",
    "properties": {
        "name": {"type": "string", "description": "Session name to pull files from"},
        "paths": {
            "type": "array",
            "items": {"type": "string"},
            "description": "Paths to pull from the session workspace",
        },
        "dest": {"type": "string", "description": "Local destination directory"},
    },
    "required": ["name", "paths"],
}

HOSTS_SCHEMA = {
    "type": "object",
    "properties": {},
}

SWARM_STATUS_SCHEMA = {
    "type": "object",
    "properties": {},
}

AUDIT_SCHEMA = {
    "type": "object",
    "properties": {
        "host": {"type": "string", "description": "Filter sessions by host name"},
        "status": {"type": "string", "description": "Filter by status (running, idle, done, error, failed)"},
        "limit": {"type": "integer", "description": "Max sessions to return (default 50, 0 = all)"},
        "days": {"type": "number", "description": "Only include sessions started within the last N days"},
    },
}

BRAIN_GOAL_SCHEMA = {
    "type": "object",
    "properties": {
        "action": {"type": "string", "enum": ["set", "list", "update"], "description": "Action to perform (default: list)"},
        "title": {"type": "string", "description": "Goal title (action=set)"},
        "description": {"type": "string", "description": "Goal description (action=set)"},
        "goal_id": {"type": "string", "description": "Goal id to update (action=update)"},
        "status": {"type": "string", "description": "New status, e.g. active, done, cancelled (action=update)"},
    },
    "required": ["action"],
}

BRAIN_CONTEXT_SCHEMA = {
    "type": "object",
    "properties": {
        "action": {"type": "string", "enum": ["get", "set", "search"], "description": "Action to perform (default: get)"},
        "agent_name": {"type": "string", "description": "Agent whose context to read or write"},
        "key": {"type": "string", "description": "Context key to set (action=set)"},
        "value": {"description": "Context value to store; objects/arrays are JSON-encoded (action=set)"},
        "query": {"type": "string", "description": "Semantic query text for memories (action=search)"},
        "limit": {"type": "integer", "description": "Max memories to return (action=search, default 10)"},
    },
    "required": ["action", "agent_name"],
}

BRAIN_SUMMARY_SCHEMA = {
    "type": "object",
    "properties": {},
}

# ── Tool factory ──────────────────────────────────────────

def register_all_tools(server, fleet: FleetManager) -> None:
    """Register all fleet tools on the MCP server."""

    # Import here to avoid circular imports
    from .mcp_server import ToolDef

    server.register_tool(ToolDef(
        name="fleet_spawn",
        description="Spawn a new agent session with a specific role and task. "
                    "Roles: architect, backend-dev, frontend-dev, reviewer, optimizer. "
                    "The agent runs independently and can be monitored with fleet_status.",
        input_schema=SPAWN_SCHEMA,
        handler=lambda args, rid: _spawn(fleet, args),
    ))

    server.register_tool(ToolDef(
        name="fleet_status",
        description="Get status of one or all managed agent sessions. "
                    "Shows status (idle/running/done/error), model, activity, message count.",
        input_schema=STATUS_SCHEMA,
        handler=lambda args, rid: _status(fleet, args),
    ))

    server.register_tool(ToolDef(
        name="fleet_result",
        description="Get the result/output from a completed or running session. "
                    "Returns the last assistant message and session metadata.",
        input_schema=RESULT_SCHEMA,
        handler=lambda args, rid: _result(fleet, args),
    ))

    server.register_tool(ToolDef(
        name="fleet_steer",
        description="Send a steering message to a running agent. "
                    "The message is injected into the agent's current turn.",
        input_schema=STEER_SCHEMA,
        handler=lambda args, rid: _steer(fleet, args),
    ))

    server.register_tool(ToolDef(
        name="fleet_kill",
        description="Kill and remove a managed agent session.",
        input_schema=KILL_SCHEMA,
        handler=lambda args, rid: _kill(fleet, args),
    ))

    server.register_tool(ToolDef(
        name="fleet_list",
        description="List all managed agent sessions and their current status.",
        input_schema=LIST_SCHEMA,
        handler=lambda args, rid: _list_sessions(fleet, args),
    ))

    server.register_tool(ToolDef(
        name="fleet_spawn_parallel",
        description="Spawn multiple agents in parallel and wait for all to complete. "
                    "Each task runs independently. Results are collected when all finish.",
        input_schema=PARALLEL_SCHEMA,
        handler=lambda args, rid: _spawn_parallel(fleet, args),
    ))

    server.register_tool(ToolDef(
        name="fleet_pipeline",
        description="Run a pipeline of tasks where each step receives the output of "
                    "previous steps. Use ${step_name} in task strings to reference "
                    "dependency outputs. Steps execute in dependency order.",
        input_schema=PIPELINE_SCHEMA,
        handler=lambda args, rid: _pipeline(fleet, args),
    ))

    server.register_tool(ToolDef(
        name="fleet_review",
        description="Run a producer→reviewer loop. The producer creates output, "
                    "the reviewer critiques it, and the producer iterates until approved "
                    "or max iterations reached.",
        input_schema=REVIEW_SCHEMA,
        handler=lambda args, rid: _review(fleet, args),
    ))

    server.register_tool(ToolDef(
        name="fleet_message",
        description="Send a message from one agent to another (or broadcast to all). "
                    "The receiving agent will see the message as inter-agent communication.",
        input_schema=MESSAGE_SCHEMA,
        handler=lambda args, rid: _message(fleet, args),
    ))

    server.register_tool(ToolDef(
        name="fleet_sync_push",
        description="Push files from the orchestrator's working directory to an agent session's workspace. "
                    "Use this to share code, specs, or context with spawned agents. "
                    "Excludes .git, node_modules, and __pycache__ by default.",
        input_schema=SYNC_PUSH_SCHEMA,
        handler=lambda args, rid: _sync_push(fleet, args),
    ))

    server.register_tool(ToolDef(
        name="fleet_sync_pull",
        description="Pull files from an agent session's workspace back to the orchestrator. "
                    "Use this to collect results, generated code, or artifacts.",
        input_schema=SYNC_PULL_SCHEMA,
        handler=lambda args, rid: _sync_pull(fleet, args),
    ))

    server.register_tool(ToolDef(
        name="fleet_hosts",
        description="List all configured hosts (swarm nodes) with their transport type, "
                    "current session count, max capacity, and load percentage. "
                    "Use this to see where agents can be deployed.",
        input_schema=HOSTS_SCHEMA,
        handler=lambda args, rid: _list_hosts(fleet, args),
    ))

    server.register_tool(ToolDef(
        name="fleet_audit",
        description="Query the persistent session registry (audit trail). "
                    "Filter by host, status, and recency; results are newest-first.",
        input_schema=AUDIT_SCHEMA,
        handler=lambda args, rid: _audit(fleet, args),
    ))

    server.register_tool(ToolDef(
        name="fleet_brain_goal",
        description="Set, list, or update empire goals in the shared brain. "
                    "action=set creates a goal from title/description; action=list "
                    "returns active goals; action=update changes a goal's status.",
        input_schema=BRAIN_GOAL_SCHEMA,
        handler=lambda args, rid: _brain_goal(fleet, args),
    ))

    server.register_tool(ToolDef(
        name="fleet_brain_context",
        description="Read or write an agent's key/value context in the shared brain, "
                    "or semantically search its stored memories. action=get returns "
                    "the agent's context dict; action=set upserts one key/value pair; "
                    "action=search returns memories ranked by similarity to query.",
        input_schema=BRAIN_CONTEXT_SCHEMA,
        handler=lambda args, rid: _brain_context(fleet, args),
    ))

    server.register_tool(ToolDef(
        name="fleet_brain_summary",
        description="Get the empire-wide summary from the shared brain: active goal "
                    "count, colony count, and recent activity.",
        input_schema=BRAIN_SUMMARY_SCHEMA,
        handler=lambda args, rid: _brain_summary(fleet, args),
    ))


# ── Tool handlers ─────────────────────────────────────────

async def _spawn(fleet: FleetManager, args: dict[str, Any]) -> dict[str, Any]:
    result = await fleet.spawn(
        name=args["name"],
        role=args.get("role", "worker"),
        task=args.get("task"),
        model=args.get("model"),
        thinking=args.get("thinking"),
        cwd=args.get("cwd"),
        host=args.get("host"),
        system_prompt=args.get("system_prompt"),
    )
    return {
        "session_name": result.session_name,
        "session_id": result.session_id,
        "status": result.status,
        "error": result.error,
    }


async def _status(fleet: FleetManager, args: dict[str, Any]) -> dict[str, Any]:
    name = args.get("name")
    if name:
        session = fleet.get_session(name)
        if not session:
            return {"error": f"No session named '{name}'"}
        info = session.info
        return {
            "sessions": [{
                "name": info.name,
                "status": info.status,
                "role": info.role,
                "model": info.model,
                "session_id": info.session_id,
                "activity": info.activity[-200:] if info.activity else "",
                "message_count": info.message_count,
                "pending_messages": len(info.pending_messages),
            }]
        }
    else:
        sessions = fleet.list_sessions()
        return {
            "sessions": [
                {
                    "name": s.name,
                    "status": s.status,
                    "role": s.role,
                    "model": s.model,
                    "activity": s.activity[-120:] if s.activity else "",
                    "message_count": s.message_count,
                }
                for s in sessions
            ]
        }


async def _result(fleet: FleetManager, args: dict[str, Any]) -> dict[str, Any]:
    name = args["name"]
    session = fleet.get_session(name)
    if not session:
        return {"error": f"No session named '{name}'"}

    include_messages = args.get("include_messages", False)
    state = await session.get_state()

    result: dict[str, Any] = {
        "name": name,
        "status": session.info.status,
        "model": session.info.model,
        "message_count": state.get("messageCount", session.info.message_count),
        "is_settled": state.get("isSettled", session.info.status == "idle"),
    }

    if session.info.last_error:
        result["last_error"] = session.info.last_error

    if include_messages:
        messages = await session.get_messages()
        # Summarize: return last assistant text
        for msg in reversed(messages):
            if msg.get("role") == "assistant":
                for block in msg.get("content", []):
                    if block.get("type") == "text":
                        result["last_output"] = block["text"][:3000]
                        break
                break
        result["total_messages"] = len(messages)

    return result


async def _steer(fleet: FleetManager, args: dict[str, Any]) -> dict[str, Any]:
    name = args["name"]
    message = args["message"]
    ok = await fleet.steer(name, message)
    return {"accepted": ok, "session": name}


async def _kill(fleet: FleetManager, args: dict[str, Any]) -> dict[str, Any]:
    name = args["name"]
    ok = await fleet.kill(name)
    return {"killed": ok, "session": name}


async def _list_sessions(fleet: FleetManager, args: dict[str, Any]) -> dict[str, Any]:
    sessions = fleet.list_sessions()
    return {
        "sessions": [
            {
                "name": s.name,
                "status": s.status,
                "role": s.role,
                "model": s.model,
                "activity": s.activity[-120:] if s.activity else "",
                "message_count": s.message_count,
            }
            for s in sessions
        ]
    }


async def _spawn_parallel(fleet: FleetManager, args: dict[str, Any]) -> dict[str, Any]:
    tasks = args["tasks"]
    wait_all = args.get("wait_all", True)
    timeout = args.get("timeout_seconds", 600.0)

    results = await fleet.spawn_parallel(tasks, wait_all=wait_all, timeout=timeout)
    return {"results": results}


async def _pipeline(fleet: FleetManager, args: dict[str, Any]) -> dict[str, Any]:
    steps_data = args["steps"]
    timeout = args.get("timeout_seconds", 1200.0)

    steps = [
        PipelineStep(
            name=s["name"],
            role=s["role"],
            task=s["task"],
            model=s.get("model"),
            depends_on=s.get("depends_on", []),
        )
        for s in steps_data
    ]

    results = await fleet.run_pipeline(steps, timeout=timeout)
    return {"steps": results}


async def _review(fleet: FleetManager, args: dict[str, Any]) -> dict[str, Any]:
    result = await fleet.run_review_loop(
        producer_name=args["producer_name"],
        producer_role=args["producer_role"],
        producer_task=args["producer_task"],
        reviewer_name=args["reviewer_name"],
        reviewer_role=args.get("reviewer_role", "reviewer"),
        max_iterations=args.get("max_iterations", 3),
    )
    return result


async def _message(fleet: FleetManager, args: dict[str, Any]) -> dict[str, Any]:
    from_agent = args["from_agent"]
    to_agent = args.get("to_agent")  # None = broadcast
    message = args["message"]

    if fleet._intercom:
        try:
            msg = await fleet._intercom.send(from_agent, to_agent, message)
            return {
                "delivered": True,
                "message_id": msg.id,
                "from": from_agent,
                "to": to_agent or "broadcast",
            }
        except ValueError as e:
            return {"delivered": False, "error": str(e)}
    else:
        return {"delivered": False, "error": "Intercom is disabled in config"}


async def _sync_push(fleet: FleetManager, args: dict[str, Any]) -> dict[str, Any]:
    """Push files to a session's workspace."""
    from .sync import push_files

    name = args["name"]
    paths = args["paths"]
    exclude = args.get("exclude")

    session = fleet.get_session(name)
    if not session:
        return {"error": f"No session named '{name}'"}

    result = await push_files(
        dest_dir=str(session.session_path),
        paths=paths,
        exclude=exclude,
    )
    result["session"] = name
    return result


async def _list_hosts(fleet: FleetManager, args: dict[str, Any]) -> dict[str, Any]:
    """List all configured hosts with load info."""
    hosts = fleet.get_host_status()
    return {"hosts": hosts}


def _parse_ts(value: Any) -> datetime | None:
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


async def _audit(fleet: FleetManager, args: dict[str, Any]) -> dict[str, Any]:
    """Query the swarm session registry with optional filters."""
    host = args.get("host")
    status = args.get("status")
    limit = int(args.get("limit", 50))
    days = args.get("days")

    path = getattr(getattr(fleet, "config", None), "swarm_db_path", None)
    if not path:
        return {"sessions": [], "count": 0, "error": "swarm DB not configured"}

    from .swarm_db import SwarmDB

    db = SwarmDB(path)
    db.init()
    try:
        sessions = db.get_sessions(host_name=host)
    finally:
        db.close()

    if status:
        sessions = [s for s in sessions if s.get("status") == status]
    if days:
        cutoff = datetime.now(timezone.utc) - timedelta(days=float(days))
        sessions = [
            s for s in sessions
            if (ts := _parse_ts(s.get("started_at"))) is not None and ts >= cutoff
        ]
    if limit and limit > 0:
        sessions = sessions[:limit]

    return {
        "sessions": sessions,
        "count": len(sessions),
        "filters": {"host": host, "status": status, "limit": limit, "days": days},
    }


async def _sync_pull(fleet: FleetManager, args: dict[str, Any]) -> dict[str, Any]:
    """Pull files from a session's workspace."""
    from .sync import pull_files

    name = args["name"]
    paths = args["paths"]
    dest = args.get("dest", ".")

    session = fleet.get_session(name)
    if not session:
        return {"error": f"No session named '{name}'"}

    result = await pull_files(
        src_dir=str(session.session_path),
        paths=paths,
        dest_dir=dest,
    )
    result["session"] = name
    return result


# ── Brain handlers ────────────────────────────────────────

_BRAIN_CACHE: dict[str, Any] = {}


def _get_brain(fleet: FleetManager):
    """Return a lazily-created EmpireBrain backed by the fleet's swarm DB."""
    path = getattr(getattr(fleet, "config", None), "swarm_db_path", None)
    if not path:
        raise RuntimeError("swarm DB not configured")
    key = str(path)
    brain = _BRAIN_CACHE.get(key)
    if brain is None:
        from .empire_brain import EmpireBrain

        brain = EmpireBrain(path)
        _BRAIN_CACHE[key] = brain
    return brain


async def _brain_goal(fleet: FleetManager, args: dict[str, Any]) -> dict[str, Any]:
    """Set, list, or update empire goals in the shared brain."""
    action = args.get("action", "list")
    try:
        brain = _get_brain(fleet)
    except RuntimeError as exc:
        return {"error": str(exc)}

    if action == "set":
        title = args.get("title")
        if not title:
            return {"error": "'title' is required when action='set'"}
        description = args.get("description", "")
        goal_id = brain.set_goal(title, description)
        return {
            "goal": {
                "id": goal_id,
                "title": title,
                "description": description,
                "status": "active",
            }
        }

    if action == "list":
        goals = brain.get_active_goals()
        return {"goals": goals, "count": len(goals)}

    if action == "update":
        goal_id = args.get("goal_id")
        status = args.get("status")
        if not goal_id or not status:
            return {"error": "'goal_id' and 'status' are required when action='update'"}
        brain.update_goal(goal_id, status)
        goal = next(
            (g for g in brain.get_all_goals() if g["id"] == goal_id), None
        )
        if goal is None:
            return {"error": f"No goal with id '{goal_id}'"}
        return {"goal": goal}

    return {"error": f"Unknown action '{action}'"}


async def _brain_context(fleet: FleetManager, args: dict[str, Any]) -> dict[str, Any]:
    """Read or write an agent's context in the shared brain."""
    action = args.get("action", "get")
    agent_name = args.get("agent_name")
    if not agent_name:
        return {"error": "'agent_name' is required"}
    try:
        brain = _get_brain(fleet)
    except RuntimeError as exc:
        return {"error": str(exc)}

    if action == "get":
        return brain.get_context(agent_name)

    if action == "set":
        key = args.get("key")
        if not key:
            return {"error": "'key' is required when action='set'"}
        brain.set_context(agent_name, key, args.get("value"))
        return {"ok": True}

    if action == "search":
        query = args.get("query")
        if not query:
            return {"error": "'query' is required when action='search'"}
        limit = args.get("limit", 10)
        try:
            memories = brain.recall(agent_name, query, limit=int(limit))
        except (RuntimeError, ValueError) as exc:
            return {"error": str(exc)}
        return {"memories": memories, "count": len(memories)}

    return {"error": f"Unknown action '{action}'"}


async def _brain_summary(fleet: FleetManager, args: dict[str, Any]) -> dict[str, Any]:
    """Return the empire-wide summary from the shared brain."""
    try:
        brain = _get_brain(fleet)
    except RuntimeError as exc:
        return {"error": str(exc)}
    return brain.get_empire_summary()