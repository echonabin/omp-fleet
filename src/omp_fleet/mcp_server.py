"""MCP 2026-07-28 server — stdio JSON-RPC bridge for omp-fleet.

Handles the Model Context Protocol so omp can discover and call fleet tools.
"""

from __future__ import annotations

import asyncio
import json
import logging
import sys
import traceback
from dataclasses import dataclass
from typing import Any, Callable, Coroutine

logger = logging.getLogger(__name__)

# ── Types ───────────────────────────────────────────────────

ToolHandler = Callable[[dict[str, Any], str | None], Coroutine[Any, Any, dict[str, Any]]]

@dataclass
class ToolDef:
    name: str
    description: str
    input_schema: dict[str, Any]
    handler: ToolHandler


# ── MCP Server ──────────────────────────────────────────────

class McpServer:
    """MCP 2026-07-28 stdio server."""

    def __init__(self, name: str = "omp-fleet", version: str = "0.1.0"):
        self.name = name
        self.version = version
        self._tools: dict[str, ToolDef] = {}
        self._pending: dict[str, asyncio.Task] = {}
        self._running = False

    def register_tool(self, tool: ToolDef) -> None:
        """Register a tool handler."""
        self._tools[tool.name] = tool

    async def run(self) -> None:
        """Run the MCP server main loop on stdin/stdout."""
        self._running = True

        # Try to connect stdin. If it fails (e.g. /dev/null), exit gracefully.
        try:
            reader = asyncio.StreamReader()
            protocol = asyncio.StreamReaderProtocol(reader)
            await asyncio.get_event_loop().connect_read_pipe(lambda: protocol, sys.stdin)
        except Exception:
            logger.debug("stdin not available — MCP server exiting")
            self._running = False
            return

        w_transport, w_protocol = await asyncio.get_event_loop().connect_write_pipe(
            lambda: asyncio.streams.FlowControlMixin(loop=asyncio.get_event_loop()),
            sys.stdout,
        )
        writer = asyncio.StreamWriter(w_transport, w_protocol, reader, asyncio.get_event_loop())
        write_lock = asyncio.Lock()
        pending_tasks: set[asyncio.Task] = set()

        buffer = b""
        max_buffer = 1_048_576  # 1 MiB cap
        consecutive_timeouts = 0
        max_consecutive_timeouts = 5  # After 5 timeouts (~0.5s), assume stdin is dead

        while self._running:
            try:
                data = await asyncio.wait_for(reader.read(4096), timeout=0.1)
            except asyncio.TimeoutError:
                consecutive_timeouts += 1
                if consecutive_timeouts >= max_consecutive_timeouts:
                    logger.debug("stdin idle for %d cycles — exiting MCP server", max_consecutive_timeouts)
                    break
                continue

            consecutive_timeouts = 0

            if not data:
                break

            buffer += data
            if len(buffer) > max_buffer:
                logger.error("MCP input buffer exceeded %d bytes, dropping", max_buffer)
                buffer = b""

            while b"\n" in buffer:
                line, buffer = buffer.split(b"\n", 1)
                if not line.strip():
                    continue
                try:
                    request = json.loads(line)
                except json.JSONDecodeError:
                    self._write_error(writer, write_lock, None, -32700, "Parse error")
                    continue

                task = asyncio.create_task(self._handle_request(request, writer, write_lock))
                pending_tasks.add(task)
                task.add_done_callback(pending_tasks.discard)

        # Drain pending tasks on EOF
        if pending_tasks:
            await asyncio.wait(pending_tasks, timeout=5.0)

    def _write(self, writer: asyncio.StreamWriter, obj: dict[str, Any]) -> None:
        """Write a JSON-RPC response line. Caller must hold write_lock."""
        line = json.dumps(obj, ensure_ascii=False) + "\n"
        writer.write(line.encode())

    async def _write_error(self, writer: asyncio.StreamWriter, lock: asyncio.Lock, req_id: Any, code: int, message: str) -> None:
        async with lock:
            self._write(writer, {
                "jsonrpc": "2.0",
                "id": req_id,
                "error": {"code": code, "message": message},
            })

    async def _write_result(self, writer: asyncio.StreamWriter, lock: asyncio.Lock, req_id: Any, result: Any) -> None:
        async with lock:
            self._write(writer, {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": result,
            })

    async def _handle_request(self, request: dict[str, Any], writer: asyncio.StreamWriter) -> None:
        """Route a JSON-RPC request to the appropriate handler."""
        method = request.get("method", "")
        req_id = request.get("id")
        params = request.get("params", {})

        # Notification (no id) - currently only notifications/cancelled
        if req_id is None:
            if method == "notifications/cancelled":
                cancel_id = params.get("requestId")
                if cancel_id and cancel_id in self._pending:
                    self._pending[cancel_id].cancel()
            return

        try:
            if method == "server/discover":
                result = await self._handle_discover(params)
            elif method == "tools/list":
                result = await self._handle_list_tools(params)
            elif method == "tools/call":
                result = await self._handle_call_tool(params, req_id)
            else:
                self._write_error(writer, req_id, -32601, f"Method not found: {method}")
                return

            self._write_result(writer, req_id, result)
        except asyncio.CancelledError:
            self._write_error(writer, req_id, -32800, "Request cancelled")
        except Exception as e:
            logger.error("Error handling %s: %s", method, e, exc_info=True)
            self._write_error(writer, req_id, -32603, f"Internal error: {e}")

    async def _handle_discover(self, params: dict[str, Any]) -> dict[str, Any]:
        return {
            "protocolVersion": "2026-07-28",
            "serverInfo": {
                "name": self.name,
                "version": self.version,
            },
            "capabilities": {
                "tools": {},
                "prompts": {},
            },
            "instructions": (
                "omp-fleet manages a pool of omp agent sessions. "
                "Use fleet_spawn to create agents with specific roles, "
                "fleet_status to monitor them, fleet_steer to guide running agents, "
                "and fleet_wait to collect results. "
                "Agents can communicate via fleet_message and fleet_broadcast."
            ),
        }

    async def _handle_list_tools(self, params: dict[str, Any]) -> dict[str, Any]:
        tools = []
        for name, tool in self._tools.items():
            tools.append({
                "name": name,
                "description": tool.description,
                "inputSchema": tool.input_schema,
            })
        return {"tools": tools}

    async def _handle_call_tool(self, params: dict[str, Any], req_id: Any) -> dict[str, Any]:
        tool_name = params.get("name", "")
        arguments = params.get("arguments", {})

        if tool_name not in self._tools:
            raise ValueError(f"Unknown tool: {tool_name}")

        tool = self._tools[tool_name]
        task = asyncio.create_task(tool.handler(arguments, str(req_id)))
        self._pending[str(req_id)] = task

        try:
            result = await task
            return {
                "content": [
                    {"type": "text", "text": json.dumps(result, ensure_ascii=False, indent=2)}
                ],
                "resultType": "complete",
            }
        finally:
            self._pending.pop(str(req_id), None)

    def stop(self) -> None:
        """Stop the MCP server."""
        self._running = False
        for task in self._pending.values():
            task.cancel()