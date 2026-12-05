"""omp RPC protocol client — manages a child omp process in RPC mode.

Talks the newline-delimited JSON protocol documented in omp://rpc.md.
Supports protocol v2 (chunked frames) for large responses.
"""

from __future__ import annotations

import asyncio
import base64
import json
import logging
import os
import signal
from asyncio.subprocess import Process
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, AsyncIterator

from .config import HostConfig

logger = logging.getLogger(__name__)

# ── Data types ──────────────────────────────────────────────

@dataclass
class RpcResponse:
    id: str | None
    command: str
    success: bool
    data: Any = None
    error: str | None = None
    code: str | None = None


@dataclass
class AgentEvent:
    type: str  # agent_start, message_update, agent_end, etc.
    data: dict[str, Any] = field(default_factory=dict)


@dataclass
class PromptResult:
    id: str
    agent_invoked: bool
    status: str  # completed, aborted, error
    error: dict[str, Any] | None = None
    session_settled: bool = False


@dataclass
class SessionState:
    session_id: str | None = None
    session_file: str | None = None
    session_name: str | None = None
    is_streaming: bool = False
    is_compacting: bool = False
    is_settled: bool = True
    message_count: int = 0
    model: dict[str, Any] | None = None
    thinking_level: str | None = None
    context_usage: dict[str, Any] | None = None
    todo_phases: list[dict[str, Any]] = field(default_factory=list)


# ── RPC Client ──────────────────────────────────────────────

class OmpRpcClient:
    """Async client for an omp --mode rpc child process."""

    def __init__(
        self,
        session_dir: str | Path,
        omp_binary: str = "omp",
        extra_args: list[str] | None = None,
    ):
        self.session_dir = Path(session_dir)
        self.omp_binary = omp_binary
        self.extra_args = extra_args or []
        self._proc: Process | None = None
        self._counter = 0
        self._pending: dict[str, asyncio.Future[RpcResponse]] = {}
        self._prompt_results: dict[str, asyncio.Future[PromptResult]] = {}
        self._event_queue: asyncio.Queue[AgentEvent | PromptResult] = asyncio.Queue()
        self._reader_task: asyncio.Task | None = None
        self._running = False
        self._protocol_v2 = False
        self._max_frame_bytes = 1_048_576
        self._ready = asyncio.Event()

        # Collected state from events
        self.state = SessionState()
        self.messages: list[dict[str, Any]] = []
        self._message_buf: dict[int, dict[str, Any]] = {}  # reassembly for v2 chunks

    # ── Lifecycle ──────────────────────────────────────────

    async def start(self, resume: str | None = None) -> None:
        """Start the omp RPC process and wait for ready frame."""
        if self._proc is not None and self._proc.returncode is None:
            raise RuntimeError("omp RPC client already started")

        self._prepare_session_dir()

        args = self._build_command(resume)

        logger.info("Starting omp RPC: %s", " ".join(args))

        self._proc = await self._spawn_process(args)

        self._running = True
        self._reader_task = asyncio.create_task(self._read_loop())

        # Wait for ready frame
        await asyncio.wait_for(self._ready.wait(), timeout=30.0)

        # Negotiate protocol v2
        try:
            resp = await self._send_command("negotiate_protocol", {"protocolVersion": 2}, timeout=5.0)
            if resp and resp.success:
                self._protocol_v2 = True
                req_data = resp.data or {}
                self._max_frame_bytes = req_data.get("maxFrameBytes", 1_048_576)
                logger.info("omp RPC v2 negotiated, maxFrame=%d", self._max_frame_bytes)
        except Exception:
            logger.info("omp RPC v2 negotiation failed, using v1")

    async def stop(self) -> None:
        """Stop the omp process."""
        # Signal shutdown first so the reader loop exits cleanly
        self._running = False

        # Cancel reader task, wait for it to finish
        reader = self._reader_task
        self._reader_task = None
        if reader and not reader.done():
            reader.cancel()
            try:
                await reader
            except asyncio.CancelledError:
                pass

        # Kill the process
        await self._terminate_process()

        # Reject all pending — after reader is done to avoid races
        conn_error = ConnectionError("omp process stopped")
        for fut in list(self._pending.values()):
            if not fut.done():
                fut.set_exception(conn_error)
        for fut in list(self._prompt_results.values()):
            if not fut.done():
                fut.set_exception(conn_error)

        self._pending.clear()
        self._prompt_results.clear()
        self._proc = None

    @property
    def is_running(self) -> bool:
        return self._running and self._proc is not None and self._proc.returncode is None

    # ── Spawn hooks (overridden by transports) ──────────────

    def _prepare_session_dir(self) -> None:
        """Ensure the local session directory exists."""
        self.session_dir.mkdir(parents=True, exist_ok=True)

    def _build_command(self, resume: str | None = None) -> list[str]:
        """Build the argv for the local omp RPC process."""
        args = [
            self.omp_binary,
            "--mode", "rpc",
            "--session-dir", str(self.session_dir),
            "--no-ui",
        ]
        if resume:
            args.extend(["--resume", resume])
        args.extend(self.extra_args)
        return args

    async def _spawn_process(self, args: list[str]) -> Process:
        """Spawn the (local) omp RPC process."""
        return await asyncio.create_subprocess_exec(
            *args,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            preexec_fn=os.setsid,  # process group for clean kill
        )

    async def _terminate_process(self) -> None:
        """Terminate the spawned process, escalating to SIGKILL."""
        proc = self._proc
        if proc is None or proc.returncode is not None:
            return
        try:
            proc.stdin.close()
        except Exception:
            pass
        try:
            os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
        except (ProcessLookupError, OSError):
            pass
        try:
            await asyncio.wait_for(proc.wait(), timeout=5.0)
        except asyncio.TimeoutError:
            try:
                os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
            except (ProcessLookupError, OSError):
                pass
            await proc.wait()

    # ── Commands ────────────────────────────────────────────

    async def open_session(self, session_dir: str | None = None, session_id: str | None = None, provider: str | None = None, model_id: str | None = None) -> RpcResponse:
        """Open or create a session in the session directory."""
        payload: dict[str, Any] = {}
        if session_dir:
            payload["sessionDir"] = session_dir
        if session_id:
            payload["sessionId"] = session_id
        if provider and model_id:
            payload["provider"] = provider
            payload["modelId"] = model_id
        return await self._send_command("open_session", payload)

    async def new_session(self, parent_session: str | None = None) -> RpcResponse:
        """Create a fresh session."""
        payload: dict[str, Any] = {}
        if parent_session:
            payload["parentSession"] = parent_session
        return await self._send_command("new_session", payload)

    async def prompt(self, message: str, streaming_behavior: str = "followUp") -> RpcResponse:
        """Send a prompt to the agent.

        Returns the admission response. The actual result arrives as a prompt_result event.
        """
        return await self._send_command("prompt", {
            "message": message,
            "streamingBehavior": streaming_behavior,
        })

    async def steer(self, message: str) -> RpcResponse:
        """Queue a steering message to a running agent."""
        return await self._send_command("steer", {"message": message})

    async def follow_up(self, message: str) -> RpcResponse:
        """Queue a follow-up message."""
        return await self._send_command("follow_up", {"message": message})

    async def abort(self) -> RpcResponse:
        """Abort the current turn."""
        return await self._send_command("abort", {})

    async def get_state(self) -> RpcResponse:
        """Get current session state."""
        return await self._send_command("get_state", {})

    async def get_messages(self) -> RpcResponse:
        """Get all messages (v1 single-response, may overflow)."""
        return await self._send_command("get_messages", {})

    async def get_messages_page(self, cursor: str | None = None, limit: int = 100) -> RpcResponse:
        """Get paginated messages."""
        payload: dict[str, Any] = {"limit": limit}
        if cursor:
            payload["cursor"] = cursor
        return await self._send_command("get_messages_page", payload)

    async def set_model(self, provider: str, model_id: str, thinking_level: str | None = None) -> RpcResponse:
        """Change the active model."""
        payload: dict[str, Any] = {"provider": provider, "modelId": model_id}
        if thinking_level:
            payload["thinkingLevel"] = thinking_level
        return await self._send_command("set_model", payload)

    async def set_subagent_subscription(self, level: str) -> RpcResponse:
        """Set subagent event subscription level (off/progress/events)."""
        return await self._send_command("set_subagent_subscription", {"level": level})

    async def set_auto_compaction(self, enabled: bool) -> RpcResponse:
        """Enable/disable auto-compaction."""
        return await self._send_command("set_auto_compaction", {"enabled": enabled})

    async def fork(self) -> RpcResponse:
        """Fork the current session."""
        return await self._send_command("fork", {})

    async def switch_session(self, session_path: str) -> RpcResponse:
        """Switch to a different session file."""
        return await self._send_command("switch_session", {"sessionPath": session_path})

    async def get_subagents(self) -> RpcResponse:
        """List subagents."""
        return await self._send_command("get_subagents", {})

    # ── Async event stream ──────────────────────────────────

    async def events(self) -> AsyncIterator[AgentEvent | PromptResult]:
        """Iterate over events from the omp process."""
        while self._running:
            try:
                event = await asyncio.wait_for(self._event_queue.get(), timeout=0.5)
                yield event
            except asyncio.TimeoutError:
                if not self._running:
                    break
                continue

    async def wait_for_prompt_result(self, prompt_id: str, timeout: float = 300.0) -> PromptResult:
        """Wait for a specific prompt to complete."""
        fut: asyncio.Future[PromptResult] = asyncio.get_event_loop().create_future()
        self._prompt_results[prompt_id] = fut
        try:
            return await asyncio.wait_for(fut, timeout=timeout)
        finally:
            self._prompt_results.pop(prompt_id, None)

    # ── Internal ────────────────────────────────────────────

    def _next_id(self) -> str:
        self._counter += 1
        return f"fleet-{self._counter}"

    async def _send_command(self, command: str, params: dict[str, Any], timeout: float = 60.0) -> RpcResponse:
        """Send a JSON-RPC command and wait for response."""
        if not self._proc or not self._proc.stdin:
            raise ConnectionError("omp process not running")

        cmd_id = self._next_id()
        payload = {"id": cmd_id, "type": command, **params}
        line = json.dumps(payload, ensure_ascii=False) + "\n"

        fut: asyncio.Future[RpcResponse] = asyncio.get_event_loop().create_future()
        self._pending[cmd_id] = fut

        try:
            self._proc.stdin.write(line.encode())
            await self._proc.stdin.drain()
        except (BrokenPipeError, ConnectionResetError, OSError) as e:
            self._pending.pop(cmd_id, None)
            self._running = False
            raise ConnectionError(f"omp process died during write: {e}") from e

        try:
            return await asyncio.wait_for(fut, timeout=timeout)
        except asyncio.TimeoutError:
            self._pending.pop(cmd_id, None)
            raise
        finally:
            self._pending.pop(cmd_id, None)

    async def _read_loop(self) -> None:
        """Read JSONL frames from omp stdout."""
        if not self._proc or not self._proc.stdout:
            logger.error("_read_loop called without process stdout")
            return

        buffer = b""
        chunk_buf: dict[str, list[bytes]] = {}
        chunk_meta: dict[str, dict[str, int]] = {}

        while self._running:
            try:
                data = await asyncio.wait_for(self._proc.stdout.read(4096), timeout=0.5)
            except asyncio.TimeoutError:
                continue
            except Exception as e:
                logger.error("omp stdout read error: %s", e)
                self._running = False
                break

            if not data:
                # Process exited — drain remaining buffer
                logger.info("omp process stdout closed")
                self._running = False
                if buffer.strip():
                    try:
                        obj = json.loads(buffer)
                        await self._handle_frame(obj, chunk_buf, chunk_meta)
                    except json.JSONDecodeError:
                        logger.warning("Partial frame at EOF: %s", buffer[:200])
                break

            buffer += data
            while b"\n" in buffer:
                line, buffer = buffer.split(b"\n", 1)
                if not line.strip():
                    continue
                try:
                    obj = json.loads(line)
                    await self._handle_frame(obj, chunk_buf, chunk_meta)
                except json.JSONDecodeError:
                    logger.warning("Failed to parse omp RPC frame: %s", line[:200])

    async def _handle_frame(
        self,
        obj: dict[str, Any],
        chunk_buf: dict[str, list[bytes]],
        chunk_meta: dict[str, dict[str, int]],
    ) -> None:
        """Process a single JSON frame from omp."""
        frame_type = obj.get("type", "")

        # Protocol v2 chunked frame
        if frame_type == "rpc_chunk":
            chunk_id = obj["chunkId"]
            index = obj["index"]
            count = obj["count"]
            data = obj.get("data", "")

            if chunk_id not in chunk_buf:
                chunk_buf[chunk_id] = [b""] * count
                chunk_meta[chunk_id] = {"count": count, "received": 0}

            # Validate index bounds
            if index < 0 or index >= count:
                logger.warning("Invalid chunk index %d/%d for %s", index, count, chunk_id)
                return

            try:
                chunk_buf[chunk_id][index] = base64.b64decode(data)
            except Exception:
                logger.warning("Invalid base64 in chunk %s[%d]", chunk_id, index)
                return
            chunk_meta[chunk_id]["received"] += 1

            if chunk_meta[chunk_id]["received"] == count:
                # Reassemble
                full = b"".join(chunk_buf[chunk_id])
                del chunk_buf[chunk_id]
                del chunk_meta[chunk_id]
                try:
                    obj = json.loads(full)
                    await self._dispatch(obj)
                except json.JSONDecodeError:
                    logger.error("Failed to parse reassembled chunk")
            return

        await self._dispatch(obj)

    async def _dispatch(self, obj: dict[str, Any]) -> None:
        """Dispatch a complete frame."""
        frame_type = obj.get("type", "")

        # Ready frame
        if frame_type == "ready":
            self._ready.set()
            return

        # Command response
        if frame_type == "response":
            cmd_id = obj.get("id")
            if cmd_id and cmd_id in self._pending:
                self._pending[cmd_id].set_result(RpcResponse(
                    id=cmd_id,
                    command=obj.get("command", ""),
                    success=obj.get("success", False),
                    data=obj.get("data"),
                    error=obj.get("error"),
                    code=obj.get("code"),
                ))
            return

        # Prompt result
        if frame_type == "prompt_result":
            pr = PromptResult(
                id=obj.get("id", ""),
                agent_invoked=obj.get("agentInvoked", False),
                status=obj.get("status", "completed"),
                error=obj.get("error"),
                session_settled=obj.get("sessionSettled", False),
            )
            # Resolve pending wait_for_prompt_result
            if pr.id in self._prompt_results:
                self._prompt_results[pr.id].set_result(pr)
            self._event_queue.put_nowait(pr)
            return

        # Session settled
        if frame_type == "session_settled":
            self.state.is_settled = True
            return

        # Agent events
        if frame_type in ("agent_start", "agent_end", "message_update",
                          "toolcall_start", "toolcall_end", "toolcall_delta",
                          "subagent_lifecycle", "subagent_progress", "subagent_event",
                          "thinking_start", "thinking_end", "thinking_delta"):
            event = AgentEvent(type=frame_type, data=obj)

            # Update state from events
            if frame_type == "agent_start":
                self.state.is_streaming = True
                self.state.is_settled = False
            elif frame_type == "agent_end":
                self.state.is_streaming = False
                if obj.get("yielded", False):
                    pass  # prompt_result will follow
            elif frame_type == "message_update":
                msg = obj.get("message", {})
                if msg:
                    self.state.message_count = max(self.state.message_count, msg.get("index", 0) + 1)

            self._event_queue.put_nowait(event)
            return

        # State-like events (notice, etc.)
        if frame_type == "notice":
            logger.info("omp notice: %s", obj.get("message", ""))
            return

        # Unknown - log
        logger.debug("Unhandled omp frame type: %s", frame_type)

# ── SSH transport ───────────────────────────────────────────

class SshRpcClient(OmpRpcClient):
    """OmpRpcClient variant that drives a remote omp over SSH.

    The omp process runs on the remote host; its stdin/stdout are piped
    through the SSH channel. Protocol handling is inherited unchanged —
    only process management (spawn/terminate) differs.
    """

    def __init__(
        self,
        host_config: HostConfig,
        session_name: str,
        extra_args: list[str] | None = None,
    ):
        self.host_config = host_config
        self.session_name = session_name
        self.remote_session_dir = (
            f"{host_config.sessions_dir.rstrip('/')}/{session_name}"
        )
        # Remote path, so it is never created/mkdir'd locally.
        super().__init__(
            session_dir=self.remote_session_dir,
            omp_binary=host_config.omp_binary,
            extra_args=extra_args,
        )

    # ── Spawn hooks ─────────────────────────────────────────

    def _prepare_session_dir(self) -> None:
        """No-op: the remote omp/ssh creates the session directory."""

    def _build_command(self, resume: str | None = None) -> list[str]:
        """Build the argv for the SSH session running remote omp."""
        if resume:
            raise ValueError("SSH transport does not support resume")
        return [
            "ssh",
            "-T",
            "-p", str(self.host_config.ssh_port),
            self.host_config.ssh_host,
            self.host_config.omp_binary,
            "--mode", "rpc",
            "--session-dir", self.remote_session_dir,
            "--no-ui",
        ]

    async def _spawn_process(self, args: list[str]) -> Process:
        """Spawn the SSH subprocess (no process group — ssh cleans up)."""
        return await asyncio.create_subprocess_exec(
            *args,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            preexec_fn=None,
        )

    async def _terminate_process(self) -> None:
        """Terminate the SSH subprocess, escalating to SIGKILL."""
        proc = self._proc
        if proc is None or proc.returncode is not None:
            return
        try:
            proc.stdin.close()
        except Exception:
            pass
        try:
            proc.terminate()
        except ProcessLookupError:
            pass
        try:
            await asyncio.wait_for(proc.wait(), timeout=5.0)
        except asyncio.TimeoutError:
            try:
                proc.kill()
            except ProcessLookupError:
                pass
            await proc.wait()
