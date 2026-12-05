"""Managed omp session — wraps an RPC client with fleet state tracking."""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .colony import (
    ColonyIdentity,
    get_context_from_brain,
    register_with_brain,
    report_to_brain,
)
from .config import ModelConfig, RoleConfig
from .intercom import AgentMessage, Intercom
from .omprpc import AgentEvent, OmpRpcClient, PromptResult

logger = logging.getLogger(__name__)


@dataclass
class SessionInfo:
    """Public-facing info about a managed session."""
    name: str
    session_id: str | None = None
    session_file: str | None = None
    status: str = "idle"  # starting, idle, running, done, error, killed
    role: str = "worker"
    model: str = ""
    activity: str = ""
    started_at: float = field(default_factory=time.time)
    message_count: int = 0
    pending_messages: list[AgentMessage] = field(default_factory=list)
    last_error: str | None = None
    collab_link: str | None = None


class ManagedSession:
    """A managed omp session with role, model, and intercom integration."""

    def __init__(
        self,
        name: str,
        sessions_dir: Path,
        omp_binary: str,
        model: ModelConfig,
        role: RoleConfig | None = None,
        intercom: Intercom | None = None,
        extra_args: list[str] | None = None,
        host_config = None,  # HostConfig for remote sessions
        colony_identity: ColonyIdentity | None = None,
    ):
        self.name = name
        self.sessions_dir = sessions_dir
        self.session_path = sessions_dir / name
        self.omp_binary = omp_binary
        self.model = model
        self.role = role
        self.intercom = intercom
        self.extra_args = extra_args or []
        self.host_config = host_config
        self.colony_identity = colony_identity

        self.rpc: OmpRpcClient | None = None
        self.info = SessionInfo(name=name, role=role.model if role else "worker")
        self._started = False
        self._event_task: asyncio.Task | None = None
        self._result_futures: dict[str, asyncio.Future[PromptResult]] = {}

    # ── Lifecycle ──────────────────────────────────────────

    async def start(self, resume: bool = False) -> None:
        """Start the omp RPC process, enable collab, and open a session."""
        if self._started:
            raise RuntimeError(f"Session {self.name} already started")
        self._started = True
        self.info.status = "starting"
        self.info.started_at = time.time()

        # Write per-session omp config with collab auto-start
        config_dir = self.session_path / ".omp"
        config_dir.mkdir(parents=True, exist_ok=True)
        config_yml = config_dir / "config.yml"
        config_yml.write_text("collab.autoStart: control\n")

        # Build args for rpc-ui mode (interactive-capable, collab works)
        all_args = [
            self.omp_binary,
            "--mode", "rpc-ui",
            "--session-dir", str(self.session_path),
        ]
        all_args.extend(self.extra_args)

        # Choose transport: SSH or local subprocess
        if self.host_config and self.host_config.transport == "ssh":
            from .omprpc import SshRpcClient
            self.rpc = SshRpcClient(
                host_config=self.host_config,
                session_name=self.name,
                extra_args=self.extra_args,
            )
        else:
            self.rpc = OmpRpcClient(
                session_dir=self.session_path,
                omp_binary=self.omp_binary,
                extra_args=all_args[1:],
            )

        await self.rpc.start(resume=None)

        # Open session with model
        session_dir_param = str(self.session_path) if self.host_config and self.host_config.transport == 'ssh' else None
        resp = await self.rpc.open_session(
            session_dir=session_dir_param,
            provider=self.model.provider,
            model_id=self.model.model,
        )
        if not resp.success and resp.error:
            raise RuntimeError(f"Failed to open session: {resp.error}")

        data = resp.data or {}
        self.info.session_id = data.get("sessionId", "")
        self.info.session_file = data.get("sessionFile", "")

        # Set thinking level
        if self.model.thinking:
            await self.rpc.set_model(
                provider=self.model.provider,
                model_id=self.model.model,
                thinking_level=self.model.thinking,
            )

        # Set model display
        self.info.model = f"{self.model.provider}/{self.model.model}"
        if self.model.thinking:
            self.info.model += f":{self.model.thinking}"

        # Try to get collab link
        await self._detect_collab_link()

        # Start event processing
        self._event_task = asyncio.create_task(self._process_events())

        # Register with intercom
        if self.intercom:
            self.intercom.subscribe(self.name, self._on_intercom_message)
            self.intercom.subscribe_broadcast(self._on_intercom_message)

        # Report for duty to the colony's brain
        if self.colony_identity and self.colony_identity.brain_url:
            try:
                await register_with_brain(
                    self.colony_identity.brain_url,
                    self.name,
                    self.colony_identity,
                )
                logger.info(
                    "Session %s registered with colony %s at %s",
                    self.name,
                    self.colony_identity.name,
                    self.colony_identity.brain_url,
                )
            except Exception as exc:  # brain may not be reachable yet
                logger.warning(
                    "Session %s could not register with brain at %s: %s",
                    self.name,
                    self.colony_identity.brain_url,
                    exc,
                )

        self.info.status = "idle"
        logger.info("Session %s started: %s (collab: %s)", self.name, self.info.session_id, self.info.collab_link or "unavailable")

    async def stop(self) -> None:
        """Stop the session."""
        self.info.status = "killed"

        if self.intercom:
            self.intercom.unsubscribe(self.name, self._on_intercom_message)
            self.intercom.unsubscribe_broadcast(self._on_intercom_message)

        if self._event_task:
            self._event_task.cancel()
            try:
                await self._event_task
            except asyncio.CancelledError:
                pass

        if self.rpc:
            await self.rpc.stop()

    async def send_prompt(self, message: str, wait: bool = True, timeout: float = 300.0) -> PromptResult:
        """Send a prompt and optionally wait for the result."""
        if not self.rpc or not self.rpc.is_running:
            raise ConnectionError(f"Session {self.name} is not running")

        self.info.status = "running"
        self.info.last_error = None

        resp = await self.rpc.prompt(message)
        if not resp.success:
            self.info.status = "error"
            self.info.last_error = resp.error or "prompt rejected"
            return PromptResult(
                id=resp.id or "",
                agent_invoked=False,
                status="error",
                error={"message": resp.error or "prompt rejected"},
            )

        if not wait:
            return PromptResult(
                id=resp.id or "",
                agent_invoked=resp.data.get("agentInvoked", False) if resp.data else False,
                status="running",
            )

        # Wait for prompt_result
        prompt_id = resp.id or ""
        fut: asyncio.Future[PromptResult] = asyncio.get_event_loop().create_future()
        self._result_futures[prompt_id] = fut
        try:
            result = await asyncio.wait_for(fut, timeout=timeout)
            return result
        finally:
            self._result_futures.pop(prompt_id, None)

    async def steer(self, message: str) -> bool:
        """Steer a running agent."""
        if not self.rpc or not self.rpc.is_running:
            return False
        resp = await self.rpc.steer(message)
        return resp.success

    async def abort(self) -> bool:
        """Abort the current turn."""
        if not self.rpc or not self.rpc.is_running:
            return False
        resp = await self.rpc.abort()
        return resp.success

    async def get_messages(self) -> list[dict[str, Any]]:
        """Get all messages from the session."""
        if not self.rpc:
            return []
        resp = await self.rpc.get_messages()
        if resp.success and resp.data:
            return resp.data.get("messages", [])
        return []

    async def get_state(self) -> dict[str, Any]:
        """Get current session state."""
        if not self.rpc:
            return {}
        resp = await self.rpc.get_state()
        return resp.data if resp.success and resp.data else {}

    # ── Colony brain ──────────────────────────────────────

    async def report_artifact(
        self,
        goal_id: str | None,
        type: str,
        path: str,
        summary: str = "",
    ) -> dict[str, Any]:
        """Report a produced artifact to the colony's brain.

        Returns the brain's response, or an empty dict when no brain is
        configured for this session.
        """
        if not self.colony_identity or not self.colony_identity.brain_url:
            return {}
        return await report_to_brain(
            self.colony_identity.brain_url,
            self.name,
            goal_id,
            type,
            path,
            summary,
        )

    async def get_brain_context(self) -> dict[str, Any]:
        """Fetch this agent's context from the colony's brain."""
        if not self.colony_identity or not self.colony_identity.brain_url:
            return {}
        return await get_context_from_brain(
            self.colony_identity.brain_url,
            self.name,
        )

    # ── Internal ──────────────────────────────────────────

    async def _process_events(self) -> None:
        """Background task: process events from the omp RPC client."""
        if not self.rpc:
            return

        async for event in self.rpc.events():
            if isinstance(event, PromptResult):
                self._handle_prompt_result(event)
            elif isinstance(event, AgentEvent):
                self._handle_agent_event(event)

    def _handle_prompt_result(self, result: PromptResult) -> None:
        """Handle a prompt completion."""
        if result.status == "completed":
            self.info.status = "idle" if result.session_settled else "done"
        elif result.status == "aborted":
            self.info.status = "idle"
        elif result.status == "error":
            self.info.status = "error"
            self.info.last_error = result.error.get("message", "unknown") if result.error else "unknown"

        # Resolve any waiting future
        if result.id in self._result_futures:
            self._result_futures[result.id].set_result(result)

    def _handle_agent_event(self, event: AgentEvent) -> None:
        """Handle an agent event."""
        if event.type == "agent_start":
            self.info.status = "running"
        elif event.type == "agent_end":
            pass  # status handled by prompt_result
        elif event.type == "message_update":
            msg = event.data.get("message", {})
            if msg:
                self.info.message_count = max(
                    self.info.message_count,
                    msg.get("index", 0) + 1,
                )
            # Track activity
            for block in msg.get("content", []):
                if block.get("type") == "text":
                    self.info.activity = block["text"][-120:]
                elif block.get("type") == "tool_use":
                    self.info.activity = f"Tool: {block.get('name', '')}"

    async def _detect_collab_link(self) -> None:
        """Try to get the collab join link for this session."""
        try:
            # Collab auto-starts via config — find the link
            proc = await asyncio.create_subprocess_exec(
                "omp", "collab", "list", "--json",
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            stdout, _ = await asyncio.wait_for(proc.communicate(), timeout=5.0)
            if proc.returncode == 0:
                import json
                data = json.loads(stdout)
                hosts = data.get("hosts", [])
                if hosts:
                    # Get link for the first matching host
                    for h in hosts:
                        link_proc = await asyncio.create_subprocess_exec(
                            "omp", "collab", "link", h["instanceId"],
                            stdout=asyncio.subprocess.PIPE,
                            stderr=asyncio.subprocess.PIPE,
                        )
                        link_out, _ = await asyncio.wait_for(link_proc.communicate(), timeout=5.0)
                        if link_proc.returncode == 0:
                            self.info.collab_link = link_out.decode().strip()
                            break
        except Exception:
            logger.debug("Could not detect collab link for %s", self.name)

    async def _on_intercom_message(self, msg: AgentMessage) -> None:
        """Handle an incoming inter-agent message."""
        # Only process messages addressed to us
        if msg.to_agent is not None and msg.to_agent != self.name:
            return

        # Queue for delivery
        self.info.pending_messages.append(msg)

        # If idle, inject the message
        if self.info.status == "idle" and self.rpc and self.rpc.is_running:
            # Deliver queued messages as a follow-up
            msgs = self.info.pending_messages
            self.info.pending_messages = []
            for m in msgs:
                delivery = (
                    f"[Message from {m.from_agent}]: {m.content}"
                )
                await self.rpc.follow_up(delivery)