"""Fleet manager — orchestrates a pool of managed omp sessions.

Handles spawn, status monitoring, parallel fan-out, pipelines, review loops,
and inter-agent communication.
"""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .colony import ColonyIdentity
from .config import FleetConfig, HostConfig, ModelConfig, RoleConfig
from .intercom import Intercom
from .session import ManagedSession, SessionInfo

logger = logging.getLogger(__name__)


@dataclass
class SpawnResult:
    session_name: str
    session_id: str | None
    status: str
    error: str | None = None


@dataclass
class PipelineStep:
    name: str
    role: str
    task: str
    model: str | None = None  # model preset key
    depends_on: list[str] = field(default_factory=list)


class FleetManager:
    """Orchestrates a pool of managed omp sessions."""

    def __init__(self, config: FleetConfig):
        self.config = config
        self._sessions: dict[str, ManagedSession] = {}
        # Host registry — merge file/env hosts with anything persisted in the
        # swarm SQLite registry (DB entries win on name collisions). Falls
        # back to a single local host when nothing is configured.
        self._load_db_hosts(config)
        self._sync_hosts_to_db(config)  # ensure fleet.yaml hosts exist in DB
        self._hosts: dict[str, HostConfig] = (
            dict(config.hosts)
            if config.hosts
            else {"local": HostConfig(name="local", transport="local")}
        )
        # host name -> set of session names running on it
        self._host_sessions: dict[str, set[str]] = {name: set() for name in self._hosts}
        self._intercom = Intercom(
            max_message_length=config.intercom.max_message_length
        ) if config.intercom.enabled else None
        self._lock = asyncio.Lock()
        self._health_task: asyncio.Task | None = None
        # Fraction of spawns the local queen accepts while remote workers are
        # online (the rest go to workers). Alone, the queen takes everything.
        swarm = getattr(config, "swarm", None)
        self._queen_weight = getattr(swarm, "queen_weight", 0.25)
        self._health_interval = float(getattr(swarm, "health_check_interval", 30))
        self._max_restarts = 3

    @staticmethod
    def _load_db_hosts(config: FleetConfig) -> None:
        """Merge persisted hosts from the swarm SQLite registry, if present."""
        db_path = getattr(config, "swarm_db_path", None)
        if not db_path or not Path(db_path).exists():
            return
        try:
            from .swarm_db import SwarmDB

            db = SwarmDB(db_path)
            db.init()
            config.load_from_db(db)
            db.close()
        except Exception:  # noqa: BLE001 — never let a bad DB block startup
            logger.warning(
                "Could not load hosts from swarm DB %s", db_path, exc_info=True
            )

    @staticmethod
    def _sync_hosts_to_db(config: FleetConfig) -> None:
        """Ensure all fleet.yaml hosts exist in the SQLite registry."""
        db_path = getattr(config, "swarm_db_path", None)
        if not db_path:
            return
        try:
            from .swarm_db import SwarmDB
            db = SwarmDB(db_path)
            db.init()
            for name, host in config.hosts.items():
                db.add_host(
                    name=name,
                    transport=host.transport,
                    ssh_host=host.ssh_host,
                    ssh_port=host.ssh_port,
                    max_sessions=host.max_sessions,
                    labels=host.labels or {},
                    omp_binary=host.omp_binary,
                    sessions_dir=host.sessions_dir,
                )
            db.close()
        except Exception:
            logger.warning("Could not sync hosts to DB", exc_info=True)

    def _get_db(self):
        """Open a fresh SwarmDB connection, or return None if unavailable."""
        db_path = getattr(self.config, "swarm_db_path", None)
        if not db_path:
            return None
        try:
            from .swarm_db import SwarmDB
            db = SwarmDB(db_path)
            db.init()
            return db
        except Exception:
            logger.debug("Could not open swarm DB", exc_info=True)
            return None

    # ── Host routing ───────────────────────────────────────

    def _pick_host(
        self,
        host_name: str | None = None,
        labels: dict[str, str] | None = None,
    ) -> HostConfig:
        """Resolve the target host for a spawn.

        An explicit name is looked up directly. Otherwise the host with the
        highest weighted spare capacity is chosen, optionally restricted to
        hosts whose labels match all requested labels.

        Weights implement queen/worker load balancing: while at least one
        remote worker is online the local queen only accepts a fraction
        (``swarm.queen_weight``) of its spare-capacity score, so workers absorb
        most tasks. With no workers online the queen takes everything.
        """
        if host_name is not None:
            host = self._hosts.get(host_name)
            if host is None:
                raise ValueError(
                    f"Unknown host: {host_name}. Available: {sorted(self._hosts)}"
                )
            return host

        candidates = list(self._hosts.values())
        if labels:
            matching = [
                h for h in candidates
                if all(h.labels.get(k) == v for k, v in labels.items())
            ]
            if matching:
                candidates = matching

        if not candidates:
            raise ValueError(
                f"No host matches labels {labels!r}. "
                f"Available: {sorted(self._hosts)}"
            )

        # A remote host using the ssh transport is assumed online; the local
        # queen is always online. Workers online shifts the queen's weight down.
        workers_online = any(
            h.name != "local" and h.transport == "ssh"
            for h in self._hosts.values()
        )
        queen_weight = self._queen_weight if workers_online else 1.0

        def score(host: HostConfig) -> float:
            count = len(self._host_sessions.get(host.name, ()))
            available = max(0, host.max_sessions - count)
            weight = queen_weight if host.name == "local" else 1.0
            return available * weight

        # Ties on score prefer remote hosts, offloading from the queen.
        best = max(
            candidates,
            key=lambda h: (score(h), 0 if h.name == "local" else 1),
        )
        if score(best) <= 0:
            raise ValueError("swarm at capacity — all hosts full")
        return best

    @staticmethod
    def _ssh_client_class() -> type | None:
        """Lazily import SshRpcClient; return None when unavailable."""
        try:
            from .omprpc import SshRpcClient
            return SshRpcClient
        except ImportError:
            return None

    def get_host_status(self) -> list[dict[str, Any]]:
        """Return per-host load information."""
        status: list[dict[str, Any]] = []
        for name, host in self._hosts.items():
            count = len(self._host_sessions.get(name, ()))
            max_sessions = host.max_sessions
            load_pct = (count / max_sessions * 100.0) if max_sessions else 0.0
            status.append({
                "name": name,
                "transport": host.transport,
                "sessions": count,
                "max_sessions": max_sessions,
                "labels": dict(host.labels),
                "load_pct": round(load_pct, 1),
            })
        return status

    # ── Session management ─────────────────────────────────

    async def spawn(
        self,
        name: str,
        role: str = "worker",
        task: str | None = None,
        model: str | None = None,
        thinking: str | None = None,
        cwd: str | None = None,
        system_prompt: str | None = None,
        host: str | None = None,
    ) -> SpawnResult:
        """Spawn a new managed session with the given role and optional initial task.

        ``host`` targets a specific machine; when omitted the least-loaded
        configured host is chosen automatically.
        """
        async with self._lock:
            if name in self._sessions:
                return SpawnResult(
                    session_name=name,
                    session_id=None,
                    status="error",
                    error=f"Session '{name}' already exists",
                )

            # Resolve the target host
            try:
                target_host = self._pick_host(host)
            except ValueError as exc:
                return SpawnResult(
                    session_name=name, session_id=None, status="error",
                    error=str(exc),
                )

            # Check host capacity
            current = len(self._host_sessions.get(target_host.name, set()))
            if current >= target_host.max_sessions:
                return SpawnResult(
                    session_name=name, session_id=None, status="error",
                    error=f"Host '{target_host.name}' at capacity ({current}/{target_host.max_sessions})",
                )

            # Resolve role and model
            role_config = self.config.get_role(role)
            if role_config is None:
                return SpawnResult(
                    session_name=name,
                    session_id=None,
                    status="error",
                    error=f"Unknown role: {role}. Available: {list(self.config.roles.keys())}",
                )

            model_key = model or role_config.model
            model_config = self.config.get_model(model_key)

            # Apply thinking override
            if thinking:
                model_config = ModelConfig(
                    provider=model_config.provider,
                    model=model_config.model,
                    thinking=thinking,
                )

            # Build extra args
            extra_args = []
            if cwd:
                extra_args.extend(["--cwd", cwd])

            # Build effective system prompt
            effective_prompt = role_config.system_prompt
            if system_prompt:
                effective_prompt = system_prompt + "\n\n" + role_config.system_prompt

            colony_identity = ColonyIdentity(
                name=target_host.name,
                host_name=target_host.name,
                role=role,
                brain_url=target_host.brain_url or self.config.swarm.brain_url,
            )

            session = ManagedSession(
                name=name,
                sessions_dir=Path(target_host.sessions_dir),
                omp_binary=target_host.omp_binary,
                model=model_config,
                role=role_config,
                intercom=self._intercom,
                extra_args=extra_args,
                host_config=target_host,
                colony_identity=colony_identity,
            )

            self._sessions[name] = session
            self._host_sessions.setdefault(target_host.name, set()).add(name)

        try:
            # Pre-flight: check provisioning for remote hosts
            if target_host.transport == "ssh":
                from .provisioner import quick_provision_check
                db = self._get_db()
                try:
                    if db:
                        prov_state = await quick_provision_check(target_host, db)
                        if prov_state.status == "new":
                            logger.warning(
                                "Host %s is not provisioned. Trigger sync from dashboard.",
                                target_host.name,
                            )
                            return SpawnResult(
                                session_name=name,
                                session_id="",
                                status="error",
                                error=(
                                    f"Device '{target_host.name}' is not provisioned. "
                                    "Visit the dashboard to set up this device."
                                ),
                            )
                except Exception as e:
                    logger.debug("Provision check skipped for %s: %s", target_host.name, e)
                finally:
                    if db:
                        db.close()

            await session.start()

            # Inject role system prompt as first message if we have one
            # We do this via a follow-up after session is ready
            if effective_prompt:
                # Send a hidden system-level context
                pass  # The system prompt is handled via role config

            # Send initial task if provided
            if task:
                result = await session.send_prompt(task, wait=False)
                if result.status == "error":
                    return SpawnResult(
                        session_name=name,
                        session_id=session.info.session_id,
                        status="error",
                        error=result.error.get("message", "") if result.error else "prompt failed",
                    )

            return SpawnResult(
                session_name=name,
                session_id=session.info.session_id,
                status="running" if task else "idle",
            )

        except Exception as e:
            logger.exception("Failed to spawn session %s", name)
            async with self._lock:
                self._sessions.pop(name, None)
                for sessions in self._host_sessions.values():
                    sessions.discard(name)
            return SpawnResult(
                session_name=name,
                session_id=None,
                status="error",
                error=str(e),
            )

    async def kill(self, name: str) -> bool:
        """Kill a managed session."""
        session = self._sessions.get(name)
        if not session:
            return False
        if session.info.status == "starting":
            return False  # let it finish starting, then kill
        await session.stop()
        async with self._lock:
            self._sessions.pop(name, None)
            for sessions in self._host_sessions.values():
                sessions.discard(name)
        return True

    async def steer(self, name: str, message: str) -> bool:
        """Send a steering message to a running session."""
        session = self._sessions.get(name)
        if not session:
            return False
        return await session.steer(message)

    async def abort_session(self, name: str) -> bool:
        """Abort a running session's current turn."""
        session = self._sessions.get(name)
        if not session:
            return False
        return await session.abort()

    def get_session(self, name: str) -> ManagedSession | None:
        """Get a session by name."""
        return self._sessions.get(name)

    def list_sessions(self) -> list[SessionInfo]:
        """List all managed sessions and their status."""
        return [s.info for s in self._sessions.values()]

    # ── Parallel fan-out ───────────────────────────────────

    async def spawn_parallel(
        self,
        tasks: list[dict[str, Any]],
        wait_all: bool = True,
        timeout: float = 600.0,
    ) -> list[dict[str, Any]]:
        """Spawn multiple agents in parallel and optionally wait for all.

        Each task dict: { name, role, task, model?, thinking?, cwd? }
        Returns list of { name, status, result?, error? }
        """
        # Spawn all
        spawn_tasks = []
        for t in tasks:
            spawn_tasks.append(self.spawn(
                name=t["name"],
                role=t.get("role", "worker"),
                task=t.get("task"),
                model=t.get("model"),
                thinking=t.get("thinking"),
                cwd=t.get("cwd"),
            ))

        spawn_results = await asyncio.gather(*spawn_tasks, return_exceptions=True)

        results = []
        for i, sr in enumerate(spawn_results):
            if isinstance(sr, Exception):
                results.append({"name": tasks[i]["name"], "status": "error", "error": str(sr)})
            else:
                results.append({"name": sr.session_name, "status": sr.status, "error": sr.error})

        if not wait_all:
            return results

        # Wait for all to complete
        wait_tasks = []
        for t in tasks:
            session = self._sessions.get(t["name"])
            if session:
                wait_tasks.append(self._wait_session_settled(session, timeout))

        wait_results = await asyncio.gather(*wait_tasks, return_exceptions=True)

        for i, wr in enumerate(wait_results):
            if isinstance(wr, Exception):
                results[i]["status"] = "error"
                results[i]["error"] = str(wr)
            elif wr:
                results[i]["status"] = wr.get("status", "done")
                results[i]["result"] = wr.get("result")

        return results

    async def _wait_session_settled(
        self, session: ManagedSession, timeout: float
    ) -> dict[str, Any] | None:
        """Wait for a session to settle and return its result."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            if session.info.status in ("idle", "done", "error", "killed"):
                if session.info.status == "idle" and session.info.message_count > 0:
                    messages = await session.get_messages()
                    last_text = ""
                    for msg in reversed(messages):
                        if msg.get("role") == "assistant":
                            for block in msg.get("content", []):
                                if block.get("type") == "text":
                                    last_text = block["text"]
                                    break
                        if last_text:
                            break
                    return {
                        "status": "done",
                        "result": last_text[:2000],  # truncate for transport
                        "message_count": len(messages),
                    }
                return {"status": session.info.status}
            await asyncio.sleep(1.0)

        return {"status": "timeout"}

    # ── Pipeline ───────────────────────────────────────────

    async def run_pipeline(
        self,
        steps: list[PipelineStep],
        timeout: float = 1200.0,
    ) -> list[dict[str, Any]]:
        """Run a pipeline of tasks where each step depends on previous outputs.

        Steps are executed in dependency order. Each step's task string can
        reference previous step outputs via ${step_name}.
        """
        results: dict[str, dict[str, Any]] = {}
        step_order = self._topological_sort(steps)

        for step_name in step_order:
            step = next(s for s in steps if s.name == step_name)

            # Build task with dependency injection
            task_text = step.task
            for dep in step.depends_on:
                if dep in results:
                    dep_output = results[dep].get("result", "")
                    task_text = task_text.replace(f"${{{dep}}}", dep_output)
                    task_text += f"\n\n--- Output from {dep} ---\n{dep_output}\n--- End {dep} ---"

            # Spawn or reuse
            session = self._sessions.get(step_name)
            if not session:
                spawn_result = await self.spawn(
                    name=step_name,
                    role=step.role,
                    task=task_text,
                    model=step.model,
                )
                if spawn_result.status == "error":
                    results[step_name] = {"status": "error", "error": spawn_result.error}
                    continue
                session = self._sessions.get(step_name)

            if session:
                # Wait for completion
                settled = await self._wait_session_settled(session, timeout)
                results[step_name] = settled or {"status": "unknown"}

        return [
            {"name": name, **(results.get(name, {"status": "skipped"}))}
            for name in step_order
        ]

    @staticmethod
    def _topological_sort(steps: list[PipelineStep]) -> list[str]:
        """Sort steps by dependency order (Kahn's algorithm)."""
        in_degree: dict[str, int] = {s.name: 0 for s in steps}
        adj: dict[str, list[str]] = {s.name: [] for s in steps}

        for s in steps:
            for dep in s.depends_on:
                if dep in adj:
                    adj[dep].append(s.name)
                    in_degree[s.name] += 1

        queue = [name for name, deg in in_degree.items() if deg == 0]
        result = []

        while queue:
            node = queue.pop(0)
            result.append(node)
            for neighbor in adj.get(node, []):
                in_degree[neighbor] -= 1
                if in_degree[neighbor] == 0:
                    queue.append(neighbor)

        if len(result) != len(steps):
            # Cycle detected — return original order
            logger.warning("Pipeline cycle detected in steps: %s, using declaration order",
                           [s.name for s in steps])
            return [s.name for s in steps]

        return result

    # ── Review loop ────────────────────────────────────────

    async def run_review_loop(
        self,
        producer_name: str,
        producer_role: str,
        producer_task: str,
        reviewer_name: str,
        reviewer_role: str = "reviewer",
        max_iterations: int = 3,
        timeout: float = 1800.0,
    ) -> dict[str, Any]:
        """Run a producer→reviewer loop until approved or max iterations.

        The producer creates output, the reviewer critiques it, and the producer
        iterates. Stops when reviewer approves or max iterations reached.
        """
        # Spawn producer
        pr = await self.spawn(name=producer_name, role=producer_role, task=producer_task)
        if pr.status == "error":
            return {"status": "error", "error": pr.error}

        # Spawn reviewer (initially idle)
        rr = await self.spawn(name=reviewer_name, role=reviewer_role)
        if rr.status == "error":
            return {"status": "error", "error": rr.error}

        producer = self._sessions.get(producer_name)
        reviewer = self._sessions.get(reviewer_name)

        for iteration in range(max_iterations):
            # Wait for producer to settle
            if producer:
                await self._wait_session_settled(producer, timeout)
                producer_msgs = await producer.get_messages()
                producer_output = ""
                for msg in reversed(producer_msgs):
                    if msg.get("role") == "assistant":
                        for block in msg.get("content", []):
                            if block.get("type") == "text":
                                producer_output = block["text"]
                                break
                    if producer_output:
                        break

            # Reviewer evaluates
            if reviewer:
                review_task = (
                    f"Review the following output from {producer_name}. "
                    f"If it looks correct and complete, respond with exactly 'APPROVED'. "
                    f"Otherwise, list specific issues that need fixing.\n\n"
                    f"--- Output from {producer_name} ---\n{producer_output}\n--- End ---"
                )
                await reviewer.send_prompt(review_task, wait=True, timeout=timeout)
                reviewer_msgs = await reviewer.get_messages()
                reviewer_response = ""
                for msg in reversed(reviewer_msgs):
                    if msg.get("role") == "assistant":
                        for block in msg.get("content", []):
                            if block.get("type") == "text":
                                reviewer_response = block["text"]
                                break
                    if reviewer_response:
                        break

            # Check for approval
            if "APPROVED" in reviewer_response:
                return {
                    "status": "approved",
                    "iterations": iteration + 1,
                    "producer_output": producer_output[:2000],
                    "reviewer_feedback": reviewer_response[:2000],
                }

            # Feedback loop
            if producer and iteration < max_iterations - 1:
                feedback_task = (
                    f"Your output was reviewed. Address each issue:\n\n"
                    f"{reviewer_response}\n\n"
                    f"Revise your work and produce an improved version."
                )
                await producer.send_prompt(feedback_task, wait=True, timeout=timeout)

        return {
            "status": "max_iterations",
            "iterations": max_iterations,
            "last_review": reviewer_response[:2000] if reviewer_response else "",
        }

    # ── Health & Reconnect ────────────────────────────────

    def start_health_monitor(self) -> None:
        """Start background health monitoring of all sessions."""
        if self._health_task is None or self._health_task.done():
            self._health_task = asyncio.create_task(self._health_loop())

    async def _health_loop(self) -> None:
        """Periodically check session health and ping remote hosts."""
        while True:
            await asyncio.sleep(self._health_interval)

            # ── Ping remote hosts ──────────────────────────
            db = self._get_db()
            try:
                for host in self.config.hosts.values():
                    if host.transport != "ssh":
                        continue
                    try:
                        ssh_target = f"{host.ssh_host} -p {host.ssh_port}" if host.ssh_port != 22 else host.ssh_host
                        proc = await asyncio.create_subprocess_exec(
                            "ssh", "-T",
                            "-o", "ConnectTimeout=5",
                            "-o", "StrictHostKeyChecking=accept-new",
                            *ssh_target.split(),
                            "echo", "swarm-ok",
                            stdout=asyncio.subprocess.PIPE,
                            stderr=asyncio.subprocess.PIPE,
                        )
                        stdout, _ = await asyncio.wait_for(proc.communicate(), timeout=10.0)
                        if proc.returncode == 0 and b"swarm-ok" in stdout:
                            if db:
                                db.mark_seen(host.name)
                                logger.debug("Health ping: %s ok", host.name)
                    except asyncio.TimeoutError:
                        logger.debug("Health ping: %s timed out", host.name)
                    except Exception:
                        logger.debug("Health ping: %s unreachable", host.name, exc_info=True)
            finally:
                if db:
                    db.close()

            # ── Session health ────────────────────────────
            async with self._lock:
                for name, session in list(self._sessions.items()):
                    if session.info.status == "killed":
                        continue
                    if session.rpc and not session.rpc.is_running:
                        logger.warning("Session %s process died, attempting restart", name)
                        await self._restart_session(name)

    async def _restart_session(self, name: str) -> bool:
        """Attempt to restart a dead session, with retry limit."""
        session = self._sessions.get(name)
        if not session:
            return False

        restart_count = getattr(session, '_restart_count', 0)
        if restart_count >= self._max_restarts:
            logger.error("Session %s exceeded max restarts (%d)", name, self._max_restarts)
            session.info.status = "error"
            session.info.last_error = f"Exceeded max restarts ({self._max_restarts})"
            return False

        try:
            logger.info("Restarting session %s (attempt %d/%d)", name, restart_count + 1, self._max_restarts)
            await session.stop()
            await session.start(resume=True)  # resume existing session
            session._restart_count = restart_count + 1
            logger.info("Session %s restarted successfully", name)
            return True
        except Exception as e:
            logger.exception("Failed to restart session %s", name)
            session._restart_count = restart_count + 1
            return False

    async def retry_spawn(
        self,
        name: str,
        role: str = "worker",
        task: str | None = None,
        model: str | None = None,
        max_retries: int = 2,
        **kwargs,
    ) -> SpawnResult:
        """Spawn with automatic retry on failure."""
        last_error = None
        for attempt in range(max_retries + 1):
            result = await self.spawn(name=name, role=role, task=task, model=model, **kwargs)
            if result.status != "error":
                return result
            last_error = result.error
            if attempt < max_retries:
                logger.warning("Spawn %s failed (attempt %d/%d): %s — retrying", name, attempt + 1, max_retries + 1, last_error)
                # Clean up failed session if it was partially created
                await self.kill(name)
                await asyncio.sleep(2.0)

        return SpawnResult(session_name=name, session_id=None, status="error", error=f"All retries exhausted: {last_error}")

    # ── Cleanup ────────────────────────────────────────────

    async def shutdown(self) -> None:
        """Stop all sessions and clean up."""
        if self._health_task:
            self._health_task.cancel()
            try:
                await self._health_task
            except asyncio.CancelledError:
                pass
        sessions = list(self._sessions.values())
        await asyncio.gather(*[s.stop() for s in sessions], return_exceptions=True)
        self._sessions.clear()
        for tracked in self._host_sessions.values():
            tracked.clear()