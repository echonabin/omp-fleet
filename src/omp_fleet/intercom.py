"""Inter-agent message bus for omp-fleet.

Allows agents managed by the fleet to send messages to each other.
Agents can address specific peers by name or broadcast to all.
"""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass, field
from typing import Callable, Coroutine

logger = logging.getLogger(__name__)


@dataclass
class AgentMessage:
    id: str
    from_agent: str
    to_agent: str | None  # None = broadcast
    content: str
    timestamp: float = field(default_factory=time.time)


MessageCallback = Callable[["AgentMessage"], Coroutine[None, None, None]]


class Intercom:
    """Message bus for inter-agent communication."""

    def __init__(self, max_message_length: int = 4096):
        self._subscribers: dict[str, list[MessageCallback]] = {}  # agent_name -> callbacks
        self._broadcast_subscribers: list[MessageCallback] = []
        self._history: list[AgentMessage] = []
        self._counter = 0
        self._max_message_length = max_message_length
        self._lock = asyncio.Lock()

    def _next_id(self) -> str:
        self._counter += 1
        return f"msg-{self._counter}"

    async def send(self, from_agent: str, to_agent: str | None, content: str) -> AgentMessage:
        """Send a message to a specific agent or broadcast (to_agent=None)."""
        if len(content) > self._max_message_length:
            raise ValueError(
                f"Message too long ({len(content)} > {self._max_message_length}). "
                f"Consider summarizing."
            )

        msg = AgentMessage(
            id=self._next_id(),
            from_agent=from_agent,
            to_agent=to_agent,
            content=content,
        )

        async with self._lock:
            self._history.append(msg)
            # Trim history
            if len(self._history) > 500:
                self._history = self._history[-250:]

        # Deliver outside lock to avoid deadlocks
        delivered = 0
        if to_agent is not None:
            for cb in list(self._subscribers.get(to_agent, [])):
                try:
                    await cb(msg)
                    delivered += 1
                except Exception:
                    logger.exception("Error delivering message to %s", to_agent)
        else:
            for cbs in list(self._subscribers.values()):
                for cb in list(cbs):
                    try:
                        await cb(msg)
                        delivered += 1
                    except Exception:
                        pass
            for cb in list(self._broadcast_subscribers):
                try:
                    await cb(msg)
                except Exception:
                    pass

        logger.debug("Message %s: %s → %s (%d recipients)", msg.id, from_agent, to_agent or "all", delivered)
        return msg

    def subscribe(self, agent_name: str, callback: MessageCallback) -> None:
        """Subscribe to messages addressed to a specific agent."""
        if agent_name not in self._subscribers:
            self._subscribers[agent_name] = []
        self._subscribers[agent_name].append(callback)

    def unsubscribe(self, agent_name: str, callback: MessageCallback) -> None:
        """Unsubscribe from agent-specific messages."""
        if agent_name in self._subscribers:
            self._subscribers[agent_name] = [
                cb for cb in self._subscribers[agent_name] if cb is not callback
            ]

    def subscribe_broadcast(self, callback: MessageCallback) -> None:
        """Subscribe to broadcast messages."""
        self._broadcast_subscribers.append(callback)

    def unsubscribe_broadcast(self, callback: MessageCallback) -> None:
        """Unsubscribe from broadcasts."""
        self._broadcast_subscribers = [
            cb for cb in self._broadcast_subscribers if cb is not callback
        ]

    async def get_history(self, agent_name: str | None = None, limit: int = 50) -> list[AgentMessage]:
        """Get message history, optionally filtered by agent."""
        async with self._lock:
            msgs = list(self._history)
        if agent_name:
            msgs = [
                m for m in msgs
                if m.from_agent == agent_name or m.to_agent == agent_name or m.to_agent is None
            ]
        return msgs[-limit:]