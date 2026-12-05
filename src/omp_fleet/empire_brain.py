"""Empire brain: centralised shared memory for the omp-fleet swarm.

Wraps the existing :class:`~omp_fleet.swarm_db.SwarmDB` and layers on the
empire-wide tables every colony and agent reads from:

* ``goals``      - what the empire is building (mission, sub-goals, status)
* ``contexts``   - per-agent key/value knowledge so work can be resumed
* ``artifacts``  - what was produced, by whom, and where it lives
* ``activity``   - chronological log of agent actions across colonies

Relationships between colonies hang off the goals tree, so the brain is the
single source of truth for the empire. Uses the stdlib ``sqlite3`` module
(no extra dependencies) with a fresh connection per operation, matching
``SwarmDB``'s thread-safe pattern.
"""

from __future__ import annotations

import json
import sqlite3
import time
import uuid
from contextlib import closing
from pathlib import Path
from typing import Any

from .swarm_db import SwarmDB


_BRAIN_SCHEMA = """
CREATE TABLE IF NOT EXISTS goals (
    id           TEXT PRIMARY KEY,
    title        TEXT NOT NULL,
    description  TEXT NOT NULL DEFAULT '',
    status       TEXT NOT NULL DEFAULT 'active',
    parent_id    TEXT,
    created_at   REAL NOT NULL,
    completed_at REAL
);

CREATE TABLE IF NOT EXISTS contexts (
    agent_name TEXT NOT NULL,
    key        TEXT NOT NULL,
    value      TEXT NOT NULL,
    updated_at REAL NOT NULL,
    PRIMARY KEY (agent_name, key)
);

CREATE TABLE IF NOT EXISTS artifacts (
    id         TEXT PRIMARY KEY,
    goal_id    TEXT,
    agent_name TEXT NOT NULL,
    type       TEXT NOT NULL,
    path       TEXT NOT NULL,
    summary    TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS activity (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    agent_name TEXT NOT NULL,
    colony     TEXT NOT NULL DEFAULT '',
    action     TEXT NOT NULL,
    detail     TEXT NOT NULL DEFAULT '',
    timestamp  REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_goals_status ON goals(status);
CREATE INDEX IF NOT EXISTS idx_goals_parent ON goals(parent_id);
CREATE INDEX IF NOT EXISTS idx_artifacts_goal ON artifacts(goal_id);
CREATE INDEX IF NOT EXISTS idx_artifacts_agent ON artifacts(agent_name);
CREATE INDEX IF NOT EXISTS idx_activity_agent ON activity(agent_name);
CREATE INDEX IF NOT EXISTS idx_activity_time ON activity(timestamp);
"""


def _now() -> float:
    return time.time()


class EmpireBrain:
    """Shared memory for the empire, backed by SwarmDB's SQLite database."""

    def __init__(self, db_path: str | Path):
        self.db = SwarmDB(db_path)
        self.db_path = self.db.db_path
        self.db.init()
        self.init()

    # ── internals ──────────────────────────────────────────

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path))
        conn.row_factory = sqlite3.Row
        return conn

    def init(self) -> None:
        """Create the brain schema if it does not already exist."""
        with closing(self._connect()) as conn:
            conn.executescript(_BRAIN_SCHEMA)
            conn.commit()

    # ── goals ──────────────────────────────────────────────

    def set_goal(
        self,
        title: str,
        description: str = "",
        parent_id: str | None = None,
    ) -> str:
        """Create a goal and return its id."""
        goal_id = str(uuid.uuid4())
        with closing(self._connect()) as conn:
            conn.execute(
                """
                INSERT INTO goals (id, title, description, status, parent_id, created_at)
                VALUES (?, ?, ?, 'active', ?, ?)
                """,
                (goal_id, title, description, parent_id, _now()),
            )
            conn.commit()
        return goal_id

    def update_goal(
        self,
        goal_id: str,
        status: str,
        completed_at: float | None = None,
    ) -> None:
        """Update a goal's status, stamping completion time when done."""
        if completed_at is None and status in ("done", "completed", "complete"):
            completed_at = _now()
        with closing(self._connect()) as conn:
            conn.execute(
                "UPDATE goals SET status = ?, completed_at = ? WHERE id = ?",
                (status, completed_at, goal_id),
            )
            conn.commit()

    def get_active_goals(self) -> list[dict[str, Any]]:
        """Return all goals still marked active."""
        with closing(self._connect()) as conn:
            rows = conn.execute(
                "SELECT * FROM goals WHERE status = 'active' ORDER BY created_at"
            ).fetchall()
        return [dict(r) for r in rows]

    def get_all_goals(self) -> list[dict[str, Any]]:
        """Return every goal, newest first."""
        with closing(self._connect()) as conn:
            rows = conn.execute(
                "SELECT * FROM goals ORDER BY created_at DESC"
            ).fetchall()
        return [dict(r) for r in rows]

    # ── context ────────────────────────────────────────────

    def set_context(self, agent_name: str, key: str, value: Any) -> None:
        """Upsert a single key/value fact for an agent."""
        if not isinstance(value, str):
            value = json.dumps(value)
        with closing(self._connect()) as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO contexts (agent_name, key, value, updated_at)
                VALUES (?, ?, ?, ?)
                """,
                (agent_name, key, value, _now()),
            )
            conn.commit()

    def get_context(self, agent_name: str) -> dict[str, str]:
        """Return all key/value pairs known for an agent."""
        with closing(self._connect()) as conn:
            rows = conn.execute(
                "SELECT key, value FROM contexts WHERE agent_name = ?",
                (agent_name,),
            ).fetchall()
        return {r["key"]: r["value"] for r in rows}

    # ── artifacts ──────────────────────────────────────────

    def register_artifact(
        self,
        goal_id: str | None,
        agent_name: str,
        type: str,
        path: str,
        summary: str = "",
    ) -> str:
        """Record an artifact produced by an agent and return its id."""
        artifact_id = str(uuid.uuid4())
        with closing(self._connect()) as conn:
            conn.execute(
                """
                INSERT INTO artifacts (
                    id, goal_id, agent_name, type, path, summary, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (artifact_id, goal_id, agent_name, type, path, summary, _now()),
            )
            conn.commit()
        return artifact_id

    def get_artifacts(
        self,
        goal_id: str | None = None,
        agent_name: str | None = None,
    ) -> list[dict[str, Any]]:
        """Return artifacts, optionally filtered by goal and/or agent."""
        query = "SELECT * FROM artifacts"
        clauses: list[str] = []
        params: list[Any] = []
        if goal_id is not None:
            clauses.append("goal_id = ?")
            params.append(goal_id)
        if agent_name is not None:
            clauses.append("agent_name = ?")
            params.append(agent_name)
        if clauses:
            query += " WHERE " + " AND ".join(clauses)
        query += " ORDER BY created_at DESC"
        with closing(self._connect()) as conn:
            rows = conn.execute(query, params).fetchall()
        return [dict(r) for r in rows]

    # ── activity ───────────────────────────────────────────

    def log_activity(
        self,
        agent_name: str,
        colony: str,
        action: str,
        detail: str = "",
    ) -> None:
        """Append an action to the empire activity log, auto-timestamped."""
        with closing(self._connect()) as conn:
            conn.execute(
                """
                INSERT INTO activity (agent_name, colony, action, detail, timestamp)
                VALUES (?, ?, ?, ?, ?)
                """,
                (agent_name, colony, action, detail, _now()),
            )
            conn.commit()

    def get_recent_activity(
        self,
        limit: int = 50,
        agent_name: str | None = None,
    ) -> list[dict[str, Any]]:
        """Return the most recent activity entries, newest first."""
        query = "SELECT * FROM activity"
        params: list[Any] = []
        if agent_name is not None:
            query += " WHERE agent_name = ?"
            params.append(agent_name)
        query += " ORDER BY timestamp DESC, id DESC LIMIT ?"
        params.append(int(limit))
        with closing(self._connect()) as conn:
            rows = conn.execute(query, params).fetchall()
        return [dict(r) for r in rows]

    # ── summary ────────────────────────────────────────────

    def get_empire_summary(self) -> dict[str, Any]:
        """High-level empire status: active goals, colonies, recent activity."""
        with closing(self._connect()) as conn:
            active_goals = conn.execute(
                "SELECT COUNT(*) AS n FROM goals WHERE status = 'active'"
            ).fetchone()["n"]
            colony_count = conn.execute(
                "SELECT COUNT(DISTINCT colony) AS n FROM activity WHERE colony != ''"
            ).fetchone()["n"]
        return {
            "active_goals": active_goals,
            "colony_count": colony_count,
            "recent_activity": self.get_recent_activity(limit=20),
        }
