"""SQLite host registry for omp-fleet swarm mode.

Persists host definitions and session history so the swarm survives MCP
server restarts. Uses the stdlib ``sqlite3`` module (no extra dependencies);
a fresh connection is opened per operation, which keeps things thread-safe
and is plenty fast for a registry of this size.
"""

from __future__ import annotations

import json
import sqlite3
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def _utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()


def _parse_labels(raw: Any) -> dict[str, str]:
    """Best-effort decode of a labels value stored as JSON."""
    if raw is None:
        return {}
    if isinstance(raw, dict):
        return {str(k): str(v) for k, v in raw.items()}
    if isinstance(raw, str):
        raw = raw.strip()
        if not raw:
            return {}
        try:
            data = json.loads(raw)
        except (ValueError, TypeError):
            return {}
        if isinstance(data, dict):
            return {str(k): str(v) for k, v in data.items()}
    return {}


_SCHEMA = """
CREATE TABLE IF NOT EXISTS hosts (
    name          TEXT PRIMARY KEY,
    transport     TEXT    NOT NULL DEFAULT 'ssh',
    ssh_host      TEXT    NOT NULL DEFAULT '',
    ssh_port      INTEGER NOT NULL DEFAULT 22,
    omp_binary    TEXT    NOT NULL DEFAULT 'omp',
    sessions_dir  TEXT    NOT NULL DEFAULT '/tmp/omp-fleet-sessions',
    max_sessions  INTEGER NOT NULL DEFAULT 3,
    labels_json   TEXT    NOT NULL DEFAULT '{}',
    enabled       INTEGER NOT NULL DEFAULT 1,
    last_seen     TEXT,
    total_tasks   INTEGER NOT NULL DEFAULT 0,
    total_errors  INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS sessions (
    id           TEXT PRIMARY KEY,
    host_name    TEXT NOT NULL,
    name         TEXT NOT NULL DEFAULT '',
    role         TEXT NOT NULL DEFAULT 'worker',
    status       TEXT NOT NULL DEFAULT 'running',
    started_at   TEXT,
    ended_at     TEXT,
    session_file TEXT NOT NULL DEFAULT '',
    collab_link  TEXT NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS idx_sessions_host ON sessions(host_name);
CREATE INDEX IF NOT EXISTS idx_sessions_status ON sessions(status);

CREATE TABLE IF NOT EXISTS device_provision (
    host_name      TEXT PRIMARY KEY REFERENCES hosts(name) ON DELETE CASCADE,
    status         TEXT    NOT NULL DEFAULT 'new',
    step           TEXT    NOT NULL DEFAULT '',
    step_index     INTEGER NOT NULL DEFAULT 0,
    total_steps    INTEGER NOT NULL DEFAULT 7,
    installed_apps TEXT    NOT NULL DEFAULT '{}',
    ssh_key_auth   INTEGER NOT NULL DEFAULT 0,
    omp_config_synced INTEGER NOT NULL DEFAULT 0,
    last_provision_at TEXT,
    provision_errors  TEXT    NOT NULL DEFAULT '[]',
    first_seen_at  TEXT,
    created_at     TEXT    NOT NULL DEFAULT (datetime('now'))
);

CREATE INDEX IF NOT EXISTS idx_provision_status ON device_provision(status);
"""


class SwarmDB:
    """Persistent host + session registry backed by SQLite."""

    def __init__(self, db_path: str | Path):
        self.db_path = Path(db_path)
        if self.db_path.parent and str(self.db_path.parent) not in ("", "."):
            self.db_path.parent.mkdir(parents=True, exist_ok=True)

    # ── internals ──────────────────────────────────────────

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path))
        conn.row_factory = sqlite3.Row
        return conn

    # ── schema ─────────────────────────────────────────────

    def init(self) -> None:
        """Create the schema if it does not already exist."""
        with closing(self._connect()) as conn:
            conn.executescript(_SCHEMA)
            conn.commit()

    # ── host CRUD ──────────────────────────────────────────

    def add_host(
        self,
        name: str,
        transport: str = "ssh",
        ssh_host: str = "",
        ssh_port: int = 22,
        max_sessions: int = 3,
        labels: dict[str, str] | None = None,
        omp_binary: str = "omp",
        sessions_dir: str = "/tmp/omp-fleet-sessions",
        enabled: bool = True,
    ) -> None:
        """Insert or update a host definition."""
        labels_json = json.dumps(labels or {})
        with closing(self._connect()) as conn:
            conn.execute(
                """
                INSERT INTO hosts (
                    name, transport, ssh_host, ssh_port, omp_binary,
                    sessions_dir, max_sessions, labels_json, enabled
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(name) DO UPDATE SET
                    transport    = excluded.transport,
                    ssh_host     = excluded.ssh_host,
                    ssh_port     = excluded.ssh_port,
                    omp_binary   = excluded.omp_binary,
                    sessions_dir = excluded.sessions_dir,
                    max_sessions = excluded.max_sessions,
                    labels_json  = excluded.labels_json,
                    enabled      = excluded.enabled
                """,
                (
                    name, transport, ssh_host, int(ssh_port), omp_binary,
                    sessions_dir, int(max_sessions), labels_json, int(bool(enabled)),
                ),
            )
            conn.commit()

    def get_hosts(self, enabled_only: bool = False) -> list[dict[str, Any]]:
        """Return all host definitions as plain dicts."""
        query = "SELECT * FROM hosts"
        if enabled_only:
            query += " WHERE enabled = 1"
        query += " ORDER BY name"
        with closing(self._connect()) as conn:
            rows = conn.execute(query).fetchall()
        return [self._host_row(r) for r in rows]

    def get_host(self, name: str) -> dict[str, Any] | None:
        with closing(self._connect()) as conn:
            row = conn.execute(
                "SELECT * FROM hosts WHERE name = ?", (name,)
            ).fetchone()
        return self._host_row(row) if row else None

    def remove_host(self, name: str) -> None:
        """Delete a host definition and its session history."""
        with closing(self._connect()) as conn:
            conn.execute("DELETE FROM sessions WHERE host_name = ?", (name,))
            conn.execute("DELETE FROM hosts WHERE name = ?", (name,))
            conn.commit()

    def mark_seen(self, name: str) -> None:
        """Record that a host was observed healthy just now."""
        with closing(self._connect()) as conn:
            conn.execute(
                "UPDATE hosts SET last_seen = ? WHERE name = ?", (_utcnow(), name)
            )
            conn.commit()

    @staticmethod
    def _host_row(row: sqlite3.Row) -> dict[str, Any]:
        return {
            "name": row["name"],
            "transport": row["transport"],
            "ssh_host": row["ssh_host"],
            "ssh_port": row["ssh_port"],
            "omp_binary": row["omp_binary"],
            "sessions_dir": row["sessions_dir"],
            "max_sessions": row["max_sessions"],
            "labels": _parse_labels(row["labels_json"]),
            "enabled": bool(row["enabled"]),
            "last_seen": row["last_seen"],
            "total_tasks": row["total_tasks"],
            "total_errors": row["total_errors"],
        }

    # ── session history ────────────────────────────────────

    def record_session(
        self,
        session_id: str,
        host_name: str,
        name: str = "",
        role: str = "worker",
        status: str = "running",
        session_file: str = "",
        collab_link: str = "",
    ) -> None:
        """Insert or replace a session record, stamping its start time."""
        with closing(self._connect()) as conn:
            conn.execute(
                """
                INSERT INTO sessions (
                    id, host_name, name, role, status,
                    started_at, session_file, collab_link
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                    host_name    = excluded.host_name,
                    name         = excluded.name,
                    role         = excluded.role,
                    status       = excluded.status,
                    session_file = excluded.session_file,
                    collab_link  = excluded.collab_link
                """,
                (
                    session_id, host_name, name, role, status,
                    _utcnow(), session_file, collab_link,
                ),
            )
            conn.commit()

    def update_session(
        self,
        session_id: str,
        status: str,
        ended_at: str | None = None,
    ) -> None:
        """Update a session's status and (optionally) end time."""
        with closing(self._connect()) as conn:
            conn.execute(
                "UPDATE sessions SET status = ?, ended_at = ? WHERE id = ?",
                (status, ended_at or _utcnow(), session_id),
            )
            conn.commit()

    def get_sessions(self, host_name: str | None = None) -> list[dict[str, Any]]:
        """Return session records, optionally filtered by host."""
        query = "SELECT * FROM sessions"
        params: tuple[Any, ...] = ()
        if host_name is not None:
            query += " WHERE host_name = ?"
            params = (host_name,)
        query += " ORDER BY started_at DESC"
        with closing(self._connect()) as conn:
            rows = conn.execute(query, params).fetchall()
        return [dict(r) for r in rows]

    # ── stats ──────────────────────────────────────────────

    def get_host_stats(self) -> list[dict[str, Any]]:
        """Per-host load with session counts and error rates."""
        with closing(self._connect()) as conn:
            rows = conn.execute(
                """
                SELECT
                    h.name                     AS name,
                    h.transport                AS transport,
                    h.max_sessions             AS max_sessions,
                    h.enabled                  AS enabled,
                    h.last_seen                AS last_seen,
                    h.total_tasks              AS total_tasks,
                    h.total_errors             AS total_errors,
                    COUNT(s.id)                AS session_count,
                    SUM(CASE WHEN s.status = 'running' THEN 1 ELSE 0 END)
                                               AS active_sessions,
                    SUM(CASE WHEN s.status IN ('error', 'failed') THEN 1 ELSE 0 END)
                                               AS error_sessions
                FROM hosts h
                LEFT JOIN sessions s ON s.host_name = h.name
                GROUP BY h.name
                ORDER BY h.name
                """
            ).fetchall()

        stats: list[dict[str, Any]] = []
        for row in rows:
            session_count = row["session_count"] or 0
            error_sessions = row["error_sessions"] or 0
            stats.append({
                "name": row["name"],
                "transport": row["transport"],
                "max_sessions": row["max_sessions"],
                "enabled": bool(row["enabled"]),
                "last_seen": row["last_seen"],
                "session_count": session_count,
                "active_sessions": row["active_sessions"] or 0,
                "error_sessions": error_sessions,
                "total_tasks": row["total_tasks"],
                "total_errors": row["total_errors"],
                "error_rate": (
                    error_sessions / session_count if session_count else 0.0
                ),
            })
        return stats

    def close(self) -> None:
        """Provided for symmetry; connections are per-call and already closed."""

    # ── device provisioning ────────────────────────────────

    def init_provision(self, host_name: str) -> None:
        """Create a device_provision row if none exists (first-seen)."""
        with closing(self._connect()) as conn:
            existing = conn.execute(
                "SELECT 1 FROM device_provision WHERE host_name = ?", (host_name,)
            ).fetchone()
            if not existing:
                now = _utcnow()
                conn.execute(
                    """INSERT INTO device_provision
                       (host_name, status, step, step_index, total_steps, first_seen_at)
                       VALUES (?, 'new', 'ssh_connectivity', 0, 7, ?)""",
                    (host_name, now),
                )
                conn.commit()

    def get_provision(self, host_name: str) -> dict[str, Any] | None:
        """Return provisioning state for a host."""
        with closing(self._connect()) as conn:
            row = conn.execute(
                "SELECT * FROM device_provision WHERE host_name = ?", (host_name,)
            ).fetchone()
        if not row:
            return None
        return {
            "host_name": row["host_name"],
            "status": row["status"],
            "step": row["step"],
            "step_index": row["step_index"],
            "total_steps": row["total_steps"],
            "installed_apps": _parse_labels(row["installed_apps"]),
            "ssh_key_auth": row["ssh_key_auth"],
            "omp_config_synced": bool(row["omp_config_synced"]),
            "last_provision_at": row["last_provision_at"],
            "provision_errors": json.loads(row["provision_errors"] or "[]"),
            "first_seen_at": row["first_seen_at"],
            "created_at": row["created_at"],
        }

    def list_provisions(self) -> list[dict[str, Any]]:
        """Return provisioning state for all hosts."""
        with closing(self._connect()) as conn:
            rows = conn.execute(
                "SELECT * FROM device_provision ORDER BY created_at"
            ).fetchall()
        result: list[dict[str, Any]] = []
        for row in rows:
            result.append({
                "host_name": row["host_name"],
                "status": row["status"],
                "step": row["step"],
                "step_index": row["step_index"],
                "total_steps": row["total_steps"],
                "installed_apps": _parse_labels(row["installed_apps"]),
                "ssh_key_auth": row["ssh_key_auth"],
                "omp_config_synced": bool(row["omp_config_synced"]),
                "last_provision_at": row["last_provision_at"],
                "provision_errors": json.loads(row["provision_errors"] or "[]"),
                "first_seen_at": row["first_seen_at"],
                "created_at": row["created_at"],
            })
        return result

    def update_provision(
        self,
        host_name: str,
        *,
        status: str | None = None,
        step: str | None = None,
        step_index: int | None = None,
        total_steps: int | None = None,
        installed_apps: dict[str, str] | None = None,
        ssh_key_auth: int | None = None,
        omp_config_synced: bool | None = None,
        add_error: str | None = None,
    ) -> None:
        """Update provisioning state for a host."""
        with closing(self._connect()) as conn:
            now = _utcnow()
            # Fetch current values for fields we might only partially update
            row = conn.execute(
                "SELECT * FROM device_provision WHERE host_name = ?", (host_name,)
            ).fetchone()
            if row is None:
                return

            new_status = status if status is not None else row["status"]
            new_step = step if step is not None else row["step"]
            new_step_index = step_index if step_index is not None else row["step_index"]
            new_total = total_steps if total_steps is not None else row["total_steps"]
            new_ssh = ssh_key_auth if ssh_key_auth is not None else row["ssh_key_auth"]
            new_omp = (1 if omp_config_synced else 0) if omp_config_synced is not None else row["omp_config_synced"]

            apps_json = row["installed_apps"]
            if installed_apps is not None:
                apps_json = json.dumps(installed_apps)

            errors = json.loads(row["provision_errors"] or "[]")
            if add_error:
                errors.append({"at": now, "message": add_error})

            conn.execute(
                """UPDATE device_provision SET
                   status=?, step=?, step_index=?, total_steps=?,
                   installed_apps=?, ssh_key_auth=?, omp_config_synced=?,
                   last_provision_at=?, provision_errors=?
                   WHERE host_name=?""",
                (
                    new_status, new_step, new_step_index, new_total,
                    apps_json, new_ssh, new_omp,
                    now, json.dumps(errors), host_name,
                ),
            )
            conn.commit()

    def delete_provision(self, host_name: str) -> None:
        """Remove provisioning state for a host."""
        with closing(self._connect()) as conn:
            conn.execute(
                "DELETE FROM device_provision WHERE host_name = ?", (host_name,)
            )
            conn.commit()
