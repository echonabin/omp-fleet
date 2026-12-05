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

import hashlib
import json
import logging
import math
import sqlite3
import struct
import time
import uuid
from contextlib import closing
from pathlib import Path
from typing import Any

from .swarm_db import SwarmDB

try:  # sqlite-vec provides the vec0 virtual table used for semantic recall.
    import sqlite_vec
except ImportError:  # pragma: no cover - exercised only when the dep is absent
    sqlite_vec = None  # type: ignore[assignment]

logger = logging.getLogger(__name__)

# Dimensionality of the local embedding space. Kept small so the hash-shingle
# embedding stays cheap while still giving useful lexical similarity.
EMBEDDING_DIM = 256
_SHINGLE = 3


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

CREATE TABLE IF NOT EXISTS memories (
    id            TEXT PRIMARY KEY,
    agent_name    TEXT NOT NULL,
    content       TEXT NOT NULL,
    embedding     BLOB NOT NULL,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    created_at    REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_goals_status ON goals(status);
CREATE INDEX IF NOT EXISTS idx_goals_parent ON goals(parent_id);
CREATE INDEX IF NOT EXISTS idx_artifacts_goal ON artifacts(goal_id);
CREATE INDEX IF NOT EXISTS idx_artifacts_agent ON artifacts(agent_name);
CREATE INDEX IF NOT EXISTS idx_activity_agent ON activity(agent_name);
CREATE INDEX IF NOT EXISTS idx_activity_time ON activity(timestamp);
CREATE INDEX IF NOT EXISTS idx_memories_agent ON memories(agent_name);
"""

# vec0 virtual table for KNN search. Its implicit ``rowid`` is matched to the
# ``rowid`` of the corresponding ``memories`` row, so no extra link table (and
# no TEXT primary key support) is needed.
_MEMORIES_VEC_SCHEMA = (
    "CREATE VIRTUAL TABLE IF NOT EXISTS memories_vec "
    f"USING vec0(embedding float[{EMBEDDING_DIM}])"
)


def _load_sqlite_vec(conn: sqlite3.Connection) -> bool:
    """Load the sqlite-vec extension onto ``conn``; ``False`` if unavailable."""
    if sqlite_vec is None:
        return False
    try:
        conn.enable_load_extension(True)
        try:
            sqlite_vec.load(conn)
        finally:
            conn.enable_load_extension(False)
        return True
    except (AttributeError, sqlite3.Error) as exc:  # pragma: no cover
        logger.debug("sqlite-vec extension could not be loaded: %s", exc)
        return False


def _embed_text(text: str) -> list[float]:
    """Deterministic 256-dim embedding from character-shingle hashing.

    The content is lowercased and split into overlapping 3-character shingles;
    each shingle is hashed (blake2b) into one of :data:`EMBEDDING_DIM` buckets
    with a sign from the digest, accumulated, then L2-normalised. This needs no
    ML dependencies while still producing a fingerprint whose L2 distance is a
    usable proxy for lexical similarity at small scale.
    """
    vec = [0.0] * EMBEDDING_DIM
    text = (text or "").strip().lower()
    if not text:
        return vec
    if len(text) <= _SHINGLE:
        shingles = [text]
    else:
        shingles = [text[i:i + _SHINGLE] for i in range(len(text) - _SHINGLE + 1)]
    for shingle in shingles:
        digest = hashlib.blake2b(shingle.encode("utf-8"), digest_size=8).digest()
        h = int.from_bytes(digest, "little")
        bucket = h % EMBEDDING_DIM
        vec[bucket] += 1.0 if (h >> 63) & 1 else -1.0
    norm = math.sqrt(sum(x * x for x in vec))
    if norm > 0.0:
        vec = [x / norm for x in vec]
    return vec


def _pack_embedding(vec: list[float]) -> bytes:
    """Serialise an embedding as little-endian float32 bytes for vec0."""
    return struct.pack(f"<{len(vec)}f", *vec)


def _now() -> float:
    return time.time()


class EmpireBrain:
    """Shared memory for the empire, backed by SwarmDB's SQLite database."""

    def __init__(self, db_path: str | Path):
        self.db = SwarmDB(db_path)
        self.db_path = self.db.db_path
        self._vec_ready = False
        self.db.init()
        self.init()

    # ── internals ──────────────────────────────────────────

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path))
        conn.row_factory = sqlite3.Row
        # vec0 lives in the sqlite-vec extension, which must be loaded on every
        # connection (SQLite does not load extensions per-database).
        _load_sqlite_vec(conn)
        return conn

    def init(self) -> None:
        """Create the brain schema (and the vec0 index) if missing."""
        with closing(self._connect()) as conn:
            conn.executescript(_BRAIN_SCHEMA)
            if sqlite_vec is not None:
                try:
                    conn.execute(_MEMORIES_VEC_SCHEMA)
                    self._vec_ready = True
                except sqlite3.Error as exc:  # pragma: no cover
                    logger.warning("sqlite-vec index unavailable: %s", exc)
            conn.commit()

    def _require_vec(self) -> None:
        if not self._vec_ready:
            raise RuntimeError(
                "semantic memory requires the 'sqlite-vec' extension; "
                "install it and recreate the brain"
            )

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

    # ── memories (semantic) ────────────────────────────────

    def remember(
        self,
        agent_name: str,
        content: str,
        metadata: dict[str, Any] | None = None,
        embedding: list[float] | None = None,
    ) -> str:
        """Store ``content`` as a semantic memory and return its id."""
        vec = list(embedding) if embedding is not None else _embed_text(content)
        if len(vec) != EMBEDDING_DIM:
            raise ValueError(
                f"embedding must have {EMBEDDING_DIM} dimensions, got {len(vec)}"
            )
        blob = _pack_embedding(vec)
        memory_id = str(uuid.uuid4())
        metadata_json = json.dumps(metadata) if metadata is not None else "{}"
        with closing(self._connect()) as conn:
            cur = conn.execute(
                """
                INSERT INTO memories
                    (id, agent_name, content, embedding, metadata_json, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (memory_id, agent_name, content, blob, metadata_json, _now()),
            )
            if self._vec_ready:
                conn.execute(
                    "INSERT INTO memories_vec (rowid, embedding) VALUES (?, ?)",
                    (cur.lastrowid, blob),
                )
            conn.commit()
        return memory_id

    def recall(
        self,
        agent_name: str,
        query: str,
        limit: int = 10,
        embedding: list[float] | None = None,
    ) -> list[dict[str, Any]]:
        """Return the ``limit`` memories for ``agent_name`` most similar to query."""
        vec = list(embedding) if embedding is not None else _embed_text(query)
        if len(vec) != EMBEDDING_DIM:
            raise ValueError(f"embedding must have {EMBEDDING_DIM} dimensions")

        if self._vec_ready:
            return self._recall_vec(agent_name, vec, limit)
        else:
            return self._recall_bruteforce(agent_name, vec, limit)

    def _recall_vec(self, agent_name: str, vec: list[float], limit: int) -> list[dict[str, Any]]:
        """KNN via vec0 virtual table (requires sqlite-vec)."""
        with closing(self._connect()) as conn:
            rows = conn.execute(
                """
                SELECT m.id, m.agent_name, m.content, m.metadata_json, m.created_at, v.distance
                FROM memories_vec v JOIN memories m ON m.rowid = v.rowid
                WHERE v.embedding MATCH ? AND k = ? AND m.agent_name = ?
                ORDER BY v.distance
                """,
                (_pack_embedding(vec), int(limit), agent_name),
            ).fetchall()
        return self._rows_to_results(rows)

    def _recall_bruteforce(self, agent_name: str, vec: list[float], limit: int) -> list[dict[str, Any]]:
        """Brute-force cosine similarity when sqlite-vec is unavailable."""
        with closing(self._connect()) as conn:
            rows = conn.execute(
                "SELECT id, agent_name, content, metadata_json, created_at, embedding "
                "FROM memories WHERE agent_name = ?", (agent_name,)
            ).fetchall()

        scored = []
        for row in rows:
            blob = row["embedding"]
            if not blob:
                continue
            stored = list(struct.unpack(f"<{EMBEDDING_DIM}f", blob))
            dot = sum(a * b for a, b in zip(vec, stored))
            distance = 1.0 - dot
            scored.append((distance, row))

        scored.sort(key=lambda x: x[0])
        top_rows = [(r, d) for d, r in scored[:limit]]
        return self._rows_to_results(top_rows)

    def _rows_to_results(self, rows) -> list[dict[str, Any]]:
        results: list[dict[str, Any]] = []
        for item in rows:
            if isinstance(item, tuple):
                row, distance = item
            else:
                row, distance = item, item.get("distance", 0.0)
            try:
                metadata = json.loads(row["metadata_json"] or "{}")
            except (TypeError, ValueError):
                metadata = {}
            results.append({
                "id": row["id"], "agent_name": row["agent_name"],
                "content": row["content"], "metadata": metadata,
                "distance": distance,
            })
        return results

    def forget(self, memory_id: str) -> bool:
        """Delete a memory and its embedding; ``True`` if it existed."""
        self._require_vec()
        with closing(self._connect()) as conn:
            row = conn.execute(
                "SELECT rowid FROM memories WHERE id = ?", (memory_id,)
            ).fetchone()
            if row is None:
                return False
            conn.execute("DELETE FROM memories_vec WHERE rowid = ?", (row["rowid"],))
            conn.execute("DELETE FROM memories WHERE id = ?", (memory_id,))
            conn.commit()
        return True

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
