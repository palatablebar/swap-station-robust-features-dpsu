"""SQLite WAL state storage, canonical hashing, and atomic JSON export helpers."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import threading
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

DEFAULT_POLICY_PATH = Path(__file__).resolve().parents[3] / "configs" / "swap_feature_policy.json"


def canonical_json_bytes(payload: Any) -> bytes:
    """Serialize arbitrary JSON-compatible data deterministically."""
    text = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return text.encode("utf-8")


def canonical_json_digest(payload: Any, length: int = 16) -> str:
    """Compute a deterministic SHA-256 hex digest over canonical JSON."""
    digest = hashlib.sha256(canonical_json_bytes(payload)).hexdigest()
    return digest[:length] if length > 0 else digest


def atomic_write_json(target_path: str | Path, payload: Any, indent: int = 2) -> Path:
    """Write JSON atomically via same-directory temp file, fsync, and os.replace."""
    dest = Path(target_path)
    dest.parent.mkdir(parents=True, exist_ok=True)
    serialized = json.dumps(payload, ensure_ascii=False, indent=indent, sort_keys=True) + "\n"
    tmp_name = f".{dest.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp"
    tmp_path = dest.parent / tmp_name
    try:
        with open(tmp_path, "w", encoding="utf-8") as handle:
            handle.write(serialized)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, dest)
    except Exception:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass
        raise
    return dest


def load_policy_config(policy_path: str | Path | None = None) -> dict[str, Any]:
    """Load the swap feature runtime policy from JSON."""
    path = Path(policy_path) if policy_path else DEFAULT_POLICY_PATH
    with open(path, "r", encoding="utf-8") as handle:
        data = json.load(handle)
    if not isinstance(data, dict):
        raise ValueError(f"Policy file must decode to a JSON object: {path}")
    return data


class SwapWalStore:
    """Thread-safe SQLite WAL state repository shared across swap feature subsystems."""

    def __init__(self, db_path: str | Path) -> None:
        self._db_path = Path(db_path)
        if str(self._db_path) != ":memory:":
            self._db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._init_schema()

    @property
    def db_path(self) -> Path:
        return self._db_path

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self._db_path), timeout=10.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
        conn.execute("PRAGMA busy_timeout=5000;")
        return conn

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        """Acquire a serialized IMMEDIATE write transaction."""
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE;")
                yield conn
                if conn.in_transaction:
                    conn.execute("COMMIT;")
            except Exception:
                if conn.in_transaction:
                    try:
                        conn.execute("ROLLBACK;")
                    except sqlite3.Error:
                        pass
                raise
            finally:
                conn.close()

    @contextmanager
    def read_connection(self) -> Iterator[sqlite3.Connection]:
        """Acquire a read connection against the WAL database."""
        with self._lock:
            conn = self._connect()
            try:
                yield conn
            finally:
                conn.close()

    def _init_schema(self) -> None:
        ddl_statements = (
            """
            CREATE TABLE IF NOT EXISTS schema_active_state (
                singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1),
                generation INTEGER NOT NULL,
                schema_version TEXT NOT NULL,
                param_digest TEXT NOT NULL,
                operator_params_json TEXT NOT NULL,
                bridge_rules_json TEXT NOT NULL,
                updated_by TEXT NOT NULL,
                updated_at INTEGER NOT NULL
            );
            """,
            """
            CREATE TABLE IF NOT EXISTS schema_generation_history (
                generation INTEGER PRIMARY KEY,
                schema_version TEXT NOT NULL,
                param_digest TEXT NOT NULL,
                operator_params_json TEXT NOT NULL,
                bridge_rules_json TEXT NOT NULL,
                change_note TEXT NOT NULL,
                updated_by TEXT NOT NULL,
                updated_at INTEGER NOT NULL
            );
            """,
            """
            CREATE TABLE IF NOT EXISTS edge_feature_cache (
                cache_key TEXT PRIMARY KEY,
                station_id TEXT NOT NULL,
                window_start INTEGER NOT NULL,
                window_end INTEGER NOT NULL,
                schema_generation INTEGER NOT NULL,
                param_digest TEXT NOT NULL,
                policy_hash TEXT NOT NULL,
                created_at INTEGER NOT NULL,
                expires_at INTEGER NOT NULL,
                status TEXT NOT NULL,
                payload_json TEXT NOT NULL
            );
            """,
            """
            CREATE INDEX IF NOT EXISTS idx_edge_cache_station_gen
                ON edge_feature_cache (station_id, schema_generation, status);
            """,
            """
            CREATE TABLE IF NOT EXISTS feature_lineage_journal (
                batch_id TEXT PRIMARY KEY,
                request_ts INTEGER NOT NULL,
                window_start INTEGER NOT NULL,
                window_end INTEGER NOT NULL,
                schema_generation INTEGER NOT NULL,
                param_digest TEXT NOT NULL,
                station_count INTEGER NOT NULL,
                leaked_events_blocked INTEGER NOT NULL,
                empty_buckets_count INTEGER NOT NULL,
                ood_rejected_count INTEGER NOT NULL,
                fallback_count INTEGER NOT NULL,
                cache_hits INTEGER NOT NULL,
                cache_misses INTEGER NOT NULL,
                reconciled_ok INTEGER NOT NULL,
                payload_digest TEXT NOT NULL,
                export_path TEXT NOT NULL,
                recorded_at INTEGER NOT NULL,
                summary_json TEXT NOT NULL
            );
            """,
        )
        with self.transaction() as conn:
            for stmt in ddl_statements:
                conn.execute(stmt)

    def journal_mode(self) -> str:
        """Return active SQLite journal mode (expected 'wal')."""
        with self.read_connection() as conn:
            row = conn.execute("PRAGMA journal_mode;").fetchone()
            return str(row[0]).lower() if row else "unknown"
