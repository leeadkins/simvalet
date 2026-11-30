"""Single-writer SQLite WAL store composed from focused domain mixins."""

from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

from .devices import DeviceStoreMixin
from .leases import LeaseStoreMixin
from .queue import QueueStoreMixin
from .schema import (
    CURRENT_SCHEMA_VERSION,
    MIGRATIONS,
    SCHEMA_V1_SQL,
    SimvaletError,
    StaleFenceError,
    canonical_tags,
    new_id,
    tag_fingerprint,
)

__all__ = [
    "CURRENT_SCHEMA_VERSION",
    "SCHEMA_V1_SQL",
    "SimvaletError",
    "StaleFenceError",
    "StateDB",
    "canonical_tags",
    "new_id",
    "tag_fingerprint",
]


class StateDB(DeviceStoreMixin, QueueStoreMixin, LeaseStoreMixin):
    """Single-writer SQLite WAL store with versioned migrations and atomic transactions."""

    def __init__(self, db_path: Path):
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.conn = sqlite3.connect(str(db_path), isolation_level=None)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL;")
        self.conn.execute("PRAGMA synchronous=NORMAL;")
        self.conn.execute("PRAGMA foreign_keys=ON;")
        self.conn.execute("PRAGMA busy_timeout=5000;")
        self._apply_migrations()

    def close(self) -> None:
        self.conn.close()

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        self.conn.execute("BEGIN IMMEDIATE;")
        try:
            yield self.conn
            self.conn.execute("COMMIT;")
        except Exception:
            if self.conn.in_transaction:
                self.conn.execute("ROLLBACK;")
            raise

    @property
    def schema_version(self) -> int:
        row = self.conn.execute("PRAGMA user_version").fetchone()
        return int(row[0]) if row else 0

    def _apply_migrations(self) -> None:
        current = self.schema_version
        for version, migrate_fn in MIGRATIONS:
            if current < version:
                with self.transaction() as conn:
                    migrate_fn(conn)
                    conn.execute(f"PRAGMA user_version = {version}")
                current = version
