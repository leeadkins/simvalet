"""SQLite schema, versioned migrations, errors, and typed row mappers."""

from __future__ import annotations

import json
import sqlite3
import uuid
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from ..models import Device, Lease, Ticket


CURRENT_SCHEMA_VERSION = 3


class SimvaletError(Exception):
    def __init__(self, code: str, message: str, details: Optional[Dict[str, Any]] = None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.details = details or {}

    def to_dict(self) -> Dict[str, Any]:
        payload: Dict[str, Any] = {"code": self.code, "message": self.message}
        if self.details:
            payload["details"] = self.details
        return payload


class StaleFenceError(SimvaletError):
    def __init__(self, message: str = "Lease fence token is stale or lease is no longer active"):
        super().__init__("ERR_STALE_FENCE", message)


def canonical_tags(tags: Sequence[str]) -> List[str]:
    return sorted({t.strip() for t in tags if t and t.strip()})


def tag_fingerprint(tags: Sequence[str]) -> str:
    return json.dumps(canonical_tags(tags), separators=(",", ":"))


def new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:16]}"


SCHEMA_V1_SQL = """
CREATE TABLE IF NOT EXISTS devices (
  udid             TEXT PRIMARY KEY,
  name             TEXT NOT NULL,
  runtime          TEXT NOT NULL,
  tags_json        TEXT NOT NULL,
  bundle_id        TEXT NOT NULL,
  readiness_rule   TEXT NOT NULL,
  enabled          INTEGER NOT NULL DEFAULT 1,
  next_fence_token INTEGER NOT NULL DEFAULT 1,
  last_checked_at  INTEGER,
  last_ready       INTEGER NOT NULL DEFAULT 0,
  last_error       TEXT,
  idle_since       INTEGER
);

CREATE TABLE IF NOT EXISTS tickets (
  id              TEXT PRIMARY KEY,
  seq             INTEGER NOT NULL UNIQUE,
  requested_tags  TEXT NOT NULL,
  pinned_udid     TEXT,
  wait_deadline   INTEGER,
  caller_key      TEXT,
  requester_label TEXT,
  requested_ttl   INTEGER,
  auto_claim      INTEGER NOT NULL DEFAULT 0,
  wake_kind       TEXT NOT NULL,
  wake_target     TEXT,
  result_file     TEXT,
  state           TEXT NOT NULL,
  assigned_udid   TEXT REFERENCES devices(udid),
  created_at      INTEGER NOT NULL,
  ready_at        INTEGER,
  claim_deadline  INTEGER,
  wake_attempts   INTEGER NOT NULL DEFAULT 0,
  wake_delivered  INTEGER NOT NULL DEFAULT 0,
  last_wake_at    INTEGER,
  last_wake_error TEXT
);

CREATE TABLE IF NOT EXISTS leases (
  id              TEXT PRIMARY KEY,
  ticket_id       TEXT NOT NULL UNIQUE REFERENCES tickets(id),
  udid            TEXT NOT NULL REFERENCES devices(udid),
  fence_token     INTEGER NOT NULL,
  holder_pid      INTEGER,
  caller_key      TEXT,
  granted_at      INTEGER NOT NULL,
  expires_at      INTEGER NOT NULL,
  released_at     INTEGER,
  release_reason  TEXT
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_active_lease_per_device
  ON leases(udid) WHERE released_at IS NULL;

CREATE INDEX IF NOT EXISTS idx_tickets_state_seq
  ON tickets(state, seq);

CREATE TABLE IF NOT EXISTS affinity (
  caller_key      TEXT NOT NULL,
  tag_fingerprint TEXT NOT NULL,
  udid            TEXT NOT NULL REFERENCES devices(udid) ON DELETE CASCADE,
  updated_at      INTEGER NOT NULL,
  PRIMARY KEY (caller_key, tag_fingerprint)
);
"""


def _add_column_if_missing(conn: sqlite3.Connection, table: str, column: str, definition: str) -> None:
    cols = {row["name"] for row in conn.execute(f"PRAGMA table_info({table})").fetchall()}
    if column not in cols:
        conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {definition}")


def _migrate_v1(conn: sqlite3.Connection) -> None:
    for stmt in SCHEMA_V1_SQL.strip().split(";"):
        sql = stmt.strip()
        if sql:
            conn.execute(sql)


def _migrate_v2(conn: sqlite3.Connection) -> None:
    _add_column_if_missing(conn, "devices", "archived_at", "INTEGER")
    _add_column_if_missing(conn, "devices", "retry_after", "INTEGER")
    _add_column_if_missing(conn, "tickets", "next_wake_retry_at", "INTEGER")


def _migrate_v3(conn: sqlite3.Connection) -> None:
    _add_column_if_missing(conn, "devices", "booted_by_simvalet", "INTEGER NOT NULL DEFAULT 0")


MIGRATIONS: Sequence[Tuple[int, Callable[[sqlite3.Connection], None]]] = (
    (1, _migrate_v1),
    (2, _migrate_v2),
    (3, _migrate_v3),
)


def row_to_device(row: sqlite3.Row) -> Device:
    return Device(
        udid=row["udid"],
        name=row["name"],
        runtime=row["runtime"],
        tags=json.loads(row["tags_json"]),
        bundle_id=row["bundle_id"],
        readiness_rule=row["readiness_rule"],
        enabled=bool(row["enabled"]),
        next_fence_token=int(row["next_fence_token"]),
        last_checked_at=row["last_checked_at"],
        last_ready=bool(row["last_ready"]),
        last_error=row["last_error"],
        idle_since=row["idle_since"],
        archived_at=row["archived_at"],
        retry_after=row["retry_after"],
        booted_by_simvalet=bool(row["booted_by_simvalet"]),
    )


def row_to_ticket(row: sqlite3.Row, position: int = 0) -> Ticket:
    return Ticket(
        id=row["id"],
        seq=int(row["seq"]),
        requested_tags=json.loads(row["requested_tags"]),
        pinned_udid=row["pinned_udid"],
        wait_deadline=row["wait_deadline"],
        caller_key=row["caller_key"],
        requester_label=row["requester_label"],
        requested_ttl=row["requested_ttl"],
        auto_claim=bool(row["auto_claim"]),
        wake_kind=row["wake_kind"],
        wake_target=row["wake_target"],
        result_file=row["result_file"],
        state=row["state"],
        assigned_udid=row["assigned_udid"],
        created_at=int(row["created_at"]),
        ready_at=row["ready_at"],
        claim_deadline=row["claim_deadline"],
        wake_attempts=int(row["wake_attempts"]),
        wake_delivered=bool(row["wake_delivered"]),
        last_wake_at=row["last_wake_at"],
        last_wake_error=row["last_wake_error"],
        next_wake_retry_at=row["next_wake_retry_at"],
        position=position,
    )


def row_to_lease(row: sqlite3.Row) -> Lease:
    return Lease(
        id=row["id"],
        ticket_id=row["ticket_id"],
        udid=row["udid"],
        fence_token=int(row["fence_token"]),
        holder_pid=row["holder_pid"],
        caller_key=row["caller_key"],
        granted_at=int(row["granted_at"]),
        expires_at=int(row["expires_at"]),
        released_at=row["released_at"],
        release_reason=row["release_reason"],
    )
