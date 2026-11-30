"""SQLite WAL state store for simvaletd.

Schema stores only labels, UDIDs, handles, fence tokens, and timestamps.
No credentials, keychain values, tokens, or account PII are ever stored here.
"""

from __future__ import annotations

import json
import sqlite3
import time
import uuid
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple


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


SCHEMA_SQL = """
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


def _row_to_device(row: sqlite3.Row) -> Dict[str, Any]:
    return {
        "udid": row["udid"],
        "name": row["name"],
        "runtime": row["runtime"],
        "tags": json.loads(row["tags_json"]),
        "bundle_id": row["bundle_id"],
        "readiness_rule": row["readiness_rule"],
        "enabled": bool(row["enabled"]),
        "next_fence_token": row["next_fence_token"],
        "last_checked_at": row["last_checked_at"],
        "last_ready": bool(row["last_ready"]),
        "last_error": row["last_error"],
        "idle_since": row["idle_since"],
    }


def _row_to_ticket(row: sqlite3.Row) -> Dict[str, Any]:
    return {
        "id": row["id"],
        "seq": row["seq"],
        "requested_tags": json.loads(row["requested_tags"]),
        "pinned_udid": row["pinned_udid"],
        "wait_deadline": row["wait_deadline"],
        "caller_key": row["caller_key"],
        "requester_label": row["requester_label"],
        "requested_ttl": row["requested_ttl"],
        "auto_claim": bool(row["auto_claim"]),
        "wake_kind": row["wake_kind"],
        "wake_target": row["wake_target"],
        "result_file": row["result_file"],
        "state": row["state"],
        "assigned_udid": row["assigned_udid"],
        "created_at": row["created_at"],
        "ready_at": row["ready_at"],
        "claim_deadline": row["claim_deadline"],
        "wake_attempts": row["wake_attempts"],
        "wake_delivered": bool(row["wake_delivered"]),
        "last_wake_at": row["last_wake_at"],
        "last_wake_error": row["last_wake_error"],
    }


def _row_to_lease(row: sqlite3.Row) -> Dict[str, Any]:
    return {
        "id": row["id"],
        "ticket_id": row["ticket_id"],
        "udid": row["udid"],
        "fence_token": row["fence_token"],
        "holder_pid": row["holder_pid"],
        "caller_key": row["caller_key"],
        "granted_at": row["granted_at"],
        "expires_at": row["expires_at"],
        "released_at": row["released_at"],
        "release_reason": row["release_reason"],
    }


class StateDB:
    """Single-writer SQLite WAL store for simvalet."""

    def __init__(self, db_path: Path):
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.conn = sqlite3.connect(str(db_path), isolation_level=None)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL;")
        self.conn.execute("PRAGMA synchronous=NORMAL;")
        self.conn.execute("PRAGMA foreign_keys=ON;")
        self.conn.execute("PRAGMA busy_timeout=5000;")
        self.conn.executescript(SCHEMA_SQL)

    def close(self) -> None:
        self.conn.close()

    def _begin(self) -> None:
        self.conn.execute("BEGIN IMMEDIATE;")

    def _commit(self) -> None:
        self.conn.execute("COMMIT;")

    def _rollback(self) -> None:
        if self.conn.in_transaction:
            self.conn.execute("ROLLBACK;")

    # --- Devices / Pool ---

    def add_device(
        self,
        *,
        udid: str,
        name: str,
        runtime: str,
        tags: Sequence[str],
        bundle_id: str,
        readiness_rule: str,
        ready: bool,
        error: Optional[str] = None,
        now: Optional[int] = None,
    ) -> Dict[str, Any]:
        ts = int(now if now is not None else time.time())
        tags_json = tag_fingerprint(tags)
        self._begin()
        try:
            existing = self.conn.execute(
                "SELECT udid FROM devices WHERE udid = ?", (udid,)
            ).fetchone()
            if existing:
                self.conn.execute(
                    """
                    UPDATE devices
                    SET name = ?, runtime = ?, tags_json = ?, bundle_id = ?,
                        readiness_rule = ?, enabled = 1, last_checked_at = ?,
                        last_ready = ?, last_error = ?
                    WHERE udid = ?
                    """,
                    (
                        name,
                        runtime,
                        tags_json,
                        bundle_id,
                        readiness_rule,
                        ts,
                        1 if ready else 0,
                        error,
                        udid,
                    ),
                )
            else:
                self.conn.execute(
                    """
                    INSERT INTO devices (
                      udid, name, runtime, tags_json, bundle_id, readiness_rule,
                      enabled, next_fence_token, last_checked_at, last_ready, last_error, idle_since
                    ) VALUES (?, ?, ?, ?, ?, ?, 1, 1, ?, ?, ?, NULL)
                    """,
                    (
                        udid,
                        name,
                        runtime,
                        tags_json,
                        bundle_id,
                        readiness_rule,
                        ts,
                        1 if ready else 0,
                        error,
                    ),
                )
            row = self.conn.execute("SELECT * FROM devices WHERE udid = ?", (udid,)).fetchone()
            self._commit()
            return _row_to_device(row)
        except Exception:
            self._rollback()
            raise

    def remove_device(self, udid: str) -> None:
        self._begin()
        try:
            dev = self.conn.execute("SELECT * FROM devices WHERE udid = ?", (udid,)).fetchone()
            if not dev:
                raise SimvaletError("ERR_DEVICE_NOT_FOUND", f"Device {udid} is not registered in pool")
            active = self.conn.execute(
                "SELECT id FROM leases WHERE udid = ? AND released_at IS NULL", (udid,)
            ).fetchone()
            if active:
                raise SimvaletError(
                    "ERR_DEVICE_BUSY",
                    f"Device {udid} currently has an active lease ({active['id']}); release it first",
                )
            in_flight = self.conn.execute(
                "SELECT id FROM tickets WHERE assigned_udid = ? AND state IN ('preparing', 'ready')",
                (udid,),
            ).fetchone()
            if in_flight:
                raise SimvaletError(
                    "ERR_DEVICE_BUSY",
                    f"Device {udid} is currently assigned to ticket {in_flight['id']}",
                )
            self.conn.execute("DELETE FROM affinity WHERE udid = ?", (udid,))
            self.conn.execute("UPDATE tickets SET assigned_udid = NULL WHERE assigned_udid = ?", (udid,))
            # Keep historical leases only if none exist; if historical leases exist, delete them or disable?
            # Clean pool removal: remove historical lease rows referencing this removed pool entry so FK succeeds.
            self.conn.execute("DELETE FROM leases WHERE udid = ?", (udid,))
            self.conn.execute("DELETE FROM devices WHERE udid = ?", (udid,))
            self._commit()
        except Exception:
            self._rollback()
            raise

    def set_device_enabled(self, udid: str, enabled: bool) -> Dict[str, Any]:
        self._begin()
        try:
            cur = self.conn.execute(
                "UPDATE devices SET enabled = ? WHERE udid = ?",
                (1 if enabled else 0, udid),
            )
            if cur.rowcount == 0:
                raise SimvaletError("ERR_DEVICE_NOT_FOUND", f"Device {udid} is not registered in pool")
            row = self.conn.execute("SELECT * FROM devices WHERE udid = ?", (udid,)).fetchone()
            self._commit()
            return _row_to_device(row)
        except Exception:
            self._rollback()
            raise

    def update_device_readiness(
        self,
        udid: str,
        ready: bool,
        error: Optional[str] = None,
        name: Optional[str] = None,
        runtime: Optional[str] = None,
        now: Optional[int] = None,
    ) -> Optional[Dict[str, Any]]:
        ts = int(now if now is not None else time.time())
        self._begin()
        try:
            row = self.conn.execute("SELECT * FROM devices WHERE udid = ?", (udid,)).fetchone()
            if not row:
                self._rollback()
                return None
            self.conn.execute(
                """
                UPDATE devices
                SET last_checked_at = ?, last_ready = ?, last_error = ?,
                    name = COALESCE(?, name), runtime = COALESCE(?, runtime)
                WHERE udid = ?
                """,
                (ts, 1 if ready else 0, error, name, runtime, udid),
            )
            updated = self.conn.execute("SELECT * FROM devices WHERE udid = ?", (udid,)).fetchone()
            self._commit()
            return _row_to_device(updated)
        except Exception:
            self._rollback()
            raise

    def set_device_idle_since(self, udid: str, idle_since: Optional[int]) -> None:
        self._begin()
        try:
            self.conn.execute(
                "UPDATE devices SET idle_since = ? WHERE udid = ?",
                (idle_since, udid),
            )
            self._commit()
        except Exception:
            self._rollback()
            raise

    def get_device(self, udid: str) -> Optional[Dict[str, Any]]:
        row = self.conn.execute("SELECT * FROM devices WHERE udid = ?", (udid,)).fetchone()
        return _row_to_device(row) if row else None

    def list_devices(self) -> List[Dict[str, Any]]:
        rows = self.conn.execute("SELECT * FROM devices ORDER BY udid ASC").fetchall()
        return [_row_to_device(r) for r in rows]

    # --- Tickets ---

    def create_ticket(
        self,
        *,
        requested_tags: Sequence[str],
        pinned_udid: Optional[str] = None,
        wait_deadline: Optional[int] = None,
        caller_key: Optional[str] = None,
        requester_label: Optional[str] = None,
        requested_ttl: Optional[int] = None,
        auto_claim: bool = False,
        wake_kind: str = "none",
        wake_target: Optional[str] = None,
        result_file: Optional[str] = None,
        now: Optional[int] = None,
    ) -> Dict[str, Any]:
        ts = int(now if now is not None else time.time())
        tags_json = tag_fingerprint(requested_tags)
        self._begin()
        try:
            if pinned_udid:
                dev = self.conn.execute(
                    "SELECT * FROM devices WHERE udid = ?", (pinned_udid,)
                ).fetchone()
                if not dev:
                    raise SimvaletError(
                        "ERR_PINNED_DEVICE_NOT_FOUND",
                        f"Pinned device {pinned_udid} is not registered in the pool",
                    )
                if not dev["enabled"]:
                    raise SimvaletError(
                        "ERR_PINNED_DEVICE_DISABLED",
                        f"Pinned device {pinned_udid} is currently disabled in the pool",
                    )
                dev_tags = set(json.loads(dev["tags_json"]))
                req_tags = set(canonical_tags(requested_tags))
                if req_tags and not req_tags.issubset(dev_tags):
                    raise SimvaletError(
                        "ERR_PINNED_TAG_MISMATCH",
                        f"Pinned device {pinned_udid} does not match requested tags {sorted(req_tags)}",
                    )
            else:
                # Verify at least one enabled device in the pool could match these tags
                devices = self.conn.execute("SELECT tags_json FROM devices WHERE enabled = 1").fetchall()
                req_tags = set(canonical_tags(requested_tags))
                matching = [
                    d for d in devices if req_tags.issubset(set(json.loads(d["tags_json"])))
                ]
                if not matching:
                    if not devices:
                        hint = (
                            "The pool is empty. Run `simvalet list --json`, inspect a prepared "
                            "device with `simvalet doctor --udid <UDID> --json`, then register it "
                            "with `simvalet pool add <UDID> --tag <tag> --json` (owner/admin only)."
                        )
                    else:
                        hint = (
                            "Run `simvalet list --devices --json` to see registered tags, or "
                            "register another device with `simvalet pool add <UDID> --tag <tag> --json`."
                        )
                    raise SimvaletError(
                        "ERR_NO_MATCHING_DEVICE",
                        f"No enabled pool device matches requested tags {sorted(req_tags)}. {hint}",
                    )

            max_seq_row = self.conn.execute("SELECT COALESCE(MAX(seq), 0) AS m FROM tickets").fetchone()
            seq = int(max_seq_row["m"]) + 1
            ticket_id = new_id("tkt")
            self.conn.execute(
                """
                INSERT INTO tickets (
                  id, seq, requested_tags, pinned_udid, wait_deadline, caller_key,
                  requester_label, requested_ttl, auto_claim, wake_kind, wake_target,
                  result_file, state, assigned_udid, created_at, ready_at, claim_deadline,
                  wake_attempts, wake_delivered, last_wake_at, last_wake_error
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'queued', NULL, ?, NULL, NULL, 0, 0, NULL, NULL)
                """,
                (
                    ticket_id,
                    seq,
                    tags_json,
                    pinned_udid,
                    wait_deadline,
                    caller_key,
                    requester_label,
                    requested_ttl,
                    1 if auto_claim else 0,
                    wake_kind,
                    wake_target,
                    result_file,
                    ts,
                ),
            )
            row = self.conn.execute("SELECT * FROM tickets WHERE id = ?", (ticket_id,)).fetchone()
            pos = self._queue_position_locked(seq)
            self._commit()
            ticket = _row_to_ticket(row)
            ticket["position"] = pos
            return ticket
        except Exception:
            self._rollback()
            raise

    def _queue_position_locked(self, seq: int) -> int:
        row = self.conn.execute(
            "SELECT COUNT(*) AS c FROM tickets WHERE state = 'queued' AND seq <= ?",
            (seq,),
        ).fetchone()
        return int(row["c"])

    def get_ticket(self, ticket_id: str) -> Optional[Dict[str, Any]]:
        row = self.conn.execute("SELECT * FROM tickets WHERE id = ?", (ticket_id,)).fetchone()
        if not row:
            return None
        ticket = _row_to_ticket(row)
        if ticket["state"] == "queued":
            ticket["position"] = self._queue_position_locked(ticket["seq"])
        else:
            ticket["position"] = 0
        return ticket

    def get_lease(self, lease_id: str) -> Optional[Dict[str, Any]]:
        row = self.conn.execute("SELECT * FROM leases WHERE id = ?", (lease_id,)).fetchone()
        return _row_to_lease(row) if row else None

    def get_lease_by_ticket(self, ticket_id: str) -> Optional[Dict[str, Any]]:
        row = self.conn.execute(
            "SELECT * FROM leases WHERE ticket_id = ?", (ticket_id,)
        ).fetchone()
        return _row_to_lease(row) if row else None

    def list_tickets(self, states: Optional[Sequence[str]] = None) -> List[Dict[str, Any]]:
        if states:
            placeholders = ",".join("?" for _ in states)
            rows = self.conn.execute(
                f"SELECT * FROM tickets WHERE state IN ({placeholders}) ORDER BY seq ASC",
                tuple(states),
            ).fetchall()
        else:
            rows = self.conn.execute("SELECT * FROM tickets ORDER BY seq ASC").fetchall()
        result = []
        for r in rows:
            t = _row_to_ticket(r)
            t["position"] = self._queue_position_locked(t["seq"]) if t["state"] == "queued" else 0
            result.append(t)
        return result

    def list_leases(self, active_only: bool = True) -> List[Dict[str, Any]]:
        if active_only:
            rows = self.conn.execute(
                "SELECT * FROM leases WHERE released_at IS NULL ORDER BY granted_at ASC"
            ).fetchall()
        else:
            rows = self.conn.execute("SELECT * FROM leases ORDER BY granted_at DESC").fetchall()
        return [_row_to_lease(r) for r in rows]

    def get_busy_udids(self) -> Set[str]:
        busy: Set[str] = set()
        for row in self.conn.execute("SELECT udid FROM leases WHERE released_at IS NULL"):
            busy.add(row["udid"])
        for row in self.conn.execute(
            "SELECT assigned_udid FROM tickets WHERE state IN ('preparing', 'ready') AND assigned_udid IS NOT NULL"
        ):
            busy.add(row["assigned_udid"])
        return busy

    def select_next_assignment(
        self,
        *,
        booted_udids: Set[str],
        can_boot_new: bool,
        exclude_udids: Optional[Set[str]] = None,
    ) -> Optional[Tuple[Dict[str, Any], Dict[str, Any], bool]]:
        """Atomically select and reserve the next FIFO ticket + device pair.

        Returns (ticket, device, needs_boot) with ticket moved to 'preparing'
        and assigned_udid set, or None if nothing can be scheduled right now.

        Rules:
        - Strict FIFO (`seq ASC`): earlier tickets always get first claim on
          matching devices.
        - Pinned tickets (`pinned_udid IS NOT NULL`) ONLY ever match `pinned_udid`,
          never accepting a substitute.
        - Unpinned tickets match any idle enabled ready device with all requested
          tags, preferring:
            1. soft affinity `(caller_key, tag_fingerprint)` if idle & eligible
            2. already-booted idle matching device
            3. shut-down idle matching device (only when `can_boot_new` is True)
        """
        excluded = exclude_udids or set()
        self._begin()
        try:
            busy = self.get_busy_udids() | excluded
            device_rows = self.conn.execute(
                "SELECT * FROM devices WHERE enabled = 1 AND last_ready = 1 ORDER BY udid ASC"
            ).fetchall()
            idle_devices = [_row_to_device(r) for r in device_rows if r["udid"] not in busy]
            if not idle_devices:
                self._rollback()
                return None

            idle_by_udid = {d["udid"]: d for d in idle_devices}
            queued_rows = self.conn.execute(
                "SELECT * FROM tickets WHERE state = 'queued' ORDER BY seq ASC"
            ).fetchall()

            for trow in queued_rows:
                ticket = _row_to_ticket(trow)
                req_tags = set(ticket["requested_tags"])
                chosen: Optional[Dict[str, Any]] = None

                if ticket["pinned_udid"]:
                    cand = idle_by_udid.get(ticket["pinned_udid"])
                    if cand and req_tags.issubset(set(cand["tags"])):
                        needs_boot = cand["udid"] not in booted_udids
                        if not needs_boot or can_boot_new:
                            chosen = cand
                    # Never substitute another device for a pinned ticket.
                else:
                    matching = [
                        d for d in idle_devices if req_tags.issubset(set(d["tags"]))
                    ]
                    if not can_boot_new:
                        matching = [d for d in matching if d["udid"] in booted_udids]
                    if matching:
                        affinity_udid = None
                        if ticket["caller_key"]:
                            arow = self.conn.execute(
                                "SELECT udid FROM affinity WHERE caller_key = ? AND tag_fingerprint = ?",
                                (ticket["caller_key"], tag_fingerprint(ticket["requested_tags"])),
                            ).fetchone()
                            if arow:
                                affinity_udid = arow["udid"]
                        # Preference order:
                        # 1. Soft affinity device if matching & boot-budget eligible
                        # 2. Already-booted matching device
                        # 3. Deterministic UDID order
                        matching.sort(
                            key=lambda d: (
                                0 if d["udid"] == affinity_udid else 1,
                                0 if d["udid"] in booted_udids else 1,
                                d["udid"],
                            )
                        )
                        chosen = matching[0]

                if chosen is not None:
                    needs_boot = chosen["udid"] not in booted_udids
                    self.conn.execute(
                        "UPDATE tickets SET state = 'preparing', assigned_udid = ? WHERE id = ?",
                        (chosen["udid"], ticket["id"]),
                    )
                    self.conn.execute(
                        "UPDATE devices SET idle_since = NULL WHERE udid = ?",
                        (chosen["udid"],),
                    )
                    updated_row = self.conn.execute(
                        "SELECT * FROM tickets WHERE id = ?", (ticket["id"],)
                    ).fetchone()
                    self._commit()
                    return _row_to_ticket(updated_row), chosen, needs_boot

            self._rollback()
            return None
        except Exception:
            self._rollback()
            raise

    def has_waiting_ticket_needing_boot(self, booted_udids: Set[str]) -> bool:
        """Return True if any queued ticket could run on an idle shut-down device."""
        busy = self.get_busy_udids()
        devices = [
            _row_to_device(r)
            for r in self.conn.execute(
                "SELECT * FROM devices WHERE enabled = 1 AND last_ready = 1"
            ).fetchall()
            if r["udid"] not in busy and r["udid"] not in booted_udids
        ]
        if not devices:
            return False
        dev_by_udid = {d["udid"]: d for d in devices}
        for trow in self.conn.execute(
            "SELECT * FROM tickets WHERE state = 'queued' ORDER BY seq ASC"
        ).fetchall():
            t = _row_to_ticket(trow)
            req = set(t["requested_tags"])
            if t["pinned_udid"]:
                d = dev_by_udid.get(t["pinned_udid"])
                if d and req.issubset(set(d["tags"])):
                    return True
            else:
                if any(req.issubset(set(d["tags"])) for d in devices):
                    return True
        return False

    def requeue_preparing_ticket(self, ticket_id: str, reason: Optional[str] = None) -> Optional[Dict[str, Any]]:
        self._begin()
        try:
            row = self.conn.execute("SELECT * FROM tickets WHERE id = ?", (ticket_id,)).fetchone()
            if not row or row["state"] != "preparing":
                self._rollback()
                return None
            self.conn.execute(
                """
                UPDATE tickets
                SET state = 'queued', assigned_udid = NULL, last_wake_error = COALESCE(?, last_wake_error)
                WHERE id = ?
                """,
                (reason, ticket_id),
            )
            updated = self.conn.execute("SELECT * FROM tickets WHERE id = ?", (ticket_id,)).fetchone()
            self._commit()
            return _row_to_ticket(updated)
        except Exception:
            self._rollback()
            raise

    def mark_ticket_ready(
        self,
        ticket_id: str,
        *,
        claim_deadline_sec: int,
        default_lease_ttl_sec: int,
        now: Optional[int] = None,
    ) -> Tuple[Dict[str, Any], Optional[Dict[str, Any]]]:
        """Transition a 'preparing' ticket to 'ready' (or 'claimed' if auto_claim=True).

        Returns (ticket, lease_or_none).
        """
        ts = int(now if now is not None else time.time())
        self._begin()
        try:
            row = self.conn.execute("SELECT * FROM tickets WHERE id = ?", (ticket_id,)).fetchone()
            if not row:
                raise SimvaletError("ERR_TICKET_NOT_FOUND", f"Ticket {ticket_id} not found")
            if row["state"] != "preparing":
                raise SimvaletError(
                    "ERR_INVALID_STATE",
                    f"Ticket {ticket_id} is in state '{row['state']}', expected 'preparing'",
                )
            udid = row["assigned_udid"]
            if not udid:
                raise SimvaletError("ERR_INVALID_STATE", f"Ticket {ticket_id} has no assigned_udid")

            if row["auto_claim"]:
                ttl = int(row["requested_ttl"] or default_lease_ttl_sec)
                lease = self._create_lease_locked(
                    ticket_row=row, udid=udid, ttl_sec=ttl, holder_pid=None, now=ts
                )
                self.conn.execute(
                    "UPDATE tickets SET state = 'claimed', ready_at = ?, claim_deadline = NULL WHERE id = ?",
                    (ts, ticket_id),
                )
                updated = self.conn.execute(
                    "SELECT * FROM tickets WHERE id = ?", (ticket_id,)
                ).fetchone()
                self._commit()
                return _row_to_ticket(updated), lease

            deadline = ts + claim_deadline_sec
            self.conn.execute(
                "UPDATE tickets SET state = 'ready', ready_at = ?, claim_deadline = ? WHERE id = ?",
                (ts, deadline, ticket_id),
            )
            updated = self.conn.execute("SELECT * FROM tickets WHERE id = ?", (ticket_id,)).fetchone()
            self._commit()
            return _row_to_ticket(updated), None
        except Exception:
            self._rollback()
            raise

    def record_wake_result(
        self,
        ticket_id: str,
        *,
        delivered: bool,
        error: Optional[str] = None,
        now: Optional[int] = None,
    ) -> None:
        ts = int(now if now is not None else time.time())
        self._begin()
        try:
            self.conn.execute(
                """
                UPDATE tickets
                SET wake_attempts = wake_attempts + 1,
                    wake_delivered = CASE WHEN ? THEN 1 ELSE wake_delivered END,
                    last_wake_at = ?,
                    last_wake_error = ?
                WHERE id = ?
                """,
                (1 if delivered else 0, ts, error, ticket_id),
            )
            self._commit()
        except Exception:
            self._rollback()
            raise

    def _create_lease_locked(
        self,
        *,
        ticket_row: sqlite3.Row,
        udid: str,
        ttl_sec: int,
        holder_pid: Optional[int],
        now: int,
    ) -> Dict[str, Any]:
        dev = self.conn.execute(
            "SELECT next_fence_token FROM devices WHERE udid = ?", (udid,)
        ).fetchone()
        if not dev:
            raise SimvaletError("ERR_DEVICE_NOT_FOUND", f"Device {udid} not found")
        fence = int(dev["next_fence_token"])
        self.conn.execute(
            "UPDATE devices SET next_fence_token = ?, idle_since = NULL WHERE udid = ?",
            (fence + 1, udid),
        )
        lease_id = new_id("lse")
        expires_at = now + ttl_sec
        self.conn.execute(
            """
            INSERT INTO leases (
              id, ticket_id, udid, fence_token, holder_pid, caller_key,
              granted_at, expires_at, released_at, release_reason
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL)
            """,
            (
                lease_id,
                ticket_row["id"],
                udid,
                fence,
                holder_pid,
                ticket_row["caller_key"],
                now,
                expires_at,
            ),
        )
        # Update soft affinity for unpinned callers with a caller_key
        if ticket_row["caller_key"] and not ticket_row["pinned_udid"]:
            self.conn.execute(
                """
                INSERT INTO affinity (caller_key, tag_fingerprint, udid, updated_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(caller_key, tag_fingerprint)
                DO UPDATE SET udid = excluded.udid, updated_at = excluded.updated_at
                """,
                (ticket_row["caller_key"], ticket_row["requested_tags"], udid, now),
            )
        lrow = self.conn.execute("SELECT * FROM leases WHERE id = ?", (lease_id,)).fetchone()
        return _row_to_lease(lrow)

    def claim_ticket(
        self,
        ticket_id: str,
        *,
        ttl_sec: Optional[int] = None,
        default_ttl_sec: int = 900,
        holder_pid: Optional[int] = None,
        now: Optional[int] = None,
    ) -> Tuple[Dict[str, Any], Dict[str, Any], Dict[str, Any]]:
        ts = int(now if now is not None else time.time())
        self._begin()
        try:
            row = self.conn.execute("SELECT * FROM tickets WHERE id = ?", (ticket_id,)).fetchone()
            if not row:
                raise SimvaletError("ERR_TICKET_NOT_FOUND", f"Ticket {ticket_id} not found")
            if row["state"] == "claimed":
                existing_lease = self.conn.execute(
                    "SELECT * FROM leases WHERE ticket_id = ? AND released_at IS NULL",
                    (ticket_id,),
                ).fetchone()
                if existing_lease:
                    dev = self.conn.execute(
                        "SELECT * FROM devices WHERE udid = ?", (existing_lease["udid"],)
                    ).fetchone()
                    self._commit()
                    return _row_to_ticket(row), _row_to_lease(existing_lease), _row_to_device(dev)
                raise SimvaletError("ERR_ALREADY_RELEASED", f"Ticket {ticket_id} lease already ended")
            if row["state"] != "ready":
                raise SimvaletError(
                    "ERR_TICKET_NOT_READY",
                    f"Ticket {ticket_id} is in state '{row['state']}', cannot claim",
                )
            if row["claim_deadline"] is not None and row["claim_deadline"] <= ts:
                raise SimvaletError(
                    "ERR_CLAIM_EXPIRED",
                    f"Claim deadline for ticket {ticket_id} has expired",
                )
            udid = row["assigned_udid"]
            effective_ttl = int(ttl_sec or row["requested_ttl"] or default_ttl_sec)
            lease = self._create_lease_locked(
                ticket_row=row,
                udid=udid,
                ttl_sec=effective_ttl,
                holder_pid=holder_pid,
                now=ts,
            )
            self.conn.execute(
                "UPDATE tickets SET state = 'claimed', claim_deadline = NULL WHERE id = ?",
                (ticket_id,),
            )
            updated_ticket = self.conn.execute(
                "SELECT * FROM tickets WHERE id = ?", (ticket_id,)
            ).fetchone()
            dev = self.conn.execute("SELECT * FROM devices WHERE udid = ?", (udid,)).fetchone()
            self._commit()
            return _row_to_ticket(updated_ticket), lease, _row_to_device(dev)
        except Exception:
            self._rollback()
            raise

    def verify_lease_fence(self, lease_id: str, fence_token: int) -> Tuple[Dict[str, Any], Dict[str, Any]]:
        lrow = self.conn.execute("SELECT * FROM leases WHERE id = ?", (lease_id,)).fetchone()
        if not lrow or lrow["released_at"] is not None or int(lrow["fence_token"]) != int(fence_token):
            raise StaleFenceError(
                f"Stale fence token {fence_token} for lease {lease_id}"
            )
        drow = self.conn.execute("SELECT * FROM devices WHERE udid = ?", (lrow["udid"],)).fetchone()
        return _row_to_lease(lrow), _row_to_device(drow)

    def renew_lease(
        self,
        lease_id: str,
        *,
        fence_token: int,
        ttl_sec: int,
        now: Optional[int] = None,
    ) -> Dict[str, Any]:
        ts = int(now if now is not None else time.time())
        self._begin()
        try:
            lrow = self.conn.execute("SELECT * FROM leases WHERE id = ?", (lease_id,)).fetchone()
            if not lrow or lrow["released_at"] is not None or int(lrow["fence_token"]) != int(fence_token):
                raise StaleFenceError(
                    f"Stale fence token {fence_token} for lease {lease_id}"
                )
            if int(lrow["expires_at"]) <= ts:
                raise StaleFenceError(f"Lease {lease_id} has already expired")
            new_expires = ts + ttl_sec
            self.conn.execute(
                "UPDATE leases SET expires_at = ? WHERE id = ?",
                (new_expires, lease_id),
            )
            updated = self.conn.execute("SELECT * FROM leases WHERE id = ?", (lease_id,)).fetchone()
            self._commit()
            return _row_to_lease(updated)
        except Exception:
            self._rollback()
            raise

    def release_lease(
        self,
        lease_id: str,
        *,
        fence_token: int,
        reason: str = "explicit",
        now: Optional[int] = None,
    ) -> Dict[str, Any]:
        ts = int(now if now is not None else time.time())
        self._begin()
        try:
            lrow = self.conn.execute("SELECT * FROM leases WHERE id = ?", (lease_id,)).fetchone()
            if not lrow or lrow["released_at"] is not None or int(lrow["fence_token"]) != int(fence_token):
                raise StaleFenceError(
                    f"Stale fence token {fence_token} for lease {lease_id}"
                )
            self.conn.execute(
                "UPDATE leases SET released_at = ?, release_reason = ? WHERE id = ?",
                (ts, reason, lease_id),
            )
            self.conn.execute(
                "UPDATE tickets SET state = 'released' WHERE id = ?",
                (lrow["ticket_id"],),
            )
            self.conn.execute(
                "UPDATE devices SET idle_since = ? WHERE udid = ?",
                (ts, lrow["udid"]),
            )
            updated = self.conn.execute("SELECT * FROM leases WHERE id = ?", (lease_id,)).fetchone()
            self._commit()
            return _row_to_lease(updated)
        except Exception:
            self._rollback()
            raise

    def cancel_ticket(self, ticket_id: str, now: Optional[int] = None) -> Dict[str, Any]:
        ts = int(now if now is not None else time.time())
        self._begin()
        try:
            row = self.conn.execute("SELECT * FROM tickets WHERE id = ?", (ticket_id,)).fetchone()
            if not row:
                raise SimvaletError("ERR_TICKET_NOT_FOUND", f"Ticket {ticket_id} not found")
            if row["state"] in ("released", "expired", "canceled", "failed"):
                self._commit()
                return _row_to_ticket(row)
            if row["state"] == "claimed":
                raise SimvaletError(
                    "ERR_TICKET_ALREADY_CLAIMED",
                    f"Ticket {ticket_id} is already claimed; use `simvalet release <lease_id> --fence <n>`",
                )
            udid = row["assigned_udid"]
            self.conn.execute(
                "UPDATE tickets SET state = 'canceled', claim_deadline = NULL WHERE id = ?",
                (ticket_id,),
            )
            if udid:
                self.conn.execute(
                    "UPDATE devices SET idle_since = ? WHERE udid = ?",
                    (ts, udid),
                )
            updated = self.conn.execute("SELECT * FROM tickets WHERE id = ?", (ticket_id,)).fetchone()
            self._commit()
            return _row_to_ticket(updated)
        except Exception:
            self._rollback()
            raise

    # --- Sweeper & Startup Reconciliation ---

    def reap_expired(self, now: Optional[int] = None) -> Dict[str, List[Dict[str, Any]]]:
        """Reap expired leases, expired ready-claim windows, and expired queued wait deadlines."""
        ts = int(now if now is not None else time.time())
        expired_leases: List[Dict[str, Any]] = []
        expired_claims: List[Dict[str, Any]] = []
        expired_waits: List[Dict[str, Any]] = []

        self._begin()
        try:
            # 1. Expired active leases
            lrows = self.conn.execute(
                "SELECT * FROM leases WHERE released_at IS NULL AND expires_at <= ?",
                (ts,),
            ).fetchall()
            for lrow in lrows:
                self.conn.execute(
                    "UPDATE leases SET released_at = ?, release_reason = 'expired' WHERE id = ?",
                    (ts, lrow["id"]),
                )
                self.conn.execute(
                    "UPDATE tickets SET state = 'expired' WHERE id = ?",
                    (lrow["ticket_id"],),
                )
                self.conn.execute(
                    "UPDATE devices SET idle_since = ? WHERE udid = ?",
                    (ts, lrow["udid"]),
                )
                updated_l = self.conn.execute(
                    "SELECT * FROM leases WHERE id = ?", (lrow["id"],)
                ).fetchone()
                expired_leases.append(_row_to_lease(updated_l))

            # 2. Unclaimed ready tickets past claim_deadline
            rrows = self.conn.execute(
                "SELECT * FROM tickets WHERE state = 'ready' AND claim_deadline IS NOT NULL AND claim_deadline <= ?",
                (ts,),
            ).fetchall()
            for rrow in rrows:
                self.conn.execute(
                    "UPDATE tickets SET state = 'expired' WHERE id = ?",
                    (rrow["id"],),
                )
                if rrow["assigned_udid"]:
                    self.conn.execute(
                        "UPDATE devices SET idle_since = ? WHERE udid = ?",
                        (ts, rrow["assigned_udid"]),
                    )
                updated_t = self.conn.execute(
                    "SELECT * FROM tickets WHERE id = ?", (rrow["id"],)
                ).fetchone()
                expired_claims.append(_row_to_ticket(updated_t))

            # 3. Queued tickets past explicit wait_deadline (NULL waits indefinitely!)
            wrows = self.conn.execute(
                "SELECT * FROM tickets WHERE state = 'queued' AND wait_deadline IS NOT NULL AND wait_deadline <= ?",
                (ts,),
            ).fetchall()
            for wrow in wrows:
                self.conn.execute(
                    "UPDATE tickets SET state = 'expired' WHERE id = ?",
                    (wrow["id"],),
                )
                updated_t = self.conn.execute(
                    "SELECT * FROM tickets WHERE id = ?", (wrow["id"],)
                ).fetchone()
                expired_waits.append(_row_to_ticket(updated_t))

            self._commit()
            return {
                "expired_leases": expired_leases,
                "expired_claims": expired_claims,
                "expired_waits": expired_waits,
            }
        except Exception:
            self._rollback()
            raise

    def reconcile_on_startup(
        self, available_udids: Set[str], now: Optional[int] = None
    ) -> Dict[str, Any]:
        """Reconcile persisted SQLite state on daemon startup.

        - Resets interrupted 'preparing' tickets back to 'queued' so no ticket is lost.
        - Reaps expired leases, claim deadlines, and wait deadlines.
        - Marks active leases on vanished devices as 'device_unhealthy'.
        - Returns undelivered ready/claimed tickets whose wakes should be retried.
        """
        ts = int(now if now is not None else time.time())
        reset_preparing: List[str] = []
        unhealthy_leases: List[Dict[str, Any]] = []

        self._begin()
        try:
            prows = self.conn.execute(
                "SELECT id FROM tickets WHERE state = 'preparing'"
            ).fetchall()
            for prow in prows:
                self.conn.execute(
                    "UPDATE tickets SET state = 'queued', assigned_udid = NULL WHERE id = ?",
                    (prow["id"],),
                )
                reset_preparing.append(prow["id"])

            # Check active leases against live simctl inventory
            for lrow in self.conn.execute(
                "SELECT * FROM leases WHERE released_at IS NULL"
            ).fetchall():
                if available_udids and lrow["udid"] not in available_udids:
                    self.conn.execute(
                        "UPDATE leases SET released_at = ?, release_reason = 'device_unhealthy' WHERE id = ?",
                        (ts, lrow["id"]),
                    )
                    self.conn.execute(
                        "UPDATE tickets SET state = 'failed' WHERE id = ?",
                        (lrow["ticket_id"],),
                    )
                    updated_l = self.conn.execute(
                        "SELECT * FROM leases WHERE id = ?", (lrow["id"],)
                    ).fetchone()
                    unhealthy_leases.append(_row_to_lease(updated_l))
            self._commit()
        except Exception:
            self._rollback()
            raise

        reaped = self.reap_expired(now=ts)

        # Find ready (or auto-claimed) tickets whose wake was not yet delivered
        undelivered_rows = self.conn.execute(
            """
            SELECT * FROM tickets
            WHERE state IN ('ready', 'claimed')
              AND wake_delivered = 0
              AND wake_kind != 'none'
            ORDER BY seq ASC
            """
        ).fetchall()

        return {
            "reset_preparing": reset_preparing,
            "unhealthy_leases": unhealthy_leases,
            "reaped": reaped,
            "undelivered_wakes": [_row_to_ticket(r) for r in undelivered_rows],
        }
