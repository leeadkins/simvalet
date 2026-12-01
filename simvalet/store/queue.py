"""FIFO ticket queue, pinning, soft affinity, and wake-retry persistence."""

from __future__ import annotations

import json
import sqlite3
import time
from typing import TYPE_CHECKING, ContextManager, List, Optional, Sequence, Set, Tuple

from ..models import Device, Lease, Ticket
from .schema import (
    SimvaletError,
    canonical_tags,
    new_id,
    row_to_device,
    row_to_ticket,
    tag_fingerprint,
)


class QueueStoreMixin:
    if TYPE_CHECKING:
        conn: sqlite3.Connection

        def transaction(self) -> ContextManager[sqlite3.Connection]: ...

        def _create_lease_locked(
            self,
            *,
            conn: sqlite3.Connection,
            ticket_row: sqlite3.Row,
            udid: str,
            ttl_sec: int,
            holder_pid: Optional[int],
            now: int,
        ) -> Lease: ...

    def _queue_position_locked(self, seq: int) -> int:
        row = self.conn.execute(
            "SELECT COUNT(*) AS c FROM tickets WHERE state = 'queued' AND seq <= ?",
            (seq,),
        ).fetchone()
        return int(row["c"])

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
    ) -> Ticket:
        ts = int(now if now is not None else time.time())
        tags_json = tag_fingerprint(requested_tags)
        req_tags = set(canonical_tags(requested_tags))

        with self.transaction() as conn:
            if pinned_udid:
                dev = conn.execute(
                    "SELECT * FROM devices WHERE udid = ? AND archived_at IS NULL",
                    (pinned_udid,),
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
                if req_tags and not req_tags.issubset(dev_tags):
                    raise SimvaletError(
                        "ERR_PINNED_TAG_MISMATCH",
                        f"Pinned device {pinned_udid} does not match requested tags {sorted(req_tags)}",
                    )
            else:
                devices = conn.execute(
                    "SELECT tags_json FROM devices WHERE enabled = 1 AND archived_at IS NULL"
                ).fetchall()
                if not devices:
                    raise SimvaletError(
                        "ERR_POOL_EMPTY",
                        "No simulators are registered in the pool yet. Run `simvalet list --available` and `simvalet pool add <UDID_OR_NAME> --tag ...` first.",
                    )
                matching = [d for d in devices if req_tags.issubset(set(json.loads(d["tags_json"])))]
                if not matching:
                    raise SimvaletError(
                        "ERR_NO_MATCHING_DEVICE",
                        f"No enabled pool device matches requested tags {sorted(req_tags)}",
                    )

            max_seq_row = conn.execute("SELECT COALESCE(MAX(seq), 0) AS m FROM tickets").fetchone()
            seq = int(max_seq_row["m"]) + 1
            ticket_id = new_id("tkt")
            conn.execute(
                """
                INSERT INTO tickets (
                  id, seq, requested_tags, pinned_udid, wait_deadline, caller_key,
                  requester_label, requested_ttl, auto_claim, wake_kind, wake_target,
                  result_file, state, assigned_udid, created_at, ready_at, claim_deadline,
                  wake_attempts, wake_delivered, last_wake_at, last_wake_error, next_wake_retry_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'queued', NULL, ?, NULL, NULL, 0, 0, NULL, NULL, NULL)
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
            row = conn.execute("SELECT * FROM tickets WHERE id = ?", (ticket_id,)).fetchone()
            return row_to_ticket(row, position=self._queue_position_locked(seq))

    def get_ticket(self, ticket_id: str) -> Optional[Ticket]:
        row = self.conn.execute("SELECT * FROM tickets WHERE id = ?", (ticket_id,)).fetchone()
        if not row:
            return None
        pos = self._queue_position_locked(int(row["seq"])) if row["state"] == "queued" else 0
        return row_to_ticket(row, position=pos)

    def list_tickets(self, states: Optional[Sequence[str]] = None) -> List[Ticket]:
        if states:
            placeholders = ",".join("?" for _ in states)
            rows = self.conn.execute(
                f"SELECT * FROM tickets WHERE state IN ({placeholders}) ORDER BY seq ASC",
                tuple(states),
            ).fetchall()
        else:
            rows = self.conn.execute("SELECT * FROM tickets ORDER BY seq ASC").fetchall()
        return [
            row_to_ticket(
                r,
                position=self._queue_position_locked(int(r["seq"])) if r["state"] == "queued" else 0,
            )
            for r in rows
        ]

    def has_active_work_or_idle_devices(self) -> bool:
        """Fast SQLite check used by the sweeper to skip unnecessary simctl polls when idle."""
        row = self.conn.execute(
            """
            SELECT
              (SELECT 1 FROM leases WHERE released_at IS NULL LIMIT 1) IS NOT NULL
              OR (SELECT 1 FROM tickets WHERE state IN ('queued', 'preparing', 'ready') LIMIT 1) IS NOT NULL
              OR (SELECT 1 FROM devices WHERE archived_at IS NULL AND (idle_since IS NOT NULL OR booted_by_simvalet = 1) LIMIT 1) IS NOT NULL
            """
        ).fetchone()
        return bool(row and row[0])

    def get_busy_udids(self) -> Set[str]:
        busy: Set[str] = set()
        for row in self.conn.execute("SELECT udid FROM leases WHERE released_at IS NULL"):
            busy.add(str(row["udid"]))
        for row in self.conn.execute(
            "SELECT assigned_udid FROM tickets WHERE state IN ('preparing', 'ready') AND assigned_udid IS NOT NULL"
        ):
            busy.add(str(row["assigned_udid"]))
        return busy

    def select_next_assignment(
        self,
        *,
        booted_udids: Set[str],
        can_boot_new: bool,
        exclude_udids: Optional[Set[str]] = None,
    ) -> Optional[Tuple[Ticket, Device, bool]]:
        """Atomically select and reserve the next FIFO ticket + device pair."""
        excluded = exclude_udids or set()
        with self.transaction() as conn:
            busy = self.get_busy_udids() | excluded
            device_rows = conn.execute(
                """
                SELECT * FROM devices
                WHERE archived_at IS NULL AND enabled = 1 AND last_ready = 1
                ORDER BY udid ASC
                """
            ).fetchall()
            idle_devices = [row_to_device(r) for r in device_rows if r["udid"] not in busy]
            if not idle_devices:
                return None

            idle_by_udid = {d.udid: d for d in idle_devices}
            queued_rows = conn.execute(
                "SELECT * FROM tickets WHERE state = 'queued' ORDER BY seq ASC"
            ).fetchall()

            for trow in queued_rows:
                ticket = row_to_ticket(trow)
                req_tags = set(ticket.requested_tags)
                chosen: Optional[Device] = None

                if ticket.pinned_udid:
                    cand = idle_by_udid.get(ticket.pinned_udid)
                    if cand and req_tags.issubset(set(cand.tags)):
                        if cand.udid in booted_udids or can_boot_new:
                            chosen = cand
                else:
                    matching = [d for d in idle_devices if req_tags.issubset(set(d.tags))]
                    if not can_boot_new:
                        matching = [d for d in matching if d.udid in booted_udids]
                    if matching:
                        affinity_udid: Optional[str] = None
                        if ticket.caller_key:
                            arow = conn.execute(
                                "SELECT udid FROM affinity WHERE caller_key = ? AND tag_fingerprint = ?",
                                (ticket.caller_key, tag_fingerprint(ticket.requested_tags)),
                            ).fetchone()
                            if arow:
                                affinity_udid = str(arow["udid"])
                        matching.sort(
                            key=lambda d: (
                                0 if d.udid == affinity_udid else 1,
                                0 if d.udid in booted_udids else 1,
                                d.udid,
                            )
                        )
                        chosen = matching[0]

                if chosen is not None:
                    needs_boot = chosen.udid not in booted_udids
                    conn.execute(
                        "UPDATE tickets SET state = 'preparing', assigned_udid = ? WHERE id = ?",
                        (chosen.udid, ticket.id),
                    )
                    conn.execute(
                        "UPDATE devices SET idle_since = NULL WHERE udid = ?", (chosen.udid,)
                    )
                    updated_row = conn.execute(
                        "SELECT * FROM tickets WHERE id = ?", (ticket.id,)
                    ).fetchone()
                    return row_to_ticket(updated_row), chosen, needs_boot

            return None

    def has_waiting_ticket_needing_boot(self, booted_udids: Set[str]) -> bool:
        busy = self.get_busy_udids()
        devices = [
            row_to_device(r)
            for r in self.conn.execute(
                "SELECT * FROM devices WHERE archived_at IS NULL AND enabled = 1 AND last_ready = 1"
            ).fetchall()
            if r["udid"] not in busy and r["udid"] not in booted_udids
        ]
        if not devices:
            return False
        dev_by_udid = {d.udid: d for d in devices}
        for trow in self.conn.execute(
            "SELECT * FROM tickets WHERE state = 'queued' ORDER BY seq ASC"
        ).fetchall():
            t = row_to_ticket(trow)
            req = set(t.requested_tags)
            if t.pinned_udid:
                d = dev_by_udid.get(t.pinned_udid)
                if d and req.issubset(set(d.tags)):
                    return True
            elif any(req.issubset(set(d.tags)) for d in devices):
                return True
        return False

    def requeue_preparing_ticket(
        self, ticket_id: str, reason: Optional[str] = None
    ) -> Optional[Ticket]:
        with self.transaction() as conn:
            row = conn.execute("SELECT * FROM tickets WHERE id = ?", (ticket_id,)).fetchone()
            if not row or row["state"] != "preparing":
                return None
            conn.execute(
                """
                UPDATE tickets
                SET state = 'queued', assigned_udid = NULL, last_wake_error = COALESCE(?, last_wake_error)
                WHERE id = ?
                """,
                (reason, ticket_id),
            )
            updated = conn.execute("SELECT * FROM tickets WHERE id = ?", (ticket_id,)).fetchone()
            return row_to_ticket(updated)

    def mark_ticket_ready(
        self,
        ticket_id: str,
        *,
        claim_deadline_sec: int,
        default_lease_ttl_sec: int,
        now: Optional[int] = None,
    ) -> Tuple[Ticket, Optional[Lease]]:
        ts = int(now if now is not None else time.time())
        with self.transaction() as conn:
            row = conn.execute("SELECT * FROM tickets WHERE id = ?", (ticket_id,)).fetchone()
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
                    conn=conn, ticket_row=row, udid=udid, ttl_sec=ttl, holder_pid=None, now=ts
                )
                conn.execute(
                    "UPDATE tickets SET state = 'claimed', ready_at = ?, claim_deadline = NULL WHERE id = ?",
                    (ts, ticket_id),
                )
                updated = conn.execute("SELECT * FROM tickets WHERE id = ?", (ticket_id,)).fetchone()
                return row_to_ticket(updated), lease

            deadline = ts + claim_deadline_sec
            conn.execute(
                "UPDATE tickets SET state = 'ready', ready_at = ?, claim_deadline = ? WHERE id = ?",
                (ts, deadline, ticket_id),
            )
            updated = conn.execute("SELECT * FROM tickets WHERE id = ?", (ticket_id,)).fetchone()
            return row_to_ticket(updated), None

    def record_wake_result(
        self,
        ticket_id: str,
        *,
        delivered: bool,
        error: Optional[str] = None,
        next_retry_at: Optional[int] = None,
        now: Optional[int] = None,
    ) -> None:
        ts = int(now if now is not None else time.time())
        with self.transaction() as conn:
            conn.execute(
                """
                UPDATE tickets
                SET wake_attempts = wake_attempts + 1,
                    wake_delivered = CASE WHEN ? THEN 1 ELSE wake_delivered END,
                    last_wake_at = ?,
                    last_wake_error = ?,
                    next_wake_retry_at = CASE WHEN ? THEN NULL ELSE ? END
                WHERE id = ?
                """,
                (1 if delivered else 0, ts, error, 1 if delivered else 0, next_retry_at, ticket_id),
            )

    def list_due_wake_retries(
        self, *, max_attempts: int = 3, now: Optional[int] = None
    ) -> List[Ticket]:
        ts = int(now if now is not None else time.time())
        rows = self.conn.execute(
            """
            SELECT * FROM tickets
            WHERE state IN ('ready', 'claimed')
              AND wake_delivered = 0
              AND wake_kind != 'none'
              AND wake_attempts < ?
              AND next_wake_retry_at IS NOT NULL
              AND next_wake_retry_at <= ?
            ORDER BY seq ASC
            """,
            (max_attempts, ts),
        ).fetchall()
        return [row_to_ticket(r) for r in rows]

    def cancel_ticket(self, ticket_id: str, now: Optional[int] = None) -> Ticket:
        ts = int(now if now is not None else time.time())
        with self.transaction() as conn:
            row = conn.execute("SELECT * FROM tickets WHERE id = ?", (ticket_id,)).fetchone()
            if not row:
                raise SimvaletError("ERR_TICKET_NOT_FOUND", f"Ticket {ticket_id} not found")
            if row["state"] in ("released", "expired", "canceled", "failed"):
                return row_to_ticket(row)
            if row["state"] == "claimed":
                raise SimvaletError(
                    "ERR_TICKET_ALREADY_CLAIMED",
                    f"Ticket {ticket_id} is already claimed; use `simvalet release <lease_id> --fence <n>`",
                )
            udid = row["assigned_udid"]
            conn.execute(
                "UPDATE tickets SET state = 'canceled', claim_deadline = NULL WHERE id = ?",
                (ticket_id,),
            )
            if udid:
                conn.execute("UPDATE devices SET idle_since = ? WHERE udid = ?", (ts, udid))
            updated = conn.execute("SELECT * FROM tickets WHERE id = ?", (ticket_id,)).fetchone()
            return row_to_ticket(updated)
