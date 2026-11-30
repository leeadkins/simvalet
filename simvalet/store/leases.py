"""Exclusive lease management, monotonic fencing, expiry reaping, and startup reconciliation."""

from __future__ import annotations

import sqlite3
import time
from typing import TYPE_CHECKING, Any, ContextManager, Dict, List, Optional, Set, Tuple

from ..models import Device, Lease, Ticket
from .schema import (
    SimvaletError,
    StaleFenceError,
    new_id,
    row_to_device,
    row_to_lease,
    row_to_ticket,
)


class LeaseStoreMixin:
    if TYPE_CHECKING:
        conn: sqlite3.Connection

        def transaction(self) -> ContextManager[sqlite3.Connection]: ...

    def get_lease(self, lease_id: str) -> Optional[Lease]:
        row = self.conn.execute("SELECT * FROM leases WHERE id = ?", (lease_id,)).fetchone()
        return row_to_lease(row) if row else None

    def get_lease_by_ticket(self, ticket_id: str) -> Optional[Lease]:
        row = self.conn.execute(
            "SELECT * FROM leases WHERE ticket_id = ?", (ticket_id,)
        ).fetchone()
        return row_to_lease(row) if row else None

    def list_leases(self, active_only: bool = True) -> List[Lease]:
        if active_only:
            rows = self.conn.execute(
                "SELECT * FROM leases WHERE released_at IS NULL ORDER BY granted_at ASC"
            ).fetchall()
        else:
            rows = self.conn.execute("SELECT * FROM leases ORDER BY granted_at DESC").fetchall()
        return [row_to_lease(r) for r in rows]

    def _create_lease_locked(
        self,
        *,
        conn: sqlite3.Connection,
        ticket_row: sqlite3.Row,
        udid: str,
        ttl_sec: int,
        holder_pid: Optional[int],
        now: int,
    ) -> Lease:
        dev = conn.execute("SELECT next_fence_token FROM devices WHERE udid = ?", (udid,)).fetchone()
        if not dev:
            raise SimvaletError("ERR_DEVICE_NOT_FOUND", f"Device {udid} not found")
        fence = int(dev["next_fence_token"])
        conn.execute(
            "UPDATE devices SET next_fence_token = ?, idle_since = NULL WHERE udid = ?",
            (fence + 1, udid),
        )
        lease_id = new_id("lse")
        expires_at = now + ttl_sec
        conn.execute(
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
        if ticket_row["caller_key"] and not ticket_row["pinned_udid"]:
            conn.execute(
                """
                INSERT INTO affinity (caller_key, tag_fingerprint, udid, updated_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(caller_key, tag_fingerprint)
                DO UPDATE SET udid = excluded.udid, updated_at = excluded.updated_at
                """,
                (ticket_row["caller_key"], ticket_row["requested_tags"], udid, now),
            )
        lrow = conn.execute("SELECT * FROM leases WHERE id = ?", (lease_id,)).fetchone()
        return row_to_lease(lrow)

    def claim_ticket(
        self,
        ticket_id: str,
        *,
        ttl_sec: Optional[int] = None,
        default_ttl_sec: int = 900,
        holder_pid: Optional[int] = None,
        now: Optional[int] = None,
    ) -> Tuple[Ticket, Lease, Device]:
        ts = int(now if now is not None else time.time())
        with self.transaction() as conn:
            row = conn.execute("SELECT * FROM tickets WHERE id = ?", (ticket_id,)).fetchone()
            if not row:
                raise SimvaletError("ERR_TICKET_NOT_FOUND", f"Ticket {ticket_id} not found")
            if row["state"] == "claimed":
                existing_lease = conn.execute(
                    "SELECT * FROM leases WHERE ticket_id = ? AND released_at IS NULL",
                    (ticket_id,),
                ).fetchone()
                if existing_lease:
                    dev = conn.execute(
                        "SELECT * FROM devices WHERE udid = ?", (existing_lease["udid"],)
                    ).fetchone()
                    return row_to_ticket(row), row_to_lease(existing_lease), row_to_device(dev)
                raise SimvaletError("ERR_ALREADY_RELEASED", f"Ticket {ticket_id} lease already ended")
            if row["state"] != "ready":
                raise SimvaletError(
                    "ERR_TICKET_NOT_READY",
                    f"Ticket {ticket_id} is in state '{row['state']}', cannot claim",
                )
            if row["claim_deadline"] is not None and int(row["claim_deadline"]) <= ts:
                raise SimvaletError(
                    "ERR_CLAIM_EXPIRED",
                    f"Claim deadline for ticket {ticket_id} has expired",
                )
            udid = row["assigned_udid"]
            effective_ttl = int(ttl_sec or row["requested_ttl"] or default_ttl_sec)
            lease = self._create_lease_locked(
                conn=conn,
                ticket_row=row,
                udid=udid,
                ttl_sec=effective_ttl,
                holder_pid=holder_pid,
                now=ts,
            )
            conn.execute(
                "UPDATE tickets SET state = 'claimed', claim_deadline = NULL WHERE id = ?",
                (ticket_id,),
            )
            updated_ticket = conn.execute(
                "SELECT * FROM tickets WHERE id = ?", (ticket_id,)
            ).fetchone()
            dev = conn.execute("SELECT * FROM devices WHERE udid = ?", (udid,)).fetchone()
            return row_to_ticket(updated_ticket), lease, row_to_device(dev)

    def verify_lease_fence(self, lease_id: str, fence_token: int) -> Tuple[Lease, Device]:
        lrow = self.conn.execute("SELECT * FROM leases WHERE id = ?", (lease_id,)).fetchone()
        if not lrow or lrow["released_at"] is not None or int(lrow["fence_token"]) != int(fence_token):
            raise StaleFenceError(f"Stale fence token {fence_token} for lease {lease_id}")
        drow = self.conn.execute("SELECT * FROM devices WHERE udid = ?", (lrow["udid"],)).fetchone()
        return row_to_lease(lrow), row_to_device(drow)

    def renew_lease(
        self,
        lease_id: str,
        *,
        fence_token: int,
        ttl_sec: int,
        now: Optional[int] = None,
    ) -> Lease:
        ts = int(now if now is not None else time.time())
        with self.transaction() as conn:
            lrow = conn.execute("SELECT * FROM leases WHERE id = ?", (lease_id,)).fetchone()
            if not lrow or lrow["released_at"] is not None or int(lrow["fence_token"]) != int(fence_token):
                raise StaleFenceError(f"Stale fence token {fence_token} for lease {lease_id}")
            if int(lrow["expires_at"]) <= ts:
                raise StaleFenceError(f"Lease {lease_id} has already expired")
            new_expires = ts + ttl_sec
            conn.execute("UPDATE leases SET expires_at = ? WHERE id = ?", (new_expires, lease_id))
            updated = conn.execute("SELECT * FROM leases WHERE id = ?", (lease_id,)).fetchone()
            return row_to_lease(updated)

    def release_lease(
        self,
        lease_id: str,
        *,
        fence_token: int,
        reason: str = "explicit",
        now: Optional[int] = None,
    ) -> Lease:
        ts = int(now if now is not None else time.time())
        with self.transaction() as conn:
            lrow = conn.execute("SELECT * FROM leases WHERE id = ?", (lease_id,)).fetchone()
            if not lrow or lrow["released_at"] is not None or int(lrow["fence_token"]) != int(fence_token):
                raise StaleFenceError(f"Stale fence token {fence_token} for lease {lease_id}")
            conn.execute(
                "UPDATE leases SET released_at = ?, release_reason = ? WHERE id = ?",
                (ts, reason, lease_id),
            )
            conn.execute("UPDATE tickets SET state = 'released' WHERE id = ?", (lrow["ticket_id"],))
            conn.execute("UPDATE devices SET idle_since = ? WHERE udid = ?", (ts, lrow["udid"]))
            updated = conn.execute("SELECT * FROM leases WHERE id = ?", (lease_id,)).fetchone()
            return row_to_lease(updated)

    def reap_expired(self, now: Optional[int] = None) -> Dict[str, Any]:
        ts = int(now if now is not None else time.time())
        expired_leases: List[Lease] = []
        expired_claims: List[Ticket] = []
        expired_waits: List[Ticket] = []

        with self.transaction() as conn:
            for lrow in conn.execute(
                "SELECT * FROM leases WHERE released_at IS NULL AND expires_at <= ?", (ts,)
            ).fetchall():
                conn.execute(
                    "UPDATE leases SET released_at = ?, release_reason = 'expired' WHERE id = ?",
                    (ts, lrow["id"]),
                )
                conn.execute("UPDATE tickets SET state = 'expired' WHERE id = ?", (lrow["ticket_id"],))
                conn.execute("UPDATE devices SET idle_since = ? WHERE udid = ?", (ts, lrow["udid"]))
                updated_l = conn.execute("SELECT * FROM leases WHERE id = ?", (lrow["id"],)).fetchone()
                expired_leases.append(row_to_lease(updated_l))

            for rrow in conn.execute(
                "SELECT * FROM tickets WHERE state = 'ready' AND claim_deadline IS NOT NULL AND claim_deadline <= ?",
                (ts,),
            ).fetchall():
                conn.execute("UPDATE tickets SET state = 'expired' WHERE id = ?", (rrow["id"],))
                if rrow["assigned_udid"]:
                    conn.execute(
                        "UPDATE devices SET idle_since = ? WHERE udid = ?",
                        (ts, rrow["assigned_udid"]),
                    )
                updated_t = conn.execute("SELECT * FROM tickets WHERE id = ?", (rrow["id"],)).fetchone()
                expired_claims.append(row_to_ticket(updated_t))

            for wrow in conn.execute(
                "SELECT * FROM tickets WHERE state = 'queued' AND wait_deadline IS NOT NULL AND wait_deadline <= ?",
                (ts,),
            ).fetchall():
                conn.execute("UPDATE tickets SET state = 'expired' WHERE id = ?", (wrow["id"],))
                updated_t = conn.execute("SELECT * FROM tickets WHERE id = ?", (wrow["id"],)).fetchone()
                expired_waits.append(row_to_ticket(updated_t))

        return {
            "expired_leases": expired_leases,
            "expired_claims": expired_claims,
            "expired_waits": expired_waits,
        }

    def reconcile_on_startup(
        self, available_udids: Set[str], now: Optional[int] = None
    ) -> Dict[str, Any]:
        ts = int(now if now is not None else time.time())
        reset_preparing: List[str] = []
        unhealthy_leases: List[Lease] = []

        with self.transaction() as conn:
            for prow in conn.execute("SELECT id FROM tickets WHERE state = 'preparing'").fetchall():
                conn.execute(
                    "UPDATE tickets SET state = 'queued', assigned_udid = NULL WHERE id = ?",
                    (prow["id"],),
                )
                reset_preparing.append(str(prow["id"]))

            for lrow in conn.execute("SELECT * FROM leases WHERE released_at IS NULL").fetchall():
                if available_udids and lrow["udid"] not in available_udids:
                    conn.execute(
                        "UPDATE leases SET released_at = ?, release_reason = 'device_unhealthy' WHERE id = ?",
                        (ts, lrow["id"]),
                    )
                    conn.execute(
                        "UPDATE tickets SET state = 'failed' WHERE id = ?", (lrow["ticket_id"],)
                    )
                    updated_l = conn.execute(
                        "SELECT * FROM leases WHERE id = ?", (lrow["id"],)
                    ).fetchone()
                    unhealthy_leases.append(row_to_lease(updated_l))

        reaped = self.reap_expired(now=ts)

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
            "undelivered_wakes": [row_to_ticket(r) for r in undelivered_rows],
        }
