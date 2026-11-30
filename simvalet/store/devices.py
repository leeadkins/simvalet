"""Device pool persistence operations (including soft-archiving and cooldown recovery)."""

from __future__ import annotations

import sqlite3
import time
from typing import TYPE_CHECKING, ContextManager, List, Optional, Sequence, Set

from ..models import Device
from .schema import SimvaletError, row_to_device, tag_fingerprint


class DeviceStoreMixin:
    if TYPE_CHECKING:
        conn: sqlite3.Connection

        def transaction(self) -> ContextManager[sqlite3.Connection]: ...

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
    ) -> Device:
        ts = int(now if now is not None else time.time())
        tags_json = tag_fingerprint(tags)
        with self.transaction() as conn:
            existing = conn.execute("SELECT udid FROM devices WHERE udid = ?", (udid,)).fetchone()
            if existing:
                conn.execute(
                    """
                    UPDATE devices
                    SET name = ?, runtime = ?, tags_json = ?, bundle_id = ?,
                        readiness_rule = ?, enabled = 1, archived_at = NULL,
                        retry_after = NULL, last_checked_at = ?, last_ready = ?, last_error = ?
                    WHERE udid = ?
                    """,
                    (name, runtime, tags_json, bundle_id, readiness_rule, ts, 1 if ready else 0, error, udid),
                )
            else:
                conn.execute(
                    """
                    INSERT INTO devices (
                      udid, name, runtime, tags_json, bundle_id, readiness_rule,
                      enabled, next_fence_token, last_checked_at, last_ready,
                      last_error, idle_since, archived_at, retry_after
                    ) VALUES (?, ?, ?, ?, ?, ?, 1, 1, ?, ?, ?, NULL, NULL, NULL)
                    """,
                    (udid, name, runtime, tags_json, bundle_id, readiness_rule, ts, 1 if ready else 0, error),
                )
            row = conn.execute("SELECT * FROM devices WHERE udid = ?", (udid,)).fetchone()
            return row_to_device(row)

    def remove_device(self, udid: str, now: Optional[int] = None) -> None:
        """Remove a device from the active pool while preserving historical lease records."""
        ts = int(now if now is not None else time.time())
        with self.transaction() as conn:
            dev = conn.execute(
                "SELECT * FROM devices WHERE udid = ? AND archived_at IS NULL", (udid,)
            ).fetchone()
            if not dev:
                raise SimvaletError("ERR_DEVICE_NOT_FOUND", f"Device {udid} is not registered in pool")
            active = conn.execute(
                "SELECT id FROM leases WHERE udid = ? AND released_at IS NULL", (udid,)
            ).fetchone()
            if active:
                raise SimvaletError(
                    "ERR_DEVICE_BUSY",
                    f"Device {udid} currently has an active lease ({active['id']}); release it first",
                )
            in_flight = conn.execute(
                "SELECT id FROM tickets WHERE assigned_udid = ? AND state IN ('preparing', 'ready')",
                (udid,),
            ).fetchone()
            if in_flight:
                raise SimvaletError(
                    "ERR_DEVICE_BUSY",
                    f"Device {udid} is currently assigned to ticket {in_flight['id']}",
                )

            conn.execute("DELETE FROM affinity WHERE udid = ?", (udid,))
            has_history = (
                conn.execute("SELECT 1 FROM leases WHERE udid = ? LIMIT 1", (udid,)).fetchone()
                is not None
                or conn.execute(
                    "SELECT 1 FROM tickets WHERE assigned_udid = ? LIMIT 1", (udid,)
                ).fetchone()
                is not None
            )
            if has_history:
                conn.execute(
                    "UPDATE devices SET enabled = 0, archived_at = ?, idle_since = NULL, retry_after = NULL, booted_by_simvalet = 0 WHERE udid = ?",
                    (ts, udid),
                )
            else:
                conn.execute("DELETE FROM devices WHERE udid = ?", (udid,))

    def set_device_enabled(self, udid: str, enabled: bool) -> Device:
        with self.transaction() as conn:
            cur = conn.execute(
                "UPDATE devices SET enabled = ?, retry_after = NULL WHERE udid = ? AND archived_at IS NULL",
                (1 if enabled else 0, udid),
            )
            if cur.rowcount == 0:
                raise SimvaletError("ERR_DEVICE_NOT_FOUND", f"Device {udid} is not registered in pool")
            row = conn.execute("SELECT * FROM devices WHERE udid = ?", (udid,)).fetchone()
            return row_to_device(row)

    def update_device_readiness(
        self,
        udid: str,
        ready: bool,
        error: Optional[str] = None,
        name: Optional[str] = None,
        runtime: Optional[str] = None,
        retry_after: Optional[int] = None,
        now: Optional[int] = None,
    ) -> Optional[Device]:
        ts = int(now if now is not None else time.time())
        with self.transaction() as conn:
            row = conn.execute("SELECT * FROM devices WHERE udid = ?", (udid,)).fetchone()
            if not row:
                return None
            effective_retry = None if ready else retry_after
            conn.execute(
                """
                UPDATE devices
                SET last_checked_at = ?, last_ready = ?, last_error = ?,
                    retry_after = ?,
                    name = COALESCE(?, name), runtime = COALESCE(?, runtime)
                WHERE udid = ?
                """,
                (ts, 1 if ready else 0, error, effective_retry, name, runtime, udid),
            )
            updated = conn.execute("SELECT * FROM devices WHERE udid = ?", (udid,)).fetchone()
            return row_to_device(updated)

    def clear_due_device_cooldowns(self, now: Optional[int] = None) -> List[str]:
        ts = int(now if now is not None else time.time())
        with self.transaction() as conn:
            rows = conn.execute(
                """
                SELECT udid FROM devices
                WHERE archived_at IS NULL AND enabled = 1 AND last_ready = 0
                  AND retry_after IS NOT NULL AND retry_after <= ?
                """,
                (ts,),
            ).fetchall()
            udids = [str(r["udid"]) for r in rows]
            if udids:
                placeholders = ",".join("?" for _ in udids)
                conn.execute(
                    f"UPDATE devices SET last_ready = 1, retry_after = NULL WHERE udid IN ({placeholders})",
                    tuple(udids),
                )
            return udids

    def set_device_idle_since(self, udid: str, idle_since: Optional[int]) -> None:
        with self.transaction() as conn:
            conn.execute("UPDATE devices SET idle_since = ? WHERE udid = ?", (idle_since, udid))

    def set_device_booted_by_simvalet(self, udid: str, owned: bool) -> None:
        with self.transaction() as conn:
            conn.execute(
                "UPDATE devices SET booted_by_simvalet = ? WHERE udid = ?",
                (1 if owned else 0, udid),
            )

    def clear_stale_boot_ownership(self, booted_udids: Set[str]) -> None:
        """Reset boot ownership and idle timer for pool devices that are no longer booted."""
        with self.transaction() as conn:
            rows = conn.execute(
                "SELECT udid FROM devices WHERE archived_at IS NULL AND (booted_by_simvalet = 1 OR idle_since IS NOT NULL)"
            ).fetchall()
            stale = [str(r["udid"]) for r in rows if str(r["udid"]) not in booted_udids]
            if stale:
                placeholders = ",".join("?" for _ in stale)
                conn.execute(
                    f"UPDATE devices SET booted_by_simvalet = 0, idle_since = NULL WHERE udid IN ({placeholders})",
                    tuple(stale),
                )

    def get_device(self, udid: str, include_archived: bool = False) -> Optional[Device]:
        if include_archived:
            row = self.conn.execute("SELECT * FROM devices WHERE udid = ?", (udid,)).fetchone()
        else:
            row = self.conn.execute(
                "SELECT * FROM devices WHERE udid = ? AND archived_at IS NULL", (udid,)
            ).fetchone()
        return row_to_device(row) if row else None

    def list_devices(self, include_archived: bool = False) -> List[Device]:
        if include_archived:
            rows = self.conn.execute("SELECT * FROM devices ORDER BY udid ASC").fetchall()
        else:
            rows = self.conn.execute(
                "SELECT * FROM devices WHERE archived_at IS NULL ORDER BY udid ASC"
            ).fetchall()
        return [row_to_device(r) for r in rows]
