"""Unit tests for SQLite WAL state store, FIFO queueing, pinning, leases, and fencing."""

from __future__ import annotations

import sqlite3
import tempfile
import unittest
from pathlib import Path

from simvalet.db import SimvaletError, StaleFenceError, StateDB


class TestStateDB(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmp.name) / "state.db"
        self.db = StateDB(self.db_path)
        self.dev_a = self.db.add_device(
            udid="UDID-A",
            name="iPhone 18 Pro",
            runtime="iOS-27-2",
            tags=["staging", "ios27"],
            bundle_id="",
            readiness_rule="boot",
            ready=True,
            now=1000,
        )
        self.dev_b = self.db.add_device(
            udid="UDID-B",
            name="iPhone Duo",
            runtime="iOS-27-2",
            tags=["staging", "ios27"],
            bundle_id="",
            readiness_rule="boot",
            ready=True,
            now=1000,
        )

    def tearDown(self) -> None:
        self.db.close()
        self.tmp.cleanup()

    def test_fifo_exclusive_leases_and_fencing(self) -> None:
        # Three callers join in order for 2 pool devices
        t1 = self.db.create_ticket(requested_tags=["staging"], caller_key="c1", now=1001)
        t2 = self.db.create_ticket(requested_tags=["staging"], caller_key="c2", now=1002)
        t3 = self.db.create_ticket(requested_tags=["staging"], caller_key="c3", now=1003)
        self.assertEqual([t1["seq"], t2["seq"], t3["seq"]], [1, 2, 3])

        # First two get assigned in strict FIFO order
        a1 = self.db.select_next_assignment(booted_udids=set(), can_boot_new=True)
        self.assertIsNotNone(a1)
        self.assertEqual(a1[0]["id"], t1["id"])
        self.db.mark_ticket_ready(t1["id"], claim_deadline_sec=120, default_lease_ttl_sec=900, now=1005)
        _, l1, _ = self.db.claim_ticket(t1["id"], ttl_sec=60, now=1006)
        self.assertEqual(l1["fence_token"], 1)

        a2 = self.db.select_next_assignment(booted_udids={a1[1]["udid"]}, can_boot_new=True)
        self.assertIsNotNone(a2)
        self.assertEqual(a2[0]["id"], t2["id"])
        self.assertNotEqual(a2[1]["udid"], a1[1]["udid"])
        self.db.mark_ticket_ready(t2["id"], claim_deadline_sec=120, default_lease_ttl_sec=900, now=1007)
        _, l2, _ = self.db.claim_ticket(t2["id"], ttl_sec=60, now=1008)
        self.assertEqual(l2["fence_token"], 1)

        # Third caller must wait (both devices leased)
        a3 = self.db.select_next_assignment(booted_udids={l1["udid"], l2["udid"]}, can_boot_new=True)
        self.assertIsNone(a3)

        # Partial unique index enforces at most ONE active lease per device at DB layer
        with self.assertRaises(sqlite3.IntegrityError):
            self.db.conn.execute(
                """
                INSERT INTO leases (id, ticket_id, udid, fence_token, granted_at, expires_at)
                VALUES ('lse_dup', ?, ?, 99, 1009, 1900)
                """,
                (t3["id"], l1["udid"]),
            )

        # Stale fence fails with ERR_STALE_FENCE on renew and release
        with self.assertRaises(StaleFenceError) as ctx:
            self.db.renew_lease(l1["id"], fence_token=999, ttl_sec=60, now=1010)
        self.assertEqual(ctx.exception.code, "ERR_STALE_FENCE")

        with self.assertRaises(StaleFenceError) as ctx:
            self.db.release_lease(l1["id"], fence_token=999, now=1010)
        self.assertEqual(ctx.exception.code, "ERR_STALE_FENCE")

        # Valid renew extends expiry
        renewed = self.db.renew_lease(l1["id"], fence_token=1, ttl_sec=300, now=1020)
        self.assertEqual(renewed["expires_at"], 1320)

        # Release l1 -> t3 gets l1's device with fence_token incremented to 2
        self.db.release_lease(l1["id"], fence_token=1, now=1025)
        a3_after = self.db.select_next_assignment(booted_udids={l1["udid"], l2["udid"]}, can_boot_new=True)
        self.assertIsNotNone(a3_after)
        self.assertEqual(a3_after[0]["id"], t3["id"])
        self.assertEqual(a3_after[1]["udid"], l1["udid"])
        self.assertFalse(a3_after[2])  # already booted -> warm handoff!
        self.db.mark_ticket_ready(t3["id"], claim_deadline_sec=120, default_lease_ttl_sec=900, now=1026)
        _, l3, _ = self.db.claim_ticket(t3["id"], ttl_sec=60, now=1027)
        self.assertEqual(l3["fence_token"], 2)

        # Stale holder l1 cannot release after lease ended
        with self.assertRaises(StaleFenceError):
            self.db.release_lease(l1["id"], fence_token=1, now=1028)

    def test_pinned_ticket_never_substitutes_and_honors_optional_deadline(self) -> None:
        # Lease UDID-A so UDID-B is idle
        t_hold = self.db.create_ticket(requested_tags=["staging"], pinned_udid="UDID-A", now=2000)
        a_hold = self.db.select_next_assignment(booted_udids=set(), can_boot_new=True)
        self.assertEqual(a_hold[1]["udid"], "UDID-A")
        self.db.mark_ticket_ready(t_hold["id"], claim_deadline_sec=120, default_lease_ttl_sec=900, now=2001)
        _, l_hold, _ = self.db.claim_ticket(t_hold["id"], ttl_sec=600, now=2002)

        # Pinned ticket for UDID-A with NO deadline (waits indefinitely)
        t_pin_inf = self.db.create_ticket(requested_tags=[], pinned_udid="UDID-A", wait_deadline=None, now=2003)
        # Pinned ticket for UDID-A WITH explicit deadline
        t_pin_dl = self.db.create_ticket(requested_tags=[], pinned_udid="UDID-A", wait_deadline=2050, now=2004)

        # Even though UDID-B is completely idle, neither pinned ticket may accept UDID-B
        self.assertIsNone(self.db.select_next_assignment(booted_udids={"UDID-A"}, can_boot_new=True))

        # An unpinned ticket CAN use idle UDID-B without head-of-line blocking
        t_unpinned = self.db.create_ticket(requested_tags=["staging"], now=2005)
        a_unpinned = self.db.select_next_assignment(booted_udids={"UDID-A"}, can_boot_new=True)
        self.assertIsNotNone(a_unpinned)
        self.assertEqual(a_unpinned[0]["id"], t_unpinned["id"])
        self.assertEqual(a_unpinned[1]["udid"], "UDID-B")

        # Advance time past 2050: t_pin_dl expires, t_pin_inf stays queued indefinitely!
        reaped = self.db.reap_expired(now=2100)
        self.assertEqual([t["id"] for t in reaped["expired_waits"]], [t_pin_dl["id"]])
        self.assertEqual(self.db.get_ticket(t_pin_inf["id"])["state"], "queued")
        self.assertEqual(self.db.get_ticket(t_pin_dl["id"])["state"], "expired")

        # Release UDID-A -> t_pin_inf immediately gets exact UDID-A
        self.db.release_lease(l_hold["id"], fence_token=l_hold["fence_token"], now=2101)
        a_pin = self.db.select_next_assignment(booted_udids={"UDID-A", "UDID-B"}, can_boot_new=False)
        self.assertIsNotNone(a_pin)
        self.assertEqual(a_pin[0]["id"], t_pin_inf["id"])
        self.assertEqual(a_pin[1]["udid"], "UDID-A")

    def test_soft_affinity_by_caller_key_without_starvation(self) -> None:
        # Caller X claims UDID-B -> affinity recorded for caller_key='caller-x'
        t1 = self.db.create_ticket(requested_tags=["staging"], caller_key="caller-x", now=3000)
        # Suppose UDID-B is already booted so caller-x gets UDID-B first
        a1 = self.db.select_next_assignment(booted_udids={"UDID-B"}, can_boot_new=True)
        self.assertEqual(a1[1]["udid"], "UDID-B")
        self.db.mark_ticket_ready(t1["id"], claim_deadline_sec=120, default_lease_ttl_sec=900, now=3001)
        _, l1, _ = self.db.claim_ticket(t1["id"], ttl_sec=60, now=3002)
        self.db.release_lease(l1["id"], fence_token=l1["fence_token"], now=3003)

        # Next time caller-x joins when both devices are shut down, soft affinity prefers UDID-B over UDID-A
        t2 = self.db.create_ticket(requested_tags=["staging"], caller_key="caller-x", now=3010)
        a2 = self.db.select_next_assignment(booted_udids=set(), can_boot_new=True)
        self.assertEqual(a2[1]["udid"], "UDID-B")
        self.db.mark_ticket_ready(t2["id"], claim_deadline_sec=120, default_lease_ttl_sec=900, now=3011)
        _, l2, _ = self.db.claim_ticket(t2["id"], ttl_sec=60, now=3012)

        # If caller-x joins again while UDID-B is busy, unpinned caller gets UDID-A (no starvation!)
        t3 = self.db.create_ticket(requested_tags=["staging"], caller_key="caller-x", now=3015)
        a3 = self.db.select_next_assignment(booted_udids={"UDID-B"}, can_boot_new=True)
        self.assertIsNotNone(a3)
        self.assertEqual(a3[1]["udid"], "UDID-A")

    def test_startup_reconciliation_recovers_preparing_and_preserves_leases(self) -> None:
        t1 = self.db.create_ticket(requested_tags=["staging"], wake_kind="orca_chat", wake_target="sess_1", now=4000)
        t2 = self.db.create_ticket(requested_tags=["staging"], wake_kind="orca_chat", wake_target="sess_2", now=4001)
        # t1 becomes ready with undelivered wake; t2 stuck in 'preparing' when daemon crashed
        self.db.select_next_assignment(booted_udids=set(), can_boot_new=True)
        self.db.mark_ticket_ready(t1["id"], claim_deadline_sec=120, default_lease_ttl_sec=900, now=4002)
        self.db.select_next_assignment(booted_udids=set(), can_boot_new=True)
        self.assertEqual(self.db.get_ticket(t2["id"])["state"], "preparing")

        # Reopen DB as if daemon restarted
        self.db.close()
        self.db = StateDB(self.db_path)
        summary = self.db.reconcile_on_startup({"UDID-A", "UDID-B"}, now=4010)
        self.assertEqual(summary["reset_preparing"], [t2["id"]])
        self.assertEqual(self.db.get_ticket(t2["id"])["state"], "queued")
        self.assertEqual([t["id"] for t in summary["undelivered_wakes"]], [t1["id"]])


if __name__ == "__main__":
    unittest.main()
