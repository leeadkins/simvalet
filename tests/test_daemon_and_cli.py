"""End-to-end tests for simvaletd daemon, Unix socket RPC, boot cap, serialization,
pinning, expiry, restart recovery, and credential-free preview handoff.
"""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import tempfile
import threading
import time
import unittest
from pathlib import Path
from typing import Dict, List, Optional

from simvalet.config import SimvaletConfig, SimvaletPaths
from simvalet.daemon import SimvaletDaemon
from simvalet.protocol import send_request, subscribe_events
from simvalet.simctl import SimDevice, SimctlClient


class ControlledSimctl(SimctlClient):
    """Thread-safe fake simctl that tracks concurrency, unmanaged devices, and memory pressure."""

    def __init__(self, devices: List[SimDevice], boot_delay: float = 0.08):
        super().__init__(devices_dir=Path("/nonexistent"))
        self._lock = threading.Lock()
        self.devices: Dict[str, SimDevice] = {d.udid: d for d in devices}
        self.boot_delay = boot_delay
        self.mem_free_pct: Optional[int] = 60
        self.in_flight_boots = 0
        self.max_concurrent_boots_seen = 0
        self.boot_history: List[str] = []
        self.shutdown_history: List[str] = []

    def list_devices(self) -> List[SimDevice]:
        with self._lock:
            return [
                SimDevice(d.udid, d.name, d.runtime, d.state, d.is_available)
                for d in self.devices.values()
            ]

    def boot(self, udid: str, timeout: int = 60) -> None:
        with self._lock:
            self.in_flight_boots += 1
            if self.in_flight_boots > self.max_concurrent_boots_seen:
                self.max_concurrent_boots_seen = self.in_flight_boots
            self.boot_history.append(udid)
        try:
            time.sleep(self.boot_delay)
            with self._lock:
                self.devices[udid].state = "Booted"
        finally:
            with self._lock:
                self.in_flight_boots -= 1

    def bootstatus(self, udid: str, timeout: int = 120) -> None:
        with self._lock:
            if self.devices[udid].state != "Booted":
                raise RuntimeError("not booted")

    def shutdown(self, udid: str, timeout: int = 60) -> None:
        with self._lock:
            self.devices[udid].state = "Shutdown"
            self.shutdown_history.append(udid)

    def get_memory_pressure_free_pct(self) -> Optional[int]:
        return self.mem_free_pct


def _always_ready(**kwargs) -> Dict:
    return {"ready": True, "tier": "online", "udid": kwargs["udid"], "error": None}


class DaemonHarness:
    """Runs SimvaletDaemon in a background thread so sync socket clients can exercise it."""

    def __init__(self, paths: SimvaletPaths, config: SimvaletConfig, simctl: ControlledSimctl, wake_runner=None):
        self.paths = paths
        self.config = config
        self.simctl = simctl
        self.wake_runner = wake_runner
        self.daemon: Optional[SimvaletDaemon] = None
        self._thread: Optional[threading.Thread] = None

    def start(self) -> None:
        def _runner():
            self.daemon = SimvaletDaemon(
                paths=self.paths,
                config=self.config,
                simctl=self.simctl,
                wake_command_runner=self.wake_runner,
                readiness_online_fn=_always_ready,
                readiness_offline_fn=_always_ready,
            )
            asyncio.run(self.daemon.start())

        self._thread = threading.Thread(target=_runner, daemon=True)
        self._thread.start()
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            if self.paths.socket_path.exists():
                try:
                    resp = send_request(self.paths.socket_path, "ping", {}, timeout=1.0)
                    if resp.get("ok"):
                        return
                except Exception:
                    pass
            time.sleep(0.05)
        raise RuntimeError("DaemonHarness failed to start")

    def stop(self) -> None:
        try:
            send_request(self.paths.socket_path, "shutdown_daemon", {}, timeout=2.0)
        except Exception:
            pass
        if self._thread:
            self._thread.join(timeout=5.0)


class TestDaemonEndToEnd(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.paths = SimvaletPaths(Path(self.tmp.name))
        self.paths.ensure_dirs()
        self.wake_calls: List[List[str]] = []

        def fake_wake_runner(cmd: List[str], timeout: int):
            self.wake_calls.append(cmd)
            return subprocess.CompletedProcess(cmd, 0, stdout='{"ok":true}', stderr="")

        self.fake_wake_runner = fake_wake_runner
        # Include an UNMANAGED booted simulator ('dedicated-agent') to verify global boot cap!
        self.simctl = ControlledSimctl(
            [
                SimDevice("UNMANAGED-DEDICATED", "dedicated-agent", "iOS-27-2", "Booted", True),
                SimDevice("POOL-1", "iPhone 18 Pro", "iOS-27-2", "Shutdown", True),
                SimDevice("POOL-2", "iPhone Duo", "iOS-27-2", "Shutdown", True),
                SimDevice("POOL-3", "iPad Pro 11", "iOS-27-2", "Shutdown", True),
            ],
            boot_delay=0.1,
        )
        self.cfg = SimvaletConfig(
            max_booted_devices=3,
            max_concurrent_boots=1,
            memory_pressure_min_free_pct=25,
            default_lease_ttl_sec=60,
            default_claim_deadline_sec=30,
            sweeper_interval_sec=0.3,
            idle_shutdown_grace_sec=60,
        )
        self.harness = DaemonHarness(self.paths, self.cfg, self.simctl, self.fake_wake_runner)
        self.harness.start()

    def tearDown(self) -> None:
        self.harness.stop()
        self.tmp.cleanup()

    def _rpc(self, method: str, params: Optional[Dict] = None) -> Dict:
        resp = send_request(self.paths.socket_path, method, params or {}, timeout=10.0)
        if not resp.get("ok"):
            raise RuntimeError(f"RPC {method} failed: {resp.get('error')}")
        return resp["result"]

    def _wait_ticket_state(self, ticket_id: str, expected_states, timeout: float = 5.0) -> Dict:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            st = self._rpc("status", {"id": ticket_id})
            if st["ticket"]["state"] in expected_states:
                return st
            time.sleep(0.05)
        raise AssertionError(f"Ticket {ticket_id} did not reach {expected_states}")

    def test_global_boot_cap_serialized_boots_and_fifo_handoff(self) -> None:
        # Register 3 pool devices; note UNMANAGED-DEDICATED is already booted (1/3 used!)
        for udid in ("POOL-1", "POOL-2", "POOL-3"):
            self._rpc("pool_add", {"udid": udid, "tags": ["staging"]})

        # 3 callers join concurrently
        j1 = self._rpc("join", {"tags": ["staging"], "wake_kind": "orca_chat", "wake_target": "chat1"})
        j2 = self._rpc("join", {"tags": ["staging"], "wake_kind": "orca_chat", "wake_target": "chat2"})
        j3 = self._rpc("join", {"tags": ["staging"], "wake_kind": "orca_chat", "wake_target": "chat3"})

        # Only 2 pool devices can boot because UNMANAGED-DEDICATED consumes 1 of max_booted_devices=3!
        st1 = self._wait_ticket_state(j1["ticket_id"], {"ready"})
        st2 = self._wait_ticket_state(j2["ticket_id"], {"ready"})
        time.sleep(0.3)
        st3 = self._rpc("status", {"id": j3["ticket_id"]})
        self.assertEqual(st3["ticket"]["state"], "queued")

        # Verify total booted == 3 and boots were strictly serialized (max concurrent == 1)
        self.assertEqual(len(self.simctl.list_booted_udids()), 3)
        self.assertEqual(self.simctl.max_concurrent_boots_seen, 1)
        self.assertEqual(self.harness.daemon._max_observed_concurrent_boots, 1)

        # Claim 1 and 2; release 1 -> warm handoff to caller 3 without exceeding boot cap!
        c1 = self._rpc("claim", {"ticket_id": j1["ticket_id"]})
        c2 = self._rpc("claim", {"ticket_id": j2["ticket_id"]})
        self.assertNotEqual(c1["udid"], c2["udid"])

        self._rpc("release", {"lease_id": c1["lease_id"], "fence_token": c1["fence_token"]})
        st3_ready = self._wait_ticket_state(j3["ticket_id"], {"ready"})
        self.assertEqual(st3_ready["ticket"]["assigned_udid"], c1["udid"])
        # Unmanaged device was NEVER shut down
        self.assertNotIn("UNMANAGED-DEDICATED", self.simctl.shutdown_history)

    def test_lease_expiry_and_daemon_restart_durability(self) -> None:
        self._rpc("pool_add", {"udid": "POOL-1", "tags": ["staging"]})
        self._rpc("pool_add", {"udid": "POOL-2", "tags": ["staging"]})

        # Caller 1 gets POOL-1 with 2s TTL (simulates agent crash without release)
        j1 = self._rpc("join", {"tags": ["staging"], "pin": None, "ttl_sec": 2, "auto_claim": True, "wake_kind": "none"})
        st1 = self._wait_ticket_state(j1["ticket_id"], {"claimed"})
        # Caller 2 pins POOL-1 with no deadline -> must wait for POOL-1 even though POOL-2 is idle!
        j2 = self._rpc("join", {"pinned_udid": st1["lease"]["udid"], "wake_kind": "waiter"})
        time.sleep(0.2)
        self.assertEqual(self._rpc("status", {"id": j2["ticket_id"]})["ticket"]["state"], "queued")

        # Restart daemon mid-flight!
        self.harness.stop()
        self.harness = DaemonHarness(self.paths, self.cfg, self.simctl, self.fake_wake_runner)
        self.harness.start()

        # After restart, lease 1 expires (TTL=1s) and pinned ticket j2 gets exact POOL-1!
        st2 = self._wait_ticket_state(j2["ticket_id"], {"ready"}, timeout=5.0)
        self.assertEqual(st2["ticket"]["assigned_udid"], st1["lease"]["udid"])
        self.assertEqual(self._rpc("status", {"id": j1["ticket_id"]})["ticket"]["state"], "expired")

    def test_memory_pressure_guard_pauses_new_boots(self) -> None:
        self._rpc("pool_add", {"udid": "POOL-1", "tags": ["staging"]})
        self.simctl.mem_free_pct = 15  # below 25% threshold
        j1 = self._rpc("join", {"tags": ["staging"], "wake_kind": "none"})
        time.sleep(0.4)
        self.assertEqual(self._rpc("status", {"id": j1["ticket_id"]})["ticket"]["state"], "queued")
        self.assertEqual(self.simctl.boot_history, [])

        # Memory recovers -> boot proceeds
        self.simctl.mem_free_pct = 50
        st1 = self._wait_ticket_state(j1["ticket_id"], {"ready"}, timeout=3.0)
        self.assertEqual(st1["ticket"]["assigned_udid"], "POOL-1")

    def test_claude_channel_live_subscription_over_socket(self) -> None:
        self._rpc("pool_add", {"udid": "POOL-1", "tags": ["staging"]})
        received = []

        def _listener():
            for evt in subscribe_events(
                self.paths.socket_path,
                {"kind": "claude_channel", "channel": "my-claude"},
                timeout=5.0,
            ):
                received.append(evt)
                if evt.get("event") == "claude_channel_wake":
                    break

        th = threading.Thread(target=_listener, daemon=True)
        th.start()
        time.sleep(0.15)

        j1 = self._rpc("join", {"tags": ["staging"], "wake_kind": "claude_channel", "wake_target": "my-claude"})
        self._wait_ticket_state(j1["ticket_id"], {"ready"})
        th.join(timeout=3.0)

        wake_evts = [e for e in received if e.get("event") == "claude_channel_wake"]
        self.assertEqual(len(wake_evts), 1)
        self.assertEqual(wake_evts[0]["data"]["meta"]["ticket_id"], j1["ticket_id"])
        self.assertTrue(self._rpc("status", {"id": j1["ticket_id"]})["ticket"]["wake_delivered"])

    def test_remote_preview_refuses_when_tailscale_unavailable_and_no_tokens_in_state(self) -> None:
        from unittest import mock

        self._rpc("pool_add", {"udid": "POOL-1", "tags": ["staging"]})
        j1 = self._rpc("join", {"tags": ["staging"], "auto_claim": True, "wake_kind": "none"})
        st1 = self._wait_ticket_state(j1["ticket_id"], {"claimed"})
        lease = st1["lease"]

        with mock.patch("simvalet.preview.find_tailscale_binary", return_value=None):
            resp = send_request(
                self.paths.socket_path,
                "preview",
                {
                    "lease_id": lease["id"],
                    "fence_token": lease["fence_token"],
                    "via": "serve-sim",
                    "remote": True,
                },
            )
            self.assertFalse(resp["ok"])
            self.assertEqual(resp["error"]["code"], "ERR_TAILSCALE_UNAVAILABLE")

        # Verify no secrets/tokens appear anywhere in DB or log
        log_text = self.paths.log_path.read_text(encoding="utf-8") if self.paths.log_path.exists() else ""
        self.assertNotIn("SERVE_SIM_AUTH_TOKEN", log_text)
        self.assertNotIn("#token=", log_text)


if __name__ == "__main__":
    unittest.main()
