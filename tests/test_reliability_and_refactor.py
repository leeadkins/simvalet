"""Proof-of-correctness tests for reliability fixes and refactored components:

1. Idle-aware sweeper (no simctl polling storm when pool is idle).
2. Preview process-group teardown (`os.killpg` kills parent + grandchildren),
   TCP port readiness verification, fail-fast on crash, and timeout cleanup.
3. Transient device cooldown self-healing & bounded wake backoff retry.
4. >64 KiB Unix socket payload framing & EventBus subscriber backpressure.
5. Custom WakeAdapter registry, config TOML validation errors, CLI formatters,
   and opt-in `holder_pid`.
"""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from typing import Any, Dict, List, Optional

from simvalet.cli import formatters as fmt
from simvalet.config import SimvaletConfig, SimvaletConfigError, SimvaletPaths, parse_toml
from simvalet.daemon import SimvaletDaemon
from simvalet.db import SimvaletError
from simvalet.event_bus import EventBus, Subscriber
from simvalet.models import ReadinessResult, WakeResult
from simvalet.preview import PreviewManager
from simvalet.protocol import send_request
from simvalet.simctl import SimDevice
from simvalet.wake import DispatchContext, WakeAdapter, WakeDispatcher
from tests.test_daemon_and_cli import ControlledSimctl, DaemonHarness


class TestReliabilityAndRefactor(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_idle_sweeper_skips_simctl_polling_until_work_arrives(self) -> None:
        paths = SimvaletPaths(self.root / "idle_home")
        simctl = ControlledSimctl([SimDevice("POOL-1", "iPhone 18 Pro", "iOS-27-2", "Shutdown", True)], boot_delay=0.02)
        cfg = SimvaletConfig(
            sweeper_interval_sec=0.2,
            idle_reconcile_interval_sec=60.0,
        )
        harness = DaemonHarness(paths, cfg, simctl)
        harness.start()
        try:
            # Register device, then leave pool completely idle for ~0.9s (4+ sweeper ticks)
            send_request(paths.socket_path, "pool_add", {"udid": "POOL-1", "tags": ["staging"]})
            time.sleep(0.9)
            assert harness.daemon is not None
            self.assertEqual(
                harness.daemon.sweeper.simctl_poll_count,
                0,
                "Idle sweeper must not poll simctl every 2s when pool is idle",
            )

            # Once a lease is active, the sweeper begins polling simctl cleanly
            send_request(paths.socket_path, "join", {"tags": ["staging"], "auto_claim": True, "wake_kind": "none"})
            time.sleep(0.5)
            self.assertGreaterEqual(harness.daemon.sweeper.simctl_poll_count, 1)
        finally:
            harness.stop()

    def test_preview_port_readiness_crash_failfast_and_process_group_teardown(self) -> None:
        # 1. Fail-fast when server exits immediately
        crashing_mgr = PreviewManager(
            startup_timeout_sec=2.0,
            command_builder=lambda _h, _p, _u: [sys.executable, "-c", "import sys; sys.stderr.write('bad config'); sys.exit(2)"],
        )
        with self.assertRaises(SimvaletError) as ctx:
            crashing_mgr.start_preview(lease_id="lse_crash", udid="UDID-1")
        self.assertEqual(ctx.exception.code, "ERR_PREVIEW_FAILED")
        self.assertIn("bad config", ctx.exception.message)

        # 2. Timeout when server never binds port (must kill process group)
        hang_mgr = PreviewManager(
            startup_timeout_sec=0.4,
            command_builder=lambda _h, _p, _u: [sys.executable, "-c", "import time; time.sleep(30)"],
        )
        with self.assertRaises(SimvaletError) as ctx2:
            hang_mgr.start_preview(lease_id="lse_hang", udid="UDID-1")
        self.assertEqual(ctx2.exception.code, "ERR_PREVIEW_TIMEOUT")
        self.assertEqual(hang_mgr.active_count(), 0)

        # 3. Real parent + grandchild (like npx -> node): waits for TCP listen and kills BOTH on stop
        child_pid_file = self.root / "grandchild.pid"
        wrapper = self.root / "spawn_tree.sh"
        wrapper.write_text(
            f"""#!/usr/bin/env bash
HOST="$1"
PORT="$2"
"{sys.executable}" -c "
import socket, time
s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
s.bind(('$HOST', int('$PORT')))
s.listen(5)
while True:
    time.sleep(1)
" &
echo $! > "{child_pid_file}"
wait
""",
            encoding="utf-8",
        )
        wrapper.chmod(0o755)

        mgr = PreviewManager(
            startup_timeout_sec=5.0,
            command_builder=lambda h, p, _u: [str(wrapper), h, str(p)],
        )
        try:
            res = mgr.start_preview(lease_id="lse_tree", udid="UDID-1")
            self.assertIn("/#token=", res["url"])
            self.assertTrue(child_pid_file.exists())
            grandchild_pid = int(child_pid_file.read_text(encoding="utf-8").strip())
            # Grandchild is alive while preview is active
            os.kill(grandchild_pid, 0)

            # Stop preview -> kills BOTH parent wrapper AND grandchild server via os.killpg!
            self.assertTrue(mgr.stop_preview("lse_tree"))
            deadline = time.monotonic() + 3.0
            alive = True
            while time.monotonic() < deadline:
                try:
                    os.kill(grandchild_pid, 0)
                    time.sleep(0.05)
                except ProcessLookupError:
                    alive = False
                    break
            self.assertFalse(alive, "Grandchild server process must be terminated by process-group kill")
        finally:
            mgr.stop_all()

    def test_transient_device_cooldown_recovers_and_wake_retries_with_backoff(self) -> None:
        paths = SimvaletPaths(self.root / "retry_home")
        simctl = ControlledSimctl([SimDevice("POOL-1", "iPhone 18 Pro", "iOS-27-2", "Shutdown", True)], boot_delay=0.02)
        cfg = SimvaletConfig(
            sweeper_interval_sec=0.25,
            device_retry_cooldown_sec=1,
            wake_max_attempts=3,
        )

        # Online readiness fails once (transient CoreSimulator error), then succeeds
        online_calls = {"n": 0}

        def flaky_online(**kwargs: Any) -> ReadinessResult:
            online_calls["n"] += 1
            if online_calls["n"] == 1:
                return ReadinessResult(tier="online", udid=kwargs["udid"], rule="boot", ready=False, error="transient boot glitch")
            return ReadinessResult(tier="online", udid=kwargs["udid"], rule="boot", ready=True)

        # External wake fails on first attempt, succeeds on second attempt
        wake_calls = {"n": 0}

        def flaky_wake(cmd: List[str], timeout: int) -> subprocess.CompletedProcess:
            del timeout
            wake_calls["n"] += 1
            if wake_calls["n"] == 1:
                return subprocess.CompletedProcess(cmd, returncode=1, stdout="", stderr="temporary bus error")
            return subprocess.CompletedProcess(cmd, returncode=0, stdout='{"ok":true}', stderr="")

        daemon_holder: Dict[str, SimvaletDaemon] = {}

        def _run() -> None:
            d = SimvaletDaemon(
                paths=paths,
                config=cfg,
                simctl=simctl,
                wake_command_runner=flaky_wake,
                readiness_online_fn=flaky_online,
                readiness_offline_fn=lambda **kw: ReadinessResult(tier="offline", udid=kw["udid"], rule="boot", ready=True),
            )
            daemon_holder["d"] = d
            asyncio.run(d.start())

        th = threading.Thread(target=_run, daemon=True)
        th.start()
        try:
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                if paths.socket_path.exists():
                    try:
                        if send_request(paths.socket_path, "ping", {}, timeout=1.0).get("ok"):
                            break
                    except Exception:
                        pass
                time.sleep(0.05)

            send_request(paths.socket_path, "pool_add", {"udid": "POOL-1", "tags": ["staging"]})
            join_resp = send_request(
                paths.socket_path,
                "join",
                {"tags": ["staging"], "wake_kind": "orca_chat", "wake_target": "chat_retry"},
            )
            tkt_id = join_resp["result"]["ticket_id"]

            # Wait for cooldown (1s) to clear and second readiness attempt to succeed -> ticket becomes ready
            ready_deadline = time.monotonic() + 4.0
            state = ""
            while time.monotonic() < ready_deadline:
                st = send_request(paths.socket_path, "status", {"id": tkt_id})["result"]["ticket"]
                state = st["state"]
                if state == "ready":
                    break
                time.sleep(0.1)
            self.assertEqual(state, "ready", "Device must self-heal after transient cooldown")
            self.assertGreaterEqual(online_calls["n"], 2)

            # First wake attempt failed and scheduled next_wake_retry_at (5s backoff);
            # pull retry timestamp to now to verify sweeper retries cleanly without sleeping 5s.
            st_before = send_request(paths.socket_path, "status", {"id": tkt_id})["result"]["ticket"]
            self.assertFalse(st_before["wake_delivered"])
            self.assertIsNotNone(st_before["next_wake_retry_at"])

            # Fast-forward next_wake_retry_at directly in SQLite (simulating 5s elapsed)
            import sqlite3
            conn = sqlite3.connect(str(paths.db_path))
            conn.execute("UPDATE tickets SET next_wake_retry_at = ? WHERE id = ?", (int(time.time()) - 1, tkt_id))
            conn.commit()
            conn.close()

            retry_deadline = time.monotonic() + 3.0
            delivered = False
            while time.monotonic() < retry_deadline:
                st_after = send_request(paths.socket_path, "status", {"id": tkt_id})["result"]["ticket"]
                if st_after["wake_delivered"]:
                    delivered = True
                    break
                time.sleep(0.1)
            self.assertTrue(delivered, "Sweeper must retry undelivered wakes on backoff schedule")
            self.assertEqual(wake_calls["n"], 2)
        finally:
            try:
                send_request(paths.socket_path, "shutdown_daemon", {}, timeout=2.0)
            except Exception:
                pass
            th.join(timeout=5.0)

    def test_large_payload_over_64kib_and_event_bus_backpressure(self) -> None:
        # 1. Verify Unix socket supports >64 KiB payloads (would fail under asyncio default 64 KiB limit)
        paths = SimvaletPaths(self.root / "large_home")
        simctl = ControlledSimctl([SimDevice("POOL-1", "iPhone 18 Pro", "iOS-27-2", "Shutdown", True)], boot_delay=0.01)
        harness = DaemonHarness(paths, SimvaletConfig(sweeper_interval_sec=1.0), simctl)
        harness.start()
        try:
            big_tags = [f"tag-{i:04d}-" + ("x" * 64) for i in range(1100)]
            send_request(paths.socket_path, "pool_add", {"udid": "POOL-1", "tags": big_tags})
            resp = send_request(paths.socket_path, "list", {})
            self.assertTrue(resp["ok"])
            encoded_len = len(json.dumps(resp).encode("utf-8"))
            self.assertGreater(encoded_len, 70_000)
        finally:
            harness.stop()

        # 2. Verify EventBus drops a wedged subscriber whose buffer exceeds cap
        class FakeTransport:
            def __init__(self, buf_size: int):
                self._buf_size = buf_size

            def get_write_buffer_size(self) -> int:
                return self._buf_size

        class FakeWriter:
            def __init__(self, buf_size: int):
                self.transport = FakeTransport(buf_size)
                self.closed = False
                self.writes: List[bytes] = []

            def is_closing(self) -> bool:
                return self.closed

            def write(self, data: bytes) -> None:
                self.writes.append(data)

            def close(self) -> None:
                self.closed = True

        bus = EventBus(max_buffer_bytes=1024)
        wedged_writer = FakeWriter(buf_size=2048)
        healthy_writer = FakeWriter(buf_size=0)
        bus.add(Subscriber(writer=wedged_writer, kind="ticket", ticket_id="tkt_1"))  # type: ignore[arg-type]
        bus.add(Subscriber(writer=healthy_writer, kind="ticket", ticket_id="tkt_1"))  # type: ignore[arg-type]

        delivered = bus.broadcast_ticket_event("tkt_1", "ticket_ready", {"ticket_id": "tkt_1"})
        self.assertEqual(delivered, 1)
        self.assertTrue(wedged_writer.closed)
        self.assertEqual(len(wedged_writer.writes), 0)
        self.assertEqual(len(healthy_writer.writes), 1)
        self.assertEqual(bus.count(), 1)

    def test_custom_wake_adapter_registry_and_config_errors_and_formatters(self) -> None:
        # Custom adapter plugged cleanly into WakeDispatcher
        seen = []

        class WebhookAdapter(WakeAdapter):
            kind = "webhook"
            is_in_process = True

            def deliver(self, ctx: DispatchContext, wake_target: Optional[str]) -> WakeResult:
                seen.append((wake_target, ctx.payload["ticket_id"]))
                return WakeResult(delivered=True, adapter=self.kind, output="200 OK")

        paths = SimvaletPaths(self.root / "wake_home")
        paths.ensure_dirs()
        dispatcher = WakeDispatcher(paths, adapters={"webhook": WebhookAdapter()})
        res = dispatcher.dispatch(
            ticket={
                "id": "tkt_custom00000001",
                "state": "ready",
                "assigned_udid": "UDID-1",
                "wake_kind": "webhook",
                "wake_target": "https://example.invalid/hook",
            }
        )
        self.assertTrue(res.delivered)
        self.assertEqual(seen, [("https://example.invalid/hook", "tkt_custom00000001")])

        # Invalid TOML raises SimvaletConfigError with clear context
        with self.assertRaises(SimvaletConfigError):
            parse_toml("max_booted_devices = [unclosed", source="test.toml")

        # Formatters produce readable output
        self.assertIn("tkt_1", fmt.format_join({"ticket_id": "tkt_1", "seq": 1, "position": 1, "state": "queued", "wake_kind": "none"}))
        self.assertIn("Host booted simulators: 1/3", fmt.format_list({"host_booted_count": 1, "max_booted_devices": 3, "devices": [], "leases": [], "tickets": []}))

    def test_claim_holder_pid_is_opt_in_not_subshell_ppid(self) -> None:
        paths = SimvaletPaths(self.root / "pid_home")
        simctl = ControlledSimctl([SimDevice("POOL-1", "iPhone 18 Pro", "iOS-27-2", "Shutdown", True)], boot_delay=0.02)
        harness = DaemonHarness(paths, SimvaletConfig(sweeper_interval_sec=0.3), simctl)
        harness.start()
        try:
            env = os.environ.copy()
            env["SIMVALET_HOME"] = str(paths.home)
            for k in ("ORCA_STRUCTURED_SESSION", "ORCA_AGENT_SESSION_ID", "ORCA_TERMINAL_HANDLE", "ORCA_DISPATCH_ID"):
                env.pop(k, None)
            bin_path = str(Path(__file__).resolve().parent.parent / "bin" / "simvalet")
            subprocess.run([bin_path, "pool", "add", "POOL-1", "--tag", "staging", "--json"], env=env, check=True, capture_output=True)
            j = json.loads(subprocess.check_output([bin_path, "join", "--tag", "staging", "--wake", "none", "--json"], env=env, text=True))
            subprocess.run([bin_path, "wait", j["ticket_id"], "--timeout", "5", "--json"], env=env, check=True, capture_output=True)
            c = json.loads(subprocess.check_output([bin_path, "claim", j["ticket_id"], "--json"], env=env, text=True))
            st = json.loads(subprocess.check_output([bin_path, "status", c["lease_id"], "--json"], env=env, text=True))
            self.assertIsNone(st["lease"]["holder_pid"])
        finally:
            harness.stop()

    def test_idle_shutdown_policy_owned_never_and_all_pool(self) -> None:
        from simvalet.config import load_config

        # 1. Invalid idle_shutdown_policy in config.toml raises SimvaletConfigError
        bad_paths = SimvaletPaths(self.root / "bad_policy")
        bad_paths.ensure_dirs()
        bad_paths.config_path.write_text('idle_shutdown_policy = "bogus"\n', encoding="utf-8")
        with self.assertRaises(SimvaletConfigError):
            load_config(bad_paths, create_default=False)

        # 2. Default policy ("owned"):
        #    - POOL-MANUAL is ALREADY Booted before simvalet touches it (booted_by_simvalet=False)
        #    - POOL-OWNED starts Shutdown, gets booted by simvalet (booted_by_simvalet=True)
        #    After both are leased & released and idle grace (0s) elapses:
        #    - POOL-OWNED IS shut down by simvalet
        #    - POOL-MANUAL is NEVER shut down!
        paths = SimvaletPaths(self.root / "owned_home")
        simctl = ControlledSimctl(
            [
                SimDevice("POOL-MANUAL", "ManualSim", "iOS-27-2", "Booted", True),
                SimDevice("POOL-OWNED", "OwnedSim", "iOS-27-2", "Shutdown", True),
            ],
            boot_delay=0.02,
        )
        cfg = SimvaletConfig(
            sweeper_interval_sec=0.2,
            idle_shutdown_policy="owned",
            idle_shutdown_grace_sec=0,
        )
        harness = DaemonHarness(paths, cfg, simctl)
        harness.start()
        try:
            send_request(paths.socket_path, "pool_add", {"udid": "POOL-MANUAL", "tags": ["staging"]})
            send_request(paths.socket_path, "pool_add", {"udid": "POOL-OWNED", "tags": ["staging"]})

            # Lease both (POOL-MANUAL was already booted -> needs_boot=False; POOL-OWNED -> needs_boot=True)
            j1 = send_request(paths.socket_path, "join", {"pinned_udid": "POOL-MANUAL", "auto_claim": True, "wake_kind": "none"})["result"]
            j2 = send_request(paths.socket_path, "join", {"pinned_udid": "POOL-OWNED", "auto_claim": True, "wake_kind": "none"})["result"]

            def _wait_claimed(tid: str) -> Dict[str, Any]:
                dl = time.monotonic() + 4.0
                while time.monotonic() < dl:
                    st = send_request(paths.socket_path, "status", {"id": tid})["result"]
                    if st["ticket"]["state"] == "claimed":
                        return st["lease"]
                    time.sleep(0.05)
                raise AssertionError(f"Ticket {tid} never claimed")

            l1 = _wait_claimed(j1["ticket_id"])
            l2 = _wait_claimed(j2["ticket_id"])

            # Verify ownership flags in list output
            devs = {d["udid"]: d for d in send_request(paths.socket_path, "list", {})["result"]["devices"]}
            self.assertFalse(devs["POOL-MANUAL"]["booted_by_simvalet"])
            self.assertTrue(devs["POOL-OWNED"]["booted_by_simvalet"])

            # Release both and let sweeper run multiple ticks past 0s grace
            send_request(paths.socket_path, "release", {"lease_id": l1["id"], "fence_token": l1["fence_token"]})
            send_request(paths.socket_path, "release", {"lease_id": l2["id"], "fence_token": l2["fence_token"]})
            time.sleep(0.8)

            self.assertIn("POOL-OWNED", simctl.shutdown_history)
            self.assertNotIn("POOL-MANUAL", simctl.shutdown_history)
            self.assertEqual(simctl.devices["POOL-OWNED"].state, "Shutdown")
            self.assertEqual(simctl.devices["POOL-MANUAL"].state, "Booted")
        finally:
            harness.stop()

        # 3. Policy "never": does NOT shut down even a simulator that simvalet itself booted
        paths_never = SimvaletPaths(self.root / "never_home")
        simctl_never = ControlledSimctl([SimDevice("POOL-N", "NeverSim", "iOS-27-2", "Shutdown", True)], boot_delay=0.02)
        cfg_never = SimvaletConfig(sweeper_interval_sec=0.2, idle_shutdown_policy="never", idle_shutdown_grace_sec=0)
        h_never = DaemonHarness(paths_never, cfg_never, simctl_never)
        h_never.start()
        try:
            send_request(paths_never.socket_path, "pool_add", {"udid": "POOL-N", "tags": ["staging"]})
            jn = send_request(paths_never.socket_path, "join", {"tags": ["staging"], "auto_claim": True, "wake_kind": "none"})["result"]
            dl = time.monotonic() + 4.0
            ln = None
            while time.monotonic() < dl:
                st = send_request(paths_never.socket_path, "status", {"id": jn["ticket_id"]})["result"]
                if st["ticket"]["state"] == "claimed":
                    ln = st["lease"]
                    break
                time.sleep(0.05)
            assert ln is not None
            send_request(paths_never.socket_path, "release", {"lease_id": ln["id"], "fence_token": ln["fence_token"]})
            time.sleep(0.7)
            self.assertEqual(simctl_never.shutdown_history, [])
            self.assertEqual(simctl_never.devices["POOL-N"].state, "Booted")
        finally:
            h_never.stop()

        # 4. Policy "all_pool": shuts down externally booted pool device after grace
        paths_all = SimvaletPaths(self.root / "all_home")
        simctl_all = ControlledSimctl([SimDevice("POOL-A", "AllSim", "iOS-27-2", "Booted", True)], boot_delay=0.02)
        cfg_all = SimvaletConfig(
            sweeper_interval_sec=0.2,
            idle_reconcile_interval_sec=1.0,
            idle_shutdown_policy="all_pool",
            idle_shutdown_grace_sec=0,
        )
        h_all = DaemonHarness(paths_all, cfg_all, simctl_all)
        h_all.start()
        try:
            send_request(paths_all.socket_path, "pool_add", {"udid": "POOL-A", "tags": ["staging"]})
            ja = send_request(paths_all.socket_path, "join", {"tags": ["staging"], "auto_claim": True, "wake_kind": "none"})["result"]
            dl = time.monotonic() + 4.0
            la = None
            while time.monotonic() < dl:
                st = send_request(paths_all.socket_path, "status", {"id": ja["ticket_id"]})["result"]
                if st["ticket"]["state"] == "claimed":
                    la = st["lease"]
                    break
                time.sleep(0.05)
            assert la is not None
            send_request(paths_all.socket_path, "release", {"lease_id": la["id"], "fence_token": la["fence_token"]})
            time.sleep(0.8)
            self.assertIn("POOL-A", simctl_all.shutdown_history)
            self.assertEqual(simctl_all.devices["POOL-A"].state, "Shutdown")
        finally:
            h_all.stop()

    def test_list_available_pool_add_by_name_and_empty_pool_error(self) -> None:
        paths = SimvaletPaths(self.root / "discover_home")
        simctl = ControlledSimctl(
            [
                SimDevice("UDID-UNIQ", "Unique Sim", "com.apple.CoreSimulator.SimRuntime.iOS-27-2", "Shutdown", True),
                SimDevice("UDID-DUP-1", "Dup Sim", "com.apple.CoreSimulator.SimRuntime.iOS-26-5", "Shutdown", True),
                SimDevice("UDID-DUP-2", "Dup Sim", "com.apple.CoreSimulator.SimRuntime.iOS-27-2", "Shutdown", True),
            ],
            boot_delay=0.01,
        )
        harness = DaemonHarness(paths, SimvaletConfig(sweeper_interval_sec=1.0), simctl)
        harness.start()
        try:
            # Empty pool gives clear ERR_POOL_EMPTY onboarding hint
            j_empty = send_request(paths.socket_path, "join", {"tags": ["staging"], "wake_kind": "none"})
            self.assertFalse(j_empty["ok"])
            self.assertEqual(j_empty["error"]["code"], "ERR_POOL_EMPTY")
            self.assertIn("simvalet list --available", j_empty["error"]["message"])

            # list --available shows all available host simulators with registered=False
            avail_before = send_request(paths.socket_path, "list", {"available": True})["result"]["available_devices"]
            self.assertEqual(len(avail_before), 3)
            self.assertTrue(all(not d["registered"] for d in avail_before))

            # pool add by unique name resolves cleanly to UDID-UNIQ
            added = send_request(paths.socket_path, "pool_add", {"udid": "Unique Sim", "tags": ["staging"]})
            self.assertTrue(added["ok"], added)
            self.assertEqual(added["result"]["device"]["udid"], "UDID-UNIQ")

            # list --available now marks UDID-UNIQ as registered=True
            avail_after = {
                d["udid"]: d for d in send_request(paths.socket_path, "list", {"available": True})["result"]["available_devices"]
            }
            self.assertTrue(avail_after["UDID-UNIQ"]["registered"])
            self.assertFalse(avail_after["UDID-DUP-1"]["registered"])

            # Ambiguous name returns ERR_AMBIGUOUS_SIMULATOR with candidate matches
            amb = send_request(paths.socket_path, "pool_add", {"udid": "Dup Sim", "tags": ["staging"]})
            self.assertFalse(amb["ok"])
            self.assertEqual(amb["error"]["code"], "ERR_AMBIGUOUS_SIMULATOR")
            self.assertEqual(len(amb["error"]["details"]["matches"]), 2)

            # Formatter renders available list cleanly without "(memory free: None%)"
            rendered = fmt.format_list({"available_devices": list(avail_after.values()), "host_booted_count": 0, "max_booted_devices": 3})
            self.assertIn("Available simulators (3):", rendered)
            self.assertIn("[in pool]", rendered)
            self.assertNotIn("None%", rendered)
        finally:
            harness.stop()

    def test_daemon_restart_rotating_log_and_launchd_path(self) -> None:
        from logging.handlers import RotatingFileHandler
        import plistlib
        from simvalet.launchd import build_launchd_plist

        # 1. RotatingFileHandler on daemon logger
        paths_log = SimvaletPaths(self.root / "rot_home")
        simctl = ControlledSimctl([], boot_delay=0.01)
        d = SimvaletDaemon(paths=paths_log, simctl=simctl)
        try:
            rot_handlers = [h for h in d.logger.handlers if isinstance(h, RotatingFileHandler)]
            self.assertEqual(len(rot_handlers), 1)
            self.assertEqual(rot_handlers[0].maxBytes, 2_000_000)
            self.assertEqual(rot_handlers[0].backupCount, 3)
        finally:
            d.db.close()

        # 2. launchd plist preserves user PATH + ~/.local/bin + ~/.opencode/bin without duplicates
        plist_bytes = build_launchd_plist(paths_log, user_path="/opt/custom/bin:/usr/bin:/opt/custom/bin")
        parsed = plistlib.loads(plist_bytes)
        path_entries = parsed["EnvironmentVariables"]["PATH"].split(":")
        self.assertIn("/opt/custom/bin", path_entries)
        self.assertIn(f"{Path.home()}/.local/bin", path_entries)
        self.assertIn(f"{Path.home()}/.opencode/bin", path_entries)
        self.assertEqual(len(path_entries), len(set(path_entries)))

        # 3. Real CLI `simvalet daemon restart --json` cleanly swaps PIDs
        paths_cli = SimvaletPaths(self.root / "restart_cli_home")
        env = os.environ.copy()
        env["SIMVALET_HOME"] = str(paths_cli.home)
        bin_path = str(Path(__file__).resolve().parent.parent / "bin" / "simvalet")
        try:
            s1 = json.loads(subprocess.check_output([bin_path, "daemon", "start", "--json"], env=env, text=True))
            s2 = json.loads(subprocess.check_output([bin_path, "daemon", "restart", "--json"], env=env, text=True))
            self.assertTrue(s2["running"])
            self.assertEqual(s2["previous_pid"], s1["pid"])
            self.assertNotEqual(s2["pid"], s1["pid"])
        finally:
            subprocess.run([bin_path, "daemon", "stop", "--json"], env=env, capture_output=True)


if __name__ == "__main__":
    unittest.main()
