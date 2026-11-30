"""Tests for thin CLI subprocess commands, MCP channel stdio bridge, and asyncRewake hook."""

from __future__ import annotations

import json
import os
import subprocess
import tempfile
import threading
import time
import unittest
from pathlib import Path

from simvalet.config import SimvaletConfig, SimvaletPaths
from simvalet.simctl import SimDevice
from tests.test_daemon_and_cli import ControlledSimctl, DaemonHarness


REPO_ROOT = Path(__file__).resolve().parent.parent
SIMVALET_BIN = str(REPO_ROOT / "bin" / "simvalet")
HOOK_SCRIPT = str(REPO_ROOT / "hooks" / "claude-async-rewake.sh")


class TestCLIAndMCPBridge(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.paths = SimvaletPaths(Path(self.tmp.name))
        self.paths.ensure_dirs()
        self.simctl = ControlledSimctl(
            [
                SimDevice("POOL-A", "iPhone 18 Pro", "iOS-27-2", "Shutdown", True),
                SimDevice("POOL-B", "iPhone Duo", "iOS-27-2", "Shutdown", True),
            ],
            boot_delay=0.08,
        )
        self.cfg = SimvaletConfig(sweeper_interval_sec=0.3, default_lease_ttl_sec=60)
        self.harness = DaemonHarness(self.paths, self.cfg, self.simctl)
        self.harness.start()
        self.env = os.environ.copy()
        self.env["SIMVALET_HOME"] = str(self.paths.home)
        self.env["SIMVALET_BIN"] = SIMVALET_BIN
        # Clear Orca env vars so CLI tests control wake explicitly
        for k in ("ORCA_STRUCTURED_SESSION", "ORCA_AGENT_SESSION_ID", "ORCA_TERMINAL_HANDLE", "ORCA_DISPATCH_ID"):
            self.env.pop(k, None)

    def tearDown(self) -> None:
        self.harness.stop()
        self.tmp.cleanup()

    def _cli(self, *args: str) -> subprocess.CompletedProcess:
        return subprocess.run(
            [SIMVALET_BIN, *args],
            env=self.env,
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )

    def test_cli_full_lifecycle_and_async_rewake_hook_exit_2(self) -> None:
        # pool add
        p = self._cli("pool", "add", "POOL-A", "--tag", "staging", "--json")
        self.assertEqual(p.returncode, 0, p.stderr)

        # Caller 1 claims POOL-A
        j1 = json.loads(self._cli("join", "--tag", "staging", "--wake", "none", "--auto-claim", "--json").stdout)
        w1 = self._cli("wait", j1["ticket_id"], "--timeout", "5", "--json")
        self.assertEqual(w1.returncode, 0, w1.stderr)
        w1_data = json.loads(w1.stdout)
        self.assertEqual(w1_data["state"], "claimed")
        lease1 = w1_data["lease_id"]
        fence1 = w1_data["fence_token"]

        # Caller 2 joins -> queued behind caller 1
        j2_proc = self._cli("join", "--tag", "staging", "--wake", "claude_hook", "--json")
        self.assertEqual(j2_proc.returncode, 0)
        j2_raw = j2_proc.stdout

        # Run hooks/claude-async-rewake.sh in background thread with Claude PostToolUse stdin JSON
        hook_input = json.dumps(
            {
                "tool_name": "Bash",
                "tool_input": {"command": "simvalet join --tag staging --wake claude_hook --json"},
                "tool_response": {"stdout": j2_raw},
            }
        )
        hook_result = {}

        def _run_hook():
            proc = subprocess.run(
                [HOOK_SCRIPT],
                input=hook_input,
                env=self.env,
                capture_output=True,
                text=True,
                timeout=10,
                check=False,
            )
            hook_result["rc"] = proc.returncode
            hook_result["stderr"] = proc.stderr

        th = threading.Thread(target=_run_hook)
        th.start()
        time.sleep(0.25)

        # Release caller 1 -> should immediately wake caller 2's hook with exit code 2!
        rel = self._cli("release", lease1, "--fence", str(fence1), "--json")
        self.assertEqual(rel.returncode, 0, rel.stderr)

        th.join(timeout=5.0)
        self.assertEqual(hook_result.get("rc"), 2, hook_result)
        payload = json.loads(hook_result["stderr"])
        self.assertEqual(payload["ticket_id"], json.loads(j2_raw)["ticket_id"])
        self.assertEqual(payload["udid"], "POOL-A")

        # Stale fence returns ERR_STALE_FENCE
        stale = self._cli("renew", lease1, "--fence", str(fence1), "--json")
        self.assertNotEqual(stale.returncode, 0)
        self.assertEqual(json.loads(stale.stdout)["error"]["code"], "ERR_STALE_FENCE")

    def test_mcp_channel_stdio_bridge_pushes_notification(self) -> None:
        self._cli("pool", "add", "POOL-A", "--tag", "staging", "--json")

        proc = subprocess.Popen(
            [SIMVALET_BIN, "mcp", "--channel", "test-chan"],
            env=self.env,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            init_req = json.dumps(
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": {"protocolVersion": "2024-11-05", "capabilities": {}, "clientInfo": {"name": "test", "version": "1"}},
                }
            )
            proc.stdin.write(init_req + "\n")
            proc.stdin.flush()

            init_resp = json.loads(proc.stdout.readline())
            self.assertEqual(init_resp["id"], 1)
            self.assertIn("claude/channel", init_resp["result"]["capabilities"]["experimental"])

            # Wait briefly for MCP bridge to subscribe on simvaletd socket
            time.sleep(0.25)

            j = json.loads(
                self._cli("join", "--tag", "staging", "--wake", "claude_channel:test-chan", "--json").stdout
            )
            notif_line = proc.stdout.readline()
            notif = json.loads(notif_line)
            self.assertEqual(notif["method"], "notifications/claude/channel")
            self.assertEqual(notif["params"]["meta"]["ticket_id"], j["ticket_id"])
            self.assertEqual(notif["params"]["meta"]["udid"], "POOL-A")
        finally:
            proc.terminate()
            proc.wait(timeout=3)
            for stream in (proc.stdin, proc.stdout, proc.stderr):
                if stream:
                    stream.close()

    def test_symlinked_bin_wrappers_work_from_outside_repo(self) -> None:
        sym_dir = Path(self.tmp.name) / "fake_local_bin"
        sym_dir.mkdir(parents=True, exist_ok=True)
        sym_cli = sym_dir / "simvalet"
        sym_daemon = sym_dir / "simvaletd"
        sym_cli.symlink_to(REPO_ROOT / "bin" / "simvalet")
        sym_daemon.symlink_to(REPO_ROOT / "bin" / "simvaletd")

        clean_env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
        p_cli = subprocess.run(
            [str(sym_cli), "--version"],
            cwd=str(sym_dir),
            env=clean_env,
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        self.assertEqual(p_cli.returncode, 0, p_cli.stderr)
        self.assertIn("simvalet ", p_cli.stdout)

        p_daemon = subprocess.run(
            [str(sym_daemon), "--help"],
            cwd=str(sym_dir),
            env=clean_env,
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        self.assertEqual(p_daemon.returncode, 0, p_daemon.stderr)


if __name__ == "__main__":
    unittest.main()
