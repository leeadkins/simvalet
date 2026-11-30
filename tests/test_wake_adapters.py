"""Unit tests for all 4 wake adapters, Orca env detection, and fallback safety net."""

from __future__ import annotations

import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from typing import List

from simvalet.config import SimvaletPaths
from simvalet.wake import (
    WakeDispatcher,
    build_adapter_command,
    build_wake_payload,
    detect_wake_from_env,
    parse_wake_spec,
)


class TestWakeAdapters(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.paths = SimvaletPaths(Path(self.tmp.name))
        self.paths.ensure_dirs()
        self.sample_ticket = {
            "id": "tkt_0123456789abcdef",
            "state": "ready",
            "assigned_udid": "UDID-A",
            "claim_deadline": 1999999999,
            "result_file": None,
        }
        self.sample_device = {"udid": "UDID-A", "name": "iPhone 18 Pro", "runtime": "iOS-27-2"}
        self.payload = build_wake_payload(ticket=self.sample_ticket, device=self.sample_device)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_orca_env_detection(self) -> None:
        self.assertEqual(
            detect_wake_from_env({"ORCA_STRUCTURED_SESSION": "1", "ORCA_AGENT_SESSION_ID": "abc-123"}),
            ("orca_chat", "abc-123"),
        )
        self.assertEqual(
            detect_wake_from_env({"ORCA_TERMINAL_HANDLE": "term_xyz"}),
            ("orca_term", "term_xyz"),
        )
        self.assertEqual(
            detect_wake_from_env({"ORCA_DISPATCH_ID": "disp_99"}),
            ("orca_dispatch", "disp_99"),
        )
        self.assertEqual(detect_wake_from_env({}), ("none", None))

    def test_all_four_adapter_commands(self) -> None:
        old_orca = os.environ.get("ORCA_CLI_COMMAND")
        os.environ["ORCA_CLI_COMMAND"] = "/custom/bin/orca"
        try:
            # 1. Orca chat, term, dispatch (never terminal send!)
            c_chat = build_adapter_command("orca_chat", "chat_42", self.payload)
            self.assertEqual(c_chat[:4], ["/custom/bin/orca", "orchestration", "send", "--to"])
            self.assertEqual(c_chat[4], "orca_session_id:chat_42")
            self.assertNotIn("terminal", c_chat)

            c_term = build_adapter_command("orca_term", "term_77", self.payload)
            self.assertEqual(c_term[4], "term_77")
            self.assertNotIn("terminal", c_term)

            with self.assertRaises(ValueError):
                build_adapter_command("orca_term", "orca_session_id:bad", self.payload)

            c_disp = build_adapter_command("orca_dispatch", "disp_1", self.payload)
            self.assertEqual(c_disp[4], "dispatch:disp_1")
        finally:
            if old_orca is None:
                os.environ.pop("ORCA_CLI_COMMAND", None)
            else:
                os.environ["ORCA_CLI_COMMAND"] = old_orca

        # 2. Codex
        c_codex = build_adapter_command("codex_queue", "thread-uuid-1", self.payload)
        self.assertEqual(c_codex[1:4], ["queue", "--thread", "thread-uuid-1"])
        self.assertIn("--resume", c_codex)

        # 3. OpenCode
        c_oc = build_adapter_command("opencode_run", "ses_abc", self.payload)
        self.assertEqual(c_oc[1:4], ["run", "--session", "ses_abc"])

        # 4. Claude resume fallback
        c_cl = build_adapter_command("claude_resume", "cl_uuid", self.payload)
        self.assertEqual(c_cl[1:4], ["--resume", "cl_uuid", "-p"])

    def test_failed_publish_falls_back_to_waiter_result_file(self) -> None:
        seen_cmds: List[List[str]] = []

        def fake_runner(cmd: List[str], timeout: int) -> subprocess.CompletedProcess:
            seen_cmds.append(cmd)
            return subprocess.CompletedProcess(cmd, returncode=1, stdout="", stderr="delivery failed")

        dispatcher = WakeDispatcher(self.paths, command_runner=fake_runner)
        ticket = dict(self.sample_ticket, wake_kind="codex_queue", wake_target="thr-missing")
        res = dispatcher.dispatch(ticket=ticket, device=self.sample_device)

        self.assertFalse(res.delivered)
        self.assertEqual(len(seen_cmds), 1)
        self.assertIsNotNone(res.fallback_result_file)
        fb_path = Path(res.fallback_result_file)
        self.assertTrue(fb_path.exists())
        data = json.loads(fb_path.read_text())
        self.assertEqual(data["ticket_id"], ticket["id"])
        self.assertEqual(data["udid"], "UDID-A")

    def test_claude_channel_push_and_fallback(self) -> None:
        pushed = []

        def fake_pub(target, payload):
            pushed.append((target, payload))
            return 1

        dispatcher = WakeDispatcher(self.paths, channel_publisher=fake_pub)
        t = dict(self.sample_ticket, wake_kind="claude_channel", wake_target="default")
        res = dispatcher.dispatch(ticket=t, device=self.sample_device)
        self.assertTrue(res.delivered)
        self.assertEqual(len(pushed), 1)

        # When 0 subscribers connected, falls back to waiter result file
        dispatcher_empty = WakeDispatcher(self.paths, channel_publisher=lambda _t, _p: 0)
        res2 = dispatcher_empty.dispatch(ticket=t, device=self.sample_device)
        self.assertFalse(res2.delivered)
        self.assertTrue(Path(res2.fallback_result_file).exists())

    def test_parse_wake_spec(self) -> None:
        self.assertEqual(parse_wake_spec("orca_chat:abc"), ("orca_chat", "abc"))
        self.assertEqual(parse_wake_spec("claude_channel"), ("claude_channel", "default"))
        self.assertEqual(parse_wake_spec("none"), ("none", None))
        with self.assertRaises(ValueError):
            parse_wake_spec("invalid_kind:xyz")


if __name__ == "__main__":
    unittest.main()
