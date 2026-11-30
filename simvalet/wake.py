"""Cross-client wake adapters and universal waiter safety net.

Supported adapters:
- Orca: `orca orchestration send` to `orca_session_id:<id>` (chats), `term_...`
  (terminal panes; never `terminal send`), or `dispatch:<id>` (workers).
- Claude Code: channel push via thin stateless MCP channel bridge over the
  daemon socket (`claude_channel`), or `asyncRewake: true` PostToolUse hook
  using `simvalet wait --exit-code-2` (`claude_hook`), plus optional stopped
  session resume (`claude_resume`).
- Codex: `codex queue --thread <id> --message <msg> --resume` (`codex_queue`).
- OpenCode: `opencode run --session <id> <msg>` (`opencode_run`).
- Universal safety net: `simvalet wait <ticket>` and atomic JSON result files
  (`waiter`). Any failed publish automatically writes the fallback result file
  so a wake is never lost.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

from .config import SimvaletPaths


VALID_WAKE_KINDS = {
    "orca_chat",
    "orca_term",
    "orca_dispatch",
    "claude_channel",
    "claude_hook",
    "claude_resume",
    "codex_queue",
    "opencode_run",
    "waiter",
    "none",
}


@dataclass
class WakeResult:
    delivered: bool
    adapter: str
    command: Optional[List[str]] = None
    output: str = ""
    error: Optional[str] = None
    fallback_result_file: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "delivered": self.delivered,
            "adapter": self.adapter,
            "command": self.command,
            "output": self.output,
            "error": self.error,
            "fallback_result_file": self.fallback_result_file,
        }


def resolve_orca_cli() -> str:
    env_cmd = os.environ.get("ORCA_CLI_COMMAND")
    if env_cmd:
        return env_cmd
    found = shutil.which("orca")
    if found:
        return found
    default_app = "/Applications/Orca.app/Contents/Resources/bin/orca"
    if os.path.exists(default_app):
        return default_app
    return "orca"


def detect_wake_from_env(
    env: Optional[Dict[str, str]] = None,
    default_result_file: Optional[str] = None,
) -> Tuple[str, Optional[str]]:
    """Auto-detect wake kind/target from Orca environment variables when present."""
    e = env if env is not None else os.environ
    if e.get("ORCA_STRUCTURED_SESSION") and e.get("ORCA_AGENT_SESSION_ID"):
        return ("orca_chat", e["ORCA_AGENT_SESSION_ID"])
    if e.get("ORCA_TERMINAL_HANDLE"):
        return ("orca_term", e["ORCA_TERMINAL_HANDLE"])
    if e.get("ORCA_DISPATCH_ID"):
        return ("orca_dispatch", e["ORCA_DISPATCH_ID"])
    if default_result_file:
        return ("waiter", default_result_file)
    return ("none", None)


def parse_wake_spec(spec: str) -> Tuple[str, Optional[str]]:
    """Parse CLI `--wake <kind:target>` or `--wake none`."""
    raw = spec.strip()
    if raw == "none":
        return ("none", None)
    if ":" not in raw:
        if raw in ("claude_channel", "claude_hook", "waiter"):
            return (raw, "default" if raw == "claude_channel" else None)
        raise ValueError(
            f"Invalid wake spec '{spec}'. Expected <kind>:<target> "
            f"(valid kinds: {', '.join(sorted(VALID_WAKE_KINDS))})"
        )
    kind, target = raw.split(":", 1)
    kind = kind.strip()
    target = target.strip()
    if kind not in VALID_WAKE_KINDS:
        raise ValueError(
            f"Unknown wake kind '{kind}'. Valid kinds: {', '.join(sorted(VALID_WAKE_KINDS))}"
        )
    return (kind, target or None)


def build_wake_payload(
    *,
    ticket: Dict[str, Any],
    device: Optional[Dict[str, Any]] = None,
    lease: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Build credential-free wake notification payload."""
    payload: Dict[str, Any] = {
        "event": "simvalet_ready" if ticket["state"] in ("ready", "claimed") else f"simvalet_{ticket['state']}",
        "ticket_id": ticket["id"],
        "state": ticket["state"],
        "udid": ticket.get("assigned_udid"),
        "device_name": device.get("name") if device else None,
        "runtime": device.get("runtime") if device else None,
        "claim_deadline": ticket.get("claim_deadline"),
        "timestamp": int(time.time()),
    }
    if lease:
        payload["lease_id"] = lease["id"]
        payload["fence_token"] = lease["fence_token"]
        payload["expires_at"] = lease["expires_at"]
        payload["next_command"] = (
            f"simvalet release {lease['id']} --fence {lease['fence_token']}"
        )
    elif ticket["state"] == "ready":
        payload["next_command"] = f"simvalet claim {ticket['id']}"
    return payload


def format_wake_message(payload: Dict[str, Any]) -> str:
    """Concise single-message wake body containing structured JSON for agents."""
    return (
        f"simvalet: simulator ready for ticket {payload['ticket_id']} "
        f"(udid={payload.get('udid')}, state={payload.get('state')}). "
        f"Payload: {json.dumps(payload, separators=(',', ':'))}"
    )


def write_result_file_atomic(path: Path, payload: Dict[str, Any]) -> str:
    """Atomically write waiter JSON result file (no credentials)."""
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    tmp = path.with_suffix(path.suffix + f".tmp.{os.getpid()}")
    tmp.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    os.replace(str(tmp), str(path))
    return str(path)


def build_adapter_command(
    wake_kind: str,
    wake_target: Optional[str],
    payload: Dict[str, Any],
) -> Optional[List[str]]:
    """Build exact subprocess command for CLI-based wake adapters."""
    body = format_wake_message(payload)
    ticket_id = payload["ticket_id"]

    if wake_kind == "orca_chat":
        if not wake_target:
            raise ValueError("orca_chat wake requires a session ID target")
        to_arg = wake_target if wake_target.startswith("orca_session_id:") else f"orca_session_id:{wake_target}"
        return [
            resolve_orca_cli(),
            "orchestration",
            "send",
            "--to",
            to_arg,
            "--type",
            "status",
            "--subject",
            f"simvalet: ready ({ticket_id})",
            "--body",
            body,
            "--json",
        ]

    if wake_kind == "orca_term":
        if not wake_target:
            raise ValueError("orca_term wake requires a term_... terminal handle")
        if wake_target.startswith("orca_session_id:"):
            raise ValueError("orca_term must use a term_... handle, never orca_session_id:")
        return [
            resolve_orca_cli(),
            "orchestration",
            "send",
            "--to",
            wake_target,
            "--type",
            "status",
            "--subject",
            f"simvalet: ready ({ticket_id})",
            "--body",
            body,
            "--json",
        ]

    if wake_kind == "orca_dispatch":
        if not wake_target:
            raise ValueError("orca_dispatch wake requires a dispatch ID")
        to_arg = wake_target if wake_target.startswith("dispatch:") else f"dispatch:{wake_target}"
        return [
            resolve_orca_cli(),
            "orchestration",
            "send",
            "--to",
            to_arg,
            "--type",
            "status",
            "--subject",
            f"simvalet: ready ({ticket_id})",
            "--body",
            body,
            "--json",
        ]

    if wake_kind == "codex_queue":
        if not wake_target:
            raise ValueError("codex_queue wake requires a Codex thread UUID or name")
        codex_bin = shutil.which("codex") or "codex"
        return [
            codex_bin,
            "queue",
            "--thread",
            wake_target,
            "--message",
            body,
            "--resume",
        ]

    if wake_kind == "opencode_run":
        if not wake_target:
            raise ValueError("opencode_run wake requires an OpenCode session ID")
        opencode_bin = shutil.which("opencode") or "opencode"
        return [
            opencode_bin,
            "run",
            "--session",
            wake_target,
            body,
        ]

    if wake_kind == "claude_resume":
        if not wake_target:
            raise ValueError("claude_resume wake requires a Claude session UUID")
        claude_bin = shutil.which("claude") or "claude"
        return [
            claude_bin,
            "--resume",
            wake_target,
            "-p",
            body,
        ]

    return None


class WakeDispatcher:
    """Executes wake adapters and enforces fallback result-file delivery."""

    def __init__(
        self,
        paths: SimvaletPaths,
        command_runner: Optional[Callable[[List[str], int], subprocess.CompletedProcess]] = None,
        channel_publisher: Optional[Callable[[Optional[str], Dict[str, Any]], int]] = None,
        socket_waiter_count: Optional[Callable[[str], int]] = None,
    ):
        self.paths = paths
        self._run = command_runner or self._default_run
        self._channel_publisher = channel_publisher
        self._socket_waiter_count = socket_waiter_count

    @staticmethod
    def _default_run(cmd: List[str], timeout: int) -> subprocess.CompletedProcess:
        return subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )

    def _write_fallback(self, ticket: Dict[str, Any], payload: Dict[str, Any]) -> str:
        target_path = (
            Path(ticket["result_file"]).expanduser()
            if ticket.get("result_file")
            else self.paths.waiters_dir / f"{ticket['id']}.json"
        )
        return write_result_file_atomic(target_path, payload)

    def dispatch(
        self,
        *,
        ticket: Dict[str, Any],
        device: Optional[Dict[str, Any]] = None,
        lease: Optional[Dict[str, Any]] = None,
        timeout: int = 30,
    ) -> WakeResult:
        wake_kind = ticket.get("wake_kind") or "none"
        wake_target = ticket.get("wake_target")
        payload = build_wake_payload(ticket=ticket, device=device, lease=lease)

        # Always populate explicit result_file when requested
        written_file: Optional[str] = None
        if ticket.get("result_file"):
            written_file = write_result_file_atomic(
                Path(ticket["result_file"]).expanduser(), payload
            )

        if wake_kind == "none":
            return WakeResult(
                delivered=True,
                adapter="none",
                fallback_result_file=written_file,
            )

        if wake_kind == "waiter":
            dest = Path(wake_target).expanduser() if wake_target else (self.paths.waiters_dir / f"{ticket['id']}.json")
            out_file = write_result_file_atomic(dest, payload)
            return WakeResult(
                delivered=True,
                adapter="waiter",
                output=f"wrote {out_file}",
                fallback_result_file=out_file,
            )

        if wake_kind == "claude_channel":
            delivered_count = 0
            if self._channel_publisher is not None:
                delivered_count = self._channel_publisher(wake_target, payload)
            if delivered_count > 0:
                return WakeResult(
                    delivered=True,
                    adapter="claude_channel",
                    output=f"pushed to {delivered_count} MCP channel subscriber(s)",
                    fallback_result_file=written_file,
                )
            fb = written_file or self._write_fallback(ticket, payload)
            return WakeResult(
                delivered=False,
                adapter="claude_channel",
                error="No active simvalet MCP channel subscriber connected; wrote fallback waiter file",
                fallback_result_file=fb,
            )

        if wake_kind == "claude_hook":
            # Delivered via active `simvalet wait <ticket> --exit-code-2` listener or result file
            waiters = self._socket_waiter_count(ticket["id"]) if self._socket_waiter_count else 0
            fb = written_file or self._write_fallback(ticket, payload)
            return WakeResult(
                delivered=True,
                adapter="claude_hook",
                output=f"notified {waiters} hook waiter(s); wrote {fb}",
                fallback_result_file=fb,
            )

        # CLI-based publish adapters: orca_chat, orca_term, orca_dispatch,
        # codex_queue, opencode_run, claude_resume
        try:
            cmd = build_adapter_command(wake_kind, wake_target, payload)
        except Exception as exc:
            fb = written_file or self._write_fallback(ticket, payload)
            return WakeResult(
                delivered=False,
                adapter=wake_kind,
                error=str(exc),
                fallback_result_file=fb,
            )

        if not cmd:
            fb = written_file or self._write_fallback(ticket, payload)
            return WakeResult(
                delivered=False,
                adapter=wake_kind,
                error=f"Unsupported wake_kind: {wake_kind}",
                fallback_result_file=fb,
            )

        try:
            proc = self._run(cmd, timeout)
            out = (proc.stdout or "").strip()
            err = (proc.stderr or "").strip()
            if proc.returncode == 0:
                return WakeResult(
                    delivered=True,
                    adapter=wake_kind,
                    command=cmd,
                    output=out[:500],
                    fallback_result_file=written_file,
                )
            fb = written_file or self._write_fallback(ticket, payload)
            return WakeResult(
                delivered=False,
                adapter=wake_kind,
                command=cmd,
                output=out[:500],
                error=(err or out or f"exit status {proc.returncode}")[:500],
                fallback_result_file=fb,
            )
        except Exception as exc:
            fb = written_file or self._write_fallback(ticket, payload)
            return WakeResult(
                delivered=False,
                adapter=wake_kind,
                command=cmd,
                error=str(exc),
                fallback_result_file=fb,
            )
