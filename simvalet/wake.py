"""Cross-client wake adapter registry and universal waiter safety net.

Supported wake kinds are registered in `WAKE_ADAPTERS`:
- Orca: `orca_chat`, `orca_term` (never `terminal send`), `orca_dispatch`
- Claude Code: `claude_channel`, `claude_hook`, `claude_resume`
- Codex: `codex_queue`
- OpenCode: `opencode_run`
- Universal: `waiter`, `none`

Any failed external publish automatically writes an atomic fallback JSON result
file under `~/Library/Application Support/simvalet/waiters/` so an assignment
is never lost.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, List, Mapping, Optional, Tuple, Union

from .config import SimvaletPaths
from .models import Device, Lease, Ticket, WakeResult


WAKE_BACKOFF_SECONDS = (5, 15, 45)

# Caller-scoped Orca identity variables that must not leak into the shared
# background daemon or `--from simvaletd` wake commands (otherwise Orca rejects
# `--from simvaletd` with `consumer_fenced` or binds wakes to one transient pane).
ORCA_CALLER_ENV_VARS = (
    "ORCA_AGENT_SESSION_ID",
    "ORCA_TERMINAL_HANDLE",
    "ORCA_STRUCTURED_SESSION",
    "ORCA_DISPATCH_ID",
    "ORCA_AGENT_SESSION_SPAWN_TOKEN",
    "ORCA_PANE_KEY",
    "ORCA_AGENT_PANE",
)


def sanitized_wake_env(base_env: Optional[Mapping[str, str]] = None) -> Dict[str, str]:
    """Return an environment with transient caller-session Orca vars stripped."""
    env = dict(os.environ if base_env is None else base_env)
    for key in ORCA_CALLER_ENV_VARS:
        env.pop(key, None)
    return env


def next_wake_backoff_sec(attempt_number: int) -> int:
    """Return exponential backoff delay in seconds for the given 1-based attempt."""
    idx = max(0, min(attempt_number - 1, len(WAKE_BACKOFF_SECONDS) - 1))
    return WAKE_BACKOFF_SECONDS[idx]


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
    env: Optional[Mapping[str, str]] = None,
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


def _as_dict(obj: Union[Ticket, Device, Lease, Dict[str, Any], None]) -> Optional[Dict[str, Any]]:
    if obj is None:
        return None
    if isinstance(obj, dict):
        return obj
    return obj.to_dict()


def build_wake_payload(
    *,
    ticket: Union[Ticket, Dict[str, Any]],
    device: Optional[Union[Device, Dict[str, Any]]] = None,
    lease: Optional[Union[Lease, Dict[str, Any]]] = None,
) -> Dict[str, Any]:
    """Build credential-free wake notification payload."""
    t = _as_dict(ticket) or {}
    d = _as_dict(device)
    l = _as_dict(lease)

    state = t.get("state", "")
    payload: Dict[str, Any] = {
        "event": "simvalet_ready" if state in ("ready", "claimed") else f"simvalet_{state}",
        "ticket_id": t["id"],
        "state": state,
        "udid": t.get("assigned_udid"),
        "device_name": d.get("name") if d else None,
        "runtime": d.get("runtime") if d else None,
        "claim_deadline": t.get("claim_deadline"),
        "timestamp": int(time.time()),
    }
    if l:
        payload["lease_id"] = l["id"]
        payload["fence_token"] = l["fence_token"]
        payload["expires_at"] = l["expires_at"]
        payload["next_command"] = f"simvalet release {l['id']} --fence {l['fence_token']}"
    elif state == "ready":
        payload["next_command"] = f"simvalet claim {t['id']}"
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


@dataclass
class DispatchContext:
    paths: SimvaletPaths
    ticket: Dict[str, Any]
    payload: Dict[str, Any]
    written_file: Optional[str]
    timeout: int
    run_cmd: Callable[[List[str], int], subprocess.CompletedProcess]
    channel_publisher: Optional[Callable[[Optional[str], Dict[str, Any]], int]]
    socket_waiter_count: Optional[Callable[[str], int]]

    def ensure_fallback(self) -> str:
        if self.written_file:
            return self.written_file
        target = (
            Path(self.ticket["result_file"]).expanduser()
            if self.ticket.get("result_file")
            else self.paths.waiters_dir / f"{self.ticket['id']}.json"
        )
        return write_result_file_atomic(target, self.payload)


class WakeAdapter:
    """Base interface for registered wake adapters."""

    kind: str = ""
    is_in_process: bool = False

    def build_command(
        self, wake_target: Optional[str], payload: Dict[str, Any]
    ) -> Optional[List[str]]:
        return None

    def deliver(self, ctx: DispatchContext, wake_target: Optional[str]) -> WakeResult:
        try:
            cmd = self.build_command(wake_target, ctx.payload)
        except Exception as exc:
            return WakeResult(
                delivered=False,
                adapter=self.kind,
                error=str(exc),
                fallback_result_file=ctx.ensure_fallback(),
            )
        if not cmd:
            return WakeResult(
                delivered=False,
                adapter=self.kind,
                error=f"Adapter '{self.kind}' produced no command",
                fallback_result_file=ctx.ensure_fallback(),
            )
        try:
            proc = ctx.run_cmd(cmd, ctx.timeout)
            out = (proc.stdout or "").strip()
            err = (proc.stderr or "").strip()
            if proc.returncode == 0:
                return WakeResult(
                    delivered=True,
                    adapter=self.kind,
                    command=cmd,
                    output=out[:500],
                    fallback_result_file=ctx.written_file,
                )
            return WakeResult(
                delivered=False,
                adapter=self.kind,
                command=cmd,
                output=out[:500],
                error=(err or out or f"exit status {proc.returncode}")[:500],
                fallback_result_file=ctx.ensure_fallback(),
            )
        except Exception as exc:
            return WakeResult(
                delivered=False,
                adapter=self.kind,
                command=cmd,
                error=str(exc),
                fallback_result_file=ctx.ensure_fallback(),
            )


class _NoneAdapter(WakeAdapter):
    kind = "none"
    is_in_process = True

    def deliver(self, ctx: DispatchContext, wake_target: Optional[str]) -> WakeResult:
        return WakeResult(delivered=True, adapter=self.kind, fallback_result_file=ctx.written_file)


class _WaiterAdapter(WakeAdapter):
    kind = "waiter"
    is_in_process = True

    def deliver(self, ctx: DispatchContext, wake_target: Optional[str]) -> WakeResult:
        dest = (
            Path(wake_target).expanduser()
            if wake_target
            else ctx.paths.waiters_dir / f"{ctx.ticket['id']}.json"
        )
        out_file = write_result_file_atomic(dest, ctx.payload)
        return WakeResult(
            delivered=True,
            adapter=self.kind,
            output=f"wrote {out_file}",
            fallback_result_file=out_file,
        )


class _ClaudeChannelAdapter(WakeAdapter):
    kind = "claude_channel"
    is_in_process = True

    def deliver(self, ctx: DispatchContext, wake_target: Optional[str]) -> WakeResult:
        count = ctx.channel_publisher(wake_target, ctx.payload) if ctx.channel_publisher else 0
        if count > 0:
            return WakeResult(
                delivered=True,
                adapter=self.kind,
                output=f"pushed to {count} MCP channel subscriber(s)",
                fallback_result_file=ctx.written_file,
            )
        return WakeResult(
            delivered=False,
            adapter=self.kind,
            error="No active simvalet MCP channel subscriber connected; wrote fallback waiter file",
            fallback_result_file=ctx.ensure_fallback(),
        )


class _ClaudeHookAdapter(WakeAdapter):
    kind = "claude_hook"
    is_in_process = True

    def deliver(self, ctx: DispatchContext, wake_target: Optional[str]) -> WakeResult:
        waiters = ctx.socket_waiter_count(ctx.ticket["id"]) if ctx.socket_waiter_count else 0
        fb = ctx.ensure_fallback()
        return WakeResult(
            delivered=True,
            adapter=self.kind,
            output=f"notified {waiters} hook waiter(s); wrote {fb}",
            fallback_result_file=fb,
        )


class _OrcaChatAdapter(WakeAdapter):
    kind = "orca_chat"

    def build_command(self, wake_target: Optional[str], payload: Dict[str, Any]) -> List[str]:
        if not wake_target:
            raise ValueError("orca_chat wake requires a session ID target")
        to_arg = wake_target if wake_target.startswith("orca_session_id:") else f"orca_session_id:{wake_target}"
        return [
            resolve_orca_cli(),
            "orchestration",
            "send",
            "--from",
            "simvaletd",
            "--to",
            to_arg,
            "--type",
            "handoff",
            "--subject",
            f"simvalet: ready ({payload['ticket_id']})",
            "--body",
            format_wake_message(payload),
            "--json",
        ]


class _OrcaTermAdapter(WakeAdapter):
    kind = "orca_term"

    def build_command(self, wake_target: Optional[str], payload: Dict[str, Any]) -> List[str]:
        if not wake_target:
            raise ValueError("orca_term wake requires a term_... terminal handle")
        if wake_target.startswith("orca_session_id:"):
            raise ValueError("orca_term must use a term_... handle, never orca_session_id:")
        return [
            resolve_orca_cli(),
            "orchestration",
            "send",
            "--from",
            "simvaletd",
            "--to",
            wake_target,
            "--type",
            "handoff",
            "--subject",
            f"simvalet: ready ({payload['ticket_id']})",
            "--body",
            format_wake_message(payload),
            "--json",
        ]


class _OrcaDispatchAdapter(WakeAdapter):
    kind = "orca_dispatch"

    def build_command(self, wake_target: Optional[str], payload: Dict[str, Any]) -> List[str]:
        if not wake_target:
            raise ValueError("orca_dispatch wake requires a dispatch ID")
        to_arg = wake_target if wake_target.startswith("dispatch:") else f"dispatch:{wake_target}"
        return [
            resolve_orca_cli(),
            "orchestration",
            "send",
            "--from",
            "simvaletd",
            "--to",
            to_arg,
            "--type",
            "handoff",
            "--subject",
            f"simvalet: ready ({payload['ticket_id']})",
            "--body",
            format_wake_message(payload),
            "--json",
        ]


class _CodexQueueAdapter(WakeAdapter):
    kind = "codex_queue"

    def build_command(self, wake_target: Optional[str], payload: Dict[str, Any]) -> List[str]:
        if not wake_target:
            raise ValueError("codex_queue wake requires a Codex thread UUID or name")
        return [
            shutil.which("codex") or "codex",
            "queue",
            "--thread",
            wake_target,
            "--message",
            format_wake_message(payload),
            "--resume",
        ]


class _OpenCodeRunAdapter(WakeAdapter):
    kind = "opencode_run"

    def build_command(self, wake_target: Optional[str], payload: Dict[str, Any]) -> List[str]:
        if not wake_target:
            raise ValueError("opencode_run wake requires an OpenCode session ID")
        return [
            shutil.which("opencode") or "opencode",
            "run",
            "--session",
            wake_target,
            format_wake_message(payload),
        ]


class _ClaudeResumeAdapter(WakeAdapter):
    kind = "claude_resume"

    def build_command(self, wake_target: Optional[str], payload: Dict[str, Any]) -> List[str]:
        if not wake_target:
            raise ValueError("claude_resume wake requires a Claude session UUID")
        return [
            shutil.which("claude") or "claude",
            "--resume",
            wake_target,
            "-p",
            format_wake_message(payload),
        ]


WAKE_ADAPTERS: Dict[str, WakeAdapter] = {
    adapter.kind: adapter
    for adapter in (
        _OrcaChatAdapter(),
        _OrcaTermAdapter(),
        _OrcaDispatchAdapter(),
        _ClaudeChannelAdapter(),
        _ClaudeHookAdapter(),
        _ClaudeResumeAdapter(),
        _CodexQueueAdapter(),
        _OpenCodeRunAdapter(),
        _WaiterAdapter(),
        _NoneAdapter(),
    )
}

VALID_WAKE_KINDS = set(WAKE_ADAPTERS.keys())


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
    if kind not in WAKE_ADAPTERS:
        raise ValueError(
            f"Unknown wake kind '{kind}'. Valid kinds: {', '.join(sorted(VALID_WAKE_KINDS))}"
        )
    return (kind, target or None)


def build_adapter_command(
    wake_kind: str,
    wake_target: Optional[str],
    payload: Dict[str, Any],
) -> Optional[List[str]]:
    """Build subprocess command for a CLI-based wake adapter via the registry."""
    adapter = WAKE_ADAPTERS.get(wake_kind)
    if adapter is None:
        return None
    return adapter.build_command(wake_target, payload)


def is_in_process_adapter(wake_kind: str) -> bool:
    adapter = WAKE_ADAPTERS.get(wake_kind)
    return bool(adapter and adapter.is_in_process)


class WakeDispatcher:
    """Executes registered wake adapters and enforces fallback result-file delivery."""

    def __init__(
        self,
        paths: SimvaletPaths,
        command_runner: Optional[Callable[[List[str], int], subprocess.CompletedProcess]] = None,
        channel_publisher: Optional[Callable[[Optional[str], Dict[str, Any]], int]] = None,
        socket_waiter_count: Optional[Callable[[str], int]] = None,
        adapters: Optional[Dict[str, WakeAdapter]] = None,
    ):
        self.paths = paths
        self._run = command_runner or self._default_run
        self._channel_publisher = channel_publisher
        self._socket_waiter_count = socket_waiter_count
        self._adapters = adapters if adapters is not None else WAKE_ADAPTERS

    @staticmethod
    def _default_run(cmd: List[str], timeout: int) -> subprocess.CompletedProcess:
        return subprocess.run(
            cmd,
            env=sanitized_wake_env(),
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )

    def dispatch(
        self,
        *,
        ticket: Union[Ticket, Dict[str, Any]],
        device: Optional[Union[Device, Dict[str, Any]]] = None,
        lease: Optional[Union[Lease, Dict[str, Any]]] = None,
        timeout: int = 30,
    ) -> WakeResult:
        t = _as_dict(ticket) or {}
        wake_kind = str(t.get("wake_kind") or "none")
        wake_target = t.get("wake_target")
        payload = build_wake_payload(ticket=t, device=device, lease=lease)

        written_file: Optional[str] = None
        if t.get("result_file"):
            written_file = write_result_file_atomic(Path(t["result_file"]).expanduser(), payload)

        ctx = DispatchContext(
            paths=self.paths,
            ticket=t,
            payload=payload,
            written_file=written_file,
            timeout=timeout,
            run_cmd=self._run,
            channel_publisher=self._channel_publisher,
            socket_waiter_count=self._socket_waiter_count,
        )

        adapter = self._adapters.get(wake_kind)
        if adapter is None:
            return WakeResult(
                delivered=False,
                adapter=wake_kind,
                error=f"Unsupported wake_kind: {wake_kind}",
                fallback_result_file=ctx.ensure_fallback(),
            )
        if not adapter.is_in_process and self._socket_waiter_count is not None:
            waiters = self._socket_waiter_count(str(t["id"]))
            if waiters > 0:
                return WakeResult(
                    delivered=True,
                    adapter=f"{wake_kind}:socket_waiter",
                    output=f"delivered to {waiters} live socket waiter(s); skipped duplicate {wake_kind} send",
                    fallback_result_file=written_file,
                )
        return adapter.deliver(ctx, wake_target)
