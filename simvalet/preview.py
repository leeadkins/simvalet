"""Preview handoff to serve-sim with per-lease ephemeral tokens.

Security invariants:
- Remote previews MUST bind to this Mac's Tailscale IPv4 address. Never bind
  `0.0.0.0` and never silently fall back to a LAN address.
- Never pass `--allow-exec` to `serve-sim` for network-accessible previews.
- Always generate a strong per-session `SERVE_SIM_AUTH_TOKEN` (`secrets.token_hex(32)`)
  and return `http://<host>:<port>/#token=<token>` (never `?token=`).
- NEVER write the auth token or tokenized URL to SQLite, log files, or disk.
  The daemon tracks only the child process handle in memory and terminates it
  when the lease is released or expires.
"""

from __future__ import annotations

import os
import re
import secrets
import shutil
import socket
import subprocess
import time
from dataclasses import dataclass
from typing import Any, Dict, Optional

from .db import SimvaletError


def find_tailscale_binary() -> Optional[str]:
    found = shutil.which("tailscale")
    if found:
        return found
    mac_app = "/Applications/Tailscale.app/Contents/MacOS/Tailscale"
    if os.path.exists(mac_app) and os.access(mac_app, os.X_OK):
        return mac_app
    return None


def resolve_tailscale_ipv4() -> str:
    """Resolve this Mac's current Tailscale IPv4 address or raise SimvaletError."""
    binary = find_tailscale_binary()
    if not binary:
        raise SimvaletError(
            "ERR_TAILSCALE_UNAVAILABLE",
            "Tailscale CLI not found; remote preview refused (never falling back to 0.0.0.0 or LAN)",
        )
    proc = subprocess.run(
        [binary, "ip", "-4"],
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    if proc.returncode != 0:
        raise SimvaletError(
            "ERR_TAILSCALE_UNAVAILABLE",
            f"Tailscale IPv4 lookup failed: {(proc.stderr or proc.stdout).strip()}; refusing non-Tailscale bind",
        )
    lines = [line.strip() for line in proc.stdout.splitlines() if line.strip()]
    if not lines:
        raise SimvaletError(
            "ERR_TAILSCALE_UNAVAILABLE",
            "Tailscale returned no IPv4 address; refusing non-Tailscale bind",
        )
    ip = lines[0]
    if not re.match(r"^\d{1,3}(?:\.\d{1,3}){3}$", ip):
        raise SimvaletError(
            "ERR_TAILSCALE_UNAVAILABLE",
            f"Unexpected Tailscale IPv4 output: {ip!r}",
        )
    return ip


def pick_free_port(host: str) -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind((host, 0))
        return int(sock.getsockname()[1])


@dataclass
class PreviewSession:
    lease_id: str
    udid: str
    via: str
    pid: int
    host: Optional[str]
    port: Optional[int]
    proc: subprocess.Popen
    # Note: token is intentionally NOT stored here after initial response!


class PreviewManager:
    """In-memory lifecycle manager for lease-bound preview child processes."""

    def __init__(self) -> None:
        self._sessions: Dict[str, PreviewSession] = {}

    def start_preview(
        self,
        *,
        lease_id: str,
        udid: str,
        via: str = "serve-sim",
        remote: bool = False,
        port: Optional[int] = None,
        open_browser: bool = False,
    ) -> Dict[str, Any]:
        # Terminate any prior preview for the same lease
        self.stop_preview(lease_id)

        if via != "serve-sim":
            raise SimvaletError("ERR_INVALID_PREVIEW_VIA", f"Unsupported preview provider: {via}")

        if via == "serve-sim":
            npx_bin = shutil.which("npx")
            if not npx_bin:
                raise SimvaletError(
                    "ERR_NPX_NOT_FOUND",
                    "npx not found in PATH; required for `npx --yes serve-sim@latest`",
                )
            host = resolve_tailscale_ipv4() if remote else "127.0.0.1"
            chosen_port = int(port) if port else pick_free_port(host)
            token = secrets.token_hex(32)

            env = os.environ.copy()
            env["SERVE_SIM_AUTH_TOKEN"] = token

            # Explicitly never pass --allow-exec and never bind 0.0.0.0
            cmd = [
                npx_bin,
                "--yes",
                "serve-sim@latest",
                "--host",
                host,
                "--port",
                str(chosen_port),
                udid,
            ]
            proc = subprocess.Popen(
                cmd,
                env=env,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                start_new_session=True,
            )
            time.sleep(0.2)
            self._sessions[lease_id] = PreviewSession(
                lease_id=lease_id,
                udid=udid,
                via="serve-sim",
                pid=proc.pid,
                host=host,
                port=chosen_port,
                proc=proc,
            )
            # Tokenized URL returned ONCE directly to lease holder; NEVER persisted or logged!
            return {
                "lease_id": lease_id,
                "udid": udid,
                "via": "serve-sim",
                "remote": remote,
                "host": host,
                "port": chosen_port,
                "pid": proc.pid,
                "url": f"http://{host}:{chosen_port}/#token={token}",
                "private_credential_notice": "Treat this URL as a private credential; simvalet does not store or log it.",
            }

        raise SimvaletError("ERR_INVALID_PREVIEW_VIA", f"Unsupported preview provider: {via}")

    def stop_preview(self, lease_id: str) -> bool:
        session = self._sessions.pop(lease_id, None)
        if not session:
            return False
        try:
            if session.proc.poll() is None:
                session.proc.terminate()
                try:
                    session.proc.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    session.proc.kill()
        except Exception:
            pass
        return True

    def stop_all(self) -> None:
        for lease_id in list(self._sessions.keys()):
            self.stop_preview(lease_id)

    def active_count(self) -> int:
        # Clean dead processes
        for lease_id in list(self._sessions.keys()):
            if self._sessions[lease_id].proc.poll() is not None:
                self._sessions.pop(lease_id, None)
        return len(self._sessions)
