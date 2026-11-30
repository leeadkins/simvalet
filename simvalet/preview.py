"""Preview handoff to serve-sim with per-lease ephemeral tokens.

Security & lifecycle invariants:
- Remote previews MUST bind to this Mac's Tailscale IPv4 address. Never bind
  `0.0.0.0` and never silently fall back to a LAN address.
- Never pass `--allow-exec` to `serve-sim` for network-accessible previews.
- Always generate a strong per-session `SERVE_SIM_AUTH_TOKEN` (`secrets.token_hex(32)`)
  and return `http://<host>:<port>/#token=<token>` (never `?token=`).
- NEVER write the auth token or tokenized URL to SQLite, log files, or disk.
- Spawn in a dedicated process group (`start_new_session=True`), verify the
  TCP listener comes up (failing fast if the child exits early), and terminate
  the entire process group (`os.killpg`) on lease release/expiry so grandchildren
  (e.g. `node` spawned by `npx`) cannot orphan.
"""

from __future__ import annotations

import os
import re
import secrets
import shutil
import signal
import socket
import subprocess
import time
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional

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


def _is_tcp_port_open(host: str, port: int, timeout: float = 0.2) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def _kill_process_group(proc: subprocess.Popen, pgid: int, grace_sec: float = 3.0) -> None:
    """Terminate an entire process group cleanly, falling back to SIGKILL."""
    try:
        os.killpg(pgid, signal.SIGTERM)
    except ProcessLookupError:
        return
    except PermissionError:
        try:
            proc.terminate()
        except Exception:
            pass

    deadline = time.monotonic() + grace_sec
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            return
        time.sleep(0.05)

    try:
        os.killpg(pgid, signal.SIGKILL)
    except ProcessLookupError:
        return
    except PermissionError:
        try:
            proc.kill()
        except Exception:
            pass
    try:
        proc.wait(timeout=2.0)
    except Exception:
        pass


@dataclass
class PreviewSession:
    lease_id: str
    udid: str
    via: str
    pid: int
    pgid: int
    host: str
    port: int
    proc: subprocess.Popen
    # Token is intentionally NOT stored here after the initial response.


class PreviewManager:
    """In-memory lifecycle manager for lease-bound preview child process groups."""

    def __init__(
        self,
        *,
        startup_timeout_sec: float = 15.0,
        command_builder: Optional[Callable[[str, int, str], List[str]]] = None,
    ) -> None:
        self._sessions: Dict[str, PreviewSession] = {}
        self._startup_timeout_sec = startup_timeout_sec
        self._command_builder = command_builder

    def _build_command(self, host: str, port: int, udid: str) -> List[str]:
        if self._command_builder is not None:
            return self._command_builder(host, port, udid)
        npx_bin = shutil.which("npx")
        if not npx_bin:
            raise SimvaletError(
                "ERR_NPX_NOT_FOUND",
                "npx not found in PATH; required for `npx --yes serve-sim@latest`",
            )
        # Explicitly never pass --allow-exec and never bind 0.0.0.0
        return [
            npx_bin,
            "--yes",
            "serve-sim@latest",
            "--host",
            host,
            "--port",
            str(port),
            udid,
        ]

    def _wait_until_ready(
        self, proc: subprocess.Popen, pgid: int, host: str, port: int
    ) -> None:
        deadline = time.monotonic() + self._startup_timeout_sec
        while time.monotonic() < deadline:
            rc = proc.poll()
            if rc is not None:
                err_tail = ""
                if proc.stderr is not None:
                    try:
                        err_tail = proc.stderr.read().strip()[:300]
                    except Exception:
                        pass
                raise SimvaletError(
                    "ERR_PREVIEW_FAILED",
                    f"Preview server exited immediately with status {rc}"
                    + (f": {err_tail}" if err_tail else ""),
                )
            if _is_tcp_port_open(host, port):
                return
            time.sleep(0.1)

        _kill_process_group(proc, pgid)
        raise SimvaletError(
            "ERR_PREVIEW_TIMEOUT",
            f"Preview server did not start listening on {host}:{port} within {self._startup_timeout_sec:.1f}s",
        )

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
        del open_browser  # serve-sim manages browser behavior itself
        self.stop_preview(lease_id)

        if via != "serve-sim":
            raise SimvaletError("ERR_INVALID_PREVIEW_VIA", f"Unsupported preview provider: {via}")

        host = resolve_tailscale_ipv4() if remote else "127.0.0.1"
        chosen_port = int(port) if port else pick_free_port(host)
        cmd = self._build_command(host, chosen_port, udid)
        token = secrets.token_hex(32)

        env = os.environ.copy()
        env["SERVE_SIM_AUTH_TOKEN"] = token

        proc = subprocess.Popen(
            cmd,
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
            start_new_session=True,
        )
        pgid = os.getpgid(proc.pid)
        try:
            self._wait_until_ready(proc, pgid, host, chosen_port)
        except Exception:
            if proc.stderr is not None:
                try:
                    proc.stderr.close()
                except Exception:
                    pass
            raise

        if proc.stderr is not None:
            try:
                proc.stderr.close()
            except Exception:
                pass

        self._sessions[lease_id] = PreviewSession(
            lease_id=lease_id,
            udid=udid,
            via="serve-sim",
            pid=proc.pid,
            pgid=pgid,
            host=host,
            port=chosen_port,
            proc=proc,
        )
        # Tokenized URL returned ONCE directly to lease holder; NEVER persisted or logged.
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

    def stop_preview(self, lease_id: str) -> bool:
        session = self._sessions.pop(lease_id, None)
        if not session:
            return False
        _kill_process_group(session.proc, session.pgid)
        return True

    def stop_all(self) -> None:
        for lease_id in list(self._sessions.keys()):
            self.stop_preview(lease_id)

    def active_count(self) -> int:
        for lease_id in list(self._sessions.keys()):
            if self._sessions[lease_id].proc.poll() is not None:
                self._sessions.pop(lease_id, None)
        return len(self._sessions)
