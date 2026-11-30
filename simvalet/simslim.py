"""Optional simslim integration for simvalet.

simslim is strictly optional:
- Detected in PATH at runtime (never a hard dependency).
- Preferred for provisioning clones (`simslim clone`) when present.
- Used in readiness checks (`simslim doctor`) when present, honoring an optional
  user-supplied `simslim_profile` path in config.toml.
- Suggested in `simvalet doctor` when absent.
- NEVER auto-slims a leased device and NEVER runs `simslim watch` mid-lease.
"""

from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path
from typing import Any, Dict, Optional


INSTALL_HINT = (
    "Optional: install simslim (`brew install mobai-app/tap/simslim`) to slim "
    "provisioned simulators and run daemon-profile doctor checks. "
    "Plain `xcrun simctl` works without it."
)


def find_simslim() -> Optional[str]:
    """Return path to simslim binary if available and not explicitly disabled."""
    if os.environ.get("SIMVALET_DISABLE_SIMSLIM") == "1":
        return None
    override = os.environ.get("SIMVALET_SIMSLIM_BIN")
    if override:
        p = Path(override)
        if p.exists() and os.access(str(p), os.X_OK):
            return str(p)
        return None
    return shutil.which("simslim")


def run_simslim_doctor(
    udid: Optional[str],
    profile_path: Optional[str] = None,
    timeout: int = 20,
) -> Dict[str, Any]:
    """Run optional `simslim doctor` check. Never modifies or slims any device."""
    binary = find_simslim()
    if not binary:
        return {
            "present": False,
            "ok": True,
            "skipped": True,
            "hint": INSTALL_HINT,
        }

    cmd = [binary, "doctor"]
    if udid:
        cmd.append(udid)
    resolved_profile = str(Path(profile_path).expanduser()) if profile_path else ""
    if resolved_profile:
        cmd.extend(["--profile", resolved_profile])

    try:
        proc = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
        # Fall back cleanly if the installed simslim version does not accept --profile on `doctor`
        if resolved_profile and proc.returncode != 0 and (
            "unknown flag" in (proc.stderr or "").lower()
            or "flag provided but not defined" in (proc.stderr or "").lower()
        ):
            fallback_cmd = [binary, "doctor"]
            if udid:
                fallback_cmd.append(udid)
            proc = subprocess.run(
                fallback_cmd,
                capture_output=True,
                text=True,
                timeout=timeout,
                check=False,
            )
            cmd = fallback_cmd

        return {
            "present": True,
            "binary": binary,
            "ok": proc.returncode == 0,
            "skipped": False,
            "returncode": proc.returncode,
            "profile": resolved_profile or None,
            "command": cmd,
            "stdout": (proc.stdout or "").strip()[:500],
            "stderr": (proc.stderr or "").strip()[:500],
        }
    except Exception as exc:
        return {
            "present": True,
            "binary": binary,
            "ok": False,
            "skipped": False,
            "error": str(exc),
            "command": cmd,
        }


def try_simslim_clone(
    source_udid: str,
    new_name: str,
    profile_path: Optional[str] = None,
    timeout: int = 180,
) -> Optional[Dict[str, Any]]:
    """Attempt provisioning clone via `simslim clone` when simslim is available.

    Returns dict with `udid` on success, or None if simslim is absent or does
    not support `clone` (so caller falls back to `xcrun simctl clone`).
    """
    binary = find_simslim()
    if not binary:
        return None

    resolved_profile = str(Path(profile_path).expanduser()) if profile_path else ""
    cmd = [binary, "clone", source_udid, new_name]
    if resolved_profile:
        cmd.extend(["--profile", resolved_profile])

    try:
        proc = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
        stderr_l = (proc.stderr or "").lower()
        if proc.returncode != 0 and (
            "unknown command" in stderr_l
            or "unknown flag" in stderr_l
            or "flag provided but not defined" in stderr_l
        ):
            if resolved_profile and "flag" in stderr_l:
                cmd2 = [binary, "clone", source_udid, new_name]
                proc = subprocess.run(
                    cmd2,
                    capture_output=True,
                    text=True,
                    timeout=timeout,
                    check=False,
                )
                cmd = cmd2
            if proc.returncode != 0:
                return None

        if proc.returncode != 0:
            return {
                "ok": False,
                "used_simslim": True,
                "command": cmd,
                "error": (proc.stderr or proc.stdout or f"simslim clone exited {proc.returncode}").strip(),
            }

        out_lines = [line.strip() for line in (proc.stdout or "").splitlines() if line.strip()]
        cloned_udid = out_lines[-1] if out_lines else ""
        return {
            "ok": bool(cloned_udid),
            "used_simslim": True,
            "udid": cloned_udid,
            "command": cmd,
            "profile": resolved_profile or None,
        }
    except Exception:
        return None
