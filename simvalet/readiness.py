"""Generic, credential-free simulator readiness checks.

Default readiness is boot-level (`boot`):
- Offline (registration / `doctor`): simulator exists and `isAvailable == True`
  in `xcrun simctl list devices -j`, plus optional `simslim doctor`.
- Online (pre-handoff): `xcrun simctl bootstatus <udid>` exits 0, plus optional
  `simslim doctor`.

Optional opt-in checks (configured by the user, zero app-specific logic in
simvalet):
- If a `bundle_id` is configured on a device (or `--readiness app_installed`):
  verifies the app bundle + data container exist, and (when booted) verifies
  `get_app_container` paths belong to `/Devices/<UDID>/` (guards against the
  CoreSimulator `simctl clone` stale-source-path bug).
- If `readiness_command` is configured in `config.toml`: runs the user's own
  executable/shell check with `SIMVALET_UDID`, `SIMVALET_STATE`,
  `SIMVALET_TIER`, and `SIMVALET_BUNDLE_ID` in the environment (exit 0 = ready).
"""

from __future__ import annotations

import os
import plistlib
import shlex
import subprocess
from pathlib import Path
from typing import Any, Dict, Optional

from .simctl import SimctlClient, SimctlError
from .simslim import run_simslim_doctor


def _read_plist(path: Path) -> Optional[Dict[str, Any]]:
    try:
        with path.open("rb") as fh:
            data = plistlib.load(fh)
        return data if isinstance(data, dict) else None
    except Exception:
        return None


def find_offline_app_bundle(
    devices_dir: Path, udid: str, bundle_id: str
) -> Optional[Path]:
    """Scan `<UDID>/data/Containers/Bundle/Application/*/*.app/Info.plist` for CFBundleIdentifier."""
    bundle_root = devices_dir / udid / "data" / "Containers" / "Bundle" / "Application"
    if not bundle_root.is_dir():
        return None
    for container in sorted(bundle_root.iterdir()):
        if not container.is_dir():
            continue
        for item in sorted(container.iterdir()):
            if item.suffix == ".app" and item.is_dir():
                plist = _read_plist(item / "Info.plist")
                if plist and plist.get("CFBundleIdentifier") == bundle_id:
                    return item
    return None


def find_offline_data_container(
    devices_dir: Path, udid: str, bundle_id: str
) -> Optional[Path]:
    """Scan `<UDID>/data/Containers/Data/Application/*/.com.apple.mobile_container_manager.metadata.plist`."""
    data_root = devices_dir / udid / "data" / "Containers" / "Data" / "Application"
    if not data_root.is_dir():
        return None
    for container in sorted(data_root.iterdir()):
        if not container.is_dir():
            continue
        meta = _read_plist(container / ".com.apple.mobile_container_manager.metadata.plist")
        if meta and meta.get("MCMMetadataIdentifier") == bundle_id:
            return container
    return None


def run_readiness_command(
    command: str,
    *,
    udid: str,
    state: str,
    tier: str,
    bundle_id: str = "",
    timeout: int = 30,
) -> Dict[str, Any]:
    """Run an optional user-configured readiness hook command."""
    env = os.environ.copy()
    env["SIMVALET_UDID"] = udid
    env["SIMVALET_STATE"] = state
    env["SIMVALET_TIER"] = tier
    env["SIMVALET_BUNDLE_ID"] = bundle_id

    try:
        argv = shlex.split(command)
        proc = subprocess.run(
            argv,
            env=env,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
        return {
            "ok": proc.returncode == 0,
            "returncode": proc.returncode,
            "stdout": (proc.stdout or "").strip()[:500],
            "stderr": (proc.stderr or "").strip()[:500],
        }
    except Exception as exc:
        return {"ok": False, "error": str(exc)}


def _should_check_bundle(bundle_id: str, readiness_rule: str) -> bool:
    if not bundle_id:
        return False
    return readiness_rule not in ("boot", "boot_only")


def check_offline_readiness(
    *,
    simctl: SimctlClient,
    udid: str,
    bundle_id: str = "",
    readiness_rule: str = "boot",
    readiness_command: str = "",
    simslim_profile: str = "",
) -> Dict[str, Any]:
    """Tier 1 offline readiness check (works on Shutdown or Booted devices)."""
    checks: Dict[str, Any] = {
        "tier": "offline",
        "udid": udid,
        "rule": readiness_rule or "boot",
    }
    if bundle_id:
        checks["bundle_id"] = bundle_id

    dev = simctl.get_device(udid)
    if not dev or not dev.is_available:
        checks["ready"] = False
        checks["error"] = f"Simulator {udid} is not available in simctl"
        return checks

    checks["device_name"] = dev.name
    checks["runtime"] = dev.runtime
    checks["state"] = dev.state

    if _should_check_bundle(bundle_id, readiness_rule):
        app_bundle = find_offline_app_bundle(simctl.devices_dir, udid, bundle_id)
        checks["app_installed"] = app_bundle is not None
        if not app_bundle:
            checks["ready"] = False
            checks["error"] = f"App {bundle_id} is not installed on {udid}"
            return checks

        data_container = find_offline_data_container(simctl.devices_dir, udid, bundle_id)
        checks["data_container_present"] = data_container is not None
        if not data_container:
            checks["ready"] = False
            checks["error"] = f"Data container for {bundle_id} not found on {udid}"
            return checks

    if readiness_command:
        cmd_res = run_readiness_command(
            readiness_command,
            udid=udid,
            state=dev.state,
            tier="offline",
            bundle_id=bundle_id,
        )
        checks["readiness_command"] = cmd_res
        if not cmd_res.get("ok"):
            checks["ready"] = False
            checks["error"] = (
                cmd_res.get("stderr")
                or cmd_res.get("stdout")
                or cmd_res.get("error")
                or f"readiness_command exited {cmd_res.get('returncode')}"
            )
            return checks

    simslim_res = run_simslim_doctor(udid, profile_path=simslim_profile or None)
    checks["simslim"] = simslim_res
    if simslim_res.get("present") and not simslim_res.get("ok"):
        checks["ready"] = False
        checks["error"] = f"simslim doctor failed for {udid}: {simslim_res.get('stderr') or simslim_res.get('error')}"
        return checks

    checks["ready"] = True
    checks["error"] = None
    return checks


def check_online_readiness(
    *,
    simctl: SimctlClient,
    udid: str,
    bundle_id: str = "",
    readiness_rule: str = "boot",
    readiness_command: str = "",
    simslim_profile: str = "",
) -> Dict[str, Any]:
    """Tier 2 online readiness check (booted device, run right before handoff)."""
    checks: Dict[str, Any] = {
        "tier": "online",
        "udid": udid,
        "rule": readiness_rule or "boot",
    }
    if bundle_id:
        checks["bundle_id"] = bundle_id

    try:
        simctl.bootstatus(udid)
        checks["bootstatus_ok"] = True
    except SimctlError as exc:
        checks["bootstatus_ok"] = False
        checks["ready"] = False
        checks["error"] = str(exc)
        return checks

    if _should_check_bundle(bundle_id, readiness_rule):
        try:
            app_path = simctl.get_app_container(udid, bundle_id, "app")
            data_path = simctl.get_app_container(udid, bundle_id, "data")
        except SimctlError as exc:
            checks["ready"] = False
            checks["error"] = str(exc)
            return checks

        # Generic container-isolation guard: catches stale source-UDID paths on freshly cloned simulators
        expected_segment = f"/Devices/{udid}/"
        app_isolated = expected_segment in app_path
        data_isolated = expected_segment in data_path
        checks["container_isolation_ok"] = app_isolated and data_isolated
        if not (app_isolated and data_isolated):
            checks["ready"] = False
            checks["error"] = (
                f"Container isolation violation on {udid}: app/data container paths do not belong to /Devices/{udid}/ "
                "(likely an un-reinstalled simctl clone)"
            )
            return checks

    if readiness_command:
        cmd_res = run_readiness_command(
            readiness_command,
            udid=udid,
            state="Booted",
            tier="online",
            bundle_id=bundle_id,
        )
        checks["readiness_command"] = cmd_res
        if not cmd_res.get("ok"):
            checks["ready"] = False
            checks["error"] = (
                cmd_res.get("stderr")
                or cmd_res.get("stdout")
                or cmd_res.get("error")
                or f"readiness_command exited {cmd_res.get('returncode')}"
            )
            return checks

    simslim_res = run_simslim_doctor(udid, profile_path=simslim_profile or None)
    checks["simslim"] = simslim_res
    if simslim_res.get("present") and not simslim_res.get("ok"):
        checks["ready"] = False
        checks["error"] = f"simslim doctor failed for {udid}: {simslim_res.get('stderr') or simslim_res.get('error')}"
        return checks

    checks["ready"] = True
    checks["error"] = None
    return checks
