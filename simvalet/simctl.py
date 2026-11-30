"""xcrun simctl and host resource wrappers for simvalet."""

from __future__ import annotations

import json
import os
import re
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Set

from .simslim import try_simslim_clone


DEFAULT_CORESIM_DEVICES_DIR = Path.home() / "Library" / "Developer" / "CoreSimulator" / "Devices"


@dataclass
class SimDevice:
    udid: str
    name: str
    runtime: str
    state: str
    is_available: bool

    def to_dict(self) -> Dict[str, Any]:
        return {
            "udid": self.udid,
            "name": self.name,
            "runtime": self.runtime,
            "state": self.state,
            "is_available": self.is_available,
        }


class SimctlError(RuntimeError):
    def __init__(self, message: str, returncode: int = 1, stderr: str = ""):
        super().__init__(message)
        self.returncode = returncode
        self.stderr = stderr


class SimctlClient:
    """Thin wrapper over `xcrun simctl` and `memory_pressure`."""

    def __init__(self, devices_dir: Optional[Path] = None):
        env_dir = os.environ.get("SIMVALET_CORESIM_DIR")
        if devices_dir is not None:
            self.devices_dir = devices_dir
        elif env_dir:
            self.devices_dir = Path(env_dir).expanduser().resolve()
        else:
            self.devices_dir = DEFAULT_CORESIM_DEVICES_DIR

    def _run(self, args: Sequence[str], timeout: int = 60) -> subprocess.CompletedProcess:
        return subprocess.run(
            ["xcrun", "simctl", *args],
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )

    def list_devices(self) -> List[SimDevice]:
        proc = self._run(["list", "devices", "-j"], timeout=30)
        if proc.returncode != 0:
            raise SimctlError(
                f"simctl list devices failed: {proc.stderr.strip()}",
                returncode=proc.returncode,
                stderr=proc.stderr,
            )
        payload = json.loads(proc.stdout)
        devices: List[SimDevice] = []
        for runtime, entries in payload.get("devices", {}).items():
            for entry in entries:
                devices.append(
                    SimDevice(
                        udid=str(entry.get("udid", "")),
                        name=str(entry.get("name", "")),
                        runtime=str(runtime),
                        state=str(entry.get("state", "Unknown")),
                        is_available=bool(entry.get("isAvailable", False)),
                    )
                )
        return devices

    def get_device(self, udid: str) -> Optional[SimDevice]:
        for dev in self.list_devices():
            if dev.udid == udid:
                return dev
        return None

    def list_booted_udids(self) -> Set[str]:
        """Return ALL booted/booting simulator UDIDs across the entire Mac."""
        return {
            d.udid
            for d in self.list_devices()
            if d.state in ("Booted", "Booting")
        }

    def boot(self, udid: str, timeout: int = 60) -> None:
        proc = self._run(["boot", udid], timeout=timeout)
        if proc.returncode != 0:
            stderr = (proc.stderr or "").strip()
            if "current state: Booted" in stderr or "Unable to boot device in current state: Booted" in stderr:
                return
            raise SimctlError(
                f"simctl boot {udid} failed: {stderr}",
                returncode=proc.returncode,
                stderr=stderr,
            )

    def bootstatus(self, udid: str, timeout: int = 120) -> None:
        proc = self._run(["bootstatus", udid], timeout=timeout)
        if proc.returncode != 0:
            raise SimctlError(
                f"simctl bootstatus {udid} failed: {(proc.stderr or proc.stdout).strip()}",
                returncode=proc.returncode,
                stderr=proc.stderr,
            )

    def shutdown(self, udid: str, timeout: int = 60) -> None:
        proc = self._run(["shutdown", udid], timeout=timeout)
        if proc.returncode != 0:
            stderr = (proc.stderr or "").strip()
            if "current state: Shutdown" in stderr or "Unable to shutdown device in current state: Shutdown" in stderr:
                return
            raise SimctlError(
                f"simctl shutdown {udid} failed: {stderr}",
                returncode=proc.returncode,
                stderr=stderr,
            )

    def get_app_container(
        self, udid: str, bundle_id: str, container_type: str = "app", timeout: int = 30
    ) -> str:
        proc = self._run(["get_app_container", udid, bundle_id, container_type], timeout=timeout)
        if proc.returncode != 0:
            raise SimctlError(
                f"simctl get_app_container {udid} {bundle_id} {container_type} failed: {(proc.stderr or '').strip()}",
                returncode=proc.returncode,
                stderr=proc.stderr,
            )
        return proc.stdout.strip()

    def install(self, udid: str, app_bundle_path: str, timeout: int = 120) -> None:
        proc = self._run(["install", udid, app_bundle_path], timeout=timeout)
        if proc.returncode != 0:
            raise SimctlError(
                f"simctl install {udid} failed: {(proc.stderr or '').strip()}",
                returncode=proc.returncode,
                stderr=proc.stderr,
            )

    def clone(self, source_udid: str, new_name: str, timeout: int = 180) -> str:
        proc = self._run(["clone", source_udid, new_name], timeout=timeout)
        if proc.returncode != 0:
            raise SimctlError(
                f"simctl clone {source_udid} failed: {(proc.stderr or '').strip()}",
                returncode=proc.returncode,
                stderr=proc.stderr,
            )
        return proc.stdout.strip().splitlines()[-1].strip()

    def get_memory_pressure_free_pct(self) -> Optional[int]:
        """Return system-wide memory free percentage from `memory_pressure -Q`, or None."""
        try:
            proc = subprocess.run(
                ["memory_pressure", "-Q"],
                capture_output=True,
                text=True,
                timeout=10,
                check=False,
            )
            if proc.returncode != 0:
                return None
            match = re.search(r"free percentage:\s*(\d+)%", proc.stdout, re.IGNORECASE)
            if match:
                return int(match.group(1))
        except Exception:
            return None
        return None


def provision_clone(
    *,
    simctl: SimctlClient,
    source_udid: str,
    name: str,
    bundle_id: str = "",
    readiness_rule: str = "boot",
    readiness_command: str = "",
    simslim_profile: str = "",
    max_booted_devices: int = 3,
) -> Dict[str, Any]:
    """Explicit provisioning-only clone.

    Never invoked during a lease.
      1. Require a shut-down source device.
      2. Prefer `simslim clone` if simslim is in PATH, else `xcrun simctl clone`.
      3. Enforce global boot cap before booting the clone.
      4. Boot clone + `bootstatus`.
      5. If `bundle_id` is provided, re-install the app bundle from the clone's
         own bundle container (`xcrun simctl install <clone_udid> <bundle>`) to
         work around the CoreSimulator stale-source-UDID container path bug, and
         assert container isolation under `/Devices/<clone_udid>/`.
      6. Run online readiness check.
      7. Shut down the clone.
    """
    from .readiness import check_online_readiness, find_offline_app_bundle

    src = simctl.get_device(source_udid)
    if not src or not src.is_available:
        raise SimctlError(f"Source simulator {source_udid} not found or unavailable")
    if src.state != "Shutdown":
        raise SimctlError(
            f"Source simulator {source_udid} must be Shutdown before cloning (current state: {src.state})"
        )

    booted = simctl.list_booted_udids()
    if len(booted) >= max_booted_devices:
        raise SimctlError(
            f"Cannot boot provisioned clone: host already has {len(booted)}/{max_booted_devices} booted simulators"
        )

    used_simslim = False
    simslim_res = try_simslim_clone(source_udid, name, profile_path=simslim_profile or None)
    if simslim_res is not None:
        if not simslim_res.get("ok"):
            raise SimctlError(f"simslim clone failed: {simslim_res.get('error')}")
        clone_udid = str(simslim_res["udid"])
        used_simslim = True
    else:
        clone_udid = simctl.clone(source_udid, name)

    clone_booted = False
    reinstalled_bundle: Optional[str] = None
    try:
        simctl.boot(clone_udid)
        clone_booted = True
        simctl.bootstatus(clone_udid)

        effective_rule = readiness_rule
        if bundle_id:
            app_bundle = find_offline_app_bundle(simctl.devices_dir, clone_udid, bundle_id)
            if not app_bundle:
                raise SimctlError(
                    f"Cloned device {clone_udid} does not contain app bundle for {bundle_id}"
                )
            simctl.install(clone_udid, str(app_bundle))
            reinstalled_bundle = str(app_bundle)
            if effective_rule == "boot":
                effective_rule = "app_installed"

        readiness = check_online_readiness(
            simctl=simctl,
            udid=clone_udid,
            bundle_id=bundle_id,
            readiness_rule=effective_rule,
            readiness_command=readiness_command,
            simslim_profile=simslim_profile,
        )
        if not readiness["ready"]:
            raise SimctlError(
                f"Provisioned clone {clone_udid} failed post-clone readiness: {readiness.get('error')}"
            )

        return {
            "udid": clone_udid,
            "name": name,
            "runtime": src.runtime,
            "source_udid": source_udid,
            "used_simslim": used_simslim,
            "reinstalled_bundle": reinstalled_bundle,
            "readiness": readiness,
        }
    finally:
        if clone_booted:
            try:
                simctl.shutdown(clone_udid)
            except Exception:
                pass
