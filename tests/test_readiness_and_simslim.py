"""Tests for generic boot readiness, optional bundle-id isolation, user hooks, and optional simslim."""

from __future__ import annotations

import os
import plistlib
import stat
import tempfile
import unittest
from pathlib import Path
from typing import Dict, List

from simvalet.readiness import check_offline_readiness, check_online_readiness
from simvalet.simctl import SimDevice, SimctlClient, SimctlError, provision_clone
from simvalet.simslim import run_simslim_doctor


BUNDLE_ID = "com.example.app"


def _populate_fake_app_fs(devices_dir: Path, udid: str, *, install_app: bool = True) -> Path:
    dev_root = devices_dir / udid / "data"
    app_bundle = dev_root / "Containers" / "Bundle" / "Application" / "BUNDLE-1" / "Example.app"
    if install_app:
        app_bundle.mkdir(parents=True, exist_ok=True)
        with (app_bundle / "Info.plist").open("wb") as fh:
            plistlib.dump({"CFBundleIdentifier": BUNDLE_ID}, fh)

    data_container = dev_root / "Containers" / "Data" / "Application" / "DATA-1"
    data_container.mkdir(parents=True, exist_ok=True)
    with (data_container / ".com.apple.mobile_container_manager.metadata.plist").open("wb") as fh:
        plistlib.dump({"MCMMetadataIdentifier": BUNDLE_ID}, fh)

    return data_container


class FakeSimctl(SimctlClient):
    def __init__(self, devices_dir: Path):
        super().__init__(devices_dir=devices_dir)
        self.devices: Dict[str, SimDevice] = {}
        self.container_overrides: Dict[str, Dict[str, str]] = {}
        self.install_calls: List[tuple] = []
        self.shutdown_calls: List[str] = []

    def add(self, dev: SimDevice) -> None:
        self.devices[dev.udid] = dev

    def list_devices(self) -> List[SimDevice]:
        return list(self.devices.values())

    def boot(self, udid: str, timeout: int = 60) -> None:
        self.devices[udid].state = "Booted"

    def bootstatus(self, udid: str, timeout: int = 120) -> None:
        if self.devices[udid].state != "Booted":
            raise SimctlError("Not booted")

    def shutdown(self, udid: str, timeout: int = 60) -> None:
        self.devices[udid].state = "Shutdown"
        self.shutdown_calls.append(udid)

    def get_app_container(self, udid: str, bundle_id: str, container_type: str = "app", timeout: int = 30) -> str:
        if udid in self.container_overrides and container_type in self.container_overrides[udid]:
            return self.container_overrides[udid][container_type]
        if container_type == "app":
            return str(self.devices_dir / udid / "data/Containers/Bundle/Application/BUNDLE-1/Example.app")
        return str(self.devices_dir / udid / "data/Containers/Data/Application/DATA-1")

    def install(self, udid: str, app_bundle_path: str, timeout: int = 120) -> None:
        self.install_calls.append((udid, app_bundle_path))
        self.container_overrides.pop(udid, None)

    def clone(self, source_udid: str, new_name: str, timeout: int = 180) -> str:
        clone_udid = "CLONE-NEW-1"
        _populate_fake_app_fs(self.devices_dir, clone_udid)
        self.devices[clone_udid] = SimDevice(clone_udid, new_name, "iOS-27-2", "Shutdown", True)
        # Simulate CoreSimulator stale source-UDID path bug before simctl install runs
        self.container_overrides[clone_udid] = {
            "app": str(self.devices_dir / source_udid / "data/Containers/Bundle/Application/BUNDLE-1/Example.app"),
            "data": str(self.devices_dir / source_udid / "data/Containers/Data/Application/DATA-1"),
        }
        return clone_udid


class TestReadinessAndSimslim(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.devices_dir = self.root / "Devices"
        self.simctl = FakeSimctl(self.devices_dir)
        self._old_disable = os.environ.get("SIMVALET_DISABLE_SIMSLIM")
        self._old_bin = os.environ.get("SIMVALET_SIMSLIM_BIN")
        os.environ["SIMVALET_DISABLE_SIMSLIM"] = "1"
        os.environ.pop("SIMVALET_SIMSLIM_BIN", None)

    def tearDown(self) -> None:
        if self._old_disable is None:
            os.environ.pop("SIMVALET_DISABLE_SIMSLIM", None)
        else:
            os.environ["SIMVALET_DISABLE_SIMSLIM"] = self._old_disable
        if self._old_bin is None:
            os.environ.pop("SIMVALET_SIMSLIM_BIN", None)
        else:
            os.environ["SIMVALET_SIMSLIM_BIN"] = self._old_bin
        self.tmp.cleanup()

    def test_default_boot_readiness_is_generic(self) -> None:
        self.simctl.add(SimDevice("DEV-1", "iPhone 18 Pro", "iOS-27-2", "Shutdown", True))
        self.simctl.add(SimDevice("DEV-UNAVAIL", "Broken", "iOS-27-2", "Shutdown", False))

        # Offline: available simulator passes without needing any app/DB schema
        ok_off = check_offline_readiness(simctl=self.simctl, udid="DEV-1")
        self.assertTrue(ok_off["ready"])
        self.assertEqual(ok_off["rule"], "boot")

        bad_off = check_offline_readiness(simctl=self.simctl, udid="DEV-UNAVAIL")
        self.assertFalse(bad_off["ready"])

        # Online: fails before boot, passes after bootstatus succeeds
        bad_on = check_online_readiness(simctl=self.simctl, udid="DEV-1")
        self.assertFalse(bad_on["ready"])
        self.simctl.boot("DEV-1")
        ok_on = check_online_readiness(simctl=self.simctl, udid="DEV-1")
        self.assertTrue(ok_on["ready"])
        self.assertTrue(ok_on["bootstatus_ok"])

    def test_optional_bundle_id_checks_install_and_clone_isolation(self) -> None:
        _populate_fake_app_fs(self.devices_dir, "INSTALLED", install_app=True)
        _populate_fake_app_fs(self.devices_dir, "MISSING-APP", install_app=False)
        self.simctl.add(SimDevice("INSTALLED", "WithApp", "iOS-27-2", "Shutdown", True))
        self.simctl.add(SimDevice("MISSING-APP", "NoApp", "iOS-27-2", "Shutdown", True))

        self.assertTrue(
            check_offline_readiness(
                simctl=self.simctl, udid="INSTALLED", bundle_id=BUNDLE_ID, readiness_rule="app_installed"
            )["ready"]
        )
        self.assertFalse(
            check_offline_readiness(
                simctl=self.simctl, udid="MISSING-APP", bundle_id=BUNDLE_ID, readiness_rule="app_installed"
            )["ready"]
        )

        # Online isolation guard catches stale source-UDID paths on un-reinstalled clones
        _populate_fake_app_fs(self.devices_dir, "SRC-1")
        _populate_fake_app_fs(self.devices_dir, "CLONE-BAD")
        self.simctl.add(SimDevice("CLONE-BAD", "Clone", "iOS-27-2", "Booted", True))
        self.simctl.container_overrides["CLONE-BAD"] = {
            "app": str(self.devices_dir / "SRC-1/data/Containers/Bundle/Application/BUNDLE-1/Example.app"),
            "data": str(self.devices_dir / "SRC-1/data/Containers/Data/Application/DATA-1"),
        }

        res = check_online_readiness(
            simctl=self.simctl, udid="CLONE-BAD", bundle_id=BUNDLE_ID, readiness_rule="app_installed"
        )
        self.assertFalse(res["ready"])
        self.assertFalse(res["container_isolation_ok"])
        self.assertIn("isolation violation", res["error"])

    def test_optional_user_readiness_command_hook(self) -> None:
        self.simctl.add(SimDevice("READY-DEV", "Ready", "iOS-27-2", "Booted", True))
        self.simctl.add(SimDevice("BLANK-DEV", "Blank", "iOS-27-2", "Booted", True))

        hook = self.root / "check-ready.sh"
        hook.write_text(
            """#!/usr/bin/env bash
if [[ "$SIMVALET_UDID" == "READY-DEV" ]]; then
  exit 0
fi
echo "device not signed in" >&2
exit 1
""",
            encoding="utf-8",
        )
        hook.chmod(hook.stat().st_mode | stat.S_IEXEC)

        ok_res = check_online_readiness(
            simctl=self.simctl, udid="READY-DEV", readiness_command=str(hook)
        )
        self.assertTrue(ok_res["ready"])

        fail_res = check_online_readiness(
            simctl=self.simctl, udid="BLANK-DEV", readiness_command=str(hook)
        )
        self.assertFalse(fail_res["ready"])
        self.assertIn("device not signed in", fail_res["error"])

    def test_provisioning_clone_fixes_stale_paths_and_shuts_down(self) -> None:
        _populate_fake_app_fs(self.devices_dir, "SRC-1")
        self.simctl.add(SimDevice("SRC-1", "Source", "iOS-27-2", "Shutdown", True))

        res = provision_clone(
            simctl=self.simctl,
            source_udid="SRC-1",
            name="Provisioned-Slot",
            bundle_id=BUNDLE_ID,
            max_booted_devices=3,
        )
        self.assertEqual(res["udid"], "CLONE-NEW-1")
        self.assertFalse(res["used_simslim"])
        self.assertTrue(res["readiness"]["ready"])
        self.assertEqual(len(self.simctl.install_calls), 1)
        self.assertEqual(self.simctl.install_calls[0][0], "CLONE-NEW-1")
        self.assertIn("CLONE-NEW-1", self.simctl.shutdown_calls)
        self.assertEqual(self.simctl.devices["CLONE-NEW-1"].state, "Shutdown")

    def test_optional_simslim_present_and_absent_degradation(self) -> None:
        # 1. Absent: degrades cleanly with install hint
        absent = run_simslim_doctor("DEV-1")
        self.assertFalse(absent["present"])
        self.assertTrue(absent["ok"])
        self.assertIn("brew install", absent["hint"])

        # 2. Present: doctor + clone use simslim (and optional user profile when configured)
        log_file = self.root / "simslim.calls"
        user_profile = self.root / "my-profile.json"
        user_profile.write_text('{"name":"custom"}\n', encoding="utf-8")

        fake_simslim = self.root / "fake-simslim"
        fake_simslim.write_text(
            f"""#!/usr/bin/env bash
echo "$@" >> "{log_file}"
if [[ "$1" == "doctor" ]]; then
  echo "simslim doctor ok"
  exit 0
fi
if [[ "$1" == "clone" ]]; then
  echo "CLONE-SIMSLIM-1"
  exit 0
fi
exit 0
""",
            encoding="utf-8",
        )
        fake_simslim.chmod(fake_simslim.stat().st_mode | stat.S_IEXEC)

        os.environ.pop("SIMVALET_DISABLE_SIMSLIM", None)
        os.environ["SIMVALET_SIMSLIM_BIN"] = str(fake_simslim)

        present = run_simslim_doctor("DEV-1", profile_path=str(user_profile))
        self.assertTrue(present["present"])
        self.assertTrue(present["ok"])

        _populate_fake_app_fs(self.devices_dir, "SRC-2")
        _populate_fake_app_fs(self.devices_dir, "CLONE-SIMSLIM-1")
        self.simctl.add(SimDevice("SRC-2", "Source2", "iOS-27-2", "Shutdown", True))
        self.simctl.add(SimDevice("CLONE-SIMSLIM-1", "SlimSlot", "iOS-27-2", "Shutdown", True))

        clone_res = provision_clone(
            simctl=self.simctl,
            source_udid="SRC-2",
            name="SlimSlot",
            bundle_id=BUNDLE_ID,
            simslim_profile=str(user_profile),
            max_booted_devices=3,
        )
        self.assertTrue(clone_res["used_simslim"])
        self.assertEqual(clone_res["udid"], "CLONE-SIMSLIM-1")
        calls = log_file.read_text()
        self.assertIn(f"clone SRC-2 SlimSlot --profile {user_profile}", calls)
        self.assertIn(f"doctor CLONE-SIMSLIM-1 --profile {user_profile}", calls)
        self.assertNotIn("watch", calls)
        self.assertNotIn(" on ", calls)


if __name__ == "__main__":
    unittest.main()
