"""Configuration and path management for simvalet.

All runtime state lives in ~/Library/Application Support/simvalet/ (or
SIMVALET_HOME for isolated environments). No state is ever written inside any
repository.
"""

from __future__ import annotations

import ast
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Optional


DEFAULT_APP_SUPPORT_DIR = Path.home() / "Library" / "Application Support" / "simvalet"
DEFAULT_BUNDLE_ID = ""
DEFAULT_READINESS_RULE = "boot"


@dataclass
class SimvaletPaths:
    home: Path

    @property
    def db_path(self) -> Path:
        return self.home / "state.db"

    @property
    def socket_path(self) -> Path:
        return self.home / "simvalet.sock"

    @property
    def config_path(self) -> Path:
        return self.home / "config.toml"

    @property
    def pid_path(self) -> Path:
        return self.home / "simvaletd.pid"

    @property
    def log_path(self) -> Path:
        return self.home / "simvaletd.log"

    @property
    def waiters_dir(self) -> Path:
        return self.home / "waiters"

    def ensure_dirs(self) -> None:
        self.home.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.waiters_dir.mkdir(parents=True, exist_ok=True, mode=0o700)


@dataclass
class SimvaletConfig:
    max_booted_devices: int = 3
    max_concurrent_boots: int = 1
    memory_pressure_min_free_pct: int = 25
    default_lease_ttl_sec: int = 900
    default_claim_deadline_sec: int = 120
    sweeper_interval_sec: float = 2.0
    idle_shutdown_grace_sec: int = 60
    default_bundle_id: str = DEFAULT_BUNDLE_ID
    default_readiness_rule: str = DEFAULT_READINESS_RULE
    readiness_command: str = ""
    simslim_profile: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return {
            "max_booted_devices": self.max_booted_devices,
            "max_concurrent_boots": self.max_concurrent_boots,
            "memory_pressure_min_free_pct": self.memory_pressure_min_free_pct,
            "default_lease_ttl_sec": self.default_lease_ttl_sec,
            "default_claim_deadline_sec": self.default_claim_deadline_sec,
            "sweeper_interval_sec": self.sweeper_interval_sec,
            "idle_shutdown_grace_sec": self.idle_shutdown_grace_sec,
            "default_bundle_id": self.default_bundle_id,
            "default_readiness_rule": self.default_readiness_rule,
            "readiness_command": self.readiness_command,
            "simslim_profile": self.simslim_profile,
        }

    def to_toml(self) -> str:
        return (
            "# simvalet configuration (stored outside any git repository)\n"
            f"max_booted_devices = {self.max_booted_devices}\n"
            f"max_concurrent_boots = {self.max_concurrent_boots}\n"
            f"memory_pressure_min_free_pct = {self.memory_pressure_min_free_pct}\n"
            f"default_lease_ttl_sec = {self.default_lease_ttl_sec}\n"
            f"default_claim_deadline_sec = {self.default_claim_deadline_sec}\n"
            f"sweeper_interval_sec = {self.sweeper_interval_sec}\n"
            f"idle_shutdown_grace_sec = {self.idle_shutdown_grace_sec}\n"
            f'default_bundle_id = "{self.default_bundle_id}"\n'
            f'default_readiness_rule = "{self.default_readiness_rule}"\n'
            f'readiness_command = "{self.readiness_command}"\n'
            f'simslim_profile = "{self.simslim_profile}"\n'
        )


def resolve_paths(home: Optional[str] = None) -> SimvaletPaths:
    if home:
        return SimvaletPaths(Path(home).expanduser().resolve())
    env_home = os.environ.get("SIMVALET_HOME")
    if env_home:
        return SimvaletPaths(Path(env_home).expanduser().resolve())
    return SimvaletPaths(DEFAULT_APP_SUPPORT_DIR)


def _strip_toml_comment(line: str) -> str:
    in_single = False
    in_double = False
    escaped = False
    for idx, ch in enumerate(line):
        if escaped:
            escaped = False
            continue
        if ch == "\\" and in_double:
            escaped = True
            continue
        if ch == '"' and not in_single:
            in_double = not in_double
        elif ch == "'" and not in_double:
            in_single = not in_single
        elif ch == "#" and not in_single and not in_double:
            return line[:idx]
    return line


def parse_simple_toml(text: str) -> Dict[str, Any]:
    """Parse a flat or single-level sectioned TOML document without third-party deps."""
    result: Dict[str, Any] = {}
    current_section: Optional[str] = None
    for raw_line in text.splitlines():
        line = _strip_toml_comment(raw_line).strip()
        if not line:
            continue
        if line.startswith("[") and line.endswith("]"):
            current_section = line[1:-1].strip()
            result.setdefault(current_section, {})
            continue
        if "=" not in line:
            continue
        key, raw_val = line.split("=", 1)
        key = key.strip()
        raw_val = raw_val.strip()
        if raw_val == "true":
            val: Any = True
        elif raw_val == "false":
            val = False
        else:
            val = ast.literal_eval(raw_val)
        if current_section is None:
            result[key] = val
        else:
            result[current_section][key] = val
    return result


def load_config(paths: SimvaletPaths, create_default: bool = True) -> SimvaletConfig:
    paths.ensure_dirs()
    cfg = SimvaletConfig()
    if not paths.config_path.exists():
        if create_default:
            paths.config_path.write_text(cfg.to_toml(), encoding="utf-8")
        return cfg

    data = parse_simple_toml(paths.config_path.read_text(encoding="utf-8"))
    if "max_booted_devices" in data:
        cfg.max_booted_devices = max(1, int(data["max_booted_devices"]))
    if "max_concurrent_boots" in data:
        cfg.max_concurrent_boots = max(1, int(data["max_concurrent_boots"]))
    if "memory_pressure_min_free_pct" in data:
        cfg.memory_pressure_min_free_pct = max(0, int(data["memory_pressure_min_free_pct"]))
    if "default_lease_ttl_sec" in data:
        cfg.default_lease_ttl_sec = max(5, int(data["default_lease_ttl_sec"]))
    if "default_claim_deadline_sec" in data:
        cfg.default_claim_deadline_sec = max(5, int(data["default_claim_deadline_sec"]))
    if "sweeper_interval_sec" in data:
        cfg.sweeper_interval_sec = max(0.2, float(data["sweeper_interval_sec"]))
    if "idle_shutdown_grace_sec" in data:
        cfg.idle_shutdown_grace_sec = max(0, int(data["idle_shutdown_grace_sec"]))
    if "default_bundle_id" in data:
        cfg.default_bundle_id = str(data["default_bundle_id"])
    if "default_readiness_rule" in data:
        cfg.default_readiness_rule = str(data["default_readiness_rule"])
    if "readiness_command" in data:
        cfg.readiness_command = str(data["readiness_command"])
    if "simslim_profile" in data:
        cfg.simslim_profile = str(data["simslim_profile"])
    return cfg
