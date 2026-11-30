"""Configuration and path management for simvalet.

All runtime state lives in ~/Library/Application Support/simvalet/ (or
SIMVALET_HOME for isolated environments). No state is ever written inside any
repository.

Uses stdlib `tomllib` on Python 3.11+ and falls back to a small built-in TOML
parser on Python 3.9-3.10 so simvalet keeps zero third-party dependencies.
"""

from __future__ import annotations

import ast
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Optional

try:  # Python 3.11+
    import tomllib as _tomllib
except ModuleNotFoundError:  # Python 3.9-3.10
    _tomllib = None  # type: ignore[assignment]


DEFAULT_APP_SUPPORT_DIR = Path.home() / "Library" / "Application Support" / "simvalet"
DEFAULT_BUNDLE_ID = ""
DEFAULT_READINESS_RULE = "boot"
VALID_IDLE_SHUTDOWN_POLICIES = ("owned", "never", "all_pool")
DEFAULT_IDLE_SHUTDOWN_POLICY = "owned"


class SimvaletConfigError(ValueError):
    """Raised when config.toml cannot be parsed or contains invalid values."""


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
    def lock_path(self) -> Path:
        return self.home / "simvaletd.lock"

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
    idle_reconcile_interval_sec: float = 60.0
    idle_shutdown_policy: str = DEFAULT_IDLE_SHUTDOWN_POLICY
    idle_shutdown_grace_sec: int = 60
    device_retry_cooldown_sec: int = 30
    wake_max_attempts: int = 3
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
            "idle_reconcile_interval_sec": self.idle_reconcile_interval_sec,
            "idle_shutdown_policy": self.idle_shutdown_policy,
            "idle_shutdown_grace_sec": self.idle_shutdown_grace_sec,
            "device_retry_cooldown_sec": self.device_retry_cooldown_sec,
            "wake_max_attempts": self.wake_max_attempts,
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
            f"idle_reconcile_interval_sec = {self.idle_reconcile_interval_sec}\n"
            f'idle_shutdown_policy = "{self.idle_shutdown_policy}"  # owned | never | all_pool\n'
            f"idle_shutdown_grace_sec = {self.idle_shutdown_grace_sec}\n"
            f"device_retry_cooldown_sec = {self.device_retry_cooldown_sec}\n"
            f"wake_max_attempts = {self.wake_max_attempts}\n"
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


def parse_simple_toml(text: str, source: str = "<config>") -> Dict[str, Any]:
    """Parse a flat or single-level sectioned TOML document without third-party deps."""
    result: Dict[str, Any] = {}
    current_section: Optional[str] = None
    for lineno, raw_line in enumerate(text.splitlines(), start=1):
        line = _strip_toml_comment(raw_line).strip()
        if not line:
            continue
        if line.startswith("[") and line.endswith("]"):
            current_section = line[1:-1].strip()
            result.setdefault(current_section, {})
            continue
        if "=" not in line:
            raise SimvaletConfigError(f"{source}:{lineno}: expected 'key = value'")
        key, raw_val = line.split("=", 1)
        key = key.strip()
        raw_val = raw_val.strip()
        if raw_val == "true":
            val: Any = True
        elif raw_val == "false":
            val = False
        else:
            try:
                val = ast.literal_eval(raw_val)
            except (SyntaxError, ValueError) as exc:
                raise SimvaletConfigError(
                    f"{source}:{lineno}: invalid value for '{key}': {exc}"
                ) from exc
        if current_section is None:
            result[key] = val
        else:
            result[current_section][key] = val
    return result


def parse_toml(text: str, source: str = "<config>") -> Dict[str, Any]:
    """Parse TOML using stdlib `tomllib` (3.11+) with clean fallback for 3.9-3.10."""
    if _tomllib is not None:
        try:
            parsed = _tomllib.loads(text)
            return dict(parsed)
        except Exception as exc:
            raise SimvaletConfigError(f"{source}: invalid TOML: {exc}") from exc
    return parse_simple_toml(text, source=source)


def load_config(paths: SimvaletPaths, create_default: bool = True) -> SimvaletConfig:
    paths.ensure_dirs()
    cfg = SimvaletConfig()
    if not paths.config_path.exists():
        if create_default:
            paths.config_path.write_text(cfg.to_toml(), encoding="utf-8")
        return cfg

    data = parse_toml(
        paths.config_path.read_text(encoding="utf-8"),
        source=str(paths.config_path),
    )

    int_bounds = (
        ("max_booted_devices", 1),
        ("max_concurrent_boots", 1),
        ("memory_pressure_min_free_pct", 0),
        ("default_lease_ttl_sec", 5),
        ("default_claim_deadline_sec", 5),
        ("idle_shutdown_grace_sec", 0),
        ("device_retry_cooldown_sec", 1),
        ("wake_max_attempts", 1),
    )
    for attr, minimum in int_bounds:
        if attr in data:
            try:
                setattr(cfg, attr, max(minimum, int(data[attr])))
            except (TypeError, ValueError) as exc:
                raise SimvaletConfigError(
                    f"{paths.config_path}: '{attr}' must be an integer"
                ) from exc

    float_bounds = (
        ("sweeper_interval_sec", 0.2),
        ("idle_reconcile_interval_sec", 1.0),
    )
    for attr, minimum_f in float_bounds:
        if attr in data:
            try:
                setattr(cfg, attr, max(minimum_f, float(data[attr])))
            except (TypeError, ValueError) as exc:
                raise SimvaletConfigError(
                    f"{paths.config_path}: '{attr}' must be a number"
                ) from exc

    if "idle_shutdown_policy" in data:
        policy = str(data["idle_shutdown_policy"]).strip()
        if policy not in VALID_IDLE_SHUTDOWN_POLICIES:
            raise SimvaletConfigError(
                f"{paths.config_path}: 'idle_shutdown_policy' must be one of {VALID_IDLE_SHUTDOWN_POLICIES}, got {policy!r}"
            )
        cfg.idle_shutdown_policy = policy

    for attr in (
        "default_bundle_id",
        "default_readiness_rule",
        "readiness_command",
        "simslim_profile",
    ):
        if attr in data:
            setattr(cfg, attr, str(data[attr]))

    return cfg
