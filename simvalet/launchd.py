"""Optional macOS launchd user-agent plist generator for simvaletd."""

from __future__ import annotations

import os
import plistlib
import sys
from pathlib import Path
from typing import Dict, List, Optional

from .config import SimvaletPaths


LAUNCHD_LABEL = "com.simvalet.daemon"


def _build_launchd_path(user_path: Optional[str] = None) -> str:
    home = str(Path.home())
    defaults = [
        f"{home}/.local/bin",
        f"{home}/.opencode/bin",
        "/opt/homebrew/bin",
        "/usr/local/bin",
        "/usr/bin",
        "/bin",
        "/usr/sbin",
        "/sbin",
    ]
    raw = user_path if user_path is not None else os.environ.get("PATH", "")
    seen: List[str] = []
    for entry in [*raw.split(":"), *defaults]:
        clean = entry.strip()
        if clean and clean not in seen:
            seen.append(clean)
    return ":".join(seen)


def build_launchd_plist(
    paths: SimvaletPaths,
    python_executable: str = sys.executable,
    user_path: Optional[str] = None,
) -> bytes:
    """Return XML plist bytes for ~/Library/LaunchAgents/com.simvalet.daemon.plist."""
    repo_root = str(Path(__file__).resolve().parent.parent)
    payload: Dict[str, object] = {
        "Label": LAUNCHD_LABEL,
        "ProgramArguments": [
            python_executable,
            "-m",
            "simvalet.daemon",
            "--home",
            str(paths.home),
        ],
        "EnvironmentVariables": {
            "PYTHONPATH": repo_root,
            "SIMVALET_HOME": str(paths.home),
            "PATH": _build_launchd_path(user_path),
        },
        "RunAtLoad": True,
        "KeepAlive": {"SuccessfulExit": False},
        "StandardOutPath": str(paths.log_path),
        "StandardErrorPath": str(paths.log_path),
    }
    return plistlib.dumps(payload, fmt=plistlib.FMT_XML)
