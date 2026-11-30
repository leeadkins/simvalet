"""Optional macOS launchd user-agent plist generator for simvaletd."""

from __future__ import annotations

import plistlib
import sys
from pathlib import Path
from typing import Dict

from .config import SimvaletPaths


LAUNCHD_LABEL = "com.simvalet.daemon"


def build_launchd_plist(paths: SimvaletPaths, python_executable: str = sys.executable) -> bytes:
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
            "PATH": "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin",
        },
        "RunAtLoad": True,
        "KeepAlive": {"SuccessfulExit": False},
        "StandardOutPath": str(paths.log_path),
        "StandardErrorPath": str(paths.log_path),
    }
    return plistlib.dumps(payload, fmt=plistlib.FMT_XML)
