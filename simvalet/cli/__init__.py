"""Thin CLI package for simvalet."""

from __future__ import annotations

import json
import sys
from typing import List, Optional

from ..config import resolve_paths
from .commands import COMMAND_HANDLERS, CLIError
from .parser import build_parser

__all__ = ["CLIError", "build_parser", "main"]


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    paths = resolve_paths(args.home)

    try:
        return COMMAND_HANDLERS[args.command](args, paths)
    except CLIError as exc:
        payload = {"ok": False, "error": {"code": exc.code, "message": exc.message}}
        if exc.details:
            payload["error"]["details"] = exc.details
        if getattr(args, "json", False):
            print(json.dumps(payload, indent=2))
        else:
            print(f"{exc.code}: {exc.message}", file=sys.stderr)
        return 1
    except Exception as exc:
        if getattr(args, "json", False):
            print(json.dumps({"ok": False, "error": {"code": "ERR_CLI", "message": str(exc)}}, indent=2))
        else:
            print(f"ERR_CLI: {exc}", file=sys.stderr)
        return 1
