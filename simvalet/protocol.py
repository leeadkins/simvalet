"""Unix domain socket NDJSON client protocol for simvalet CLI & MCP channel."""

from __future__ import annotations

import json
import socket
import uuid
from pathlib import Path
from typing import Any, Dict, Iterator, Optional


# 1 MiB line limit (avoids asyncio's 64 KiB default StreamReader ceiling on large responses)
SOCKET_LINE_LIMIT = 1024 * 1024


class SocketProtocolError(RuntimeError):
    pass


def send_request(
    socket_path: Path,
    method: str,
    params: Optional[Dict[str, Any]] = None,
    timeout: float = 30.0,
) -> Dict[str, Any]:
    """Send a single JSON request over the Unix domain socket and return the response."""
    req_id = uuid.uuid4().hex[:12]
    frame = (
        json.dumps({"id": req_id, "method": method, "params": params or {}}, separators=(",", ":")).encode(
            "utf-8"
        )
        + b"\n"
    )

    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.settimeout(timeout)
    try:
        sock.connect(str(socket_path))
        sock.sendall(frame)
        with sock.makefile("rb") as f:
            line = f.readline(SOCKET_LINE_LIMIT + 1)
        if not line:
            raise SocketProtocolError("Daemon closed connection without replying")
        if len(line) > SOCKET_LINE_LIMIT:
            raise SocketProtocolError("Daemon response exceeded 1 MiB frame limit")
        return json.loads(line.decode("utf-8"))
    finally:
        sock.close()


def subscribe_events(
    socket_path: Path,
    params: Dict[str, Any],
    timeout: Optional[float] = None,
) -> Iterator[Dict[str, Any]]:
    """Open a streaming NDJSON subscription to simvaletd events."""
    req_id = uuid.uuid4().hex[:12]
    frame = (
        json.dumps({"id": req_id, "method": "subscribe", "params": params}, separators=(",", ":")).encode(
            "utf-8"
        )
        + b"\n"
    )

    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    if timeout is not None:
        sock.settimeout(timeout)
    try:
        sock.connect(str(socket_path))
        sock.sendall(frame)
        with sock.makefile("rb") as f:
            while True:
                line = f.readline(SOCKET_LINE_LIMIT + 1)
                if not line:
                    break
                if len(line) > SOCKET_LINE_LIMIT:
                    raise SocketProtocolError("Daemon event exceeded 1 MiB frame limit")
                yield json.loads(line.decode("utf-8"))
    finally:
        sock.close()
