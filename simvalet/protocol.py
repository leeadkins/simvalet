"""Unix domain socket NDJSON client protocol for simvalet CLI & MCP channel."""

from __future__ import annotations

import json
import socket
import uuid
from pathlib import Path
from typing import Any, Dict, Iterator, Optional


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
    frame = json.dumps(
        {"id": req_id, "method": method, "params": params or {}},
        separators=(",", ":"),
    ).encode("utf-8") + b"\n"

    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.settimeout(timeout)
    try:
        sock.connect(str(socket_path))
        sock.sendall(frame)
        f = sock.makefile("rb")
        line = f.readline()
        if not line:
            raise SocketProtocolError("Daemon closed connection without replying")
        resp = json.loads(line.decode("utf-8"))
        return resp
    finally:
        sock.close()


def subscribe_events(
    socket_path: Path,
    params: Dict[str, Any],
    timeout: Optional[float] = None,
) -> Iterator[Dict[str, Any]]:
    """Open a streaming NDJSON subscription to simvaletd events."""
    req_id = uuid.uuid4().hex[:12]
    frame = json.dumps(
        {"id": req_id, "method": "subscribe", "params": params},
        separators=(",", ":"),
    ).encode("utf-8") + b"\n"

    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    if timeout is not None:
        sock.settimeout(timeout)
    try:
        sock.connect(str(socket_path))
        sock.sendall(frame)
        f = sock.makefile("rb")
        while True:
            line = f.readline()
            if not line:
                break
            yield json.loads(line.decode("utf-8"))
    finally:
        sock.close()
