"""Stateless thin stdio MCP channel bridge for Claude Code wake delivery.

Important architectural constraint:
- This is NOT a state holder. All state lives exclusively in `simvaletd` + SQLite.
- This bridge only declares the Claude Code `claude/channel` experimental MCP
  capability, subscribes to `simvaletd`'s Unix domain socket, and forwards
  simulator-ready wake events as `notifications/claude/channel`.
"""

from __future__ import annotations

import asyncio
import json
import sys
from typing import Any, Dict, Optional

from .config import resolve_paths


CHANNEL_INSTRUCTIONS = (
    "simvalet sends `<channel source=\"simvalet\" ...>` notifications when a queued "
    "iOS Simulator ticket becomes ready or claimed. When notified, call `simvalet claim <ticket_id>` "
    "(if not auto-claimed) and pass the assigned UDID explicitly to simulator commands."
)


class StdioMCPChannelBridge:
    """Minimal JSON-RPC 2.0 stdio bridge for Claude Code `--channels server:simvalet`."""

    def __init__(self, home: Optional[str] = None, channel_name: str = "default"):
        self.paths = resolve_paths(home)
        self.channel_name = channel_name
        self._write_lock: Optional[asyncio.Lock] = None
        self._use_content_length = False
        self._initialized = False
        self._stop: Optional[asyncio.Event] = None

    async def _send_json(self, message: Dict[str, Any]) -> None:
        raw = json.dumps(message, separators=(",", ":")).encode("utf-8")
        async with self._write_lock:
            if self._use_content_length:
                header = f"Content-Length: {len(raw)}\r\n\r\n".encode("ascii")
                sys.stdout.buffer.write(header + raw)
            else:
                sys.stdout.buffer.write(raw + b"\n")
            sys.stdout.buffer.flush()

    async def _read_message(self, reader: asyncio.StreamReader) -> Optional[Dict[str, Any]]:
        while True:
            line = await reader.readline()
            if not line:
                return None
            stripped = line.strip()
            if not stripped:
                continue
            if stripped.lower().startswith(b"content-length:"):
                self._use_content_length = True
                length = int(stripped.split(b":", 1)[1].strip())
                # Read remaining header lines until blank line
                while True:
                    hline = await reader.readline()
                    if not hline or hline in (b"\r\n", b"\n"):
                        break
                body = await reader.readexactly(length)
                return json.loads(body.decode("utf-8"))
            # NDJSON framing (MCP 2025+ stdio default)
            return json.loads(stripped.decode("utf-8"))

    async def _handle_request(self, msg: Dict[str, Any]) -> None:
        method = msg.get("method")
        req_id = msg.get("id")

        if method == "initialize":
            params = msg.get("params") or {}
            protocol_version = params.get("protocolVersion") or "2024-11-05"
            self._initialized = True
            await self._send_json(
                {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "protocolVersion": protocol_version,
                        "capabilities": {
                            "experimental": {
                                "claude/channel": {},
                            }
                        },
                        "serverInfo": {
                            "name": "simvalet",
                            "version": "0.1.0",
                        },
                        "instructions": CHANNEL_INSTRUCTIONS,
                    },
                }
            )
            return

        if method == "notifications/initialized":
            self._initialized = True
            return

        if method == "ping" and req_id is not None:
            await self._send_json({"jsonrpc": "2.0", "id": req_id, "result": {}})
            return

        if method == "tools/list" and req_id is not None:
            # Stateless channel-only bridge; CLI handles state operations via simvaletd
            await self._send_json({"jsonrpc": "2.0", "id": req_id, "result": {"tools": []}})
            return

        if req_id is not None:
            await self._send_json(
                {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {"code": -32601, "message": f"Method not found: {method}"},
                }
            )

    async def _daemon_listener(self) -> None:
        """Subscribe to simvaletd Unix socket and forward channel wakes to Claude."""
        while not self._stop.is_set():
            try:
                if not self.paths.socket_path.exists():
                    await asyncio.sleep(0.5)
                    continue
                reader, writer = await asyncio.open_unix_connection(str(self.paths.socket_path))
                sub_req = json.dumps(
                    {
                        "id": "mcp-channel-sub",
                        "method": "subscribe",
                        "params": {"kind": "claude_channel", "channel": self.channel_name},
                    },
                    separators=(",", ":"),
                ).encode("utf-8") + b"\n"
                writer.write(sub_req)
                await writer.drain()

                while not self._stop.is_set():
                    line = await reader.readline()
                    if not line:
                        break
                    evt = json.loads(line.decode("utf-8"))
                    if evt.get("event") == "claude_channel_wake":
                        data = evt.get("data") or {}
                        content = data.get("content") or json.dumps(data)
                        meta = {
                            k: str(v)
                            for k, v in (data.get("meta") or {}).items()
                            if v is not None
                        }
                        await self._send_json(
                            {
                                "jsonrpc": "2.0",
                                "method": "notifications/claude/channel",
                                "params": {
                                    "content": content,
                                    "meta": meta,
                                },
                            }
                        )
                writer.close()
                try:
                    await writer.wait_closed()
                except Exception:
                    pass
            except asyncio.CancelledError:
                break
            except Exception:
                await asyncio.sleep(0.5)

    async def run(self) -> None:
        self._write_lock = asyncio.Lock()
        self._stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        reader = asyncio.StreamReader()
        protocol = asyncio.StreamReaderProtocol(reader)
        await loop.connect_read_pipe(lambda: protocol, sys.stdin.buffer)

        listener_task = asyncio.create_task(self._daemon_listener())
        try:
            while not self._stop.is_set():
                msg = await self._read_message(reader)
                if msg is None:
                    break
                await self._handle_request(msg)
        finally:
            self._stop.set()
            listener_task.cancel()
            try:
                await listener_task
            except asyncio.CancelledError:
                pass


def run_mcp_channel(home: Optional[str] = None, channel_name: str = "default") -> None:
    bridge = StdioMCPChannelBridge(home=home, channel_name=channel_name)
    asyncio.run(bridge.run())
