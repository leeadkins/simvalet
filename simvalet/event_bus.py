"""In-memory pub-sub event bus for Unix socket waiters and MCP channel bridges.

Enforces a per-subscriber write-buffer cap so wedged/slow readers are dropped
cleanly instead of causing unbounded memory growth in simvaletd.
"""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from typing import Any, Dict, List, Optional

from .wake import format_wake_message


MAX_SUBSCRIBER_BUFFER_BYTES = 256 * 1024


@dataclass
class Subscriber:
    writer: asyncio.StreamWriter
    kind: str  # "ticket" or "claude_channel"
    ticket_id: Optional[str] = None
    channel: Optional[str] = None


class EventBus:
    def __init__(self, max_buffer_bytes: int = MAX_SUBSCRIBER_BUFFER_BYTES) -> None:
        self._subscribers: List[Subscriber] = []
        self._max_buffer_bytes = max_buffer_bytes

    def add(self, sub: Subscriber) -> None:
        self._subscribers.append(sub)

    def remove(self, sub: Subscriber) -> None:
        if sub in self._subscribers:
            self._subscribers.remove(sub)

    def count(self) -> int:
        return len(self._subscribers)

    def count_ticket_waiters(self, ticket_id: str) -> int:
        return sum(
            1
            for s in self._subscribers
            if s.kind == "ticket" and s.ticket_id == ticket_id and not s.writer.is_closing()
        )

    def send(self, sub: Subscriber, event: str, data: Dict[str, Any]) -> bool:
        if sub.writer.is_closing():
            return False
        transport = getattr(sub.writer, "transport", None)
        if transport is not None and hasattr(transport, "get_write_buffer_size"):
            if transport.get_write_buffer_size() >= self._max_buffer_bytes:
                try:
                    sub.writer.close()
                except Exception:
                    pass
                return False
        try:
            line = (
                json.dumps({"event": event, "data": data}, separators=(",", ":")).encode("utf-8")
                + b"\n"
            )
            sub.writer.write(line)
            return True
        except Exception:
            return False

    def broadcast_ticket_event(self, ticket_id: str, event: str, data: Dict[str, Any]) -> int:
        delivered = 0
        dead: List[Subscriber] = []
        for sub in list(self._subscribers):
            if sub.kind == "ticket" and (sub.ticket_id == ticket_id or sub.ticket_id is None):
                if self.send(sub, event, data):
                    delivered += 1
                else:
                    dead.append(sub)
        for d in dead:
            self.remove(d)
        return delivered

    def publish_claude_channel(self, target: Optional[str], payload: Dict[str, Any]) -> int:
        """Push a wake notification to connected stateless MCP channel bridge(s)."""
        msg_data = {
            "content": format_wake_message(payload),
            "meta": {
                "ticket_id": payload.get("ticket_id"),
                "udid": payload.get("udid"),
                "state": payload.get("state"),
                "device_name": payload.get("device_name"),
                "lease_id": payload.get("lease_id"),
                "fence_token": payload.get("fence_token"),
            },
            "payload": payload,
        }
        delivered = 0
        dead: List[Subscriber] = []
        for sub in list(self._subscribers):
            if sub.kind != "claude_channel":
                continue
            if target and target != "default" and sub.channel and sub.channel != target:
                continue
            if self.send(sub, "claude_channel_wake", msg_data):
                delivered += 1
            else:
                dead.append(sub)
        for d in dead:
            self.remove(d)
        return delivered

    def close_all(self) -> None:
        for sub in list(self._subscribers):
            try:
                sub.writer.close()
            except Exception:
                pass
        self._subscribers.clear()
