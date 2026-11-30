"""Typed domain models for simvalet.

All state records (Device, Ticket, Lease) and probe/wake results use explicit
dataclasses rather than untyped dictionaries. `.to_dict()` produces stable,
credential-free JSON payloads for the Unix socket RPC protocol and CLI output.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional


@dataclass
class Device:
    udid: str
    name: str
    runtime: str
    tags: List[str]
    bundle_id: str
    readiness_rule: str
    enabled: bool = True
    next_fence_token: int = 1
    last_checked_at: Optional[int] = None
    last_ready: bool = False
    last_error: Optional[str] = None
    idle_since: Optional[int] = None
    archived_at: Optional[int] = None
    retry_after: Optional[int] = None
    booted_by_simvalet: bool = False

    def to_dict(self) -> Dict[str, Any]:
        return {
            "udid": self.udid,
            "name": self.name,
            "runtime": self.runtime,
            "tags": list(self.tags),
            "bundle_id": self.bundle_id,
            "readiness_rule": self.readiness_rule,
            "enabled": self.enabled,
            "next_fence_token": self.next_fence_token,
            "last_checked_at": self.last_checked_at,
            "last_ready": self.last_ready,
            "last_error": self.last_error,
            "idle_since": self.idle_since,
            "archived_at": self.archived_at,
            "retry_after": self.retry_after,
            "booted_by_simvalet": self.booted_by_simvalet,
        }


@dataclass
class Ticket:
    id: str
    seq: int
    requested_tags: List[str]
    pinned_udid: Optional[str]
    wait_deadline: Optional[int]
    caller_key: Optional[str]
    requester_label: Optional[str]
    requested_ttl: Optional[int]
    auto_claim: bool
    wake_kind: str
    wake_target: Optional[str]
    result_file: Optional[str]
    state: str
    assigned_udid: Optional[str]
    created_at: int
    ready_at: Optional[int] = None
    claim_deadline: Optional[int] = None
    wake_attempts: int = 0
    wake_delivered: bool = False
    last_wake_at: Optional[int] = None
    last_wake_error: Optional[str] = None
    next_wake_retry_at: Optional[int] = None
    position: int = 0

    def to_dict(self) -> Dict[str, Any]:
        return {
            "id": self.id,
            "seq": self.seq,
            "requested_tags": list(self.requested_tags),
            "pinned_udid": self.pinned_udid,
            "wait_deadline": self.wait_deadline,
            "caller_key": self.caller_key,
            "requester_label": self.requester_label,
            "requested_ttl": self.requested_ttl,
            "auto_claim": self.auto_claim,
            "wake_kind": self.wake_kind,
            "wake_target": self.wake_target,
            "result_file": self.result_file,
            "state": self.state,
            "assigned_udid": self.assigned_udid,
            "created_at": self.created_at,
            "ready_at": self.ready_at,
            "claim_deadline": self.claim_deadline,
            "wake_attempts": self.wake_attempts,
            "wake_delivered": self.wake_delivered,
            "last_wake_at": self.last_wake_at,
            "last_wake_error": self.last_wake_error,
            "next_wake_retry_at": self.next_wake_retry_at,
            "position": self.position,
        }


@dataclass
class Lease:
    id: str
    ticket_id: str
    udid: str
    fence_token: int
    holder_pid: Optional[int]
    caller_key: Optional[str]
    granted_at: int
    expires_at: int
    released_at: Optional[int] = None
    release_reason: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "id": self.id,
            "ticket_id": self.ticket_id,
            "udid": self.udid,
            "fence_token": self.fence_token,
            "holder_pid": self.holder_pid,
            "caller_key": self.caller_key,
            "granted_at": self.granted_at,
            "expires_at": self.expires_at,
            "released_at": self.released_at,
            "release_reason": self.release_reason,
        }


@dataclass
class WakeResult:
    delivered: bool
    adapter: str
    command: Optional[List[str]] = None
    output: str = ""
    error: Optional[str] = None
    fallback_result_file: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "delivered": self.delivered,
            "adapter": self.adapter,
            "command": list(self.command) if self.command is not None else None,
            "output": self.output,
            "error": self.error,
            "fallback_result_file": self.fallback_result_file,
        }


@dataclass
class ReadinessResult:
    tier: str
    udid: str
    rule: str
    ready: bool
    error: Optional[str] = None
    bundle_id: Optional[str] = None
    device_name: Optional[str] = None
    runtime: Optional[str] = None
    state: Optional[str] = None
    bootstatus_ok: Optional[bool] = None
    app_installed: Optional[bool] = None
    data_container_present: Optional[bool] = None
    container_isolation_ok: Optional[bool] = None
    readiness_command: Optional[Dict[str, Any]] = None
    simslim: Optional[Dict[str, Any]] = None
    extra: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        out: Dict[str, Any] = {
            "tier": self.tier,
            "udid": self.udid,
            "rule": self.rule,
            "ready": self.ready,
            "error": self.error,
        }
        optional_fields = (
            ("bundle_id", self.bundle_id),
            ("device_name", self.device_name),
            ("runtime", self.runtime),
            ("state", self.state),
            ("bootstatus_ok", self.bootstatus_ok),
            ("app_installed", self.app_installed),
            ("data_container_present", self.data_container_present),
            ("container_isolation_ok", self.container_isolation_ok),
            ("readiness_command", self.readiness_command),
            ("simslim", self.simslim),
        )
        for key, value in optional_fields:
            if value is not None:
                out[key] = value
        if self.extra:
            out.update(self.extra)
        return out
