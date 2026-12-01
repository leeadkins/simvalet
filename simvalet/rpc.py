"""Structured RPC router for simvaletd.

Replaces a monolithic `if method == ...` chain with a dispatch table of focused
handlers returning credential-free JSON dicts.
"""

from __future__ import annotations

import asyncio
import logging
import os
import shutil
import time
from pathlib import Path
from typing import Any, Awaitable, Callable, Dict, List, Optional, Union

from .config import SimvaletConfig, SimvaletPaths
from .db import SimvaletError, StateDB, canonical_tags
from .event_bus import EventBus
from .models import ReadinessResult
from .preview import PreviewManager
from .scheduler import BootScheduler
from .simctl import SimctlClient, SimctlError, provision_clone
from .simslim import INSTALL_HINT as SIMSLIM_INSTALL_HINT, find_simslim, run_simslim_doctor
from .wake import build_wake_payload, resolve_orca_cli, write_result_file_atomic


RPCHandler = Callable[[Dict[str, Any]], Awaitable[Dict[str, Any]]]


def _readiness_to_dict(raw: Union[ReadinessResult, Dict[str, Any]]) -> Dict[str, Any]:
    if isinstance(raw, ReadinessResult):
        return raw.to_dict()
    return dict(raw)


class RPCRouter:
    def __init__(
        self,
        *,
        paths: SimvaletPaths,
        config: SimvaletConfig,
        db: StateDB,
        simctl: SimctlClient,
        events: EventBus,
        preview: PreviewManager,
        scheduler: BootScheduler,
        online_readiness_fn: Callable[..., Union[ReadinessResult, Dict[str, Any]]],
        offline_readiness_fn: Callable[..., Union[ReadinessResult, Dict[str, Any]]],
        started_at: int,
        request_stop: Callable[[], None],
        logger: logging.Logger,
    ) -> None:
        self.paths = paths
        self.config = config
        self.db = db
        self.simctl = simctl
        self.events = events
        self.preview = preview
        self.scheduler = scheduler
        self._online_readiness_fn = online_readiness_fn
        self._offline_readiness_fn = offline_readiness_fn
        self._started_at = started_at
        self._request_stop = request_stop
        self.logger = logger

        self._routes: Dict[str, RPCHandler] = {
            "ping": self._rpc_ping,
            "shutdown_daemon": self._rpc_shutdown_daemon,
            "join": self._rpc_join,
            "status": self._rpc_status,
            "claim": self._rpc_claim,
            "renew": self._rpc_renew,
            "release": self._rpc_release,
            "cancel": self._rpc_cancel,
            "list": self._rpc_list,
            "preview": self._rpc_preview,
            "pool_add": self._rpc_pool_add,
            "pool_rm": self._rpc_pool_rm,
            "pool_enable": self._rpc_pool_enable,
            "pool_disable": self._rpc_pool_disable,
            "pool_clone": self._rpc_pool_clone,
            "doctor": self._rpc_doctor,
        }

    async def dispatch(self, method: str, params: Dict[str, Any]) -> Dict[str, Any]:
        handler = self._routes.get(method)
        if handler is None:
            raise SimvaletError("ERR_UNKNOWN_METHOD", f"Unknown RPC method: {method}")
        return await handler(params)

    async def _rpc_ping(self, params: Dict[str, Any]) -> Dict[str, Any]:
        include_host = bool(params.get("include_host", False))
        booted_count: Optional[int] = None
        mem_free: Optional[int] = None
        if include_host:
            booted = await asyncio.to_thread(self.simctl.list_booted_udids)
            booted_count = len(booted)
            mem_free = await asyncio.to_thread(self.simctl.get_memory_pressure_free_pct)
        return {
            "running": True,
            "pid": os.getpid(),
            "started_at": self._started_at,
            "uptime_sec": int(time.time()) - self._started_at,
            "home": str(self.paths.home),
            "socket": str(self.paths.socket_path),
            "db": str(self.paths.db_path),
            "schema_version": self.db.schema_version,
            "host_booted_count": booted_count,
            "max_booted_devices": self.config.max_booted_devices,
            "max_concurrent_boots": self.config.max_concurrent_boots,
            "idle_shutdown_policy": self.config.idle_shutdown_policy,
            "max_observed_concurrent_boots": self.scheduler.max_observed_concurrent_boots,
            "memory_pressure_free_pct": mem_free,
            "memory_guard_paused": self.scheduler.last_memory_guard_paused,
            "active_leases": len(self.db.list_leases(active_only=True)),
            "queued_tickets": len(self.db.list_tickets(states=["queued"])),
            "active_previews": self.preview.active_count(),
            "subscribers": self.events.count(),
        }

    async def _rpc_shutdown_daemon(self, params: Dict[str, Any]) -> Dict[str, Any]:
        del params
        self._request_stop()
        return {"stopping": True, "pid": os.getpid()}

    async def _rpc_join(self, params: Dict[str, Any]) -> Dict[str, Any]:
        tags = canonical_tags(params.get("tags") or [])
        pinned_udid = params.get("pinned_udid")
        deadline_sec = params.get("deadline_sec")
        wait_deadline = int(time.time()) + int(deadline_sec) if deadline_sec is not None else None
        ticket = self.db.create_ticket(
            requested_tags=tags,
            pinned_udid=pinned_udid,
            wait_deadline=wait_deadline,
            caller_key=params.get("caller_key"),
            requester_label=params.get("requester_label"),
            requested_ttl=params.get("ttl_sec"),
            auto_claim=bool(params.get("auto_claim", False)),
            wake_kind=str(params.get("wake_kind") or "none"),
            wake_target=params.get("wake_target"),
            result_file=params.get("result_file"),
        )
        self.logger.info(
            "Joined ticket=%s seq=%d tags=%s pin=%s wake=%s",
            ticket.id,
            ticket.seq,
            ticket.requested_tags,
            ticket.pinned_udid,
            ticket.wake_kind,
        )
        self.scheduler.trigger()
        return {
            "ticket_id": ticket.id,
            "seq": ticket.seq,
            "position": ticket.position,
            "state": ticket.state,
            "requested_tags": ticket.requested_tags,
            "pinned_udid": ticket.pinned_udid,
            "wait_deadline": ticket.wait_deadline,
            "caller_key": ticket.caller_key,
            "wake_kind": ticket.wake_kind,
            "wake_target": ticket.wake_target,
            "result_file": ticket.result_file,
            "created_at": ticket.created_at,
        }

    async def _rpc_status(self, params: Dict[str, Any]) -> Dict[str, Any]:
        target_id = str(params["id"])
        if target_id.startswith("lse_"):
            lease = self.db.get_lease(target_id)
            if not lease:
                raise SimvaletError("ERR_LEASE_NOT_FOUND", f"Lease {target_id} not found")
            ticket = self.db.get_ticket(lease.ticket_id)
            device = self.db.get_device(lease.udid, include_archived=True)
            return {
                "kind": "lease",
                "lease": lease.to_dict(),
                "ticket": ticket.to_dict() if ticket else None,
                "device": device.to_dict() if device else None,
            }

        ticket = self.db.get_ticket(target_id)
        if not ticket:
            raise SimvaletError("ERR_TICKET_NOT_FOUND", f"Ticket {target_id} not found")
        lease = self.db.get_lease_by_ticket(ticket.id)
        device = (
            self.db.get_device(ticket.assigned_udid, include_archived=True)
            if ticket.assigned_udid
            else None
        )
        return {
            "kind": "ticket",
            "ticket": ticket.to_dict(),
            "lease": lease.to_dict() if lease else None,
            "device": device.to_dict() if device else None,
        }

    async def _rpc_claim(self, params: Dict[str, Any]) -> Dict[str, Any]:
        ticket_id = str(params["ticket_id"])
        ttl_sec = params.get("ttl_sec")
        holder_pid = params.get("holder_pid")
        ticket, lease, device = self.db.claim_ticket(
            ticket_id,
            ttl_sec=int(ttl_sec) if ttl_sec is not None else None,
            default_ttl_sec=self.config.default_lease_ttl_sec,
            holder_pid=int(holder_pid) if holder_pid is not None else None,
        )
        self.logger.info(
            "Claimed ticket=%s lease=%s udid=%s fence=%d",
            ticket.id,
            lease.id,
            lease.udid,
            lease.fence_token,
        )
        payload = build_wake_payload(ticket=ticket, device=device, lease=lease)
        self.events.broadcast_ticket_event(ticket.id, "ticket_claimed", payload)
        return {
            "lease_id": lease.id,
            "ticket_id": ticket.id,
            "udid": lease.udid,
            "device_name": device.name,
            "runtime": device.runtime,
            "fence_token": lease.fence_token,
            "granted_at": lease.granted_at,
            "expires_at": lease.expires_at,
        }

    async def _rpc_renew(self, params: Dict[str, Any]) -> Dict[str, Any]:
        lease_id = str(params["lease_id"])
        fence_token = int(params["fence_token"])
        ttl_sec = int(params.get("ttl_sec") or self.config.default_lease_ttl_sec)
        lease = self.db.renew_lease(lease_id, fence_token=fence_token, ttl_sec=ttl_sec)
        return {
            "lease_id": lease.id,
            "udid": lease.udid,
            "fence_token": lease.fence_token,
            "expires_at": lease.expires_at,
        }

    async def _rpc_release(self, params: Dict[str, Any]) -> Dict[str, Any]:
        lease_id = str(params["lease_id"])
        fence_token = int(params["fence_token"])
        shutdown_requested = bool(params.get("shutdown", False))
        lease = self.db.release_lease(lease_id, fence_token=fence_token, reason="explicit")
        self.preview.stop_preview(lease_id)
        self.logger.info("Released lease=%s udid=%s fence=%d", lease_id, lease.udid, fence_token)

        did_shutdown = False
        if shutdown_requested:
            try:
                await asyncio.to_thread(self.simctl.shutdown, lease.udid)
                self.db.set_device_idle_since(lease.udid, None)
                self.db.set_device_booted_by_simvalet(lease.udid, False)
                did_shutdown = True
            except Exception as exc:
                self.logger.warning(
                    "Explicit shutdown on release failed for %s: %s", lease.udid, exc
                )

        self.scheduler.trigger()
        return {
            "lease_id": lease.id,
            "ticket_id": lease.ticket_id,
            "udid": lease.udid,
            "released_at": lease.released_at,
            "release_reason": lease.release_reason,
            "shutdown": did_shutdown,
        }

    async def _rpc_cancel(self, params: Dict[str, Any]) -> Dict[str, Any]:
        ticket_id = str(params["ticket_id"])
        ticket = self.db.cancel_ticket(ticket_id)
        payload = build_wake_payload(ticket=ticket)
        self.events.broadcast_ticket_event(ticket.id, "ticket_canceled", payload)
        if ticket.result_file:
            write_result_file_atomic(Path(ticket.result_file).expanduser(), payload)
        self.scheduler.trigger()
        return {"ticket": ticket.to_dict()}

    async def _rpc_list(self, params: Dict[str, Any]) -> Dict[str, Any]:
        include_available = bool(params.get("available", False))
        live_devices = await asyncio.to_thread(self.simctl.list_devices)
        live_by_udid = {d.udid: d for d in live_devices}
        booted_udids = sorted(d.udid for d in live_devices if d.state in ("Booted", "Booting"))
        mem_free = await asyncio.to_thread(self.simctl.get_memory_pressure_free_pct)

        registered = self.db.list_devices()
        registered_udids = {dev.udid for dev in registered}
        pool_devices = []
        for dev in registered:
            live = live_by_udid.get(dev.udid)
            d_dict = dev.to_dict()
            d_dict["sim_state"] = live.state if live else "Missing"
            d_dict["is_available"] = live.is_available if live else False
            pool_devices.append(d_dict)

        result: Dict[str, Any] = {
            "devices": pool_devices,
            "tickets": [t.to_dict() for t in self.db.list_tickets(states=["queued", "preparing", "ready"])],
            "leases": [l.to_dict() for l in self.db.list_leases(active_only=True)],
            "host_booted_count": len(booted_udids),
            "host_booted_udids": booted_udids,
            "max_booted_devices": self.config.max_booted_devices,
            "memory_pressure_free_pct": mem_free,
        }
        if include_available:
            result["available_devices"] = [
                {
                    "udid": d.udid,
                    "name": d.name,
                    "runtime": d.runtime,
                    "state": d.state,
                    "registered": d.udid in registered_udids,
                }
                for d in live_devices
                if d.is_available
            ]
        return result

    async def _rpc_preview(self, params: Dict[str, Any]) -> Dict[str, Any]:
        lease_id = str(params["lease_id"])
        fence_token = int(params["fence_token"])
        lease, _device = self.db.verify_lease_fence(lease_id, fence_token)
        res = await asyncio.to_thread(
            self.preview.start_preview,
            lease_id=lease.id,
            udid=lease.udid,
            via=str(params.get("via") or "serve-sim"),
            remote=bool(params.get("remote", False)),
            port=params.get("port"),
            open_browser=bool(params.get("open", False)),
        )
        self.logger.info(
            "Started preview for lease=%s udid=%s via=%s remote=%s pid=%s",
            lease.id,
            lease.udid,
            res.get("via"),
            res.get("remote"),
            res.get("pid"),
        )
        return res

    async def _rpc_pool_add(self, params: Dict[str, Any]) -> Dict[str, Any]:
        raw_selector = str(params["udid"]).strip()
        tags = canonical_tags(params.get("tags") or [])
        bundle_id = str(params.get("bundle_id") or self.config.default_bundle_id)
        explicit_rule = params.get("readiness_rule")
        if explicit_rule:
            readiness_rule = str(explicit_rule)
        elif params.get("bundle_id"):
            readiness_rule = "app_installed"
        else:
            readiness_rule = self.config.default_readiness_rule
        force = bool(params.get("force", False))

        all_live = await asyncio.to_thread(self.simctl.list_devices)
        available = [d for d in all_live if d.is_available]
        live = next((d for d in available if d.udid == raw_selector), None)
        if live is None:
            by_name = [d for d in available if d.name == raw_selector]
            if len(by_name) == 1:
                live = by_name[0]
            elif len(by_name) > 1:
                matches = [{"udid": d.udid, "name": d.name, "runtime": d.runtime} for d in by_name]
                choices = ", ".join(f"{m['udid']} ({m['runtime'].split('.')[-1]})" for m in matches)
                raise SimvaletError(
                    "ERR_AMBIGUOUS_SIMULATOR",
                    f"Multiple simulators named '{raw_selector}' exist; pass an exact UDID: {choices}",
                    details={"matches": matches},
                )
        if not live:
            raise SimvaletError(
                "ERR_SIMULATOR_NOT_FOUND",
                f"Simulator '{raw_selector}' not found or unavailable (run `simvalet list --available`)",
            )
        udid = live.udid

        probe_fn = self._online_readiness_fn if live.state == "Booted" else self._offline_readiness_fn
        probe = _readiness_to_dict(
            await asyncio.to_thread(
                probe_fn,
                simctl=self.simctl,
                udid=udid,
                bundle_id=bundle_id,
                readiness_rule=readiness_rule,
                readiness_command=self.config.readiness_command,
                simslim_profile=self.config.simslim_profile,
            )
        )

        if not probe.get("ready") and not force:
            raise SimvaletError(
                "ERR_DEVICE_NOT_READY",
                f"Device {udid} failed readiness check: {probe.get('error')}",
                details={"readiness": probe},
            )

        dev = self.db.add_device(
            udid=udid,
            name=live.name,
            runtime=live.runtime,
            tags=tags,
            bundle_id=bundle_id,
            readiness_rule=readiness_rule,
            ready=bool(probe.get("ready")),
            error=probe.get("error"),
        )
        self.scheduler.trigger()
        return {"device": dev.to_dict(), "readiness": probe}

    async def _rpc_pool_rm(self, params: Dict[str, Any]) -> Dict[str, Any]:
        udid = str(params["udid"])
        self.db.remove_device(udid)
        return {"removed": udid}

    async def _rpc_pool_enable(self, params: Dict[str, Any]) -> Dict[str, Any]:
        dev = self.db.set_device_enabled(str(params["udid"]), True)
        self.scheduler.trigger()
        return {"device": dev.to_dict()}

    async def _rpc_pool_disable(self, params: Dict[str, Any]) -> Dict[str, Any]:
        dev = self.db.set_device_enabled(str(params["udid"]), False)
        return {"device": dev.to_dict()}

    async def _rpc_pool_clone(self, params: Dict[str, Any]) -> Dict[str, Any]:
        source_udid = str(params["source_udid"])
        name = str(params["name"])
        bundle_id = str(params.get("bundle_id") or self.config.default_bundle_id)
        readiness_rule = str(params.get("readiness_rule") or self.config.default_readiness_rule)
        register = bool(params.get("register", False))
        tags = canonical_tags(params.get("tags") or [])

        async with self.scheduler.boot_lock:
            try:
                res = await asyncio.to_thread(
                    provision_clone,
                    simctl=self.simctl,
                    source_udid=source_udid,
                    name=name,
                    bundle_id=bundle_id,
                    readiness_rule=readiness_rule,
                    readiness_command=self.config.readiness_command,
                    simslim_profile=self.config.simslim_profile,
                    max_booted_devices=self.config.max_booted_devices,
                )
            except SimctlError as exc:
                raise SimvaletError("ERR_PROVISION_CLONE_FAILED", str(exc)) from exc

        if register:
            dev = self.db.add_device(
                udid=res["udid"],
                name=res["name"],
                runtime=res["runtime"],
                tags=tags,
                bundle_id=bundle_id,
                readiness_rule=readiness_rule,
                ready=True,
                error=None,
            )
            res["registered_device"] = dev.to_dict()
            self.scheduler.trigger()
        return res

    async def _rpc_doctor(self, params: Dict[str, Any]) -> Dict[str, Any]:
        target_udid = params.get("udid")
        live_devices = await asyncio.to_thread(self.simctl.list_devices)
        live_by_udid = {d.udid: d for d in live_devices}
        booted_udids = [d.udid for d in live_devices if d.state in ("Booted", "Booting")]
        mem_free = await asyncio.to_thread(self.simctl.get_memory_pressure_free_pct)

        simslim_bin = find_simslim()
        simslim_global = (
            await asyncio.to_thread(run_simslim_doctor, None, self.config.simslim_profile or None)
            if simslim_bin
            else {"present": False, "ok": True, "skipped": True, "hint": SIMSLIM_INSTALL_HINT}
        )

        devices_to_check: List[Dict[str, Any]] = []
        if target_udid:
            reg = self.db.get_device(target_udid)
            if reg:
                item = reg.to_dict()
                item["registered"] = True
                devices_to_check.append(item)
            else:
                live = live_by_udid.get(target_udid)
                devices_to_check.append(
                    {
                        "udid": target_udid,
                        "name": live.name if live else "Unknown",
                        "runtime": live.runtime if live else "Unknown",
                        "bundle_id": self.config.default_bundle_id,
                        "readiness_rule": self.config.default_readiness_rule,
                        "registered": False,
                    }
                )
        else:
            for dev in self.db.list_devices():
                item = dev.to_dict()
                item["registered"] = True
                devices_to_check.append(item)

        device_reports = []
        for d in devices_to_check:
            udid = d["udid"]
            live = live_by_udid.get(udid)
            probe_fn = (
                self._online_readiness_fn
                if (live and live.state == "Booted")
                else self._offline_readiness_fn
            )
            probe = _readiness_to_dict(
                await asyncio.to_thread(
                    probe_fn,
                    simctl=self.simctl,
                    udid=udid,
                    bundle_id=d["bundle_id"],
                    readiness_rule=d["readiness_rule"],
                    readiness_command=self.config.readiness_command,
                    simslim_profile=self.config.simslim_profile,
                )
            )
            if d.get("registered", True):
                self.db.update_device_readiness(
                    udid,
                    ready=bool(probe.get("ready")),
                    error=probe.get("error"),
                    name=live.name if live else None,
                    runtime=live.runtime if live else None,
                )
            device_reports.append(
                {
                    "udid": udid,
                    "name": live.name if live else d.get("name"),
                    "registered": d.get("registered", True),
                    "sim_state": live.state if live else "Missing",
                    "readiness": probe,
                }
            )

        orca_cli = resolve_orca_cli()
        wake_tools = {
            "orca": orca_cli if os.path.exists(orca_cli) or shutil.which(orca_cli) else None,
            "claude": shutil.which("claude"),
            "codex": shutil.which("codex"),
            "opencode": shutil.which("opencode"),
        }

        all_ready = all(r["readiness"].get("ready") for r in device_reports) if device_reports else True
        return {
            "ok": all_ready,
            "host": {
                "booted_count": len(booted_udids),
                "booted_udids": booted_udids,
                "max_booted_devices": self.config.max_booted_devices,
                "boot_headroom": max(0, self.config.max_booted_devices - len(booted_udids)),
                "memory_pressure_free_pct": mem_free,
                "memory_pressure_min_free_pct": self.config.memory_pressure_min_free_pct,
            },
            "simslim": simslim_global,
            "wake_tools": wake_tools,
            "devices": device_reports,
        }
