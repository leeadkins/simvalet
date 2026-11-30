"""Single-writer local daemon (`simvaletd`) for simvalet.

Responsibilities:
- Owns SQLite WAL state at ~/Library/Application Support/simvalet/state.db
- Serves fast (<1ms) Unix domain socket RPCs and pub-sub subscriptions
- Runs a 2-second sweeper loop to reap expired leases/claims/deadlines and shut
  down idle pool devices when over boot budget or past idle grace
- Runs a serialized boot/readiness worker (`max_concurrent_boots = 1`) honoring
  the global `max_booted_devices` cap across ALL simulators on the Mac
- Reconciles DB state against live `simctl` inventory on startup and retries
  undelivered wakes
- Tracks lease-bound preview child processes in memory and terminates them on
  lease release/expiry (never storing or logging preview auth tokens)
"""

from __future__ import annotations

import argparse
import asyncio
import fcntl
import json
import logging
import os
import shutil
import signal
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

from .config import SimvaletConfig, SimvaletPaths, load_config, resolve_paths
from .db import SimvaletError, StateDB, canonical_tags
from .preview import PreviewManager
from .readiness import check_offline_readiness, check_online_readiness
from .simctl import SimctlClient, SimctlError, provision_clone
from .simslim import INSTALL_HINT as SIMSLIM_INSTALL_HINT, find_simslim, run_simslim_doctor
from .wake import (
    WakeDispatcher,
    build_wake_payload,
    format_wake_message,
    resolve_orca_cli,
    write_result_file_atomic,
)


@dataclass
class Subscriber:
    writer: asyncio.StreamWriter
    kind: str  # "ticket" or "claude_channel"
    ticket_id: Optional[str] = None
    channel: Optional[str] = None


class SimvaletDaemon:
    def __init__(
        self,
        paths: SimvaletPaths,
        config: Optional[SimvaletConfig] = None,
        simctl: Optional[SimctlClient] = None,
        wake_command_runner: Optional[Callable] = None,
        readiness_online_fn: Optional[Callable] = None,
        readiness_offline_fn: Optional[Callable] = None,
    ):
        self.paths = paths
        self.paths.ensure_dirs()
        self.config = config or load_config(paths)
        self.db = StateDB(paths.db_path)
        self.simctl = simctl or SimctlClient()
        self.preview = PreviewManager()
        self._online_readiness_fn = readiness_online_fn or check_online_readiness
        self._offline_readiness_fn = readiness_offline_fn or check_offline_readiness

        self._subscribers: List[Subscriber] = []
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._server: Optional[asyncio.AbstractServer] = None
        self._lock_fh: Optional[Any] = None
        self._schedule_event: Optional[asyncio.Event] = None
        self._stop_event: Optional[asyncio.Event] = None
        self._boot_lock: Optional[asyncio.Lock] = None
        self._started_at = int(time.time())
        self._last_memory_guard_paused = False
        self._active_boot_count = 0
        self._max_observed_concurrent_boots = 0

        self.wake = WakeDispatcher(
            paths=paths,
            command_runner=wake_command_runner,
            channel_publisher=self._publish_claude_channel,
            socket_waiter_count=self._count_ticket_waiters,
        )

        self.logger = logging.getLogger(f"simvaletd.{paths.home}")
        self.logger.setLevel(logging.INFO)
        if not self.logger.handlers:
            fh = logging.FileHandler(str(paths.log_path), encoding="utf-8")
            fh.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
            self.logger.addHandler(fh)

    # --- Pub-Sub Helpers ---

    def _send_to_subscriber(self, sub: Subscriber, event: str, data: Dict[str, Any]) -> bool:
        if sub.writer.is_closing():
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

    def _broadcast_ticket_event(self, ticket_id: str, event: str, data: Dict[str, Any]) -> int:
        delivered = 0
        dead: List[Subscriber] = []
        for sub in list(self._subscribers):
            if sub.kind == "ticket" and (sub.ticket_id == ticket_id or sub.ticket_id is None):
                if self._send_to_subscriber(sub, event, data):
                    delivered += 1
                else:
                    dead.append(sub)
        for d in dead:
            if d in self._subscribers:
                self._subscribers.remove(d)
        return delivered

    def _publish_claude_channel(self, target: Optional[str], payload: Dict[str, Any]) -> int:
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
            if self._send_to_subscriber(sub, "claude_channel_wake", msg_data):
                delivered += 1
            else:
                dead.append(sub)
        for d in dead:
            if d in self._subscribers:
                self._subscribers.remove(d)
        return delivered

    def _count_ticket_waiters(self, ticket_id: str) -> int:
        return sum(
            1
            for s in self._subscribers
            if s.kind == "ticket" and s.ticket_id == ticket_id and not s.writer.is_closing()
        )

    def _trigger_schedule(self) -> None:
        if self._schedule_event is not None:
            self._schedule_event.set()

    def request_stop(self) -> None:
        if self._stop_event is not None:
            self._stop_event.set()
        if self._schedule_event is not None:
            self._schedule_event.set()

    # --- Startup Reconciliation ---

    async def reconcile_startup(self) -> Dict[str, Any]:
        try:
            devices = await asyncio.to_thread(self.simctl.list_devices)
            available_udids = {d.udid for d in devices if d.is_available}
        except Exception as exc:
            self.logger.warning("Startup simctl inventory failed: %s", exc)
            available_udids = set()

        summary = self.db.reconcile_on_startup(available_udids)
        self.logger.info(
            "Startup reconciliation: reset_preparing=%d unhealthy_leases=%d expired_leases=%d undelivered_wakes=%d",
            len(summary["reset_preparing"]),
            len(summary["unhealthy_leases"]),
            len(summary["reaped"]["expired_leases"]),
            len(summary["undelivered_wakes"]),
        )

        # Retry undelivered wakes for ready/claimed tickets surviving restart
        for ticket in summary["undelivered_wakes"]:
            device = self.db.get_device(ticket["assigned_udid"]) if ticket.get("assigned_udid") else None
            lease = self.db.get_lease_by_ticket(ticket["id"])
            await self._deliver_wake(ticket, device, lease)

        self._trigger_schedule()
        return summary

    # --- Wake Delivery ---

    async def _deliver_wake(
        self,
        ticket: Dict[str, Any],
        device: Optional[Dict[str, Any]],
        lease: Optional[Dict[str, Any]],
    ) -> Dict[str, Any]:
        payload = build_wake_payload(ticket=ticket, device=device, lease=lease)
        self._broadcast_ticket_event(ticket["id"], f"ticket_{ticket['state']}", payload)

        # Dispatch wake adapter off the event loop (except claude_channel which touches writers)
        if ticket.get("wake_kind") in ("claude_channel", "claude_hook", "waiter", "none"):
            res = self.wake.dispatch(ticket=ticket, device=device, lease=lease)
        else:
            res = await asyncio.to_thread(
                self.wake.dispatch, ticket=ticket, device=device, lease=lease
            )

        self.db.record_wake_result(
            ticket["id"],
            delivered=res.delivered,
            error=res.error,
        )
        self.logger.info(
            "Wake ticket=%s adapter=%s delivered=%s error=%s",
            ticket["id"],
            res.adapter,
            res.delivered,
            res.error,
        )
        return res.to_dict()

    # --- Serialized Boot & Assignment Scheduler ---

    async def _shutdown_idle_pool_device_if_needed(
        self, all_booted: Set[str], force_for_budget: bool = False
    ) -> Optional[str]:
        """Shut down one idle registered pool device (NEVER unmanaged devices)."""
        now = int(time.time())
        busy = self.db.get_busy_udids()
        pool_devices = self.db.list_devices()

        candidates: List[Tuple[int, str]] = []
        for dev in pool_devices:
            udid = dev["udid"]
            if udid not in all_booted or udid in busy:
                continue
            idle_since = dev.get("idle_since")
            if idle_since is None:
                self.db.set_device_idle_since(udid, now)
                idle_since = now
            idle_age = now - int(idle_since)
            if force_for_budget or len(all_booted) > self.config.max_booted_devices or idle_age >= self.config.idle_shutdown_grace_sec:
                candidates.append((int(idle_since), udid))

        if not candidates:
            return None

        # Shut down the longest-idle pool device first
        candidates.sort()
        _, target_udid = candidates[0]
        try:
            self.logger.info("Shutting down idle pool device %s (force=%s)", target_udid, force_for_budget)
            await asyncio.to_thread(self.simctl.shutdown, target_udid)
            self.db.set_device_idle_since(target_udid, None)
            return target_udid
        except Exception as exc:
            self.logger.warning("Failed to shut down idle device %s: %s", target_udid, exc)
            return None

    async def _scheduler_pass(self) -> None:
        failed_this_pass: Set[str] = set()
        while not self._stop_event.is_set():
            try:
                all_booted = await asyncio.to_thread(self.simctl.list_booted_udids)
            except Exception as exc:
                self.logger.warning("Scheduler simctl list failed: %s", exc)
                return

            can_boot_new = len(all_booted) < self.config.max_booted_devices
            self._last_memory_guard_paused = False
            if can_boot_new and self.config.memory_pressure_min_free_pct > 0:
                free_pct = await asyncio.to_thread(self.simctl.get_memory_pressure_free_pct)
                if free_pct is not None and free_pct < self.config.memory_pressure_min_free_pct:
                    can_boot_new = False
                    self._last_memory_guard_paused = True
                    self.logger.warning(
                        "Memory pressure guard active: free=%d%% < min=%d%%; pausing new boots",
                        free_pct,
                        self.config.memory_pressure_min_free_pct,
                    )

            selected = self.db.select_next_assignment(
                booted_udids=all_booted,
                can_boot_new=can_boot_new,
                exclude_udids=failed_this_pass,
            )

            if selected is None:
                # If blocked only by boot cap and an idle booted POOL device can make room, shut it down
                if (
                    not can_boot_new
                    and not self._last_memory_guard_paused
                    and self.db.has_waiting_ticket_needing_boot(all_booted)
                ):
                    freed = await self._shutdown_idle_pool_device_if_needed(
                        all_booted, force_for_budget=True
                    )
                    if freed:
                        continue
                return

            ticket, device, needs_boot = selected
            udid = device["udid"]
            self.logger.info(
                "Preparing ticket=%s device=%s needs_boot=%s (host_booted=%d/%d)",
                ticket["id"],
                udid,
                needs_boot,
                len(all_booted),
                self.config.max_booted_devices,
            )
            self._broadcast_ticket_event(
                ticket["id"],
                "ticket_preparing",
                build_wake_payload(ticket=ticket, device=device),
            )

            # Strictly serialize boots (`max_concurrent_boots = 1`)
            async with self._boot_lock:
                ok, err = await self._prepare_device(device, needs_boot)

            # Re-read ticket to make sure caller didn't cancel while booting
            current = self.db.get_ticket(ticket["id"])
            if not current or current["state"] != "preparing":
                self.logger.info("Ticket %s changed state during preparation; skipping handoff", ticket["id"])
                self.db.set_device_idle_since(udid, int(time.time()))
                continue

            if not ok:
                self.logger.warning("Readiness/boot failed for %s on ticket %s: %s", udid, ticket["id"], err)
                self.db.update_device_readiness(udid, ready=False, error=err)
                self.db.requeue_preparing_ticket(ticket["id"], reason=err)
                failed_this_pass.add(udid)
                continue

            self.db.update_device_readiness(udid, ready=True, error=None)
            ready_ticket, lease = self.db.mark_ticket_ready(
                ticket["id"],
                claim_deadline_sec=self.config.default_claim_deadline_sec,
                default_lease_ttl_sec=self.config.default_lease_ttl_sec,
            )
            await self._deliver_wake(ready_ticket, device, lease)

    async def _prepare_device(self, device: Dict[str, Any], needs_boot: bool) -> Tuple[bool, Optional[str]]:
        udid = device["udid"]
        if needs_boot:
            self._active_boot_count += 1
            if self._active_boot_count > self._max_observed_concurrent_boots:
                self._max_observed_concurrent_boots = self._active_boot_count
            try:
                await asyncio.to_thread(self.simctl.boot, udid)
            except Exception as exc:
                return False, f"boot failed: {exc}"
            finally:
                self._active_boot_count -= 1

        try:
            readiness = await asyncio.to_thread(
                self._online_readiness_fn,
                simctl=self.simctl,
                udid=udid,
                bundle_id=device["bundle_id"],
                readiness_rule=device["readiness_rule"],
                readiness_command=self.config.readiness_command,
                simslim_profile=self.config.simslim_profile,
            )
        except Exception as exc:
            return False, f"online readiness check error: {exc}"

        if not readiness.get("ready"):
            return False, str(readiness.get("error") or "online readiness check failed")
        return True, None

    async def _scheduler_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                await asyncio.wait_for(self._schedule_event.wait(), timeout=self.config.sweeper_interval_sec)
            except asyncio.TimeoutError:
                pass
            if self._stop_event.is_set():
                break
            self._schedule_event.clear()
            try:
                await self._scheduler_pass()
            except Exception as exc:
                self.logger.exception("Scheduler pass error: %s", exc)

    # --- 2-Second Sweeper Loop ---

    async def _sweeper_once(self) -> None:
        reaped = self.db.reap_expired()
        any_freed = False

        for lease in reaped["expired_leases"]:
            any_freed = True
            self.preview.stop_preview(lease["id"])
            self.logger.info("Lease %s on %s expired; released", lease["id"], lease["udid"])
            t = self.db.get_ticket(lease["ticket_id"])
            if t:
                payload = build_wake_payload(ticket=t)
                self._broadcast_ticket_event(t["id"], "ticket_expired", payload)
                if t.get("result_file"):
                    write_result_file_atomic(Path(t["result_file"]).expanduser(), payload)

        for t in reaped["expired_claims"]:
            any_freed = True
            self.logger.info("Ticket %s claim deadline expired", t["id"])
            payload = build_wake_payload(ticket=t)
            self._broadcast_ticket_event(t["id"], "ticket_expired", payload)
            if t.get("result_file"):
                write_result_file_atomic(Path(t["result_file"]).expanduser(), payload)

        for t in reaped["expired_waits"]:
            self.logger.info("Ticket %s wait deadline expired", t["id"])
            payload = build_wake_payload(ticket=t)
            self._broadcast_ticket_event(t["id"], "ticket_expired", payload)
            if t.get("result_file"):
                write_result_file_atomic(Path(t["result_file"]).expanduser(), payload)

        # Idle shutdown / boot-budget enforcement for idle POOL devices only
        try:
            all_booted = await asyncio.to_thread(self.simctl.list_booted_udids)
            if all_booted:
                # Only shut down if over budget, idle grace expired, or needed for another waiter
                need_slot = (
                    len(all_booted) >= self.config.max_booted_devices
                    and self.db.has_waiting_ticket_needing_boot(all_booted)
                )
                freed_udid = await self._shutdown_idle_pool_device_if_needed(
                    all_booted, force_for_budget=need_slot
                )
                if freed_udid:
                    any_freed = True
        except Exception as exc:
            self.logger.warning("Sweeper simctl check failed: %s", exc)

        if any_freed:
            self._trigger_schedule()

    async def _sweeper_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                await asyncio.wait_for(
                    self._stop_event.wait(), timeout=self.config.sweeper_interval_sec
                )
                break
            except asyncio.TimeoutError:
                pass
            try:
                await self._sweeper_once()
            except Exception as exc:
                self.logger.exception("Sweeper tick error: %s", exc)

    # --- RPC Dispatch ---

    async def handle_rpc(self, method: str, params: Dict[str, Any]) -> Dict[str, Any]:
        if method == "ping":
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
                "host_booted_count": booted_count,
                "max_booted_devices": self.config.max_booted_devices,
                "max_concurrent_boots": self.config.max_concurrent_boots,
                "max_observed_concurrent_boots": self._max_observed_concurrent_boots,
                "memory_pressure_free_pct": mem_free,
                "memory_guard_paused": self._last_memory_guard_paused,
                "active_leases": len(self.db.list_leases(active_only=True)),
                "queued_tickets": len(self.db.list_tickets(states=["queued"])),
                "active_previews": self.preview.active_count(),
                "subscribers": len(self._subscribers),
            }

        if method == "shutdown_daemon":
            self._stop_event.set()
            self._schedule_event.set()
            return {"stopping": True, "pid": os.getpid()}

        if method == "join":
            tags = canonical_tags(params.get("tags") or [])
            pinned_udid = params.get("pinned_udid")
            deadline_sec = params.get("deadline_sec")
            wait_deadline = (
                int(time.time()) + int(deadline_sec)
                if deadline_sec is not None
                else None
            )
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
                ticket["id"],
                ticket["seq"],
                ticket["requested_tags"],
                ticket["pinned_udid"],
                ticket["wake_kind"],
            )
            self._trigger_schedule()
            return {
                "ticket_id": ticket["id"],
                "seq": ticket["seq"],
                "position": ticket["position"],
                "state": ticket["state"],
                "requested_tags": ticket["requested_tags"],
                "pinned_udid": ticket["pinned_udid"],
                "wait_deadline": ticket["wait_deadline"],
                "caller_key": ticket["caller_key"],
                "wake_kind": ticket["wake_kind"],
                "wake_target": ticket["wake_target"],
                "result_file": ticket["result_file"],
                "created_at": ticket["created_at"],
            }

        if method == "status":
            target_id = str(params["id"])
            if target_id.startswith("lse_"):
                lease = self.db.get_lease(target_id)
                if not lease:
                    raise SimvaletError("ERR_LEASE_NOT_FOUND", f"Lease {target_id} not found")
                ticket = self.db.get_ticket(lease["ticket_id"])
                device = self.db.get_device(lease["udid"])
                return {"kind": "lease", "lease": lease, "ticket": ticket, "device": device}

            ticket = self.db.get_ticket(target_id)
            if not ticket:
                raise SimvaletError("ERR_TICKET_NOT_FOUND", f"Ticket {target_id} not found")
            lease = self.db.get_lease_by_ticket(ticket["id"])
            device = self.db.get_device(ticket["assigned_udid"]) if ticket.get("assigned_udid") else None
            return {"kind": "ticket", "ticket": ticket, "lease": lease, "device": device}

        if method == "claim":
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
                ticket["id"],
                lease["id"],
                lease["udid"],
                lease["fence_token"],
            )
            payload = build_wake_payload(ticket=ticket, device=device, lease=lease)
            self._broadcast_ticket_event(ticket["id"], "ticket_claimed", payload)
            return {
                "lease_id": lease["id"],
                "ticket_id": ticket["id"],
                "udid": lease["udid"],
                "device_name": device["name"],
                "runtime": device["runtime"],
                "fence_token": lease["fence_token"],
                "granted_at": lease["granted_at"],
                "expires_at": lease["expires_at"],
            }

        if method == "renew":
            lease_id = str(params["lease_id"])
            fence_token = int(params["fence_token"])
            ttl_sec = int(params.get("ttl_sec") or self.config.default_lease_ttl_sec)
            lease = self.db.renew_lease(lease_id, fence_token=fence_token, ttl_sec=ttl_sec)
            return {
                "lease_id": lease["id"],
                "udid": lease["udid"],
                "fence_token": lease["fence_token"],
                "expires_at": lease["expires_at"],
            }

        if method == "release":
            lease_id = str(params["lease_id"])
            fence_token = int(params["fence_token"])
            shutdown_requested = bool(params.get("shutdown", False))
            lease = self.db.release_lease(lease_id, fence_token=fence_token, reason="explicit")
            self.preview.stop_preview(lease_id)
            self.logger.info("Released lease=%s udid=%s fence=%d", lease_id, lease["udid"], fence_token)

            did_shutdown = False
            if shutdown_requested:
                try:
                    await asyncio.to_thread(self.simctl.shutdown, lease["udid"])
                    self.db.set_device_idle_since(lease["udid"], None)
                    did_shutdown = True
                except Exception as exc:
                    self.logger.warning("Explicit shutdown on release failed for %s: %s", lease["udid"], exc)

            # Immediately wake scheduler for warm handoff to next FIFO matching waiter
            self._trigger_schedule()
            return {
                "lease_id": lease["id"],
                "ticket_id": lease["ticket_id"],
                "udid": lease["udid"],
                "released_at": lease["released_at"],
                "release_reason": lease["release_reason"],
                "shutdown": did_shutdown,
            }

        if method == "cancel":
            ticket_id = str(params["ticket_id"])
            ticket = self.db.cancel_ticket(ticket_id)
            payload = build_wake_payload(ticket=ticket)
            self._broadcast_ticket_event(ticket["id"], "ticket_canceled", payload)
            if ticket.get("result_file"):
                write_result_file_atomic(Path(ticket["result_file"]).expanduser(), payload)
            self._trigger_schedule()
            return {"ticket": ticket}

        if method == "list":
            live_devices = await asyncio.to_thread(self.simctl.list_devices)
            live_by_udid = {d.udid: d for d in live_devices}
            booted_udids = sorted(d.udid for d in live_devices if d.state in ("Booted", "Booting"))
            mem_free = await asyncio.to_thread(self.simctl.get_memory_pressure_free_pct)

            pool_devices = []
            for d in self.db.list_devices():
                live = live_by_udid.get(d["udid"])
                d_copy = dict(d)
                d_copy["sim_state"] = live.state if live else "Missing"
                d_copy["is_available"] = live.is_available if live else False
                pool_devices.append(d_copy)

            return {
                "devices": pool_devices,
                "tickets": self.db.list_tickets(states=["queued", "preparing", "ready"]),
                "leases": self.db.list_leases(active_only=True),
                "host_booted_count": len(booted_udids),
                "host_booted_udids": booted_udids,
                "max_booted_devices": self.config.max_booted_devices,
                "memory_pressure_free_pct": mem_free,
            }

        if method == "preview":
            lease_id = str(params["lease_id"])
            fence_token = int(params["fence_token"])
            lease, _device = self.db.verify_lease_fence(lease_id, fence_token)
            # Launch preview; token (if serve-sim) is returned directly & never logged/stored
            res = await asyncio.to_thread(
                self.preview.start_preview,
                lease_id=lease["id"],
                udid=lease["udid"],
                via=str(params.get("via") or "serve-sim"),
                remote=bool(params.get("remote", False)),
                port=params.get("port"),
                open_browser=bool(params.get("open", False)),
            )
            self.logger.info(
                "Started preview for lease=%s udid=%s via=%s remote=%s pid=%s",
                lease["id"],
                lease["udid"],
                res.get("via"),
                res.get("remote"),
                res.get("pid"),
            )
            return res

        if method == "pool_add":
            udid = str(params["udid"])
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

            live = await asyncio.to_thread(self.simctl.get_device, udid)
            if not live or not live.is_available:
                raise SimvaletError("ERR_SIMULATOR_NOT_FOUND", f"Simulator {udid} not found or unavailable")

            if live.state == "Booted":
                probe = await asyncio.to_thread(
                    self._online_readiness_fn,
                    simctl=self.simctl,
                    udid=udid,
                    bundle_id=bundle_id,
                    readiness_rule=readiness_rule,
                    readiness_command=self.config.readiness_command,
                    simslim_profile=self.config.simslim_profile,
                )
            else:
                probe = await asyncio.to_thread(
                    self._offline_readiness_fn,
                    simctl=self.simctl,
                    udid=udid,
                    bundle_id=bundle_id,
                    readiness_rule=readiness_rule,
                    readiness_command=self.config.readiness_command,
                    simslim_profile=self.config.simslim_profile,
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
            self._trigger_schedule()
            return {"device": dev, "readiness": probe}

        if method == "pool_rm":
            udid = str(params["udid"])
            self.db.remove_device(udid)
            return {"removed": udid}

        if method == "pool_enable":
            dev = self.db.set_device_enabled(str(params["udid"]), True)
            self._trigger_schedule()
            return {"device": dev}

        if method == "pool_disable":
            dev = self.db.set_device_enabled(str(params["udid"]), False)
            return {"device": dev}

        if method == "pool_clone":
            source_udid = str(params["source_udid"])
            name = str(params["name"])
            bundle_id = str(params.get("bundle_id") or self.config.default_bundle_id)
            readiness_rule = str(params.get("readiness_rule") or self.config.default_readiness_rule)
            register = bool(params.get("register", False))
            tags = canonical_tags(params.get("tags") or [])

            async with self._boot_lock:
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
                    raise SimvaletError("ERR_PROVISION_CLONE_FAILED", str(exc))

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
                res["registered_device"] = dev
                self._trigger_schedule()
            return res

        if method == "doctor":
            target_udid = params.get("udid")
            live_devices = await asyncio.to_thread(self.simctl.list_devices)
            live_by_udid = {d.udid: d for d in live_devices}
            booted_udids = [d.udid for d in live_devices if d.state in ("Booted", "Booting")]
            mem_free = await asyncio.to_thread(self.simctl.get_memory_pressure_free_pct)

            simslim_bin = find_simslim()
            simslim_global = (
                await asyncio.to_thread(
                    run_simslim_doctor,
                    None,
                    self.config.simslim_profile or None,
                )
                if simslim_bin
                else {
                    "present": False,
                    "ok": True,
                    "skipped": True,
                    "hint": SIMSLIM_INSTALL_HINT,
                }
            )

            devices_to_check: List[Dict[str, Any]] = []
            if target_udid:
                reg = self.db.get_device(target_udid)
                if reg:
                    devices_to_check.append(reg)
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
                for d in self.db.list_devices():
                    item = dict(d)
                    item["registered"] = True
                    devices_to_check.append(item)

            device_reports = []
            for d in devices_to_check:
                udid = d["udid"]
                live = live_by_udid.get(udid)
                if live and live.state == "Booted":
                    probe = await asyncio.to_thread(
                        self._online_readiness_fn,
                        simctl=self.simctl,
                        udid=udid,
                        bundle_id=d["bundle_id"],
                        readiness_rule=d["readiness_rule"],
                        readiness_command=self.config.readiness_command,
                        simslim_profile=self.config.simslim_profile,
                    )
                else:
                    probe = await asyncio.to_thread(
                        self._offline_readiness_fn,
                        simctl=self.simctl,
                        udid=udid,
                        bundle_id=d["bundle_id"],
                        readiness_rule=d["readiness_rule"],
                        readiness_command=self.config.readiness_command,
                        simslim_profile=self.config.simslim_profile,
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

            wake_tools = {
                "orca": resolve_orca_cli() if os.path.exists(resolve_orca_cli()) or shutil.which(resolve_orca_cli()) else None,
                "claude": shutil.which("claude"),
                "codex": shutil.which("codex"),
                "opencode": shutil.which("opencode"),
                "serve-sim": shutil.which("serve-sim") or shutil.which("npx"),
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

        raise SimvaletError("ERR_UNKNOWN_METHOD", f"Unknown RPC method: {method}")

    # --- Unix Domain Socket Server ---

    async def _handle_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        sub: Optional[Subscriber] = None
        try:
            line = await reader.readline()
            if not line:
                return
            req = json.loads(line.decode("utf-8"))
            req_id = req.get("id")
            method = req.get("method")
            params = req.get("params") or {}

            if method == "subscribe":
                kind = str(params.get("kind") or "ticket")
                ticket_id = params.get("ticket_id")
                channel = params.get("channel")
                sub = Subscriber(
                    writer=writer,
                    kind=kind,
                    ticket_id=ticket_id,
                    channel=channel,
                )
                self._subscribers.append(sub)
                # Ack subscription
                self._send_to_subscriber(sub, "subscribed", {"kind": kind, "ticket_id": ticket_id, "channel": channel})
                await writer.drain()

                # If subscribing to a ticket already in a ready/claimed/terminal state, emit immediately
                if kind == "ticket" and ticket_id:
                    t = self.db.get_ticket(ticket_id)
                    if not t:
                        self._send_to_subscriber(
                            sub,
                            "error",
                            {"code": "ERR_TICKET_NOT_FOUND", "message": f"Ticket {ticket_id} not found"},
                        )
                        await writer.drain()
                        return
                    if t["state"] in ("ready", "claimed", "released", "expired", "canceled", "failed"):
                        dev = self.db.get_device(t["assigned_udid"]) if t.get("assigned_udid") else None
                        lease = self.db.get_lease_by_ticket(t["id"])
                        payload = build_wake_payload(ticket=t, device=dev, lease=lease)
                        self._send_to_subscriber(sub, f"ticket_{t['state']}", payload)
                        await writer.drain()

                # Keep stream open until client disconnects or daemon stops
                while not self._stop_event.is_set():
                    try:
                        chunk = await asyncio.wait_for(reader.readline(), timeout=1.0)
                        if not chunk:
                            break
                    except asyncio.TimeoutError:
                        await writer.drain()
                return

            try:
                result = await self.handle_rpc(str(method), params)
                resp = {"id": req_id, "ok": True, "result": result}
            except SimvaletError as exc:
                resp = {"id": req_id, "ok": False, "error": exc.to_dict()}
            except Exception as exc:
                self.logger.exception("RPC %s unhandled error: %s", method, exc)
                resp = {
                    "id": req_id,
                    "ok": False,
                    "error": {"code": "ERR_INTERNAL", "message": str(exc)},
                }

            writer.write(json.dumps(resp, separators=(",", ":")).encode("utf-8") + b"\n")
            await writer.drain()
        except Exception:
            pass
        finally:
            if sub is not None and sub in self._subscribers:
                self._subscribers.remove(sub)
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass

    async def start(self) -> None:
        self._loop = asyncio.get_running_loop()
        self._schedule_event = asyncio.Event()
        self._stop_event = asyncio.Event()
        self._boot_lock = asyncio.Lock()

        # Single-instance kernel lock prevents two simvaletd daemons racing on the same socket/DB
        lock_path = self.paths.home / "simvaletd.lock"
        self._lock_fh = lock_path.open("a+", encoding="utf-8")
        try:
            fcntl.flock(self._lock_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            self._lock_fh.close()
            self._lock_fh = None
            self.db.close()
            raise RuntimeError(f"Another simvaletd instance is already running for {self.paths.home}")

        if self.paths.socket_path.exists():
            try:
                self.paths.socket_path.unlink()
            except OSError:
                pass

        self._server = await asyncio.start_unix_server(
            self._handle_client, path=str(self.paths.socket_path)
        )
        os.chmod(str(self.paths.socket_path), 0o600)
        self.paths.pid_path.write_text(f"{os.getpid()}\n", encoding="utf-8")
        self.logger.info("simvaletd started pid=%d socket=%s", os.getpid(), self.paths.socket_path)

        await self.reconcile_startup()

        sweeper_task = asyncio.create_task(self._sweeper_loop())
        scheduler_task = asyncio.create_task(self._scheduler_loop())

        try:
            await self._stop_event.wait()
        finally:
            sweeper_task.cancel()
            scheduler_task.cancel()
            for task in (sweeper_task, scheduler_task):
                try:
                    await task
                except asyncio.CancelledError:
                    pass
            await self.cleanup()

    async def cleanup(self) -> None:
        self.preview.stop_all()
        for sub in list(self._subscribers):
            try:
                sub.writer.close()
            except Exception:
                pass
        self._subscribers.clear()
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None
        if self.paths.socket_path.exists():
            try:
                self.paths.socket_path.unlink()
            except OSError:
                pass
        if self.paths.pid_path.exists():
            try:
                self.paths.pid_path.unlink()
            except OSError:
                pass
        self.db.close()
        if self._lock_fh is not None:
            try:
                fcntl.flock(self._lock_fh.fileno(), fcntl.LOCK_UN)
                self._lock_fh.close()
            except Exception:
                pass
            self._lock_fh = None
        self.logger.info("simvaletd stopped cleanly")


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(prog="simvaletd", description="simvalet local simulator broker daemon")
    parser.add_argument("--home", help="Override simvalet state directory (default: ~/Library/Application Support/simvalet)")
    args = parser.parse_args(argv)

    paths = resolve_paths(args.home)
    daemon = SimvaletDaemon(paths=paths)

    async def _run() -> None:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            try:
                loop.add_signal_handler(sig, daemon.request_stop)
            except NotImplementedError:
                pass
        await daemon.start()

    try:
        asyncio.run(_run())
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
