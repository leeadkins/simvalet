"""Serialized boot & FIFO assignment scheduler for simvaletd.

Responsibilities:
- Enforces `max_booted_devices` counted across ALL booted simulators on the Mac.
- Enforces serialized boots (`max_concurrent_boots = 1`) via a single asyncio lock.
- Pauses new boots when `memory_pressure_min_free_pct` guard trips.
- Applies bounded cooldown (`retry_after`) on transient boot/readiness errors
  instead of permanently locking out a device.
- Dispatches wake notifications and schedules bounded exponential backoff on
  failed external wake deliveries.
"""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Any, Callable, Dict, List, Optional, Set, Tuple, Union

from .config import SimvaletConfig
from .db import StateDB
from .event_bus import EventBus
from .models import Device, Lease, ReadinessResult, Ticket
from .simctl import SimctlClient
from .wake import (
    WakeDispatcher,
    build_wake_payload,
    is_in_process_adapter,
    next_wake_backoff_sec,
)


def _normalize_readiness(raw: Union[ReadinessResult, Dict[str, Any]]) -> Tuple[bool, Optional[str]]:
    if isinstance(raw, ReadinessResult):
        return raw.ready, raw.error
    return bool(raw.get("ready")), raw.get("error")


class BootScheduler:
    def __init__(
        self,
        *,
        db: StateDB,
        config: SimvaletConfig,
        simctl: SimctlClient,
        events: EventBus,
        wake: WakeDispatcher,
        online_readiness_fn: Callable[..., Union[ReadinessResult, Dict[str, Any]]],
        logger: logging.Logger,
    ) -> None:
        self.db = db
        self.config = config
        self.simctl = simctl
        self.events = events
        self.wake = wake
        self._online_readiness_fn = online_readiness_fn
        self.logger = logger

        self._boot_lock: Optional[asyncio.Lock] = None
        self._schedule_event: Optional[asyncio.Event] = None
        self.last_memory_guard_paused = False
        self._active_boot_count = 0
        self.max_observed_concurrent_boots = 0

    def bind_loop_primitives(self) -> None:
        self._boot_lock = asyncio.Lock()
        self._schedule_event = asyncio.Event()

    @property
    def boot_lock(self) -> asyncio.Lock:
        assert self._boot_lock is not None, "bind_loop_primitives() must be called on the running loop"
        return self._boot_lock

    def trigger(self) -> None:
        if self._schedule_event is not None:
            self._schedule_event.set()

    async def deliver_wake(
        self,
        ticket: Ticket,
        device: Optional[Device],
        lease: Optional[Lease],
    ) -> Dict[str, Any]:
        payload = build_wake_payload(ticket=ticket, device=device, lease=lease)
        self.events.broadcast_ticket_event(ticket.id, f"ticket_{ticket.state}", payload)

        if is_in_process_adapter(ticket.wake_kind):
            res = self.wake.dispatch(ticket=ticket, device=device, lease=lease)
        else:
            res = await asyncio.to_thread(
                self.wake.dispatch, ticket=ticket, device=device, lease=lease
            )

        now = int(time.time())
        attempt_num = ticket.wake_attempts + 1
        next_retry_at: Optional[int] = None
        if not res.delivered and attempt_num < self.config.wake_max_attempts:
            next_retry_at = now + next_wake_backoff_sec(attempt_num)

        self.db.record_wake_result(
            ticket.id,
            delivered=res.delivered,
            error=res.error,
            next_retry_at=next_retry_at,
            now=now,
        )
        self.logger.info(
            "Wake ticket=%s adapter=%s delivered=%s attempt=%d next_retry_at=%s error=%s",
            ticket.id,
            res.adapter,
            res.delivered,
            attempt_num,
            next_retry_at,
            res.error,
        )
        return res.to_dict()

    async def shutdown_idle_pool_device_if_needed(
        self, all_booted: Set[str], force_for_budget: bool = False
    ) -> Optional[str]:
        """Shut down one eligible idle registered pool device per `idle_shutdown_policy`.

        Policies:
        - "owned" (default): only shut down idle devices that simvalet itself booted.
        - "never": never auto-shut down idle devices (explicit `release --shutdown` still works).
        - "all_pool": shut down any idle registered pool device (never unmanaged devices).
        """
        self.db.clear_stale_boot_ownership(all_booted)
        policy = self.config.idle_shutdown_policy
        if policy == "never":
            return None

        now = int(time.time())
        busy = self.db.get_busy_udids()
        pool_devices = self.db.list_devices()

        candidates: List[Tuple[int, str]] = []
        for dev in pool_devices:
            if dev.udid not in all_booted or dev.udid in busy:
                continue
            if policy == "owned" and not dev.booted_by_simvalet:
                continue
            idle_since = dev.idle_since
            if idle_since is None:
                self.db.set_device_idle_since(dev.udid, now)
                idle_since = now
            idle_age = now - int(idle_since)
            if (
                force_for_budget
                or len(all_booted) > self.config.max_booted_devices
                or idle_age >= self.config.idle_shutdown_grace_sec
            ):
                candidates.append((int(idle_since), dev.udid))

        if not candidates:
            return None

        candidates.sort()
        _, target_udid = candidates[0]
        try:
            self.logger.info(
                "Shutting down idle pool device %s (policy=%s, force=%s)",
                target_udid,
                policy,
                force_for_budget,
            )
            await asyncio.to_thread(self.simctl.shutdown, target_udid)
            self.db.set_device_idle_since(target_udid, None)
            self.db.set_device_booted_by_simvalet(target_udid, False)
            return target_udid
        except Exception as exc:
            self.logger.warning("Failed to shut down idle device %s: %s", target_udid, exc)
            return None

    async def _prepare_device(self, device: Device, needs_boot: bool) -> Tuple[bool, Optional[str]]:
        udid = device.udid
        if needs_boot:
            self._active_boot_count += 1
            if self._active_boot_count > self.max_observed_concurrent_boots:
                self.max_observed_concurrent_boots = self._active_boot_count
            try:
                await asyncio.to_thread(self.simctl.boot, udid)
                self.db.set_device_booted_by_simvalet(udid, True)
            except Exception as exc:
                return False, f"boot failed: {exc}"
            finally:
                self._active_boot_count -= 1

        try:
            raw = await asyncio.to_thread(
                self._online_readiness_fn,
                simctl=self.simctl,
                udid=udid,
                bundle_id=device.bundle_id,
                readiness_rule=device.readiness_rule,
                readiness_command=self.config.readiness_command,
                simslim_profile=self.config.simslim_profile,
            )
        except Exception as exc:
            return False, f"online readiness check error: {exc}"

        ok, err = _normalize_readiness(raw)
        if not ok:
            return False, str(err or "online readiness check failed")
        return True, None

    async def run_pass(self, stop_event: asyncio.Event) -> None:
        failed_this_pass: Set[str] = set()
        while not stop_event.is_set():
            try:
                all_booted = await asyncio.to_thread(self.simctl.list_booted_udids)
            except Exception as exc:
                self.logger.warning("Scheduler simctl list failed: %s", exc)
                return

            can_boot_new = len(all_booted) < self.config.max_booted_devices
            self.last_memory_guard_paused = False
            if can_boot_new and self.config.memory_pressure_min_free_pct > 0:
                free_pct = await asyncio.to_thread(self.simctl.get_memory_pressure_free_pct)
                if free_pct is not None and free_pct < self.config.memory_pressure_min_free_pct:
                    can_boot_new = False
                    self.last_memory_guard_paused = True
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
                if (
                    not can_boot_new
                    and not self.last_memory_guard_paused
                    and self.db.has_waiting_ticket_needing_boot(all_booted)
                ):
                    freed = await self.shutdown_idle_pool_device_if_needed(
                        all_booted, force_for_budget=True
                    )
                    if freed:
                        continue
                return

            ticket, device, needs_boot = selected
            self.logger.info(
                "Preparing ticket=%s device=%s needs_boot=%s (host_booted=%d/%d)",
                ticket.id,
                device.udid,
                needs_boot,
                len(all_booted),
                self.config.max_booted_devices,
            )
            self.events.broadcast_ticket_event(
                ticket.id,
                "ticket_preparing",
                build_wake_payload(ticket=ticket, device=device),
            )

            async with self.boot_lock:
                ok, err = await self._prepare_device(device, needs_boot)

            current = self.db.get_ticket(ticket.id)
            if not current or current.state != "preparing":
                self.logger.info(
                    "Ticket %s changed state during preparation; skipping handoff", ticket.id
                )
                self.db.set_device_idle_since(device.udid, int(time.time()))
                continue

            if not ok:
                cooldown_until = int(time.time()) + self.config.device_retry_cooldown_sec
                self.logger.warning(
                    "Readiness/boot failed for %s on ticket %s (cooldown until %d): %s",
                    device.udid,
                    ticket.id,
                    cooldown_until,
                    err,
                )
                self.db.update_device_readiness(
                    device.udid,
                    ready=False,
                    error=err,
                    retry_after=cooldown_until,
                )
                self.db.requeue_preparing_ticket(ticket.id, reason=err)
                failed_this_pass.add(device.udid)
                continue

            self.db.update_device_readiness(device.udid, ready=True, error=None)
            ready_ticket, lease = self.db.mark_ticket_ready(
                ticket.id,
                claim_deadline_sec=self.config.default_claim_deadline_sec,
                default_lease_ttl_sec=self.config.default_lease_ttl_sec,
            )
            await self.deliver_wake(ready_ticket, device, lease)

    async def loop(self, stop_event: asyncio.Event) -> None:
        assert self._schedule_event is not None
        while not stop_event.is_set():
            try:
                await asyncio.wait_for(
                    self._schedule_event.wait(), timeout=self.config.sweeper_interval_sec
                )
            except asyncio.TimeoutError:
                pass
            if stop_event.is_set():
                break
            self._schedule_event.clear()
            try:
                await self.run_pass(stop_event)
            except Exception as exc:
                self.logger.exception("Scheduler pass error: %s", exc)
