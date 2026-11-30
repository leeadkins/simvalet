"""Idle-aware sweeper loop for simvaletd.

Responsibilities:
- Runs fast SQLite-only expiry checks every `sweeper_interval_sec` (default 2s):
  lease expiry, claim deadline expiry, wait deadline expiry, transient device
  cooldown recovery, and bounded wake retries.
- Avoids spawning `xcrun simctl list devices -j` when the pool is completely
  idle, falling back to a slower `idle_reconcile_interval_sec` (default 60s)
  check instead of polling `simctl` 43,200 times/day.
"""

from __future__ import annotations

import asyncio
import logging
import time
from pathlib import Path

from .config import SimvaletConfig
from .db import StateDB
from .event_bus import EventBus
from .preview import PreviewManager
from .scheduler import BootScheduler
from .simctl import SimctlClient
from .wake import build_wake_payload, write_result_file_atomic


class LeaseSweeper:
    def __init__(
        self,
        *,
        db: StateDB,
        config: SimvaletConfig,
        simctl: SimctlClient,
        events: EventBus,
        preview: PreviewManager,
        scheduler: BootScheduler,
        logger: logging.Logger,
    ) -> None:
        self.db = db
        self.config = config
        self.simctl = simctl
        self.events = events
        self.preview = preview
        self.scheduler = scheduler
        self.logger = logger

        self._last_simctl_poll_mono: float = time.monotonic()
        self.simctl_poll_count: int = 0

    def _should_poll_simctl(self, any_freed: bool) -> bool:
        if any_freed or self.db.has_active_work_or_idle_devices():
            return True
        return (time.monotonic() - self._last_simctl_poll_mono) >= self.config.idle_reconcile_interval_sec

    async def tick(self) -> None:
        reaped = self.db.reap_expired()
        any_freed = False

        for lease in reaped["expired_leases"]:
            any_freed = True
            self.preview.stop_preview(lease.id)
            self.logger.info("Lease %s on %s expired; released", lease.id, lease.udid)
            ticket = self.db.get_ticket(lease.ticket_id)
            if ticket:
                payload = build_wake_payload(ticket=ticket)
                self.events.broadcast_ticket_event(ticket.id, "ticket_expired", payload)
                if ticket.result_file:
                    write_result_file_atomic(Path(ticket.result_file).expanduser(), payload)

        for ticket in reaped["expired_claims"]:
            any_freed = True
            self.logger.info("Ticket %s claim deadline expired", ticket.id)
            payload = build_wake_payload(ticket=ticket)
            self.events.broadcast_ticket_event(ticket.id, "ticket_expired", payload)
            if ticket.result_file:
                write_result_file_atomic(Path(ticket.result_file).expanduser(), payload)

        for ticket in reaped["expired_waits"]:
            self.logger.info("Ticket %s wait deadline expired", ticket.id)
            payload = build_wake_payload(ticket=ticket)
            self.events.broadcast_ticket_event(ticket.id, "ticket_expired", payload)
            if ticket.result_file:
                write_result_file_atomic(Path(ticket.result_file).expanduser(), payload)

        # Self-heal transiently unhealthy devices whose cooldown elapsed
        recovered = self.db.clear_due_device_cooldowns()
        if recovered:
            self.logger.info("Cleared cooldown for %d device(s): %s", len(recovered), recovered)
            any_freed = True

        # Retry undelivered wakes on bounded exponential backoff
        due_wakes = self.db.list_due_wake_retries(max_attempts=self.config.wake_max_attempts)
        for ticket in due_wakes:
            dev = (
                self.db.get_device(ticket.assigned_udid, include_archived=True)
                if ticket.assigned_udid
                else None
            )
            lease = self.db.get_lease_by_ticket(ticket.id)
            await self.scheduler.deliver_wake(ticket, dev, lease)

        # Idle-aware simctl polling: skip shelling out every 2s when nothing is active
        if self._should_poll_simctl(any_freed):
            self._last_simctl_poll_mono = time.monotonic()
            self.simctl_poll_count += 1
            try:
                all_booted = await asyncio.to_thread(self.simctl.list_booted_udids)
                if all_booted:
                    need_slot = (
                        len(all_booted) >= self.config.max_booted_devices
                        and self.db.has_waiting_ticket_needing_boot(all_booted)
                    )
                    freed_udid = await self.scheduler.shutdown_idle_pool_device_if_needed(
                        all_booted, force_for_budget=need_slot
                    )
                    if freed_udid:
                        any_freed = True
            except Exception as exc:
                self.logger.warning("Sweeper simctl check failed: %s", exc)

        if any_freed:
            self.scheduler.trigger()

    async def loop(self, stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            try:
                await asyncio.wait_for(
                    stop_event.wait(), timeout=self.config.sweeper_interval_sec
                )
                break
            except asyncio.TimeoutError:
                pass
            try:
                await self.tick()
            except Exception as exc:
                self.logger.exception("Sweeper tick error: %s", exc)
