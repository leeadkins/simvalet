"""Single-writer local daemon (`simvaletd`) coordinator.

Wires together `StateDB`, `EventBus`, `BootScheduler`, `LeaseSweeper`,
`RPCRouter`, and `PreviewManager` over a kernel-locked (`flock`) Unix domain
socket with a 1 MiB line framing limit.
"""

from __future__ import annotations

import argparse
import asyncio
import fcntl
import json
import logging
from logging.handlers import RotatingFileHandler
import os
import signal
import sys
import time
from typing import Any, Callable, Dict, List, Optional, Union

from .config import SimvaletConfig, SimvaletPaths, load_config, resolve_paths
from .db import SimvaletError, StateDB
from .event_bus import EventBus, Subscriber
from .models import ReadinessResult
from .preview import PreviewManager
from .protocol import SOCKET_LINE_LIMIT
from .readiness import check_offline_readiness, check_online_readiness
from .rpc import RPCRouter
from .scheduler import BootScheduler
from .simctl import SimctlClient
from .sweeper import LeaseSweeper
from .wake import WakeDispatcher, build_wake_payload


class SimvaletDaemon:
    def __init__(
        self,
        paths: SimvaletPaths,
        config: Optional[SimvaletConfig] = None,
        simctl: Optional[SimctlClient] = None,
        wake_command_runner: Optional[Callable[..., Any]] = None,
        readiness_online_fn: Optional[Callable[..., Union[ReadinessResult, Dict[str, Any]]]] = None,
        readiness_offline_fn: Optional[Callable[..., Union[ReadinessResult, Dict[str, Any]]]] = None,
        preview_manager: Optional[PreviewManager] = None,
    ):
        self.paths = paths
        self.paths.ensure_dirs()
        self.config = config or load_config(paths)
        self.db = StateDB(paths.db_path)
        self.simctl = simctl or SimctlClient()
        self.preview = preview_manager or PreviewManager()
        self.events = EventBus()

        self._server: Optional[asyncio.AbstractServer] = None
        self._lock_fh: Optional[Any] = None
        self._stop_event: Optional[asyncio.Event] = None
        self._started_at = int(time.time())

        self.logger = logging.getLogger(f"simvaletd.{paths.home}")
        self.logger.setLevel(logging.INFO)
        if not self.logger.handlers:
            fh = RotatingFileHandler(
                str(paths.log_path),
                maxBytes=2_000_000,
                backupCount=3,
                encoding="utf-8",
            )
            fh.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
            self.logger.addHandler(fh)

        self.wake = WakeDispatcher(
            paths=paths,
            command_runner=wake_command_runner,
            channel_publisher=self.events.publish_claude_channel,
            socket_waiter_count=self.events.count_ticket_waiters,
        )

        online_fn = readiness_online_fn or check_online_readiness
        offline_fn = readiness_offline_fn or check_offline_readiness

        self.scheduler = BootScheduler(
            db=self.db,
            config=self.config,
            simctl=self.simctl,
            events=self.events,
            wake=self.wake,
            online_readiness_fn=online_fn,
            logger=self.logger,
        )
        self.sweeper = LeaseSweeper(
            db=self.db,
            config=self.config,
            simctl=self.simctl,
            events=self.events,
            preview=self.preview,
            scheduler=self.scheduler,
            logger=self.logger,
        )
        self.rpc = RPCRouter(
            paths=self.paths,
            config=self.config,
            db=self.db,
            simctl=self.simctl,
            events=self.events,
            preview=self.preview,
            scheduler=self.scheduler,
            online_readiness_fn=online_fn,
            offline_readiness_fn=offline_fn,
            started_at=self._started_at,
            request_stop=self.request_stop,
            logger=self.logger,
        )

    @property
    def _max_observed_concurrent_boots(self) -> int:
        return self.scheduler.max_observed_concurrent_boots

    def request_stop(self) -> None:
        if self._stop_event is not None:
            self._stop_event.set()
        self.scheduler.trigger()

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

        for ticket in summary["undelivered_wakes"]:
            dev = (
                self.db.get_device(ticket.assigned_udid, include_archived=True)
                if ticket.assigned_udid
                else None
            )
            lease = self.db.get_lease_by_ticket(ticket.id)
            await self.scheduler.deliver_wake(ticket, dev, lease)

        self.scheduler.trigger()
        return summary

    async def _handle_subscription(
        self,
        params: Dict[str, Any],
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        kind = str(params.get("kind") or "ticket")
        ticket_id = params.get("ticket_id")
        channel = params.get("channel")
        sub = Subscriber(writer=writer, kind=kind, ticket_id=ticket_id, channel=channel)
        self.events.add(sub)
        try:
            self.events.send(
                sub, "subscribed", {"kind": kind, "ticket_id": ticket_id, "channel": channel}
            )
            await writer.drain()

            if kind == "ticket" and ticket_id:
                ticket = self.db.get_ticket(str(ticket_id))
                if not ticket:
                    self.events.send(
                        sub,
                        "error",
                        {"code": "ERR_TICKET_NOT_FOUND", "message": f"Ticket {ticket_id} not found"},
                    )
                    await writer.drain()
                    return
                if ticket.state in ("ready", "claimed", "released", "expired", "canceled", "failed"):
                    dev = (
                        self.db.get_device(ticket.assigned_udid, include_archived=True)
                        if ticket.assigned_udid
                        else None
                    )
                    lease = self.db.get_lease_by_ticket(ticket.id)
                    payload = build_wake_payload(ticket=ticket, device=dev, lease=lease)
                    self.events.send(sub, f"ticket_{ticket.state}", payload)
                    await writer.drain()

            assert self._stop_event is not None
            while not self._stop_event.is_set() and not writer.is_closing():
                try:
                    chunk = await asyncio.wait_for(reader.readline(), timeout=1.0)
                    if not chunk:
                        break
                except asyncio.TimeoutError:
                    await writer.drain()
        finally:
            self.events.remove(sub)

    async def _handle_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        try:
            line = await reader.readline()
            if not line:
                return
            req = json.loads(line.decode("utf-8"))
            req_id = req.get("id")
            method = str(req.get("method") or "")
            params = req.get("params") or {}

            if method == "subscribe":
                await self._handle_subscription(params, reader, writer)
                return

            try:
                result = await self.rpc.dispatch(method, params)
                resp: Dict[str, Any] = {"id": req_id, "ok": True, "result": result}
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
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass

    async def start(self) -> None:
        self._stop_event = asyncio.Event()
        self.scheduler.bind_loop_primitives()

        self._lock_fh = self.paths.lock_path.open("a+", encoding="utf-8")
        try:
            fcntl.flock(self._lock_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            self._lock_fh.close()
            self._lock_fh = None
            self.db.close()
            raise RuntimeError(
                f"Another simvaletd instance is already running for {self.paths.home}"
            ) from exc

        if self.paths.socket_path.exists():
            try:
                self.paths.socket_path.unlink()
            except OSError:
                pass

        self._server = await asyncio.start_unix_server(
            self._handle_client,
            path=str(self.paths.socket_path),
            limit=SOCKET_LINE_LIMIT,
        )
        os.chmod(str(self.paths.socket_path), 0o600)
        self.paths.pid_path.write_text(f"{os.getpid()}\n", encoding="utf-8")
        self.logger.info("simvaletd started pid=%d socket=%s", os.getpid(), self.paths.socket_path)

        await self.reconcile_startup()

        sweeper_task = asyncio.create_task(self.sweeper.loop(self._stop_event))
        scheduler_task = asyncio.create_task(self.scheduler.loop(self._stop_event))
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
        self.events.close_all()
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None
        for p in (self.paths.socket_path, self.paths.pid_path):
            if p.exists():
                try:
                    p.unlink()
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
    parser = argparse.ArgumentParser(
        prog="simvaletd", description="simvalet local simulator broker daemon"
    )
    parser.add_argument(
        "--home",
        help="Override simvalet state directory (default: ~/Library/Application Support/simvalet)",
    )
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
