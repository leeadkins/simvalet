"""CLI command handlers and daemon IPC client helpers."""

from __future__ import annotations

import argparse
import importlib.util
import json
import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Callable, Dict, Optional

from ..config import SimvaletPaths
from ..launchd import build_launchd_plist
from ..mcp_channel import run_mcp_channel
from ..protocol import SocketProtocolError, send_request, subscribe_events
from ..wake import detect_wake_from_env, parse_wake_spec, write_result_file_atomic
from . import formatters as fmt


class CLIError(Exception):
    def __init__(self, code: str, message: str, details: Optional[Dict[str, Any]] = None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.details = details or {}


def _child_env(paths: SimvaletPaths) -> Dict[str, str]:
    env = os.environ.copy()
    env["SIMVALET_HOME"] = str(paths.home)
    # Only inject repo root into PYTHONPATH when running from a source checkout
    # where `simvalet` is not already installed into sys.executable's site-packages.
    pkg_parent = str(Path(__file__).resolve().parent.parent.parent)
    if importlib.util.find_spec("simvalet") is None or pkg_parent not in sys.path:
        existing_pp = env.get("PYTHONPATH", "")
        if pkg_parent not in existing_pp.split(":"):
            env["PYTHONPATH"] = f"{pkg_parent}:{existing_pp}" if existing_pp else pkg_parent
    return env


def _is_daemon_alive(paths: SimvaletPaths) -> bool:
    if not paths.socket_path.exists():
        return False
    try:
        resp = send_request(paths.socket_path, "ping", {}, timeout=2.0)
        return bool(resp.get("ok"))
    except Exception:
        return False


def _start_daemon_background(paths: SimvaletPaths, wait_sec: float = 5.0) -> Dict[str, Any]:
    if _is_daemon_alive(paths):
        resp = send_request(paths.socket_path, "ping", {}, timeout=2.0)
        return resp["result"]

    paths.ensure_dirs()
    env = _child_env(paths)
    with paths.log_path.open("a", encoding="utf-8") as log_fh:
        subprocess.Popen(
            [sys.executable, "-m", "simvalet.daemon", "--home", str(paths.home)],
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=log_fh,
            stderr=log_fh,
            start_new_session=True,
        )

    deadline = time.monotonic() + wait_sec
    while time.monotonic() < deadline:
        if _is_daemon_alive(paths):
            resp = send_request(paths.socket_path, "ping", {}, timeout=2.0)
            return resp["result"]
        time.sleep(0.1)

    raise RuntimeError(f"simvaletd failed to start within {wait_sec}s; check {paths.log_path}")


def _rpc(
    paths: SimvaletPaths,
    method: str,
    params: Optional[Dict[str, Any]] = None,
    auto_start: bool = True,
    timeout: float = 60.0,
) -> Dict[str, Any]:
    if auto_start and not _is_daemon_alive(paths):
        _start_daemon_background(paths)
    resp = send_request(paths.socket_path, method, params or {}, timeout=timeout)
    if not resp.get("ok"):
        err = resp.get("error") or {"code": "ERR_UNKNOWN", "message": "Unknown error"}
        raise CLIError(
            err.get("code", "ERR_UNKNOWN"),
            err.get("message", "Unknown error"),
            err.get("details"),
        )
    return resp["result"]


def _spawn_detached_waiter(
    paths: SimvaletPaths, ticket_id: str, result_file: str, timeout_sec: Optional[int] = None
) -> int:
    cmd = [
        sys.executable,
        "-m",
        "simvalet.cli",
        "--home",
        str(paths.home),
        "wait",
        ticket_id,
        "--result-file",
        result_file,
        "--json",
    ]
    if timeout_sec:
        cmd.extend(["--timeout", str(timeout_sec)])
    proc = subprocess.Popen(
        cmd,
        env=_child_env(paths),
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
    )
    return proc.pid


def _emit(
    data: Any, as_json: bool, text_formatter: Optional[Callable[[Any], str]] = None
) -> None:
    if as_json:
        print(json.dumps(data, indent=2))
    elif text_formatter is not None:
        print(text_formatter(data))
    else:
        print(json.dumps(data, indent=2))


def cmd_join(args: argparse.Namespace, paths: SimvaletPaths) -> int:
    if args.wake:
        wake_kind, wake_target = parse_wake_spec(args.wake)
    else:
        wake_kind, wake_target = detect_wake_from_env(default_result_file=None)
        if wake_kind == "none" and args.result_file:
            wake_kind, wake_target = ("waiter", args.result_file)

    res = _rpc(
        paths,
        "join",
        {
            "tags": args.tag or [],
            "pinned_udid": args.pin,
            "deadline_sec": args.deadline,
            "caller_key": args.caller,
            "requester_label": args.label,
            "ttl_sec": args.ttl,
            "auto_claim": bool(args.auto_claim),
            "wake_kind": wake_kind,
            "wake_target": wake_target,
            "result_file": args.result_file,
        },
    )

    if args.detach_waiter:
        rf = args.result_file or str(paths.waiters_dir / f"{res['ticket_id']}.json")
        pid = _spawn_detached_waiter(paths, res["ticket_id"], rf, timeout_sec=args.deadline)
        res["detached_waiter_pid"] = pid
        res["result_file"] = rf

    _emit(res, args.json, fmt.format_join)
    return 0


def cmd_status(args: argparse.Namespace, paths: SimvaletPaths) -> int:
    res = _rpc(paths, "status", {"id": args.id})
    _emit(res, args.json, fmt.format_status)
    return 0


def cmd_claim(args: argparse.Namespace, paths: SimvaletPaths) -> int:
    res = _rpc(
        paths,
        "claim",
        {
            "ticket_id": args.ticket_id,
            "ttl_sec": args.ttl,
            "holder_pid": args.pid,  # Strictly opt-in (never misleadingly defaults to subshell ppid)
        },
    )
    _emit(res, args.json, fmt.format_claim)
    return 0


def cmd_renew(args: argparse.Namespace, paths: SimvaletPaths) -> int:
    res = _rpc(
        paths,
        "renew",
        {"lease_id": args.lease_id, "fence_token": args.fence, "ttl_sec": args.ttl},
    )
    _emit(res, args.json, fmt.format_renew)
    return 0


def cmd_release(args: argparse.Namespace, paths: SimvaletPaths) -> int:
    res = _rpc(
        paths,
        "release",
        {"lease_id": args.lease_id, "fence_token": args.fence, "shutdown": bool(args.shutdown)},
    )
    _emit(res, args.json, fmt.format_release)
    return 0


def cmd_cancel(args: argparse.Namespace, paths: SimvaletPaths) -> int:
    res = _rpc(paths, "cancel", {"ticket_id": args.ticket_id})
    _emit(res, args.json, fmt.format_cancel)
    return 0


def cmd_wait(args: argparse.Namespace, paths: SimvaletPaths) -> int:
    if not _is_daemon_alive(paths):
        _start_daemon_background(paths)

    deadline = (time.monotonic() + float(args.timeout)) if args.timeout is not None else None
    while True:
        remaining = None
        if deadline is not None:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                payload = {
                    "code": "ERR_TIMEOUT",
                    "message": f"Timed out waiting for ticket {args.ticket_id}",
                    "ticket_id": args.ticket_id,
                }
                if args.json:
                    print(json.dumps(payload))
                else:
                    print(payload["message"], file=sys.stderr)
                return 124

        try:
            for msg in subscribe_events(
                paths.socket_path,
                {"kind": "ticket", "ticket_id": args.ticket_id},
                timeout=remaining,
            ):
                evt = msg.get("event")
                data = msg.get("data") or {}
                if evt == "error":
                    raise CLIError(data.get("code", "ERR_WAIT"), data.get("message", "Wait error"))
                if evt in ("ticket_ready", "ticket_claimed"):
                    if args.result_file:
                        write_result_file_atomic(Path(args.result_file).expanduser(), data)
                    if args.exit_code_2:
                        print(json.dumps(data), file=sys.stderr)
                        return 2
                    _emit(data, args.json, fmt.format_wait)
                    return 0
                if evt in ("ticket_canceled", "ticket_expired", "ticket_failed", "ticket_released"):
                    if args.result_file:
                        write_result_file_atomic(Path(args.result_file).expanduser(), data)
                    _emit(data, args.json)
                    return 1
        except socket.timeout:
            payload = {
                "code": "ERR_TIMEOUT",
                "message": f"Timed out waiting for ticket {args.ticket_id}",
                "ticket_id": args.ticket_id,
            }
            if args.json:
                print(json.dumps(payload))
            else:
                print(payload["message"], file=sys.stderr)
            return 124
        except (ConnectionRefusedError, FileNotFoundError, SocketProtocolError):
            if deadline is not None and time.monotonic() >= deadline:
                return 124
            time.sleep(0.3)
            if not _is_daemon_alive(paths):
                try:
                    _start_daemon_background(paths)
                except Exception:
                    pass


def cmd_list(args: argparse.Namespace, paths: SimvaletPaths) -> int:
    res = _rpc(paths, "list", {"available": bool(args.available)})
    if args.available:
        out: Any = {
            "available_devices": res.get("available_devices", []),
            "host_booted_count": res["host_booted_count"],
            "max_booted_devices": res["max_booted_devices"],
        }
    elif args.devices:
        out = {
            "devices": res["devices"],
            "host_booted_count": res["host_booted_count"],
            "max_booted_devices": res["max_booted_devices"],
        }
    elif args.queue:
        out = {"tickets": res["tickets"]}
    elif args.leases:
        out = {"leases": res["leases"]}
    else:
        out = res
    _emit(out, args.json, fmt.format_list)
    return 0


def cmd_preview(args: argparse.Namespace, paths: SimvaletPaths) -> int:
    res = _rpc(
        paths,
        "preview",
        {
            "lease_id": args.lease_id,
            "fence_token": args.fence,
            "via": args.via,
            "remote": bool(args.remote),
            "port": args.port,
            "open": bool(args.open),
        },
    )
    _emit(res, args.json, fmt.format_preview)
    return 0


def cmd_pool(args: argparse.Namespace, paths: SimvaletPaths) -> int:
    if args.pool_cmd == "add":
        res = _rpc(
            paths,
            "pool_add",
            {
                "udid": args.udid,
                "tags": args.tag or [],
                "bundle_id": args.bundle_id,
                "readiness_rule": args.readiness,
                "force": bool(args.force),
            },
            timeout=120.0,
        )
        _emit(
            res,
            args.json,
            lambda d: f"Added {d['device']['udid']} ({d['device']['name']}) tags={d['device']['tags']} ready={d['device']['last_ready']}",
        )
        return 0
    if args.pool_cmd == "rm":
        res = _rpc(paths, "pool_rm", {"udid": args.udid})
        _emit(res, args.json, lambda d: f"Removed {d['removed']} from pool")
        return 0
    if args.pool_cmd == "enable":
        res = _rpc(paths, "pool_enable", {"udid": args.udid})
        _emit(res, args.json, lambda d: f"Enabled {d['device']['udid']}")
        return 0
    if args.pool_cmd == "disable":
        res = _rpc(paths, "pool_disable", {"udid": args.udid})
        _emit(res, args.json, lambda d: f"Disabled {d['device']['udid']}")
        return 0
    if args.pool_cmd == "clone":
        res = _rpc(
            paths,
            "pool_clone",
            {
                "source_udid": args.source_udid,
                "name": args.name,
                "tags": args.tag or [],
                "bundle_id": args.bundle_id,
                "readiness_rule": args.readiness,
                "register": bool(args.register),
            },
            timeout=300.0,
        )
        _emit(
            res,
            args.json,
            lambda d: f"Provisioned clone {d['udid']} ({d['name']}) from {d['source_udid']} used_simslim={d['used_simslim']}",
        )
        return 0
    raise CLIError("ERR_USAGE", f"Unknown pool command: {args.pool_cmd}")


def cmd_doctor(args: argparse.Namespace, paths: SimvaletPaths) -> int:
    res = _rpc(paths, "doctor", {"udid": args.udid}, timeout=120.0)
    _emit(res, args.json, fmt.format_doctor)
    return 0 if res.get("ok") else 1


def _stop_daemon(paths: SimvaletPaths) -> Dict[str, Any]:
    if not _is_daemon_alive(paths):
        return {"running": False, "stopped": False}
    res = _rpc(paths, "shutdown_daemon", {}, auto_start=False)
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline and _is_daemon_alive(paths):
        time.sleep(0.1)
    if paths.pid_path.exists():
        try:
            pid = int(paths.pid_path.read_text(encoding="utf-8").strip())
            os.kill(pid, signal.SIGTERM)
        except Exception:
            pass
    res["stopped"] = not _is_daemon_alive(paths)
    return res


def cmd_daemon(args: argparse.Namespace, paths: SimvaletPaths) -> int:
    if args.daemon_cmd == "status":
        if _is_daemon_alive(paths):
            res = send_request(paths.socket_path, "ping", {"include_host": True}, timeout=15.0)[
                "result"
            ]
            _emit(
                res,
                args.json,
                lambda d: f"simvaletd running (pid={d['pid']}, uptime={d['uptime_sec']}s, socket={d['socket']})",
            )
            return 0
        res = {"running": False, "home": str(paths.home), "socket": str(paths.socket_path)}
        _emit(res, args.json, lambda d: f"simvaletd is not running (socket={d['socket']})")
        return 1

    if args.daemon_cmd == "start":
        res = _start_daemon_background(paths)
        _emit(res, args.json, lambda d: f"simvaletd started (pid={d['pid']}, socket={d['socket']})")
        return 0

    if args.daemon_cmd == "stop":
        res = _stop_daemon(paths)
        if not res.get("stopped") and not res.get("running"):
            _emit(res, args.json, lambda _: "simvaletd is not running")
        else:
            _emit(res, args.json, lambda d: f"simvaletd stopped={d['stopped']}")
        return 0

    if args.daemon_cmd == "restart":
        prev = _stop_daemon(paths)
        started = _start_daemon_background(paths)
        started["previous_pid"] = prev.get("pid")
        _emit(
            started,
            args.json,
            lambda d: f"simvaletd restarted (pid={d['pid']}, previous_pid={d.get('previous_pid')}, socket={d['socket']})",
        )
        return 0

    if args.daemon_cmd == "launchd-plist":
        plist_bytes = build_launchd_plist(paths)
        if args.json:
            print(json.dumps({"plist": plist_bytes.decode("utf-8")}, indent=2))
        else:
            sys.stdout.write(plist_bytes.decode("utf-8"))
        return 0

    raise CLIError("ERR_USAGE", f"Unknown daemon command: {args.daemon_cmd}")


def cmd_mcp(args: argparse.Namespace, paths: SimvaletPaths) -> int:
    run_mcp_channel(home=str(paths.home), channel_name=args.channel)
    return 0


COMMAND_HANDLERS = {
    "join": cmd_join,
    "status": cmd_status,
    "claim": cmd_claim,
    "renew": cmd_renew,
    "release": cmd_release,
    "cancel": cmd_cancel,
    "wait": cmd_wait,
    "list": cmd_list,
    "preview": cmd_preview,
    "pool": cmd_pool,
    "doctor": cmd_doctor,
    "daemon": cmd_daemon,
    "mcp": cmd_mcp,
}
