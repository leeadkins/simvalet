"""Thin CLI client (`simvalet`) for the local simulator broker daemon (`simvaletd`).

Zero repo/worktree integration: simvalet never reads git state, never modifies
any repository, never touches unmanaged simulators, and never stores credentials.
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

from . import __version__
from .config import SimvaletPaths, resolve_paths
from .launchd import build_launchd_plist
from .mcp_channel import run_mcp_channel
from .protocol import SocketProtocolError, send_request, subscribe_events
from .wake import detect_wake_from_env, parse_wake_spec, write_result_file_atomic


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
    repo_root = str(Path(__file__).resolve().parent.parent)
    env = os.environ.copy()
    existing_pp = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = f"{repo_root}:{existing_pp}" if existing_pp else repo_root
    env["SIMVALET_HOME"] = str(paths.home)

    log_fh = paths.log_path.open("a", encoding="utf-8")
    try:
        subprocess.Popen(
            [sys.executable, "-m", "simvalet.daemon", "--home", str(paths.home)],
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=log_fh,
            stderr=log_fh,
            start_new_session=True,
        )
    finally:
        log_fh.close()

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
        raise CLIError(err.get("code", "ERR_UNKNOWN"), err.get("message", "Unknown error"), err.get("details"))
    return resp["result"]


class CLIError(Exception):
    def __init__(self, code: str, message: str, details: Optional[Dict[str, Any]] = None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.details = details or {}


def _spawn_detached_waiter(paths: SimvaletPaths, ticket_id: str, result_file: str, timeout_sec: Optional[int] = None) -> int:
    repo_root = str(Path(__file__).resolve().parent.parent)
    env = os.environ.copy()
    existing_pp = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = f"{repo_root}:{existing_pp}" if existing_pp else repo_root
    env["SIMVALET_HOME"] = str(paths.home)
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
        env=env,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
    )
    return proc.pid


def _emit(data: Any, as_json: bool, text_formatter=None) -> None:
    if as_json:
        print(json.dumps(data, indent=2))
    elif text_formatter is not None:
        print(text_formatter(data))
    else:
        print(json.dumps(data, indent=2))


def _cmd_join(args: argparse.Namespace, paths: SimvaletPaths) -> int:
    if args.wake:
        wake_kind, wake_target = parse_wake_spec(args.wake)
    else:
        wake_kind, wake_target = detect_wake_from_env(default_result_file=None)
        if wake_kind == "none" and args.result_file:
            wake_kind, wake_target = ("waiter", args.result_file)

    result_file = args.result_file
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
            "result_file": result_file,
        },
    )

    if args.detach_waiter:
        rf = result_file or str(paths.waiters_dir / f"{res['ticket_id']}.json")
        pid = _spawn_detached_waiter(paths, res["ticket_id"], rf, timeout_sec=args.deadline)
        res["detached_waiter_pid"] = pid
        res["result_file"] = rf

    def _fmt(d: Dict[str, Any]) -> str:
        pin_str = f" pin={d['pinned_udid']}" if d.get("pinned_udid") else ""
        return (
            f"Ticket {d['ticket_id']} (seq={d['seq']}, pos={d['position']}, state={d['state']}{pin_str}, "
            f"wake={d['wake_kind']}:{d.get('wake_target') or ''})"
        )

    _emit(res, args.json, _fmt)
    return 0


def _cmd_status(args: argparse.Namespace, paths: SimvaletPaths) -> int:
    res = _rpc(paths, "status", {"id": args.id})

    def _fmt(d: Dict[str, Any]) -> str:
        if d["kind"] == "lease":
            l = d["lease"]
            return f"Lease {l['id']} udid={l['udid']} fence={l['fence_token']} expires_at={l['expires_at']} released_at={l['released_at']}"
        t = d["ticket"]
        return (
            f"Ticket {t['id']} state={t['state']} pos={t.get('position', 0)} "
            f"assigned_udid={t.get('assigned_udid')} pinned={t.get('pinned_udid')} "
            f"wake={t['wake_kind']}(delivered={t['wake_delivered']})"
        )

    _emit(res, args.json, _fmt)
    return 0


def _cmd_claim(args: argparse.Namespace, paths: SimvaletPaths) -> int:
    res = _rpc(
        paths,
        "claim",
        {
            "ticket_id": args.ticket_id,
            "ttl_sec": args.ttl,
            "holder_pid": args.pid or os.getppid(),
        },
    )

    def _fmt(d: Dict[str, Any]) -> str:
        return (
            f"Claimed lease {d['lease_id']} for {d['device_name']} ({d['udid']}) "
            f"fence={d['fence_token']} expires_at={d['expires_at']}"
        )

    _emit(res, args.json, _fmt)
    return 0


def _cmd_renew(args: argparse.Namespace, paths: SimvaletPaths) -> int:
    res = _rpc(
        paths,
        "renew",
        {
            "lease_id": args.lease_id,
            "fence_token": args.fence,
            "ttl_sec": args.ttl,
        },
    )
    _emit(
        res,
        args.json,
        lambda d: f"Renewed lease {d['lease_id']} fence={d['fence_token']} expires_at={d['expires_at']}",
    )
    return 0


def _cmd_release(args: argparse.Namespace, paths: SimvaletPaths) -> int:
    res = _rpc(
        paths,
        "release",
        {
            "lease_id": args.lease_id,
            "fence_token": args.fence,
            "shutdown": bool(args.shutdown),
        },
    )
    _emit(
        res,
        args.json,
        lambda d: f"Released lease {d['lease_id']} udid={d['udid']} shutdown={d['shutdown']}",
    )
    return 0


def _cmd_cancel(args: argparse.Namespace, paths: SimvaletPaths) -> int:
    res = _rpc(paths, "cancel", {"ticket_id": args.ticket_id})
    _emit(
        res,
        args.json,
        lambda d: f"Canceled ticket {d['ticket']['id']} (state={d['ticket']['state']})",
    )
    return 0


def _cmd_wait(args: argparse.Namespace, paths: SimvaletPaths) -> int:
    if not _is_daemon_alive(paths):
        _start_daemon_background(paths)

    deadline = (time.monotonic() + float(args.timeout)) if args.timeout is not None else None
    while True:
        remaining = None
        if deadline is not None:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                payload = {"code": "ERR_TIMEOUT", "message": f"Timed out waiting for ticket {args.ticket_id}", "ticket_id": args.ticket_id}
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
                        # Claude Code asyncRewake hook contract: write payload to stderr & exit 2
                        print(json.dumps(data), file=sys.stderr)
                        return 2
                    _emit(
                        data,
                        args.json,
                        lambda d: f"Ticket {d['ticket_id']} is {d['state']} on {d.get('udid')} ({d.get('next_command', '')})",
                    )
                    return 0
                if evt in ("ticket_canceled", "ticket_expired", "ticket_failed", "ticket_released"):
                    if args.result_file:
                        write_result_file_atomic(Path(args.result_file).expanduser(), data)
                    _emit(data, args.json)
                    return 1
        except socket.timeout:
            payload = {"code": "ERR_TIMEOUT", "message": f"Timed out waiting for ticket {args.ticket_id}", "ticket_id": args.ticket_id}
            if args.json:
                print(json.dumps(payload))
            else:
                print(payload["message"], file=sys.stderr)
            return 124
        except (ConnectionRefusedError, FileNotFoundError, SocketProtocolError):
            # Daemon may be restarting; reconnect cleanly without losing wait handle
            if deadline is not None and time.monotonic() >= deadline:
                return 124
            time.sleep(0.3)
            if not _is_daemon_alive(paths):
                try:
                    _start_daemon_background(paths)
                except Exception:
                    pass


def _cmd_list(args: argparse.Namespace, paths: SimvaletPaths) -> int:
    res = _rpc(paths, "list", {})
    if args.devices:
        out: Any = {"devices": res["devices"], "host_booted_count": res["host_booted_count"], "max_booted_devices": res["max_booted_devices"]}
    elif args.queue:
        out = {"tickets": res["tickets"]}
    elif args.leases:
        out = {"leases": res["leases"]}
    else:
        out = res

    def _fmt(d: Dict[str, Any]) -> str:
        lines = []
        if "host_booted_count" in d:
            lines.append(
                f"Host booted simulators: {d['host_booted_count']}/{d['max_booted_devices']} "
                f"(memory free: {d.get('memory_pressure_free_pct')}%)"
            )
        if "devices" in d:
            lines.append(f"Pool devices ({len(d['devices'])}):")
            for dev in d["devices"]:
                lines.append(
                    f"  - {dev['udid']}  {dev['name']} [{dev.get('sim_state')}] "
                    f"enabled={dev['enabled']} ready={dev['last_ready']} tags={dev['tags']}"
                )
        if "leases" in d:
            lines.append(f"Active leases ({len(d['leases'])}):")
            for l in d["leases"]:
                lines.append(
                    f"  - {l['id']} udid={l['udid']} ticket={l['ticket_id']} fence={l['fence_token']} expires_at={l['expires_at']}"
                )
        if "tickets" in d:
            lines.append(f"Queue ({len(d['tickets'])}):")
            for t in d["tickets"]:
                pin = f" pin={t['pinned_udid']}" if t.get("pinned_udid") else ""
                lines.append(
                    f"  - #{t['seq']} {t['id']} state={t['state']} tags={t['requested_tags']}{pin} wake={t['wake_kind']}"
                )
        return "\n".join(lines)

    _emit(out, args.json, _fmt)
    return 0


def _cmd_preview(args: argparse.Namespace, paths: SimvaletPaths) -> int:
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

    def _fmt(d: Dict[str, Any]) -> str:
        if d.get("url"):
            return f"Preview ({d['via']}, pid={d['pid']}): {d['url']}"
        return f"Preview started ({d['via']}, pid={d['pid']}) for {d['udid']}"

    _emit(res, args.json, _fmt)
    return 0


def _cmd_pool(args: argparse.Namespace, paths: SimvaletPaths) -> int:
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
        _emit(res, args.json, lambda d: f"Added {d['device']['udid']} ({d['device']['name']}) tags={d['device']['tags']} ready={d['device']['last_ready']}")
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


def _cmd_doctor(args: argparse.Namespace, paths: SimvaletPaths) -> int:
    res = _rpc(paths, "doctor", {"udid": args.udid}, timeout=120.0)

    def _fmt(d: Dict[str, Any]) -> str:
        lines = [
            f"simvalet doctor: {'OK' if d['ok'] else 'ISSUES FOUND'}",
            f"Host booted: {d['host']['booted_count']}/{d['host']['max_booted_devices']} (headroom={d['host']['boot_headroom']}, mem_free={d['host']['memory_pressure_free_pct']}%)",
        ]
        ss = d["simslim"]
        if ss.get("present"):
            lines.append(f"simslim: installed ({ss.get('binary')}) ok={ss.get('ok')}")
        else:
            lines.append(f"simslim: not installed — {ss.get('hint')}")
        lines.append("Wake CLIs: " + ", ".join(f"{k}={'ok' if v else 'missing'}" for k, v in d["wake_tools"].items()))
        for dev in d["devices"]:
            r = dev["readiness"]
            lines.append(
                f"  - {dev['udid']} ({dev['name']}) [{dev['sim_state']}] ready={r.get('ready')} "
                f"tier={r.get('tier')} error={r.get('error')}"
            )
        return "\n".join(lines)

    _emit(res, args.json, _fmt)
    return 0 if res.get("ok") else 1


def _cmd_daemon(args: argparse.Namespace, paths: SimvaletPaths) -> int:
    if args.daemon_cmd == "status":
        if _is_daemon_alive(paths):
            res = send_request(paths.socket_path, "ping", {"include_host": True}, timeout=15.0)["result"]
            _emit(res, args.json, lambda d: f"simvaletd running (pid={d['pid']}, uptime={d['uptime_sec']}s, socket={d['socket']})")
            return 0
        res = {"running": False, "home": str(paths.home), "socket": str(paths.socket_path)}
        _emit(res, args.json, lambda d: f"simvaletd is not running (socket={d['socket']})")
        return 1

    if args.daemon_cmd == "start":
        res = _start_daemon_background(paths)
        _emit(res, args.json, lambda d: f"simvaletd started (pid={d['pid']}, socket={d['socket']})")
        return 0

    if args.daemon_cmd == "stop":
        if not _is_daemon_alive(paths):
            res = {"running": False, "stopped": False}
            _emit(res, args.json, lambda _: "simvaletd is not running")
            return 0
        res = _rpc(paths, "shutdown_daemon", {}, auto_start=False)
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and _is_daemon_alive(paths):
            time.sleep(0.1)
        if paths.pid_path.exists():
            try:
                pid = int(paths.pid_path.read_text().strip())
                os.kill(pid, signal.SIGTERM)
            except Exception:
                pass
        res["stopped"] = not _is_daemon_alive(paths)
        _emit(res, args.json, lambda d: f"simvaletd stopped={d['stopped']}")
        return 0

    if args.daemon_cmd == "launchd-plist":
        plist_bytes = build_launchd_plist(paths)
        if args.json:
            print(json.dumps({"plist": plist_bytes.decode("utf-8")}, indent=2))
        else:
            sys.stdout.write(plist_bytes.decode("utf-8"))
        return 0

    raise CLIError("ERR_USAGE", f"Unknown daemon command: {args.daemon_cmd}")


def _cmd_mcp(args: argparse.Namespace, paths: SimvaletPaths) -> int:
    run_mcp_channel(home=str(paths.home), channel_name=args.channel)
    return 0


def build_parser() -> argparse.ArgumentParser:
    def _add_json(p: argparse.ArgumentParser, is_root: bool = False) -> None:
        if is_root:
            p.add_argument("--json", action="store_true", default=False, help="Emit machine-readable JSON")
        else:
            p.add_argument("--json", action="store_true", default=argparse.SUPPRESS, help="Emit machine-readable JSON")

    parser = argparse.ArgumentParser(
        prog="simvalet",
        description="Local macOS iOS Simulator queue, lease broker, and cross-client wake CLI",
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    parser.add_argument("--home", help="Override simvalet state directory (default: ~/Library/Application Support/simvalet)")
    _add_json(parser, is_root=True)

    sub = parser.add_subparsers(dest="command", required=True)

    # join
    p_join = sub.add_parser("join", help="Join the simulator queue and immediately receive a ticket")
    p_join.add_argument("--tag", action="append", default=[], help="Required device tag (repeatable, AND semantics)")
    p_join.add_argument("--pin", metavar="UDID", help="Hard-pin ticket to an exact simulator UDID (never accepts a substitute)")
    p_join.add_argument("--deadline", type=int, help="Optional wait deadline in seconds (default: wait indefinitely)")
    p_join.add_argument("--caller", metavar="KEY", help="Opaque caller key for soft device affinity")
    p_join.add_argument("--label", help="Human-readable non-secret label for this request")
    p_join.add_argument("--wake", help="Wake adapter spec (<kind>:<target> or none; auto-detected from Orca env if omitted)")
    p_join.add_argument("--ttl", type=int, help="Requested lease TTL in seconds (default: 900)")
    p_join.add_argument("--auto-claim", action="store_true", help="Automatically claim lease when simulator becomes ready")
    p_join.add_argument("--result-file", help="Write assignment JSON to this file when ready (universal safety net)")
    p_join.add_argument("--detach-waiter", action="store_true", help="Spawn a detached waiter that writes the result file")
    _add_json(p_join)

    # status
    p_status = sub.add_parser("status", help="Inspect ticket or lease status")
    p_status.add_argument("id", help="Ticket ID (tkt_...) or Lease ID (lse_...)")
    _add_json(p_status)

    # claim
    p_claim = sub.add_parser("claim", help="Claim a ready ticket and receive a fenced lease")
    p_claim.add_argument("ticket_id", help="Ticket ID (tkt_...)")
    p_claim.add_argument("--ttl", type=int, help="Lease TTL in seconds (default: 900)")
    p_claim.add_argument("--pid", type=int, help="Optional advisory holder PID")
    _add_json(p_claim)

    # renew
    p_renew = sub.add_parser("renew", help="Extend an active lease (requires current fence token)")
    p_renew.add_argument("lease_id", help="Lease ID (lse_...)")
    p_renew.add_argument("--fence", type=int, required=True, help="Current monotonic fence token")
    p_renew.add_argument("--ttl", type=int, help="New TTL from now in seconds (default: 900)")
    _add_json(p_renew)

    # release
    p_release = sub.add_parser("release", help="Release an active lease early (requires current fence token)")
    p_release.add_argument("lease_id", help="Lease ID (lse_...)")
    p_release.add_argument("--fence", type=int, required=True, help="Current monotonic fence token")
    p_release.add_argument("--shutdown", action="store_true", help="Shut down simulator immediately upon release")
    _add_json(p_release)

    # cancel
    p_cancel = sub.add_parser("cancel", help="Cancel a queued, preparing, or unclaimed ready ticket")
    p_cancel.add_argument("ticket_id", help="Ticket ID (tkt_...)")
    _add_json(p_cancel)

    # wait
    p_wait = sub.add_parser("wait", help="Universal blocking waiter over simvaletd Unix socket")
    p_wait.add_argument("ticket_id", help="Ticket ID (tkt_...)")
    p_wait.add_argument("--timeout", type=int, help="Timeout in seconds (exits 124 on timeout)")
    p_wait.add_argument("--result-file", help="Write assignment JSON to this file upon wake")
    p_wait.add_argument("--exit-code-2", action="store_true", help="Write wake JSON to stderr and exit 2 (Claude asyncRewake contract)")
    _add_json(p_wait)

    # list
    p_list = sub.add_parser("list", help="List pool devices, active leases, queue, and global boot budget")
    p_list.add_argument("--devices", action="store_true", help="Show registered pool devices only")
    p_list.add_argument("--queue", action="store_true", help="Show waiting/preparing/ready queue only")
    p_list.add_argument("--leases", action="store_true", help="Show active leases only")
    _add_json(p_list)

    # preview
    p_preview = sub.add_parser("preview", help="Start tokenized preview handoff tied to an active lease")
    p_preview.add_argument("lease_id", help="Lease ID (lse_...)")
    p_preview.add_argument("--fence", type=int, required=True, help="Current monotonic fence token")
    p_preview.add_argument("--via", choices=["serve-sim"], default="serve-sim", help="Preview provider (serve-sim only)")
    p_preview.add_argument("--remote", action="store_true", help="Bind serve-sim to Tailscale IPv4 with ephemeral #token=")
    p_preview.add_argument("--port", type=int, help="Optional preview port")
    p_preview.add_argument("--open", action="store_true", help="serve-sim opens the preview in a browser by default")
    _add_json(p_preview)

    # pool
    p_pool = sub.add_parser("pool", help="Manage explicitly registered simulator pool")
    pool_sub = p_pool.add_subparsers(dest="pool_cmd", required=True)

    p_padd = pool_sub.add_parser("add", help="Register an already-prepared simulator into the pool")
    p_padd.add_argument("udid", help="Simulator UDID")
    p_padd.add_argument("--tag", action="append", default=[], help="Device tag (repeatable)")
    p_padd.add_argument("--bundle-id", help="Optional app bundle ID to verify installation & clone isolation")
    p_padd.add_argument("--readiness", default=None, help="Readiness check (boot | app_installed; defaults to config.toml)")
    p_padd.add_argument("--force", action="store_true", help="Register even if readiness check fails")
    _add_json(p_padd)

    p_prm = pool_sub.add_parser("rm", help="Remove a simulator from the pool")
    p_prm.add_argument("udid", help="Simulator UDID")
    _add_json(p_prm)

    p_pen = pool_sub.add_parser("enable", help="Enable a registered pool simulator")
    p_pen.add_argument("udid", help="Simulator UDID")
    _add_json(p_pen)

    p_pdis = pool_sub.add_parser("disable", help="Disable a registered pool simulator")
    p_pdis.add_argument("udid", help="Simulator UDID")
    _add_json(p_pdis)

    p_pclone = pool_sub.add_parser("clone", help="Explicit provisioning-only clone (boot + simctl install + isolation check + shutdown)")
    p_pclone.add_argument("source_udid", help="Shut-down source simulator UDID")
    p_pclone.add_argument("--name", required=True, help="Name for the new cloned simulator")
    p_pclone.add_argument("--tag", action="append", default=[], help="Device tag when --register is used")
    p_pclone.add_argument("--bundle-id", help="Optional app bundle ID to re-install onto clone & verify isolation")
    p_pclone.add_argument("--readiness", default=None, help="Readiness check (boot | app_installed; defaults to config.toml)")
    p_pclone.add_argument("--register", action="store_true", help="Also register the verified clone in the pool")
    _add_json(p_pclone)

    # doctor
    p_doc = sub.add_parser("doctor", help="Check simulator readiness, host boot headroom, and optional simslim status")
    p_doc.add_argument("--udid", help="Check one specific simulator UDID")
    _add_json(p_doc)

    # daemon
    p_daemon = sub.add_parser("daemon", help="Manage the simvaletd background daemon")
    d_sub = p_daemon.add_subparsers(dest="daemon_cmd", required=True)
    for name, h in [
        ("status", "Check whether simvaletd is running"),
        ("start", "Start simvaletd in the background"),
        ("stop", "Stop simvaletd cleanly"),
        ("launchd-plist", "Print optional launchd user agent XML plist"),
    ]:
        dp = d_sub.add_parser(name, help=h)
        _add_json(dp)

    # mcp (stateless thin channel bridge for Claude Code `--channels server:simvalet`)
    p_mcp = sub.add_parser("mcp", help="Run stateless stdio MCP channel bridge for Claude Code wake push")
    p_mcp.add_argument("--channel", default="default", help="Channel target name to subscribe to")
    _add_json(p_mcp)

    return parser


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    # Allow top-level --json before or after subcommand
    args = parser.parse_args(argv)
    paths = resolve_paths(args.home)

    handlers = {
        "join": _cmd_join,
        "status": _cmd_status,
        "claim": _cmd_claim,
        "renew": _cmd_renew,
        "release": _cmd_release,
        "cancel": _cmd_cancel,
        "wait": _cmd_wait,
        "list": _cmd_list,
        "preview": _cmd_preview,
        "pool": _cmd_pool,
        "doctor": _cmd_doctor,
        "daemon": _cmd_daemon,
        "mcp": _cmd_mcp,
    }

    try:
        return handlers[args.command](args, paths)
    except CLIError as exc:
        payload = {"ok": False, "error": {"code": exc.code, "message": exc.message}}
        if exc.details:
            payload["error"]["details"] = exc.details
        if getattr(args, "json", False):
            print(json.dumps(payload, indent=2))
        else:
            print(f"{exc.code}: {exc.message}", file=sys.stderr)
        return 1
    except Exception as exc:
        if getattr(args, "json", False):
            print(json.dumps({"ok": False, "error": {"code": "ERR_CLI", "message": str(exc)}}, indent=2))
        else:
            print(f"ERR_CLI: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
