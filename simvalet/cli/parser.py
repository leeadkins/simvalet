"""Argument parser for the simvalet CLI."""

from __future__ import annotations

import argparse

from .. import __version__


def build_parser() -> argparse.ArgumentParser:
    def _add_json(p: argparse.ArgumentParser, is_root: bool = False) -> None:
        if is_root:
            p.add_argument(
                "--json", action="store_true", default=False, help="Emit machine-readable JSON"
            )
        else:
            p.add_argument(
                "--json",
                action="store_true",
                default=argparse.SUPPRESS,
                help="Emit machine-readable JSON",
            )

    parser = argparse.ArgumentParser(
        prog="simvalet",
        description="Local macOS iOS Simulator queue, lease broker, and cross-client wake CLI",
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    parser.add_argument(
        "--home",
        help="Override simvalet state directory (default: ~/Library/Application Support/simvalet)",
    )
    _add_json(parser, is_root=True)

    sub = parser.add_subparsers(dest="command", required=True)

    # join
    p_join = sub.add_parser("join", help="Join the simulator queue and immediately receive a ticket")
    p_join.add_argument(
        "--tag", action="append", default=[], help="Required device tag (repeatable, AND semantics)"
    )
    p_join.add_argument(
        "--pin", metavar="UDID", help="Hard-pin ticket to an exact simulator UDID (never substitutes)"
    )
    p_join.add_argument(
        "--deadline", type=int, help="Optional wait deadline in seconds (default: wait indefinitely)"
    )
    p_join.add_argument("--caller", metavar="KEY", help="Opaque caller key for soft device affinity")
    p_join.add_argument("--label", help="Human-readable non-secret label for this request")
    p_join.add_argument(
        "--wake",
        help="Wake adapter spec (<kind>:<target> or none; auto-detected from Orca env if omitted)",
    )
    p_join.add_argument("--ttl", type=int, help="Requested lease TTL in seconds (default: 900)")
    p_join.add_argument(
        "--auto-claim", action="store_true", help="Automatically claim lease when simulator becomes ready"
    )
    p_join.add_argument(
        "--result-file", help="Write assignment JSON to this file when ready (universal safety net)"
    )
    p_join.add_argument(
        "--detach-waiter", action="store_true", help="Spawn a detached waiter that writes the result file"
    )
    _add_json(p_join)

    # status
    p_status = sub.add_parser("status", help="Inspect ticket or lease status")
    p_status.add_argument("id", help="Ticket ID (tkt_...) or Lease ID (lse_...)")
    _add_json(p_status)

    # claim
    p_claim = sub.add_parser("claim", help="Claim a ready ticket and receive a fenced lease")
    p_claim.add_argument("ticket_id", help="Ticket ID (tkt_...)")
    p_claim.add_argument("--ttl", type=int, help="Lease TTL in seconds (default: 900)")
    p_claim.add_argument("--pid", type=int, default=None, help="Optional advisory holder PID")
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
    p_release.add_argument(
        "--shutdown", action="store_true", help="Shut down simulator immediately upon release"
    )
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
    p_wait.add_argument(
        "--exit-code-2",
        action="store_true",
        help="Write wake JSON to stderr and exit 2 (Claude asyncRewake contract)",
    )
    _add_json(p_wait)

    # run
    p_run = sub.add_parser(
        "run",
        help="Lease a simulator, run one command with $SIMVALET_UDID/{udid}, and always release on exit",
    )
    p_run.add_argument(
        "--tag", action="append", default=[], help="Required device tag (repeatable, AND semantics)"
    )
    p_run.add_argument(
        "--pin", metavar="UDID", help="Hard-pin to an exact simulator UDID (never substitutes)"
    )
    p_run.add_argument(
        "--ticket",
        metavar="TICKET_ID",
        help="Wait for and claim an existing ticket instead of joining a new one",
    )
    p_run.add_argument(
        "--deadline", type=int, help="Optional queue wait deadline in seconds when joining"
    )
    p_run.add_argument(
        "--timeout", type=int, help="Timeout in seconds while waiting for a device (exits 124)"
    )
    p_run.add_argument("--caller", metavar="KEY", help="Opaque caller key for soft device affinity")
    p_run.add_argument("--label", help="Human-readable non-secret label for this request")
    p_run.add_argument("--ttl", type=int, help="Lease TTL in seconds (auto-renewed while running)")
    p_run.add_argument(
        "--shutdown", action="store_true", help="Shut down simulator immediately upon release"
    )
    p_run.add_argument(
        "cmd",
        nargs=argparse.REMAINDER,
        help="Command to execute (prefix with --, e.g. -- xcodebuild test -destination id={udid})",
    )
    _add_json(p_run)

    # list
    p_list = sub.add_parser("list", help="List pool devices, active leases, queue, and global boot budget")
    p_list.add_argument("--devices", action="store_true", help="Show registered pool devices only")
    p_list.add_argument("--queue", action="store_true", help="Show waiting/preparing/ready queue only")
    p_list.add_argument("--leases", action="store_true", help="Show active leases only")
    p_list.add_argument(
        "--available",
        action="store_true",
        help="Show all available host simulators from simctl (useful before `pool add`)",
    )
    _add_json(p_list)

    # preview
    p_preview = sub.add_parser("preview", help="Start tokenized preview handoff tied to an active lease")
    p_preview.add_argument("lease_id", help="Lease ID (lse_...)")
    p_preview.add_argument("--fence", type=int, required=True, help="Current monotonic fence token")
    p_preview.add_argument(
        "--via", choices=["serve-sim"], default="serve-sim", help="Preview provider (serve-sim only)"
    )
    p_preview.add_argument(
        "--remote", action="store_true", help="Bind serve-sim to Tailscale IPv4 with ephemeral #token="
    )
    p_preview.add_argument("--port", type=int, help="Optional preview port")
    p_preview.add_argument(
        "--open", action="store_true", help="serve-sim opens the preview in a browser by default"
    )
    _add_json(p_preview)

    # pool
    p_pool = sub.add_parser("pool", help="Manage explicitly registered simulator pool")
    pool_sub = p_pool.add_subparsers(dest="pool_cmd", required=True)

    p_padd = pool_sub.add_parser("add", help="Register an already-prepared simulator into the pool")
    p_padd.add_argument("udid", metavar="UDID_OR_NAME", help="Simulator UDID or unique simulator name")
    p_padd.add_argument("--tag", action="append", default=[], help="Device tag (repeatable)")
    p_padd.add_argument(
        "--bundle-id", help="Optional app bundle ID to verify installation & clone isolation"
    )
    p_padd.add_argument(
        "--readiness", default=None, help="Readiness check (boot | app_installed; defaults to config.toml)"
    )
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

    p_pclone = pool_sub.add_parser(
        "clone",
        help="Explicit provisioning-only clone (boot + simctl install + isolation check + shutdown)",
    )
    p_pclone.add_argument("source_udid", help="Shut-down source simulator UDID")
    p_pclone.add_argument("--name", required=True, help="Name for the new cloned simulator")
    p_pclone.add_argument("--tag", action="append", default=[], help="Device tag when --register is used")
    p_pclone.add_argument(
        "--bundle-id", help="Optional app bundle ID to re-install onto clone & verify isolation"
    )
    p_pclone.add_argument(
        "--readiness", default=None, help="Readiness check (boot | app_installed; defaults to config.toml)"
    )
    p_pclone.add_argument(
        "--register", action="store_true", help="Also register the verified clone in the pool"
    )
    _add_json(p_pclone)

    # doctor
    p_doc = sub.add_parser(
        "doctor", help="Check simulator readiness, host boot headroom, and optional simslim status"
    )
    p_doc.add_argument("--udid", help="Check one specific simulator UDID")
    _add_json(p_doc)

    # daemon
    p_daemon = sub.add_parser("daemon", help="Manage the simvaletd background daemon")
    d_sub = p_daemon.add_subparsers(dest="daemon_cmd", required=True)
    for name, h in (
        ("status", "Check whether simvaletd is running"),
        ("start", "Start simvaletd in the background"),
        ("stop", "Stop simvaletd cleanly"),
        ("restart", "Restart simvaletd cleanly (reloads config.toml)"),
        ("launchd-plist", "Print optional launchd user agent XML plist"),
    ):
        dp = d_sub.add_parser(name, help=h)
        _add_json(dp)

    # mcp
    p_mcp = sub.add_parser("mcp", help="Run stateless stdio MCP channel bridge for Claude Code wake push")
    p_mcp.add_argument("--channel", default="default", help="Channel target name to subscribe to")
    _add_json(p_mcp)

    return parser
