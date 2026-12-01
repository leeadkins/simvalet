"""Human-readable text formatters for simvalet CLI output."""

from __future__ import annotations

from typing import Any, Dict


def format_join(d: Dict[str, Any]) -> str:
    pin_str = f" pin={d['pinned_udid']}" if d.get("pinned_udid") else ""
    return (
        f"Ticket {d['ticket_id']} (seq={d['seq']}, pos={d['position']}, state={d['state']}{pin_str}, "
        f"wake={d['wake_kind']}:{d.get('wake_target') or ''})"
    )


def format_status(d: Dict[str, Any]) -> str:
    if d["kind"] == "lease":
        l = d["lease"]
        return (
            f"Lease {l['id']} udid={l['udid']} fence={l['fence_token']} "
            f"expires_at={l['expires_at']} released_at={l['released_at']}"
        )
    t = d["ticket"]
    return (
        f"Ticket {t['id']} state={t['state']} pos={t.get('position', 0)} "
        f"assigned_udid={t.get('assigned_udid')} pinned={t.get('pinned_udid')} "
        f"wake={t['wake_kind']}(delivered={t['wake_delivered']})"
    )


def format_claim(d: Dict[str, Any]) -> str:
    return (
        f"Claimed lease {d['lease_id']} for {d['device_name']} ({d['udid']}) "
        f"fence={d['fence_token']} expires_at={d['expires_at']}"
    )


def format_renew(d: Dict[str, Any]) -> str:
    return f"Renewed lease {d['lease_id']} fence={d['fence_token']} expires_at={d['expires_at']}"


def format_release(d: Dict[str, Any]) -> str:
    return f"Released lease {d['lease_id']} udid={d['udid']} shutdown={d['shutdown']}"


def format_cancel(d: Dict[str, Any]) -> str:
    return f"Canceled ticket {d['ticket']['id']} (state={d['ticket']['state']})"


def format_wait(d: Dict[str, Any]) -> str:
    return f"Ticket {d['ticket_id']} is {d['state']} on {d.get('udid')} ({d.get('next_command', '')})"


def format_list(d: Dict[str, Any]) -> str:
    lines = []
    if "host_booted_count" in d:
        mem_str = (
            f" (memory free: {d['memory_pressure_free_pct']}%)"
            if d.get("memory_pressure_free_pct") is not None
            else ""
        )
        lines.append(
            f"Host booted simulators: {d['host_booted_count']}/{d['max_booted_devices']}{mem_str}"
        )
    if "available_devices" in d:
        lines.append(f"Available simulators ({len(d['available_devices'])}):")
        for dev in d["available_devices"]:
            rt = str(dev.get("runtime", "")).split(".")[-1]
            reg = " [in pool]" if dev.get("registered") else ""
            lines.append(f"  - {dev['udid']}  {dev['name']} ({rt}) [{dev['state']}]{reg}")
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
                f"  - {l['id']} udid={l['udid']} ticket={l['ticket_id']} "
                f"fence={l['fence_token']} expires_at={l['expires_at']}"
            )
    if "tickets" in d:
        lines.append(f"Queue ({len(d['tickets'])}):")
        for t in d["tickets"]:
            pin = f" pin={t['pinned_udid']}" if t.get("pinned_udid") else ""
            lines.append(
                f"  - #{t['seq']} {t['id']} state={t['state']} "
                f"tags={t['requested_tags']}{pin} wake={t['wake_kind']}"
            )
    return "\n".join(lines)


def format_preview(d: Dict[str, Any]) -> str:
    if d.get("url"):
        return f"Preview ({d['via']}, pid={d['pid']}): {d['url']}"
    return f"Preview started ({d['via']}, pid={d['pid']}) for {d['udid']}"


def format_doctor(d: Dict[str, Any]) -> str:
    lines = [
        f"simvalet doctor: {'OK' if d['ok'] else 'ISSUES FOUND'}",
        (
            f"Host booted: {d['host']['booted_count']}/{d['host']['max_booted_devices']} "
            f"(headroom={d['host']['boot_headroom']}, mem_free={d['host']['memory_pressure_free_pct']}%)"
        ),
    ]
    ss = d["simslim"]
    if ss.get("present"):
        lines.append(f"simslim: installed ({ss.get('binary')}) ok={ss.get('ok')}")
    else:
        lines.append(f"simslim: not installed — {ss.get('hint')}")
    lines.append(
        "Wake CLIs: "
        + ", ".join(f"{k}={'ok' if v else 'missing'}" for k, v in d["wake_tools"].items())
    )
    for dev in d["devices"]:
        r = dev["readiness"]
        lines.append(
            f"  - {dev['udid']} ({dev['name']}) [{dev['sim_state']}] ready={r.get('ready')} "
            f"tier={r.get('tier')} error={r.get('error')}"
        )
    return "\n".join(lines)
