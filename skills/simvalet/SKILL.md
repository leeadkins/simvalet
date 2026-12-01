---
name: simvalet
description: Reserve and queue prepared iOS Simulators on this Mac. Use when a task needs a simulator with existing app login/account state, when asked to reserve, queue for, pin, release or inspect a simulator, or when a specific prepared device must be waited for. Do not use for building the app, creating a fresh blank simulator, or modifying repo/worktree config.
---

# simvalet

`simvalet` is a local simulator broker. It hands out exclusive leases on already-prepared iOS Simulators, queues callers when none is free, and wakes them when a device is ready. It is simulator tooling only: it does not touch git, worktrees, repos, or config files.

The CLI is available on `PATH` as `simvalet`. All commands support `--json`.

## When to use

- You need an iOS Simulator with existing signed-in or pre-configured app state; a fresh blank simulator will not do.
- You need a specific prepared simulator and should wait for it rather than take a substitute.
- You are told to reserve, queue for, pin, renew, release, or inspect a simulator.

Do not use it to build apps, create blank simulators, or edit repo config. Never use an unmanaged dedicated simulator unless it has been explicitly registered in the pool.

## Pool setup (owner/admin)

`simvalet` manages only explicitly registered simulators. A normal caller should not register devices on its own. If the pool is empty or has no device with the tags you need, report that to the owner; if you have authority to manage the pool, use these commands:

```sh
# List all available host simulators (shows which are already in the pool)
simvalet list --available --json

# Inspect simulator availability, boot headroom, and optional simslim status
simvalet doctor --udid <UDID> --json

# Register prepared simulators (by UDID or unique simulator name)
simvalet pool add <UDID_OR_NAME> --tag staging --tag ios27 --json

# Optional: verify an app bundle is installed and isolated when booted
simvalet pool add <UDID_OR_NAME> --tag staging --bundle-id com.example.app --json

# Manage pool membership
simvalet pool disable <UDID>
simvalet pool enable <UDID>
simvalet pool rm <UDID>

# Restart daemon after editing ~/Library/Application Support/simvalet/config.toml
simvalet daemon restart --json

# Rare: provision a new pool slot from a shut-down prepared source
simvalet pool clone <SOURCE_UDID> --name "Pool Slot 3" --tag staging --bundle-id com.example.app --register --json
```

By default, readiness checks simulator availability and `simctl bootstatus` (plus optional `--bundle-id` isolation and any user-configured `readiness_command` in `config.toml`). If `join` returns `ERR_NO_MATCHING_DEVICE`, run `simvalet list --devices --json` to see registered tags.

## Basic flow

```sh
# See pool, leases, queue, and boot budget
simvalet list --json

# Join the FIFO queue. Returns a ticket immediately.
simvalet join --tag staging --caller <stable-key> --json

# Or wait for one exact device. Pinned tickets never take a substitute.
simvalet join --pin <UDID> --json                 # wait indefinitely
simvalet join --pin <UDID> --deadline 300 --json  # or give up after 300s
```

On wake, claim the ticket:

```sh
simvalet claim <TICKET_ID> --json
# -> { lease_id, udid, fence_token, expires_at }
```

Use the returned `udid` explicitly in every simulator command, for example `xcrun simctl <verb> <UDID>`, `xcodebuild -destination id=<UDID>`, or `simvalet preview <LEASE_ID> --fence <N> --json`. Do not write the UDID into any repo config.

Always finish the lease:

```sh
simvalet renew <LEASE_ID> --fence <N> --ttl 900 --json  # extend long work
simvalet release <LEASE_ID> --fence <N> --json          # release when done
simvalet cancel <TICKET_ID> --json                      # if still waiting
```

Releasing early hands the still-booted device to the next matching waiter. If you forget, the lease expires and is reclaimed.

## Wake targets

Inside Orca, `join` auto-detects the agent handle. Elsewhere, pass one explicitly:

| Client | `--wake` value |
|---|---|
| Orca chat / terminal / worker | auto, or `orca_chat:<id>`, `orca_term:<handle>`, `orca_dispatch:<id>` |
| Claude Code hook | `claude_hook` |
| Claude Code channel | `claude_channel:<name>` |
| Codex | `codex_queue:<thread_id>` |
| OpenCode | `opencode_run:<session_id>` |
| Anywhere | `waiter:<path>` or `simvalet wait <TICKET_ID>` |

A failed external wake falls back to a result file under `~/Library/Application Support/simvalet/waiters/`, so the assignment is never lost.

## Local preferences (optional)

If `~/.agents/preferences/simulator-work.md` exists on the machine, check it before choosing a tag, pin, or preview tool for user-local mappings and overrides (deliberately kept outside every repository). If no mapping exists and the caller gave no tag or pin, ask rather than guessing.

## Rules

- Only explicitly registered devices are managed. Other simulators are untouched, but all booted simulators count against the boot cap (default `3`). By default (`idle_shutdown_policy = "owned"`), `simvalet` only auto-shuts down idle devices it booted itself and leaves manually booted simulators running.
- Cloning is an admin/provisioning operation only: `simvalet pool clone <SOURCE_UDID> --name ...`. Never clone on lease.
- Readiness is credential-free. Never store or log credentials, tokens, or keychain values in `simvalet`.
- `simslim` is optional and detected at runtime. Do not run `simslim on` or `simslim watch` on a leased device.
- A pinned ticket waits for its exact device and accepts no substitute.
- `simvalet preview` uses `serve-sim`. Its `#token=` URL is a private credential: never paste it into a repo, log, or shared chat.
- If a wake fails or you are unsure whether a ticket was granted, run `simvalet status <TICKET_ID> --json` or `simvalet list --json`.
