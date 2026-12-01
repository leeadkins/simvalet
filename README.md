# simvalet

[![CI](https://github.com/leeadkins/simvalet/actions/workflows/ci.yml/badge.svg)](https://github.com/leeadkins/simvalet/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

`simvalet` is a local macOS iOS Simulator queue, exclusive lease broker, and cross-client wake daemon (`simvaletd`).

## Why simvalet?

When multiple AI coding agents, scripts, or test runs share one Mac, iOS Simulators break down in two ways:
1. **Prepared simulators are finite** (signed-in accounts, seeded app state, specific device types), and concurrent callers stomp on each other when driving the same simulator.
2. **Booting too many simulators thrashes CPU and swap**, even on 64 GB Apple Silicon Macs.

`simvalet` turns simulator contention into a clean FIFO queue: callers join and get a ticket immediately, get woken when a matching simulator is booted and ready, hold it under an exclusive fenced lease, and release it for warm handoff to the next waiter.

`simvalet` is strictly simulator tooling — it has **no** git, worktree, or repository integration, never edits project config files, never touches unmanaged simulators, and never stores credentials.

## Requirements

- macOS with Xcode Command Line Tools (`xcrun simctl`)
- Python 3.9+ (zero third-party runtime dependencies)
- Optional: [`simslim`](https://github.com/mobai-app/simslim), [`serve-sim`](https://www.npmjs.com/package/serve-sim), and Tailscale (for remote previews)

## Quick Setup with Your AI Agent

Paste this into Claude Code, Codex, OpenCode, Orca, Cursor, or any coding agent to have it install `simvalet`, add the agent skill, update your global instructions/memory (with your approval), and help enroll your simulators:

```text
Read https://raw.githubusercontent.com/leeadkins/simvalet/main/INSTALL.md and follow it to set up simvalet on this Mac.
```

See [`INSTALL.md`](INSTALL.md) to review the exact steps first, or install manually below.

## Manual Install

```sh
# Option A: install directly from GitHub with uv or pipx
uv tool install git+https://github.com/leeadkins/simvalet.git
# or: pipx install git+https://github.com/leeadkins/simvalet.git

# Option B: clone and symlink onto PATH (zero Python packaging step)
git clone https://github.com/leeadkins/simvalet.git
ln -sfn "$PWD/simvalet/bin/simvalet" ~/.local/bin/simvalet
ln -sfn "$PWD/simvalet/bin/simvaletd" ~/.local/bin/simvaletd
```

`simvaletd` starts automatically on demand. All commands support `--json`.

## 60-Second Walkthrough

```sh
# 1. See available simulators on this Mac
simvalet list --available

# 2. Register prepared simulators into the pool (by UDID or unique simulator name)
simvalet pool add "iPhone 16 Pro" --tag staging --tag ios27
# -> Added 11111111-... (iPhone 16 Pro) tags=['ios27', 'staging'] ready=True

# 3a. One-shot command (joins, waits, claims, auto-renews, and always releases on exit)
simvalet run --tag staging --caller my-agent -- \
  xcodebuild test -scheme MyApp -destination 'id={udid}'

# 3b. Or explicit multi-step lease flow (for interactive UI driving or async queued waits)
simvalet join --tag staging --caller my-agent --json
# -> { "ticket_id": "tkt_a1b2c3d4e5f60718", "seq": 1, "position": 1, "state": "queued", ... }

simvalet wait tkt_a1b2c3d4e5f60718 --json
simvalet claim tkt_a1b2c3d4e5f60718 --json
# -> { "lease_id": "lse_9f8e7d6c5b4a3210", "udid": "11111111-...", "fence_token": 1, "expires_at": ... }

xcrun simctl launch 11111111-... com.example.app
simvalet renew lse_9f8e7d6c5b4a3210 --fence 1 --ttl 900
simvalet release lse_9f8e7d6c5b4a3210 --fence 1
```

`simvalet run` also accepts `--pin <UDID>` and `--ticket <TICKET_ID>` (to claim and auto-release an already-joined ticket after an async wake), substitutes `{udid}` / `{lease_id}` / `{fence_token}` in arguments, and exports `SIMVALET_UDID`, `SIMVALET_LEASE_ID`, `SIMVALET_FENCE_TOKEN`, and `SIMVALET_TICKET_ID` to the child process.

## Pool Management & Readiness

`simvalet` manages only simulators you explicitly enroll. Unmanaged simulators (including user Xcode simulators) are never modified or shut down, though **all** booted simulators on the Mac count against `max_booted_devices` (default `3`).

```sh
simvalet list --available                          # List all host simulators from simctl
simvalet doctor --udid <UDID> --json               # Inspect availability, headroom, optional simslim
simvalet pool add <UDID_OR_NAME> --tag staging     # Enroll simulator into pool
simvalet pool disable <UDID>                       # Pause new assignments to a simulator
simvalet pool enable <UDID>                        # Re-enable a simulator
simvalet pool rm <UDID>                            # Remove from active pool (preserves lease history)
```

### Readiness Checks

By default, readiness is **boot-level (`boot`)**:
- **Offline (`pool add` / `doctor`):** simulator exists and `isAvailable == true` in `xcrun simctl`, plus optional `simslim doctor` if installed.
- **Online (before handoff):** `xcrun simctl bootstatus <udid>` exits `0`, plus optional `simslim doctor` if installed.

Two optional, user-controlled extensions are available without baking app logic into `simvalet`:
- **App installation & clone isolation (`--bundle-id <id>`):** verifies the app bundle and data container exist, and (when booted) asserts `get_app_container` paths contain `/Devices/<UDID>/`.
- **Custom readiness hook (`readiness_command` in `config.toml`):** runs your own local executable with `SIMVALET_UDID`, `SIMVALET_STATE`, `SIMVALET_TIER`, and `SIMVALET_BUNDLE_ID` in the environment (exit `0` = ready):

```sh
#!/usr/bin/env bash
# Example readiness_command script outside any repo
[[ "$SIMVALET_TIER" == "offline" ]] && exit 0
xcrun simctl get_app_container "$SIMVALET_UDID" com.example.app data >/dev/null
```

### Provisioning Clones (Admin-Only)

Cloning is never performed on lease. To provision a new pool slot from a **shut-down** prepared simulator:

```sh
simvalet pool clone <SOURCE_UDID> --name "Pool Slot 3" --tag staging --bundle-id com.example.app --register --json
```

When `--bundle-id` is supplied, `simvalet` boots the clone, re-installs the app bundle onto the clone (avoiding the CoreSimulator stale-source-UDID container bug), verifies `/Devices/<CLONE_UDID>/` container isolation, and shuts the clone down. Prefers `simslim clone` when `simslim` is installed, falling back to `xcrun simctl clone`.

## Pinning vs. Soft Affinity

- **Default (unpinned):** Strict FIFO (`seq ASC`) with soft affinity by opaque `--caller <key>`. If the caller's last device is idle, it is preferred; if busy, another matching idle device is assigned immediately (no starvation).
- **Pinned (`--pin <UDID>`):** Waits exclusively for `<UDID>` and never accepts a substitute. Waits indefinitely by default, or expires when given an explicit `--deadline <seconds>`:

```sh
simvalet join --pin <UDID> --json                # wait indefinitely
simvalet join --pin <UDID> --deadline 300 --json # give up after 300s
```

## Cross-Client Wake Adapters

Pass `--wake <kind:target>` on `join` (or omit inside Orca to auto-detect from environment variables):

| Client | `--wake` Value | Delivery Mechanism |
|---|---|---|
| **Orca Chat** | `orca_chat:<session_id>` *(auto-detected)* | `orca orchestration send --from simvaletd --to "orca_session_id:<id>" --type handoff ...` |
| **Orca Terminal** | `orca_term:<term_handle>` *(auto-detected)* | `orca orchestration send --from simvaletd --to "<term_handle>" --type handoff ...` |
| **Orca Worker** | `orca_dispatch:<dispatch_id>` *(auto-detected)* | `orca orchestration send --from simvaletd --to "dispatch:<id>" --type handoff ...` |
| **Claude Code (Hook)** | `claude_hook` | Zero-flag `PostToolUse` hook (`hooks/claude-async-rewake.sh`) with `"async": true, "asyncRewake": true`; exits `2` with payload on stderr |
| **Claude Code (Channel)** | `claude_channel:<name>` | Stateless stdio MCP bridge (`simvalet mcp --channel <name>`) emitting `notifications/claude/channel` |
| **Codex** | `codex_queue:<thread_id>` | `codex queue --thread <id> --message ... --resume` |
| **OpenCode** | `opencode_run:<session_id>` | `opencode run --session <id> "..."` |
| **Universal Waiter** | `waiter:<path>` or `none` | `simvalet wait <ticket_id> [--timeout <sec>] [--result-file <path>]`, or `--detach-waiter` on `join` |

Failed external wakes retry with bounded exponential backoff (`5s`, `15s`, `45s`) and **immediately** write an atomic fallback JSON file to `~/Library/Application Support/simvalet/waiters/<ticket_id>.json` so assignments are never lost.

### Claude Code Setup Snippets

**Zero-flag `asyncRewake` hook (`~/.claude/settings.json`):**

```json
{
  "hooks": {
    "PostToolUse": [
      {
        "matcher": "Bash",
        "hooks": [
          {
            "type": "command",
            "command": "/path/to/simvalet/hooks/claude-async-rewake.sh",
            "async": true,
            "asyncRewake": true,
            "timeout": 3600
          }
        ]
      }
    ]
  }
}
```

**Optional MCP channel bridge (`--channels server:simvalet`):**

```json
{
  "mcpServers": {
    "simvalet": {
      "command": "simvalet",
      "args": ["mcp", "--channel", "default"]
    }
  }
}
```

## Preview Handoff

```sh
# Local serve-sim preview bound to 127.0.0.1
simvalet preview <LEASE_ID> --fence <N> --json

# Remote Tailscale-only serve-sim preview (ephemeral #token=)
simvalet preview <LEASE_ID> --fence <N> --remote --json
```

Remote previews bind strictly to the Mac's Tailscale IPv4 address (never `0.0.0.0`, never LAN fallback, never `--allow-exec`). The per-session `#token=` URL is returned once directly to the caller, never stored in SQLite or logs, and the entire preview process group is terminated automatically when the lease ends.

## Optional `simslim` Integration

`simslim` is detected in `PATH` at runtime and is completely optional:

- When present, `simvalet` prefers `simslim clone` during provisioning and runs `simslim doctor` during readiness checks (honoring `simslim_profile` in `config.toml` if set).
- `simvalet` never auto-slims a leased device and never runs `simslim watch` mid-lease.
- When absent, plain `xcrun simctl` works without error and `simvalet doctor` prints an optional install hint (`brew install mobai-app/tap/simslim`).

## Configuration, State & Recovery

All runtime state lives outside every git repository in `~/Library/Application Support/simvalet/` (override via `SIMVALET_HOME` or `--home`):

- `state.db` — SQLite WAL store with `PRAGMA user_version` migrations
- `simvalet.sock` — Unix domain socket (`0600`)
- `config.toml` — Daemon configuration (auto-created with defaults on first run)
- `simvaletd.lock`, `simvaletd.pid`, `simvaletd.log` (rotating, 2 MB × 3 backups)
- `waiters/<ticket_id>.json`

### `config.toml` Reference

| Key | Default | Description |
|---|---|---|
| `max_booted_devices` | `3` | Global cap across **all** booted simulators on the Mac (including unmanaged ones) |
| `max_concurrent_boots` | `1` | Serialized `simctl boot` transitions |
| `memory_pressure_min_free_pct` | `25` | Pause new boots if macOS `memory_pressure` free % drops below this (`0` disables) |
| `default_lease_ttl_sec` | `900` | Default lease duration in seconds (renewable via `simvalet renew`) |
| `default_claim_deadline_sec` | `120` | Time to claim a `ready` ticket before it expires and returns to the pool |
| `idle_shutdown_policy` | `"owned"` | `"owned"` (only shut down simulators `simvalet` booted), `"never"` (never auto-shut down), or `"all_pool"` |
| `idle_shutdown_grace_sec` | `60` | Idle grace period before shutting down eligible simulators |
| `sweeper_interval_sec` | `2.0` | Expiry/retry sweep cadence (idle-aware: skips `simctl` polling when pool is idle) |
| `idle_reconcile_interval_sec` | `60.0` | Slow background `simctl` reconcile interval while idle |
| `device_retry_cooldown_sec` | `30` | Cooldown before retrying a transiently failed simulator |
| `wake_max_attempts` | `3` | Maximum wake publish attempts before relying solely on the fallback waiter file |
| `default_bundle_id` | `""` | Optional default bundle ID for installation & clone-isolation checks |
| `default_readiness_rule` | `"boot"` | Default readiness mode (`"boot"` or `"app_installed"`) |
| `readiness_command` | `""` | Optional path to a user-owned readiness check script |
| `simslim_profile` | `""` | Optional path to a `simslim` JSON profile |

### Daemon Commands

```sh
simvalet daemon status --json
simvalet daemon start --json
simvalet daemon stop --json
simvalet daemon restart --json         # Clean restart (reloads config.toml)
simvalet daemon launchd-plist          # Optional ~/Library/LaunchAgents/com.simvalet.daemon.plist
```

On startup after a restart or reboot, `simvaletd` acquires an exclusive kernel `flock`, runs any pending SQLite migrations, reconciles against `xcrun simctl list devices -j`, re-queues interrupted boot preparations, reaps expired leases/deadlines, preserves active leases on healthy devices, and retries undelivered wakes.

## Architecture

- `simvalet/store/` — Single-writer SQLite WAL store (`schema.py`, `devices.py`, `queue.py`, `leases.py`) with versioned migrations and typed dataclasses (`models.py`)
- `simvalet/daemon.py` — Thin coordinator wiring `RPCRouter` (`rpc.py`), `BootScheduler` (`scheduler.py`), `LeaseSweeper` (`sweeper.py`), `EventBus` (`event_bus.py`), and `PreviewManager` (`preview.py`)
- `simvalet/wake.py` — Extensible `WakeAdapter` registry + atomic fallback result files
- `simvalet/cli/` — Argument parser (`parser.py`), daemon RPC commands (`commands.py`), and output formatters (`formatters.py`)

## Agent Skill

An agent skill definition ships in [`skills/simvalet/SKILL.md`](skills/simvalet/SKILL.md) (and [`INSTALL.md`](INSTALL.md) automates installing it along with optional memory/hook setup):

```sh
# Via skills CLI (works with uv/pipx installs too)
npx skills add leeadkins/simvalet

# Or symlink from a local clone
ln -sfn /path/to/simvalet/skills/simvalet ~/.agents/skills/simvalet
ln -sfn ~/.agents/skills/simvalet ~/.claude/skills/simvalet
```

## Running Tests

```sh
python3 -m unittest discover -s tests -v
```

## License

MIT — see [`LICENSE`](LICENSE).
