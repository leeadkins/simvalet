# simvalet

`simvalet` is a local macOS iOS Simulator queue, exclusive lease broker, and cross-client wake daemon (`simvaletd`).

When multiple agents, scripts, or workflows share a finite set of already-prepared iOS Simulators on one Mac, `simvalet` turns simulator contention into an explicit FIFO queue: callers join and get a ticket immediately, get woken when a matching simulator is booted and ready, hold it under an exclusive fenced lease, and release it for warm handoff to the next waiter.

`simvalet` is strictly simulator tooling — it has **no** git, worktree, or repository integration, never edits project config files, never touches unmanaged simulators, and never stores credentials.

## Requirements

- macOS with Xcode Command Line Tools (`xcrun simctl`)
- Python 3.9+ (uses system `/usr/bin/python3` with zero third-party dependencies)
- Optional: [`simslim`](https://github.com/mobai-app/simslim), [`serve-sim`](https://www.npmjs.com/package/serve-sim), and Tailscale (for remote previews)

## Quick Start

Install with `pip` / `pipx`, or symlink `./bin/simvalet` onto your `PATH` (uses system `/usr/bin/python3` with zero third-party dependencies):

```sh
# Option A: zero-install symlink
ln -sfn /path/to/simvalet/bin/simvalet ~/.local/bin/simvalet

# Option B: install via pipx / pip
pipx install .
```

`simvaletd` starts automatically on demand. All commands support `--json`.

### 1. Register Prepared Simulators

`simvalet` only manages simulators you explicitly enroll. Unmanaged simulators (including user Xcode simulators) are never modified or shut down, though **all** booted simulators on the Mac count against `max_booted_devices` (default `3`).

```sh
# Inspect simulator availability, boot headroom, and optional tools
simvalet doctor --udid <UDID> --json

# Register prepared simulators with whatever tags your callers use
simvalet pool add <UDID_1> --tag staging --tag ios27 --json
simvalet pool add <UDID_2> --tag staging --tag ios27 --json

# Manage pool membership
simvalet pool disable <UDID_1>
simvalet pool enable <UDID_1>
simvalet pool rm <UDID_1>
```

#### Readiness Checks

By default, readiness is **boot-level (`boot`)**:
- **Offline (`pool add` / `doctor`):** simulator exists and `isAvailable == true` in `xcrun simctl`, plus optional `simslim doctor` if installed.
- **Online (before handoff):** `xcrun simctl bootstatus <udid>` exits `0`, plus optional `simslim doctor` if installed.

Two optional, user-controlled extensions are supported without baking app logic into `simvalet`:
- **App installation & clone isolation (`--bundle-id <id>`):** verifies the app bundle and data container exist, and (when booted) asserts `get_app_container` paths contain `/Devices/<UDID>/`.
- **Custom readiness hook (`readiness_command` in `config.toml`):** runs your own local script with `SIMVALET_UDID`, `SIMVALET_STATE`, `SIMVALET_TIER`, and `SIMVALET_BUNDLE_ID` in the environment (exit `0` = ready).

#### Provisioning Clones (Admin-Only)

Cloning is never performed on lease. To provision a new pool slot from a **shut-down** prepared simulator:

```sh
simvalet pool clone <SOURCE_UDID> --name "Pool Slot 3" --tag staging --bundle-id com.example.app --register --json
```

When `--bundle-id` is supplied, `simvalet` boots the clone, re-installs the app bundle onto the clone (avoiding the CoreSimulator stale-source-UDID container bug), verifies `/Devices/<CLONE_UDID>/` container isolation, and shuts the clone down. Prefers `simslim clone` when `simslim` is installed, falling back to `xcrun simctl clone`.

### 2. Join, Claim, Renew, Release

```sh
# Join the FIFO queue (returns immediately with a ticket)
simvalet join --tag staging --caller my-session --json

# Claim a ready ticket -> returns lease_id, udid, fence_token, expires_at
simvalet claim <TICKET_ID> --json

# Extend an active lease (stale fence tokens return ERR_STALE_FENCE)
simvalet renew <LEASE_ID> --fence <N> --ttl 900 --json

# Release early (keeps device booted for warm handoff to the next matching waiter)
simvalet release <LEASE_ID> --fence <N> --json

# Cancel a waiting or unclaimed ticket
simvalet cancel <TICKET_ID> --json

# Inspect pool devices, active leases, queue, and global boot headroom
simvalet list --json
```

Pass the returned `udid` explicitly to `xcrun simctl`, `xcodebuild -destination id=<UDID>`, or your UI automation tool rather than mutating project config files.

### 3. Pinning vs. Soft Affinity

- **Default (unpinned):** Strict FIFO (`seq ASC`) with soft affinity by opaque `--caller <key>`. If the caller's last device is idle, it is preferred; if busy, another matching idle device is assigned immediately (no starvation).
- **Pinned (`--pin <UDID>`):** Waits exclusively for `<UDID>` and never accepts a substitute. Waits indefinitely by default, or expires when given an explicit `--deadline <seconds>`:

```sh
simvalet join --pin <UDID> --json                # wait indefinitely
simvalet join --pin <UDID> --deadline 300 --json # give up after 300s
```

### 4. Cross-Client Wake Adapters

Pass `--wake <kind:target>` on `join` (or omit inside Orca to auto-detect from environment variables):

| Client | `--wake` Value | Delivery Mechanism |
|---|---|---|
| **Orca Chat** | `orca_chat:<session_id>` *(auto-detected)* | `orca orchestration send --to "orca_session_id:<id>" --type status ...` |
| **Orca Terminal** | `orca_term:<term_handle>` *(auto-detected)* | `orca orchestration send --to "<term_handle>" --type status ...` |
| **Orca Worker** | `orca_dispatch:<dispatch_id>` *(auto-detected)* | `orca orchestration send --to "dispatch:<id>" --type status ...` |
| **Claude Code (Hook)** | `claude_hook` | Zero-flag `PostToolUse` hook (`hooks/claude-async-rewake.sh`) with `"async": true, "asyncRewake": true`; waits over the daemon socket and exits `2` with the payload on stderr |
| **Claude Code (Channel)** | `claude_channel:<name>` | Stateless stdio MCP bridge (`simvalet mcp --channel <name>`) emitting `notifications/claude/channel` |
| **Codex** | `codex_queue:<thread_id>` | `codex queue --thread <id> --message ... --resume` |
| **OpenCode** | `opencode_run:<session_id>` | `opencode run --session <id> "..."` |
| **Universal Waiter** | `waiter:<path>` or `none` | `simvalet wait <ticket_id> [--timeout <sec>] [--result-file <path>]`, or `--detach-waiter` on `join` |

Any failed external wake automatically writes a fallback JSON file to `~/Library/Application Support/simvalet/waiters/<ticket_id>.json` so assignments are never lost.

### 5. Preview Handoff

```sh
# Local serve-sim preview bound to 127.0.0.1
simvalet preview <LEASE_ID> --fence <N> --json

# Remote Tailscale-only serve-sim preview (ephemeral #token=)
simvalet preview <LEASE_ID> --fence <N> --remote --json
```

Remote previews bind strictly to the Mac's Tailscale IPv4 address (never `0.0.0.0`, never LAN fallback, never `--allow-exec`). The per-session `#token=` URL is returned once directly to the caller, never stored in SQLite or logs, and the preview process is terminated automatically when the lease ends.

### 6. Optional `simslim` Integration

`simslim` is detected in `PATH` at runtime and is completely optional:

- When present, `simvalet` prefers `simslim clone` during provisioning and runs `simslim doctor` during readiness checks (honoring `simslim_profile` in `config.toml` if set).
- `simvalet` never auto-slims a leased device and never runs `simslim watch` mid-lease.
- When absent, plain `xcrun simctl` works without error and `simvalet doctor` prints an optional install hint (`brew install mobai-app/tap/simslim`).

## State, Configuration & Recovery

All runtime state lives outside every git repository in `~/Library/Application Support/simvalet/` (override via `SIMVALET_HOME` or `--home`):

- `state.db` — SQLite WAL store (`devices`, `tickets`, `leases`, `affinity`)
- `simvalet.sock` — Unix domain socket (`0600`)
- `config.toml` — Daemon settings (`max_booted_devices = 3`, `max_concurrent_boots = 1`, `memory_pressure_min_free_pct = 25`, `default_lease_ttl_sec = 900`, `default_claim_deadline_sec = 120`, `idle_shutdown_policy = "owned"` [`"owned"` | `"never"` | `"all_pool"`], `idle_shutdown_grace_sec = 60`, optional `default_bundle_id`, `readiness_command`, `simslim_profile`)

By default (`idle_shutdown_policy = "owned"`), `simvalet` only auto-shuts down idle pool simulators that `simvalet` itself booted; simulators you booted manually are left running. Set `idle_shutdown_policy = "never"` to disable automatic idle shutdown completely, or `"all_pool"` to shut down any idle registered pool device after the grace period.
- `simvaletd.lock`, `simvaletd.pid`, `simvaletd.log`
- `waiters/<ticket_id>.json`

```sh
simvalet daemon status --json
simvalet daemon start --json
simvalet daemon stop --json
simvalet daemon launchd-plist   # Optional ~/Library/LaunchAgents/com.simvalet.daemon.plist
```

On startup after a restart or reboot, `simvaletd` acquires an exclusive `flock`, reconciles SQLite state against `xcrun simctl list devices -j`, re-queues interrupted boot preparations, reaps expired leases/deadlines, preserves active leases on healthy devices, and retries undelivered wakes.

## Agent Skill

An agent skill definition ships in [`skills/simvalet/SKILL.md`](skills/simvalet/SKILL.md). Symlink it into your agent's skill directory if desired:

```sh
ln -sfn /path/to/simvalet/skills/simvalet ~/.agents/skills/simvalet
ln -sfn ../../.agents/skills/simvalet ~/.claude/skills/simvalet
```

## Running Tests

```sh
/usr/bin/python3 -m unittest discover -s tests -v
```

## License

MIT — see [`LICENSE`](LICENSE).
