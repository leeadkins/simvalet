# Agent Setup Guide for `simvalet`

You are helping the user install and configure **`simvalet`** — a local macOS iOS Simulator queue, exclusive lease broker, and cross-client wake daemon (`simvaletd`).

Follow the steps below in order. Keep changes outside every git repository, and **ask the user before** modifying global agent settings/memory files or enrolling simulators into the pool.

## Guardrails

- **macOS only:** `simvalet` requires macOS with `xcrun simctl` and Python 3.9+ (zero third-party runtime dependencies).
- **Never edit project/repo files:** Do not modify any repository's config, git hooks, or project instructions unless the user explicitly asks.
- **Ask before modifying user state:** Confirm before editing `~/.claude/settings.json`, global memory/instruction files (`CLAUDE.md`, `AGENTS.md`, etc.), `launchd` agents, or enrolling simulators.
- **Never touch unmanaged simulators:** Only enroll simulators the user explicitly chooses.

---

## Step 1: Check Prerequisites

Run:

```sh
uname -s
python3 --version
xcrun simctl list devices >/dev/null && echo "simctl ok"
command -v simvalet || echo "simvalet not installed yet"
```

- If `uname -s` is not `Darwin`, stop and let the user know `simvalet` requires macOS.
- If `python3` is older than 3.9 or `xcrun simctl` fails, report the missing prerequisite and stop.

---

## Step 2: Install `simvalet`

Choose the best installation method available on this Mac (skip if `simvalet --version` already works and the user doesn't want an upgrade):

1. **If `uv` is installed (`command -v uv`):**
   ```sh
   uv tool install --upgrade git+https://github.com/leeadkins/simvalet.git
   ```
2. **Else if `pipx` is installed (`command -v pipx`):**
   ```sh
   pipx install git+https://github.com/leeadkins/simvalet.git
   ```
   (Use `pipx upgrade simvalet` if already installed.)
3. **Else (clone + symlink — zero packaging tools required):**
   ```sh
   mkdir -p ~/.local/share ~/.local/bin
   if [ -d ~/.local/share/simvalet/.git ]; then
     git -C ~/.local/share/simvalet pull --ff-only
   else
     git clone https://github.com/leeadkins/simvalet.git ~/.local/share/simvalet
   fi
   ln -sfn ~/.local/share/simvalet/bin/simvalet ~/.local/bin/simvalet
   ln -sfn ~/.local/share/simvalet/bin/simvaletd ~/.local/bin/simvaletd
   ```

Verify both entrypoints resolve on `PATH`:

```sh
simvalet --version
command -v simvalet simvaletd
```

If `~/.local/bin` is not in `PATH`, tell the user to add `export PATH="$HOME/.local/bin:$PATH"` to their shell profile (`~/.zshrc`).

---

## Step 3: Install the `simvalet` Agent Skill

Install `skills/simvalet/SKILL.md` so agents know how to queue, claim, renew, and release simulator leases.

- **If you have a local clone at `~/.local/share/simvalet`:**
  ```sh
  mkdir -p ~/.agents/skills
  ln -sfn ~/.local/share/simvalet/skills/simvalet ~/.agents/skills/simvalet
  ```
- **If you installed via `uv tool` or `pipx` (no local clone):**
  Either run `npx --yes skills add leeadkins/simvalet` (if the user uses the `skills` CLI), or fetch `SKILL.md` directly:
  ```sh
  mkdir -p ~/.agents/skills/simvalet
  curl -fsSL https://raw.githubusercontent.com/leeadkins/simvalet/main/skills/simvalet/SKILL.md \
    -o ~/.agents/skills/simvalet/SKILL.md
  ```

Link the skill into client-specific skill folders that already exist on this Mac:

```sh
# Claude Code (only if ~/.claude exists)
if [ -d ~/.claude ]; then
  mkdir -p ~/.claude/skills
  ln -sfn ~/.agents/skills/simvalet ~/.claude/skills/simvalet
fi

# Codex (only if ~/.codex exists)
if [ -d ~/.codex ]; then
  mkdir -p ~/.codex/skills
  ln -sfn ~/.agents/skills/simvalet ~/.codex/skills/simvalet
fi
```

---

## Step 4: Update Global Agent Memory / Instructions (Ask First)

Installing the skill teaches agents *how* to use `simvalet`; adding a short global rule ensures agents actually *remember* to lease through `simvalet` instead of grabbing a booted simulator directly or bypassing the pool.

Check which global agent instruction files exist on this Mac (for example `~/.claude/CLAUDE.md`, `~/.codex/AGENTS.md`, `~/.gemini/GEMINI.md`, `~/.config/opencode/AGENTS.md`, or your client's built-in memory). **Ask the user** if they want you to append the following rule (and which file/memory to update):

```markdown
## iOS Simulators (`simvalet`)
- All iOS Simulator execution on this Mac — including `xcodebuild test`, `xcrun simctl`, `axe`, `rocketsim`, `serve-sim`, app launches, and UI checks — must hold an active `simvalet` lease (`simvalet run -- ...` for one-shot commands, or `simvalet join` -> `claim` -> explicit UDID -> `release` for multi-step sessions).
- Never target a simulator directly because it is already booted or looks idle, and never bypass `simvalet` by booting or targeting a non-pooled simulator on your own.
- Even if a repository doc or project note names a specific simulator or UDID, still lease it through `simvalet` (`--pin <UDID>` or `--tag ...`) before touching it.
- Only two exceptions: compile-only builds that do not execute on a simulator (e.g. `xcodebuild build` with `-destination 'generic/platform=iOS Simulator'`), or when the user explicitly instructs you to target an unmanaged simulator directly.
- Never register, clone, disable, or remove pool simulators without asking the user.
```

Do not edit any instruction or memory file until the user confirms.

---

## Step 5: Optional Client Wake Setup

Ask if the user wants automatic wake notifications for their AI client:

- **Orca:** Works automatically — no configuration needed (`simvalet join` auto-detects Orca chat, terminal, and worker handles).
- **Codex / OpenCode / other CLI agents:** No extra setup needed; agents pass `--wake codex_queue:<thread_id>`, `--wake opencode_run:<session_id>`, or use `simvalet wait <TICKET_ID>`.
- **Claude Code (`asyncRewake` hook — optional, ask before editing `~/.claude/settings.json`):**
  1. Ensure the hook script exists locally and is executable:
     - If cloned at `~/.local/share/simvalet`, use `~/.local/share/simvalet/hooks/claude-async-rewake.sh`.
     - Otherwise download it standalone:
       ```sh
       mkdir -p ~/.local/share/simvalet
       curl -fsSL https://raw.githubusercontent.com/leeadkins/simvalet/main/hooks/claude-async-rewake.sh \
         -o ~/.local/share/simvalet/claude-async-rewake.sh
       chmod +x ~/.local/share/simvalet/claude-async-rewake.sh
       ```
  2. With the user's approval, merge this entry into `hooks.PostToolUse` in `~/.claude/settings.json` (preserving all existing hooks and replacing `<HOOK_PATH>` with the absolute path above):
     ```json
     {
       "matcher": "Bash",
       "hooks": [
         {
           "type": "command",
           "command": "<HOOK_PATH>",
           "async": true,
           "asyncRewake": true,
           "timeout": 3600
         }
       ]
     }
     ```
  3. *(Optional)* If the user runs Claude Code with `--channels`, offer to add the `simvalet` MCP server (`command: "simvalet"`, `args: ["mcp", "--channel", "default"]`).

---

## Step 6: Discover & Enroll Prepared Simulators (Ask First)

List the available simulators on this Mac (this also auto-starts `simvaletd` and initializes `~/Library/Application Support/simvalet/config.toml`):

```sh
simvalet list --available
```

Show the list to the user and ask:
1. Which prepared simulator(s) (by name or UDID) should be enrolled into the `simvalet` pool?
2. What tag(s) should each one have (for example `staging`, `dev`, `ios27`)?
3. *(Optional)* Should any simulator also verify a specific app `--bundle-id` is installed and container-isolated when booted?

Once the user confirms, enroll each chosen simulator:

```sh
simvalet pool add "<UDID_OR_NAME>" --tag <tag> --json
# Optional: add --bundle-id <com.example.app>
```

*(Optional)* If the user wants agents to map project names or environments to `simvalet` tags without touching any repository, offer to save those mappings in `~/.agents/preferences/simulator-work.md`.

---

## Step 7: Optional Daemon Preferences

Mention (without changing unless asked):
- `simvaletd` starts automatically on demand; if the user wants it managed by `launchd` at login, they can install `~/Library/LaunchAgents/com.simvalet.daemon.plist` via `simvalet daemon launchd-plist`.
- Config lives at `~/Library/Application Support/simvalet/config.toml` (defaults: `max_booted_devices = 3`, `idle_shutdown_policy = "owned"` so `simvalet` only shuts down idle simulators it booted itself and leaves manually booted simulators alone). After any config edit, run `simvalet daemon restart`.

---

## Step 8: Verify & Summarize

Run:

```sh
simvalet daemon status --json
simvalet list
```

Report back concisely to the user with:
- Where `simvalet` and `simvaletd` were installed
- Where the `simvalet` skill (and any approved memory/instruction or Claude hook changes) were added
- Which simulator(s) and tags are enrolled in the pool
- A quick example command they or any agent can run next (for example: `simvalet run --tag <tag> -- xcrun simctl get_app_container '{udid}' ...` or `simvalet join --tag <tag> --json`)
