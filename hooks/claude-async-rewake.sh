#!/usr/bin/env bash
# Claude Code PostToolUse hook with `"asyncRewake": true`.
#
# When Claude runs `simvalet join ... --json` and receives a queued/preparing
# ticket, this hook waits over simvaletd's Unix socket and exits with code 2
# (writing the ready payload to stderr) when the simulator is assigned.
#
# Example ~/.claude/settings.json entry:
# {
#   "hooks": {
#     "PostToolUse": [
#       {
#         "matcher": "Bash",
#         "hooks": [
#           {
#             "type": "command",
#             "command": "/path/to/simvalet/hooks/claude-async-rewake.sh",
#             "async": true,
#             "asyncRewake": true,
#             "timeout": 3600
#           }
#         ]
#       }
#     ]
#   }
# }

set -euo pipefail

HOOK_INPUT="$(cat)"

SOURCE="${BASH_SOURCE[0]}"
while [[ -L "$SOURCE" ]]; do
  DIR="$(cd -P "$(dirname "$SOURCE")" && pwd)"
  SOURCE="$(readlink "$SOURCE")"
  [[ "$SOURCE" != /* ]] && SOURCE="$DIR/$SOURCE"
done
SCRIPT_DIR="$(cd -P "$(dirname "$SOURCE")" && pwd)"
if [[ -z "${SIMVALET_BIN:-}" ]]; then
  if [[ -x "$SCRIPT_DIR/../bin/simvalet" ]]; then
    SIMVALET_BIN="$SCRIPT_DIR/../bin/simvalet"
  else
    SIMVALET_BIN="$(command -v simvalet || echo "$HOME/.local/bin/simvalet")"
  fi
fi
PYTHON_BIN="${SIMVALET_PYTHON:-$(command -v python3 || echo /usr/bin/python3)}"

PARSED="$("$PYTHON_BIN" - "$HOOK_INPUT" <<'PY'
import json, re, sys

raw = sys.argv[1] if len(sys.argv) > 1 else ""
if not raw.strip():
    sys.exit(0)

try:
    data = json.loads(raw)
except Exception:
    sys.exit(0)

tool_input = data.get("tool_input") or {}
cmd = tool_input.get("command") or ""
if "simvalet" not in cmd or "join" not in cmd:
    sys.exit(0)

resp = data.get("tool_response")
text = ""
if isinstance(resp, dict):
    text = str(resp.get("stdout") or resp.get("content") or json.dumps(resp))
elif isinstance(resp, str):
    text = resp

ticket_id = ""
state = ""
try:
    parsed_resp = json.loads(text)
    if isinstance(parsed_resp, dict):
        ticket_id = str(parsed_resp.get("ticket_id") or parsed_resp.get("id") or "")
        state = str(parsed_resp.get("state") or "")
except Exception:
    m = re.search(r"\b(tkt_[0-9a-f]{16})\b", text)
    if m:
        ticket_id = m.group(1)

if not ticket_id:
    sys.exit(0)
if state in ("claimed", "released", "canceled", "expired", "failed"):
    sys.exit(0)
print(ticket_id)
PY
)"

if [[ -z "$PARSED" ]]; then
  exit 0
fi

exec "$SIMVALET_BIN" wait "$PARSED" --exit-code-2 --json
