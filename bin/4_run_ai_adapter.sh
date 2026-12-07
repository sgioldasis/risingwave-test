#!/bin/bash
# Start the System One adapter for ai_decide (port 8011), supervised.
#
# Bridges RisingWave's ai_decide() protocol to the team's Anthropic-style LLM
# gateway. The gateway token comes from the environment (devbox/.claude
# settings style env: ANTHROPIC_BASE_URL / ANTHROPIC_AUTH_TOKEN / model) and
# never enters RisingWave — the demo SQL passes a dummy Bearer key which the
# adapter ignores. See scripts/systemone_adapter.py.
#
# model_url for ai_decide: http://host.docker.internal:8011/v1/systemone
# (8010 is the starrocks container's published Arrow Flight port — keep clear.)
set -e

cd "$(dirname "$0")/.."

# Gateway config, in order: existing environment -> repo .env (gitignored;
# add ANTHROPIC_BASE_URL / ANTHROPIC_AUTH_TOKEN there on a fresh clone)
# -> this machine's Claude Code settings (~/.claude/settings.json).
if [ -z "$ANTHROPIC_AUTH_TOKEN" ] && [ -f .env ]; then
    set -a
    . ./.env
    set +a
fi
if [ -z "$ANTHROPIC_AUTH_TOKEN" ] && [ -f "$HOME/.claude/settings.json" ]; then
    # Pull the gateway config from Claude Code settings without echoing it.
    export ANTHROPIC_BASE_URL="$(python3 -c "import json;print(json.load(open('$HOME/.claude/settings.json'))['env']['ANTHROPIC_BASE_URL'])")"
    export ANTHROPIC_AUTH_TOKEN="$(python3 -c "import json;print(json.load(open('$HOME/.claude/settings.json'))['env']['ANTHROPIC_AUTH_TOKEN'])")"
    export ANTHROPIC_MODEL="$(python3 -c "import json;print(json.load(open('$HOME/.claude/settings.json'))['env'].get('ANTHROPIC_MODEL','glm-5.3-flash'))")"
fi

export PORT="${PORT:-8011}"

if [ -z "$ANTHROPIC_AUTH_TOKEN" ] || [ -z "$ANTHROPIC_BASE_URL" ]; then
    cat >&2 <<'EOF'
❌ LLM gateway credentials not configured.

Set them in one of (first match wins):
  1. the environment:        export ANTHROPIC_BASE_URL=... ANTHROPIC_AUTH_TOKEN=...
  2. the repo .env (gitignored; never commit it):
       ANTHROPIC_BASE_URL: "https://your-gateway"
       ANTHROPIC_AUTH_TOKEN: "llm_..."
  3. ~/.claude/settings.json (Claude Code's own gateway config)
EOF
    exit 1
fi

if lsof -ti :$PORT -sTCP:LISTEN >/dev/null 2>&1; then
    echo "✅ systemone-adapter already running on :$PORT"
    exit 0
fi

echo "=== Starting systemone-adapter on :$PORT (supervised) ==="
while true; do
    uv run python scripts/systemone_adapter.py
    rc=$?
    echo "⚠️  systemone-adapter exited (rc=$rc) — restarting in 2s" >&2
    sleep 2
done
