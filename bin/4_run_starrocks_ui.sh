#!/bin/bash
# StarRocks demo feature UI (port 4003) — one page per StarRocks feature,
# live charts straight from StarRocks :9030 through a stdlib API server.
#
#   http://localhost:4003
#
# Port-guarded + detached (start_new_session): re-running never restarts a
# live UI, and it survives the session that launched it (same reasoning as
# the producers in 3_run_starrocks_superset_demo.sh, which calls this too).
# Stop Everything (6_down.sh) stops it.

cd "$(dirname "$0")/.."

if lsof -ti :4003 -sTCP:LISTEN >/dev/null 2>&1; then
    echo "✅ StarRocks demo UI already running: http://localhost:4003"
    exit 0
fi

python3 -c "import subprocess; subprocess.Popen(['./.venv/bin/python','scripts/starrocks_demo_ui_server.py'], stdout=open('/tmp/starrocks_demo_ui.log','w'), stderr=subprocess.STDOUT, start_new_session=True)"

OK=""
for i in $(seq 1 5); do
    OK=$(curl -s -m 2 -o /dev/null -w '%{http_code}' http://localhost:4003/api/health || true)
    [ "$OK" = "200" ] && break
    sleep 2
done
if [ "$OK" = "200" ]; then
    echo "✅ StarRocks demo UI is up → http://localhost:4003 (log: /tmp/starrocks_demo_ui.log)"
else
    echo "⚠️  StarRocks demo UI not ready after ~10s -- check /tmp/starrocks_demo_ui.log" >&2
    exit 1
fi
