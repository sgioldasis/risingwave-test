#!/bin/bash

# One-click bootstrap for the three Superset dashboards (port 3002):
#   - Funnel Dashboard (/superset/dashboard/funnel-dashboard)
#   - Wallet Upsert Demo (/superset/dashboard/wallet-upsert-demo)
#   - StarRocks Query Rewrite Demo (/superset/dashboard/query-rewrite-demo)
#
# Starts every container those dashboards need (RisingWave cluster, Redpanda,
# MinIO + Lakekeeper, Postgres, Dagster, the StarRocks FE/CN/init trio, and
# Superset + its asset-import init), waits for readiness, launches the
# starrocks_demo_setup_job Dagster run (the union job that builds all
# RisingWave/StarRocks objects for all three dashboards -- see
# orchestration/definitions.py), then starts the funnel and wallet producers
# in the background if they aren't already running.
#
# Re-click safety: if either producer is already running, the setup job is
# SKIPPED (rebuilding wallet_transactions while a producer writes is the
# known bad order -- see the caveat on starrocks_demo_setup_job itself), and
# the script finishes in seconds. Cold stack -> expect ~2-3 minutes for the
# setup job. Stop Everything (6_down.sh) tears the set down like any other.
#
# Needs the VPN on (Databricks UC access for the databricks_uc catalog).

set -e

START_SECONDS=$SECONDS

echo "=== Starting the containers the Superset dashboards need ==="
SERVICES="redpanda redpanda-init redpanda-console minio-0 lakekeeper lakekeeper-bootstrap lakekeeper-migrate lakekeeper-db meta-node-0 compute-node-0 frontend-node-0 compactor-0 compactor-1 postgres-0 dagster-webserver dagster-daemon starrocks starrocks-cn starrocks-init hms superset superset-init cloudbeaver"
if ! docker compose up -d $SERVICES; then
    echo "❌ Container start failed — are the images built? Run ./bin/1_up.sh once" \
         "on a working network (VPN off) to build/pull them, then retry." >&2
    exit 1
fi

wait_dagster() {
    for i in $(seq 1 60); do
        state=$(docker inspect -f '{{.State.Health.Status}}' dagster-webserver 2>/dev/null || echo missing)
        if [ "$state" = "healthy" ]; then
            echo "✅ Dagster is ready."
            return 0
        fi
        if [ "$i" -eq 60 ]; then
            echo "❌ dagster-webserver did not become healthy after 2 minutes:" >&2
            docker compose ps dagster-webserver dagster-daemon >&2
            return 1
        fi
        sleep 2
    done
}

wait_one_shot() {
    # $1 = container name, $2 = what it proves, $3 = timeout seconds
    local name="$1" what="$2" timeout="${3:-300}"
    for i in $(seq 1 $((timeout / 2))); do
        state=$(docker inspect -f '{{.State.Status}} {{.State.ExitCode}}' "$name" 2>/dev/null || echo missing)
        case "$state" in
            "exited 0")
                echo "✅ $what"
                return 0
                ;;
            exited*)
                echo "❌ $name failed: $state" >&2
                docker logs --tail 80 "$name" >&2 || true
                return 1
                ;;
        esac
        if [ "$i" -eq $((timeout / 2)) ]; then
            echo "❌ $name did not complete after ${timeout}s:" >&2
            docker compose ps "$name" >&2
            return 1
        fi
        sleep 2
    done
}

wait_dagster
wait_one_shot starrocks-init "StarRocks is ready (FE + CN healthy, catalogs initialized)." 300
wait_one_shot superset-init "Superset is ready (dashboards imported)." 300

# CloudBeaver (StarRocks web UI, :8978): finish its one-time setup over the
# API (admin user + the three demo connections) if a fresh workspace needs
# it; seconds and a no-op otherwise. Non-fatal — the UI stays manually
# usable if this fails.
echo "=== Setting up CloudBeaver (admin + demo connections) ==="
python3 scripts/setup_cloudbeaver.py \
    || echo "⚠️  CloudBeaver setup failed — open http://localhost:8978 and configure manually" >&2

# System One adapter (:8011) for the AI Risk demo: RisingWave's ai_risk UDF
# calls it per purchase; it bridges to the LLM gateway (token from env /
# .env / ~/.claude/settings.json, never RisingWave). Port-guarded + supervised;
# detached like the producers so the runner's cleanup can't take it down.
# (8010 is the starrocks container's published Arrow Flight port.)
if lsof -ti :8011 -sTCP:LISTEN >/dev/null 2>&1; then
    echo "✅ systemone-adapter already running (AI Risk demo)."
else
    echo "=== Starting the systemone-adapter (AI Risk demo, :8011) ==="
    python3 -c "import subprocess; subprocess.Popen(['./bin/4_run_ai_adapter.sh'], stdout=open('/tmp/systemone_adapter.log','w'), stderr=subprocess.STDOUT, start_new_session=True)"
    sleep 3
    lsof -ti :8011 -sTCP:LISTEN >/dev/null 2>&1 \
        && echo "✅ systemone-adapter up (log: /tmp/systemone_adapter.log)." \
        || echo "⚠️  adapter did not come up — check /tmp/systemone_adapter.log; the AI Risk tab will show 'Degraded'" >&2
fi

PRODUCER_RUNNING=$(pgrep -f "scripts/producer.py" || true)
WALLET_PRODUCER_RUNNING=$(pgrep -f "scripts/wallet_producer.py" || true)

if [ -n "$PRODUCER_RUNNING" ] || [ -n "$WALLET_PRODUCER_RUNNING" ]; then
    echo "=== Producer already running — SKIPPING starrocks_demo_setup_job ==="
    echo "   (rebuilding wallet_transactions while a producer writes is the known"
    echo "    bad order; stop the producer(s) or run 6_down.sh if you want a full rebuild)"
else
    echo "=== Launching starrocks_demo_setup_job (all three dashboards' objects) ==="
    echo "   Cold stack: expect ~2-3 minutes (measured 149s end-to-end). Streaming the run status below."
    RUN_ID=$(python3 - <<'PYEOF'
import json, urllib.request

body = json.dumps({
    "query": """mutation Launch($ep: ExecutionParams!) { launchRun(executionParams: $ep) {
        ... on LaunchRunSuccess { run { runId } }
        ... on PythonError { message }
        ... on InvalidSubsetError { message }
    } }""",
    "variables": {"ep": {
        "runConfigData": "{}",
        "selector": {
            "jobName": "starrocks_demo_setup_job",
            "repositoryLocationName": "orchestration.definitions",
            "repositoryName": "__repository__",
        },
    }},
}).encode()
req = urllib.request.Request("http://localhost:3000/graphql", body, {"Content-Type": "application/json"})
resp = json.loads(urllib.request.urlopen(req, timeout=60).read())
data = resp["data"]["launchRun"]
if "run" not in data:
    print("LAUNCH_FAILED:" + json.dumps(data), flush=True)
else:
    print(data["run"]["runId"])
PYEOF
    )
    if ! [[ "$RUN_ID" =~ ^[0-9a-f-]{36}$ ]]; then
        echo "❌ Failed to launch starrocks_demo_setup_job: $RUN_ID" >&2
        exit 1
    fi
    echo "   Run id: $RUN_ID"

    python3 - "$RUN_ID" <<'PYEOF'
import json, sys, time, urllib.request

RUN = sys.argv[1]

def gql(q):
    req = urllib.request.Request(
        "http://localhost:3000/graphql",
        json.dumps({"query": q}).encode(),
        {"Content-Type": "application/json"},
    )
    return json.loads(urllib.request.urlopen(req, timeout=60).read())

Q = ('query { runOrError(runId: "%s") { __typename '
     '... on Run { status stepStats { stepKey status } } '
     '... on PythonError { message } } }' % RUN)

last_steps = None
deadline = time.time() + 40 * 60
while True:
    if time.time() > deadline:
        print("❌ starrocks_demo_setup_job did not reach a terminal state in 40 minutes.", flush=True)
        raise SystemExit(1)
    try:
        r = gql(Q)["data"]["runOrError"]
        if r.get("message") and r.get("__typename") == "PythonError":
            print("❌ GraphQL error fetching run:", r["message"], flush=True)
            raise SystemExit(1)
        status = r.get("status")
        steps = sorted((s["stepKey"], s["status"]) for s in r.get("stepStats", []))
        if steps != last_steps:
            for key, st in steps:
                print(f"   [{st}] {key}", flush=True)
            last_steps = steps
        if status in ("SUCCESS", "FAILURE", "CANCELED"):
            if status == "SUCCESS":
                print("✅ starrocks_demo_setup_job finished successfully.", flush=True)
            else:
                print(f"❌ starrocks_demo_setup_job ended with {status}.", flush=True)
                for key, st in steps:
                    if st in ("FAILURE", "CANCELED"):
                        print(f"   failed step: {key}", flush=True)
                raise SystemExit(1)
            break
    except SystemExit:
        raise
    except Exception as e:
        print("   poll error:", e, flush=True)
    time.sleep(15)
PYEOF
fi

# === AI Risk demo objects (purchase_risk MV + ai_risk UDF) ===
# Idempotent (CREATE ... IF NOT EXISTS); needs src_purchase, which the setup
# job above created. Empty-topic backfill is trivial, so the MV starts
# adjudicating as soon as the producer below feeds purchases. Non-fatal: a
# failure only costs the AI Risk tab (it degrades to empty), never the dashboards.
echo "=== Creating the AI Risk demo objects (ai_risk UDF + purchase_risk MV) ==="
for i in 1 2 3; do
    psql -h localhost -p 4566 -U root -d dev -v ON_ERROR_STOP=1 -f sql/ai_decide_demo.sql >/dev/null 2>&1 && break
    echo "   attempt $i failed — retrying in 5s" >&2
    sleep 5
done
if psql -h localhost -p 4566 -U root -d dev -tAc "SELECT count(*) FROM purchase_risk" >/dev/null 2>&1; then
    echo "✅ purchase_risk MV live (AI Risk tab: http://localhost:4000 → AI Risk)."
else
    echo "⚠️  AI Risk objects not created — the AI Risk tab will show 'Degraded'" >&2
fi

# === Delta federation (delta_federation catalog over UC-minted storage) ===
# Part of the demo: the Flight benchmark and the Delta federation demo read
# this catalog, and UC mints a new storage path on every rebuild -- so the
# catalog must be re-pointed after every stack reset (CLAUDE.md). Verify
# first so re-clicks stay fast; a Databricks auth failure only WARNS (the
# three Superset dashboards don't query this catalog).
if docker exec starrocks mysql -h 127.0.0.1 -P 9030 -u root -N -e \
    "SELECT COUNT(*) FROM delta_federation.delta_fed.reverse_etl_company_source" >/dev/null 2>&1; then
    echo "✅ Delta federation catalog already live (delta_federation.delta_fed)."
else
    echo "=== Delta federation catalog missing/stale — setting it up ==="
    docker compose up -d hms >/dev/null 2>&1 || true
    for i in $(seq 1 30); do
        (echo > /dev/tcp/127.0.0.1/9083) 2>/dev/null && break
        sleep 2
    done
    if ./bin/3_setup_delta_federation.sh; then
        echo "✅ delta_federation catalog created and verified."
    else
        echo "⚠️  Delta federation setup FAILED — the dashboards still work, but the" >&2
        echo "    Flight benchmark / Delta demo need it. Check Databricks auth" >&2
        echo "    (databricks auth login --profile personal), then re-run" >&2
        echo "    bin/3_setup_delta_federation.sh." >&2
    fi
fi

echo "=== Starting producers (background, logs in /tmp) ==="
if [ -n "$PRODUCER_RUNNING" ]; then
    echo "✅ Funnel producer already running (pid $(echo "$PRODUCER_RUNNING" | head -1))."
else
    # start_new_session=True detaches the producer into its own process
    # group, so the runner cleaning up this script's process tree can't
    # take the producers down with it (plain nohup+disown does not).
    python3 -c "import subprocess; subprocess.Popen(['./bin/3_run_producer.sh', '1'], stdout=open('/tmp/funnel_producer.log','w'), stderr=subprocess.STDOUT, start_new_session=True)"
    echo "✅ Funnel producer started at 1 TPS (log: /tmp/funnel_producer.log)."
fi
if [ -n "$WALLET_PRODUCER_RUNNING" ]; then
    echo "✅ Wallet producer already running (pid $(echo "$WALLET_PRODUCER_RUNNING" | head -1))."
else
    python3 -c "import subprocess; subprocess.Popen(['./bin/3_run_wallet_producer.sh', '1'], stdout=open('/tmp/wallet_producer.log','w'), stderr=subprocess.STDOUT, start_new_session=True)"
    echo "✅ Wallet producer started at 1 TPS (log: /tmp/wallet_producer.log)."
fi

# Modern dashboard + ML serving (host processes, like the producers): started
# here so the whole app can be demoed right after this script finishes.
# Guarded by LISTEN-port checks so re-clicking the demo never restarts a
# running UI (a restart would blank the SSE state for a few seconds), and
# detached via start_new_session for the same reason as the producers.
echo "=== Starting the modern dashboard + ML serving ==="
API_RUNNING=$(lsof -ti :8000 -sTCP:LISTEN 2>/dev/null | head -1)
UI_RUNNING=$(lsof -ti :4000 -sTCP:LISTEN 2>/dev/null | head -1)
ML_SERVING_RUNNING=$(lsof -ti :8001 -sTCP:LISTEN 2>/dev/null | head -1)

if [ -n "$API_RUNNING" ] && [ -n "$UI_RUNNING" ]; then
    echo "✅ Modern dashboard already running (API :8000, UI :4000)."
else
    python3 -c "import subprocess; subprocess.Popen(['./bin/4_run_modern.sh'], stdout=open('/tmp/modern_dashboard.log','w'), stderr=subprocess.STDOUT, start_new_session=True)"
    echo "🚀 Modern dashboard starting (log: /tmp/modern_dashboard.log)."
fi
if [ -n "$ML_SERVING_RUNNING" ]; then
    echo "✅ ML serving already running (API :8001)."
else
    python3 -c "import subprocess; subprocess.Popen(['./bin/4_run_ml_serving.sh'], stdout=open('/tmp/ml_serving.log','w'), stderr=subprocess.STDOUT, start_new_session=True)"
    echo "🚀 ML serving starting (log: /tmp/ml_serving.log)."
fi

# Wait until all three answer, so the app can be shown immediately.
# API probe: /api/last-event-time reads in-memory state only -- with RW down
# /api/funnel/health burns ~2-3s on the bounded RW pre-check and would time
# out against a short -m.
for i in $(seq 1 45); do
    API_OK=$(curl -s -m 3 -o /dev/null -w '%{http_code}' http://localhost:8000/api/last-event-time || true)
    UI_OK=$(curl -s -m 2 -o /dev/null -w '%{http_code}' http://localhost:4000 || true)
    ML_OK=$(curl -s -m 2 -o /dev/null -w '%{http_code}' http://localhost:8001/health || true)
    if [ "$API_OK" = "200" ] && [ "$UI_OK" = "200" ] && [ "$ML_OK" = "200" ]; then
        echo "✅ Modern dashboard is up and serving (UI :4000, API :8000, ML :8001)."
        break
    fi
    if [ "$i" -eq 45 ]; then
        echo "⚠️  Dashboard/ML not fully up after 90s -- check /tmp/modern_dashboard.log and /tmp/ml_serving.log"
    fi
    sleep 2
done

# pgweb removed: CloudBeaver (started with the stack) covers Postgres browsing.

ELAPSED=$((SECONDS - START_SECONDS))
echo ""
echo "=== StarRocks Superset demo is up ==="
echo ""
echo "  ⏱️  Total time: $((ELAPSED / 60))m $((ELAPSED % 60))s (${ELAPSED}s)"
echo ""
echo "  📊 Superset:              http://localhost:3002 (admin / sr_poc_admin_2026)"
echo "  - Funnel Dashboard:       http://localhost:3002/superset/dashboard/funnel-dashboard/"
echo "  - Wallet Upsert Demo:     http://localhost:3002/superset/dashboard/wallet-upsert-demo/"
echo "  - Query Rewrite Demo:     http://localhost:3002/superset/dashboard/query-rewrite-demo/"
echo "    (the ON chart trails the OFF chart by 0-2 minutes -- the MV force-refreshes"
echo "     every 1 min, each refresh is a 20-46s full rebuild; see docs/SR_POC_QUERY_REWRITE_DEMO.md)"
echo "  🔍 Redpanda console:      http://localhost:9090"
echo "  🧭 CloudBeaver (StarRocks): http://localhost:8978 (admin / Sr_poc_admin_2026)"
echo "  ⚙️  Dagster:               http://localhost:3000"
echo "  📈 Modern dashboard:      http://localhost:4000 (API :8000, ML predictions :8001)"
