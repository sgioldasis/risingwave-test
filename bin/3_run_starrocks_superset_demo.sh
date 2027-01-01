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
# the script finishes in seconds. Cold stack -> expect ~30-60s (parallel
# readiness gates; the setup job's dbt build dropped 81.9s -> 18.4s on
# 2027-01-01 after removing the two MVs' blocking SYNC-refresh post-hooks —
# their ASYNC schedules populate them right after CREATE). Stop Everything
# (6_down.sh) tears the set down like any other.
#
# DEFAULT (2026-12-20, user request): SR-only — starts without the 5
# RisingWave containers and builds only the SR-side objects
# (starrocks_demo_setup_sr_only_job). Demo-UI page 9, the AI Risk tab, and
# the modern dashboard stay down until RisingWave is added: tick "Start
# RisingWave too" in the script runner (passes --with-rw), or click ⏯️
# Pause/Resume (its resume runs a --setup-only --with-rw pass that builds
# anything missing). Needs the VPN on (Databricks UC access for databricks_uc).

set -e

NO_RW=1   # SR-only is the default; --with-rw opts into the full stack
SETUP_ONLY=0
for _arg in "$@"; do
    case "$_arg" in
        --with-rw) NO_RW=0 ;;
        --no-rw)   NO_RW=1 ;;   # accepted for backward compatibility
        --setup-only) SETUP_ONLY=1 ;;
    esac
done

SECONDS=0
# every milestone stamped with the script's own elapsed seconds — the startup
# breakdown is visible in the log instead of guessed at
log() { echo "[$((SECONDS))s] $*"; }

RW_SERVICES="meta-node-0 compute-node-0 frontend-node-0 compactor-0 compactor-1"
BASE_SERVICES="redpanda redpanda-init redpanda-console minio-0 lakekeeper lakekeeper-bootstrap lakekeeper-migrate lakekeeper-db postgres-0 dagster-webserver dagster-daemon starrocks starrocks-cn starrocks-init superset superset-init cloudbeaver trino"
if [ "$SETUP_ONLY" = "1" ]; then
    # --setup-only (invoked by 3_toggle_risingwave.sh's resume): the stack is
    # already up — skip container start, gates and CloudBeaver, and go
    # straight to the probe -> job -> producers -> adapter -> dashboard flow.
    if [ "$(docker inspect -f '{{.State.Status}}' starrocks 2>/dev/null)" != "running" ]; then
        echo "❌ --setup-only needs the StarRocks stack up — click 📊 StarRocks Demo first." >&2
        exit 1
    fi
    log "=== Setup-only pass: stack up — skipping container start and gates ==="
else
if [ "$NO_RW" = "1" ]; then
    # --no-deps: the dagster services depend_on frontend-node-0, and a plain
    # `compose up` would silently pull frontend+meta back up (--no-rw run
    # 2026-12-20). Everything the SR demo needs is named in BASE_SERVICES.
    log "=== Starting the containers the StarRocks demo needs (RisingWave excluded) ==="
    SERVICES=$BASE_SERVICES
    COMPOSE_FLAGS="--no-deps"
else
    log "=== Starting the containers the Superset dashboards need ==="
    SERVICES="$BASE_SERVICES $RW_SERVICES"
    COMPOSE_FLAGS=""
fi
if ! docker compose up -d $COMPOSE_FLAGS $SERVICES; then
    echo "❌ Container start failed — are the images built? Run ./bin/1_up.sh once" \
         "on a working network (VPN off) to build/pull them, then retry." >&2
    exit 1
fi

wait_dagster() {
    for i in $(seq 1 60); do
        state=$(docker inspect -f '{{.State.Health.Status}}' dagster-webserver 2>/dev/null || echo missing)
        if [ "$state" = "healthy" ]; then
            log "✅ Dagster is ready."
            return 0
        fi
        if [ "$i" -eq 60 ]; then
            log "❌ dagster-webserver did not become healthy after 2 minutes:" >&2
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
                log "✅ $what"
                return 0
                ;;
            exited*)
                log "❌ $name failed: $state" >&2
                docker logs --tail 80 "$name" >&2 || true
                return 1
                ;;
        esac
        if [ "$i" -eq $((timeout / 2)) ]; then
            log "❌ $name did not complete after ${timeout}s:" >&2
            docker compose ps "$name" >&2
            return 1
        fi
        sleep 2
    done
}

# The three readiness gates are independent (Dagster health, StarRocks
# FE+CN + catalog init, Superset dashboard import) — wait for them
# concurrently, same pattern as 3_run_reverse_etl_demo.sh: cold-start cost
# becomes the longest gate instead of the sum of the three.
log "=== Waiting for Dagster, StarRocks, Trino and Superset readiness (in parallel) ==="
wait_dagster & W_DAGSTER=$!
wait_one_shot starrocks-init "StarRocks is ready (FE + CN healthy, catalogs initialized)." 300 & W_SR=$!
wait_one_shot superset-init "Superset is ready (dashboards imported)." 300 & W_SUP=$!
# Trino's JVM answers /v1/info before the coordinator accepts queries — a
# real SELECT is the definitive ready signal (same as the reverse-ETL demo).
( for i in $(seq 1 60); do
    if docker exec trino trino --execute "SELECT 1" 2>/dev/null | grep -q '^"1"$'; then
        echo "✅ Trino is ready (databricks_share reachable)."
        exit 0
    fi
    sleep 2
done
echo "❌ trino did not answer queries after 2 minutes:" >&2
docker compose ps trino >&2 || true
exit 1 ) & W_TRINO=$!
WAIT_FAIL=0
wait $W_DAGSTER || WAIT_FAIL=1
wait $W_SR || WAIT_FAIL=1
wait $W_SUP || WAIT_FAIL=1
wait $W_TRINO || WAIT_FAIL=1
if [ "$WAIT_FAIL" -ne 0 ]; then exit 1; fi

# Self-heal the Routine Loads: a CN outage PAUSES every load and they never
# self-resume (seen live 2026-12-25 — all ten loads stayed PAUSED after the
# CN came back, silently starving the demo tables). One sweep after
# readiness: resuming a RUNNING load is a harmless no-op.
log "=== Resuming any PAUSED Routine Loads (CN-outage self-heal) ==="
SR_PAUSES=$(docker exec starrocks-cn mysql --connect-timeout 5 -h starrocks -P9030 -uroot --batch \
    -e "SHOW ROUTINE LOAD FROM sr_local_db" 2>/dev/null \
    | awk -F'\t' 'NR==1{for(i=1;i<=NF;i++){if($i=="Name")n=i;if($i=="State")s=i}next} $s=="PAUSED"{printf "%s ", $n}')
if [ -n "$SR_PAUSES" ]; then
    for _rl in $SR_PAUSES; do
        docker exec starrocks-cn mysql --connect-timeout 5 -h starrocks -P9030 -uroot \
            -e "RESUME ROUTINE LOAD FOR sr_local_db.$_rl" >/dev/null 2>&1 \
            && log "  resumed Routine Load $_rl"
    done
else
    log "  no paused Routine Loads"
fi

# CloudBeaver (StarRocks web UI, :8978): finish its one-time setup over the
# API (admin user + the three demo connections) if a fresh workspace needs
# it; seconds and a no-op otherwise. Non-fatal — the UI stays manually
# usable if this fails.
log "=== Setting up CloudBeaver (admin + demo connections) ==="
python3 scripts/setup_cloudbeaver.py \
    || echo "⚠️  CloudBeaver setup failed — open http://localhost:8978 and configure manually" >&2
fi

# System One adapter (:8011) for the AI Risk demo: RisingWave's ai_risk UDF
# calls it per purchase AND the SR twin's sr_purchase_risk_adjudicate task
# calls it every 10s — it bridges to the LLM gateway (token from env /
# .env / ~/.claude/settings.json, never RisingWave). Port-guarded + supervised;
# detached like the producers so the runner's cleanup can't take it down.
# (8010 is the starrocks container's published Arrow Flight port.)
# NOT skipped on SR-only starts: the SR twin needs it too (2026-12-27 — an
# SR-only start left it down and the verdict table stayed empty).
if lsof -ti :8011 -sTCP:LISTEN >/dev/null 2>&1; then
    log "✅ systemone-adapter already running (AI Risk demo)."
else
    log "=== Starting the systemone-adapter (AI Risk demo, :8011) ==="
    python3 -c "import subprocess; subprocess.Popen(['./bin/4_run_ai_adapter.sh'], stdout=open('/tmp/systemone_adapter.log','w'), stderr=subprocess.STDOUT, start_new_session=True)"
    sleep 3
    lsof -ti :8011 -sTCP:LISTEN >/dev/null 2>&1 \
        && log "✅ systemone-adapter up (log: /tmp/systemone_adapter.log)." \
        || echo "⚠️  adapter did not come up — check /tmp/systemone_adapter.log; the AI Risk tab will show 'Degraded'" >&2
fi

# The DuckDB bridge (:5433) — OPT-IN (2026-12-30): SR reads the lake
# natively through databricks_uc (vended credentials); the bridge is only
# needed for the Delta Sharing wire (the pure-Delta class). It starts ONLY
# when .env sets DATABRICKS_READ_CATALOG=databricks_share. In share mode it
# runs pure zero-copy (DUCKBRIDGE_MATERIALIZE=none — the share serves
# everything per-query; snapshots were a workaround for the blocked share).
BRIDGE_MODE="${DATABRICKS_READ_CATALOG:-databricks_uc}"
if [ "$BRIDGE_MODE" != "databricks_share" ]; then
    log "— duckdb-bridge not started (DATABRICKS_READ_CATALOG=$BRIDGE_MODE — the share path is opt-in; page 24's join runs SR-natively)"
elif lsof -ti :5433 -sTCP:LISTEN >/dev/null 2>&1; then
    log "✅ duckdb-bridge already running (:5433 — SR reads Databricks Delta through it)."
else
    log "=== Starting the duckdb-bridge (:5433, share mode) ==="
    DUCKBRIDGE_MATERIALIZE=none python3 -c "import subprocess; subprocess.Popen(['./bin/4_run_duckbridge.sh'], stdout=open('/tmp/starrocks_duckbridge.log','w'), stderr=subprocess.STDOUT, start_new_session=True)"
    # pure zero-copy in share mode (DUCKBRIDGE_MATERIALIZE=none — the share
    # serves everything per-query; snapshots were a workaround for the
    # blocked share): the port binds in seconds. Fail fast only when the
    # process is gone for 3 consecutive seconds (the supervisor's 2s
    # respawn gap must not read as dead).
    BRIDGE_UP=0; DEAD=0
    for _ in $(seq 1 30); do
        lsof -ti :5433 -sTCP:LISTEN >/dev/null 2>&1 && { BRIDGE_UP=1; break; }
        if pgrep -f "scripts/starrocks_duckbridge.py" >/dev/null 2>&1; then DEAD=0; else DEAD=$((DEAD+1)); fi
        [ "$DEAD" -ge 3 ] && break
        sleep 1
    done
    [ "$BRIDGE_UP" = "1" ] \
        && log "✅ duckdb-bridge up (log: /tmp/starrocks_duckbridge.log)." \
        || echo "⚠️  duckdb-bridge did not come up within 30s — check /tmp/starrocks_duckbridge.log; the 'DuckDB bridge' page will show it down" >&2
fi

PRODUCER_RUNNING=$(pgrep -f "scripts/producer.py" || true)
WALLET_PRODUCER_RUNNING=$(pgrep -f "scripts/wallet_producer.py" || true)

# Probe-first skip (same convention as 2_recover_demo_state.sh: rebuilds only
# what a fresh start wiped): when the stack is warm and every object the demo
# needs already exists, a re-click is seconds — not a full materialization.
# Anything missing, any load not RUNNING -> BUILD (the job; that is also the
# cold path, since a probe against a down StarRocks prints BUILD).
# RW objects (funnel_summary + wallet_transactions in RW) are required only
# when RW ANSWERS on :4566 — down/paused (⏯️ or --no-rw) means they are not
# this click's job; RW up but objects missing (first 📊 click after an
# SR-only start, or after resuming RW) -> BUILD, with the producers paused
# for the job's duration. Unreachable counts as "not required", so a probe
# racing a still-recovering RW just skips — the next 📊 click builds.
# .venv's python (host python3 has no pymysql); any probe failure -> BUILD,
# and the substitution is guarded so a crash can't kill the script under
# set -e (seen live 2026-12-20: ModuleNotFoundError aborted the whole start).
# Probe-first skip (same convention as 2_recover_demo_state.sh: rebuilds only
# what a fresh start wiped): when every object the demo needs already exists,
# a re-click is seconds — not a full materialization. Anything missing, any
# load not RUNNING -> BUILD (the job; that is also the cold path, since a
# probe against a down StarRocks prints BUILD).
# RW semantics: the RW-dependent SR objects (hot_funnel_summary,
# dashboard_funnel_serving_cached_direct, mv_unified_funnel_summary — build-time
# reads of risingwave.funnel_summary through SR's JDBC catalog) and RW's own
# objects are required ONLY when RW is REACHABLE on :4566 — then a BUILD click
# runs the full job, which can actually rebuild them. With RW down/paused
# (⏯️ or --no-rw) they are not required — the sr-only job cannot build them,
# so requiring them would BUILD-loop. RW up but objects missing (first 📊
# click after an SR-only start) -> BUILD, producers paused for the job.
# Timeouts beyond connect: while RW's containers are being stopped Docker's
# port proxy can still ACCEPT the handshake and never speak — connect_timeout
# alone hung the probe indefinitely (seen live 2026-12-20). And .venv's
# python (host python3 has no pymysql); any failure -> BUILD, guarded so a
# crash can't kill the script under set -e (ModuleNotFoundError, same day).
OBJECT_PROBE=$(NO_RW=$NO_RW .venv/bin/python - <<'PYEOF'
import os, sys
try:
    import pymysql
    no_rw = os.environ.get("NO_RW") == "1"
    rw_reachable = False
    rw_built = True
    if not no_rw:
        # psycopg2 (postgres wire), NOT pymysql: RW speaks both protocols on
        # :4566, but after a resume its MySQL-wire handshake can hang while
        # pgwire answers fine (seen live 2026-12-20 — the dashboard's pgwire
        # polls worked while every pymysql connect timed out). psql/psycopg2
        # is the reliable path. ~5 attempts (~25s): right after a toggle
        # resume the containers report healthy while the wire is still not
        # accepting — a single attempt read that as "RW down" and skipped a
        # needed build.
        import time as _time
        import psycopg2
        for _attempt in range(5):
            try:
                rw = psycopg2.connect(host="127.0.0.1", port=4566, user="root",
                                      dbname="dev", connect_timeout=3,
                                      options="-c statement_timeout=5000")
                rw_reachable = True
                rcur = rw.cursor()
                rcur.execute("SELECT table_name FROM information_schema.tables WHERE table_schema='public'")
                rw_have = {r[0] for r in rcur.fetchall()}
                rw_built = {"funnel_summary", "wallet_transactions"} <= rw_have
                rw.close()
                break
            except Exception:
                if _attempt == 0:
                    print("RW wire not answering yet — retrying (up to ~25s)…", file=sys.stderr)
                _time.sleep(3)
        if not rw_reachable:
            print("⚠️  RW's SQL wire never answered — RW-dependent views were not "
                  "checked/built; re-click ⏯️ resume or 📊 in a minute", file=sys.stderr)
    # no default database: on a fresh stack sr_local_db doesn't exist yet
    # (the setup job creates it) and a connect-with-db failed 5501
    # "Unknown database" — the information_schema queries are cluster-wide
    c = pymysql.connect(host="127.0.0.1", port=9030, user="root",
                        read_timeout=10, write_timeout=10)
    cur = c.cursor()
    # cluster-wide connect (no default db — sr_local_db doesn't exist on a
    # fresh stack until the job creates it), then select it: SHOW ROUTINE
    # LOAD needs a db context; on a fresh stack this USE fails -> BUILD
    try:
        cur.execute("USE sr_local_db")
    except Exception as e:
        # fresh stack: sr_local_db doesn't exist until the job creates it —
        # the expected BUILD signal, not an error (5501 seen live); only
        # unexpected probe failures surface to stderr
        if "Unknown database" not in str(e):
            print("probe error:", e, file=sys.stderr)
        print("BUILD")
        raise SystemExit(0)
    cur.execute("SELECT table_name FROM information_schema.tables WHERE table_schema='sr_local_db'")
    have = {r[0] for r in cur.fetchall()}
    need_tables = {
        "wallet_transactions_direct_kafka", "wallet_transactions_log",
        "wallet_type_totals_agg", "wallet_type_totals_unique",
        "funnel_daily_totals_agg",
        "funnel_summary_direct",
        "funnel_distinct_comparison",
    }
    need_mvs = {
        # NOTE: mv_wallet_type_rollup (the SYNC rollup) is deliberately NOT
        # here — sync MVs never appear in SHOW MATERIALIZED VIEWS (they are
        # index-like, visible only via DESC <base> ALL), so requiring it via
        # this check would BUILD-loop forever. Its creating asset
        # (wallet_transactions_log_setup) is already gated by the job.
        "mv_funnel_distinct_daily", "mv_funnel_daily_country_rollup",
        "mv_funnel_country_daily",
    }
    if rw_reachable:
        # the full RW-dependent dbt closure: build-time reads of
        # risingwave.funnel_summary through SR's JDBC catalog
        need_tables |= {"hot_funnel_summary", "dashboard_funnel_serving",
                        "dashboard_funnel_serving_cached_direct"}
        need_mvs.add("mv_unified_funnel_summary")
    cur.execute("SHOW MATERIALIZED VIEWS IN sr_local_db")
    mcols = [d[0] for d in cur.description]
    mvs = {dict(zip(mcols, r))["name"] for r in cur.fetchall()}
    cur.execute("SHOW ROUTINE LOAD")
    cols = [d[0] for d in cur.description]
    loads = {dict(zip(cols, r))["Name"]: dict(zip(cols, r))["State"]
             for r in cur.fetchall()}
    need_loads = {
        "wallet_direct_kafka_load", "wallet_status_update_load",
        "wallet_log_kafka_load", "funnel_viewers_agg_load",
        "funnel_carters_agg_load", "funnel_purchasers_agg_load",
    }
    ok = (need_tables <= have
          and all(loads.get(n) == "RUNNING" for n in need_loads)
          and need_mvs <= mvs
          and rw_built)
    print("SKIP" if ok else "BUILD")
    if not ok and os.environ.get("DBG_PROBE") == "1":
        print("DBG tables missing:", sorted(need_tables - have), file=sys.stderr)
        print("DBG loads not RUNNING:", {n: loads.get(n) for n in need_loads if loads.get(n) != "RUNNING"}, file=sys.stderr)
        print("DBG mvs missing:", sorted(need_mvs - mvs), file=sys.stderr)
        print("DBG rw_reachable:", rw_reachable, "rw_built:", rw_built, file=sys.stderr)
except Exception as e:
    # BUILD keeps the pre-probe behavior, but the cause goes to stderr —
    # a silent BUILD turned a probe bug into a rebuild on every click
    # (mvs NameError, 2026-12-20)
    print("BUILD"); print("probe error:", e, file=sys.stderr)
PYEOF
) || OBJECT_PROBE=BUILD

if [ "$NO_RW" = "1" ]; then
    JOB_NAME=starrocks_demo_setup_sr_only_job
else
    JOB_NAME=starrocks_demo_setup_job
fi

if [ "$OBJECT_PROBE" = "SKIP" ]; then
    log "=== All demo objects already built — SKIPPING $JOB_NAME ==="
    echo "   (probe-first, like 2_recover_demo_state.sh: mid-session re-clicks are"
    echo "    seconds; run 6_down.sh if you want a full rebuild)"
else
    # The job rebuilds wallet_transactions (dbt drop+recreate); the wallet
    # producer writing during that is the known bad order — pause both
    # producers for the job's duration; the producers block restarts them.
    if [ -n "$PRODUCER_RUNNING" ] || [ -n "$WALLET_PRODUCER_RUNNING" ]; then
        log "=== Pausing the producers ($JOB_NAME rebuilds wallet_transactions; writing during the rebuild is the known bad order) ==="
        pkill -f "scripts/producer.py" || true
        pkill -f "scripts/wallet_producer.py" || true
        sleep 1
    fi
    if [ "$NO_RW" = "1" ]; then
        log "=== Launching $JOB_NAME (SR-side objects; RisingWave excluded) ==="
        echo "   Cold stack: expect ~20-30s (the sync-refresh post-hooks are gone — measured 81.9s -> 18.4s on the dbt step, 2027-01-01). Streaming the run status below."
    else
        log "=== Launching $JOB_NAME (all three dashboards' objects) ==="
        echo "   Cold stack: expect ~1 minute (the SR-side build shrank ~68s; RW-side objects add a little). Streaming the run status below."
    fi
    RUN_ID=$(JOB_NAME=$JOB_NAME python3 - <<'PYEOF'
import json, os, urllib.request

body = json.dumps({
    "query": """mutation Launch($ep: ExecutionParams!) { launchRun(executionParams: $ep) {
        ... on LaunchRunSuccess { run { runId } }
        ... on PythonError { message }
        ... on InvalidSubsetError { message }
    } }""",
    "variables": {"ep": {
        "runConfigData": "{}",
        "selector": {
            "jobName": os.environ["JOB_NAME"],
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
        echo "❌ Failed to launch $JOB_NAME: $RUN_ID" >&2
        exit 1
    fi
    log "   Run id: $RUN_ID"

    JOB_NAME=$JOB_NAME python3 - "$RUN_ID" <<'PYEOF'
import json, os, sys, time, urllib.request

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
        print("❌ " + os.environ["JOB_NAME"] + " did not reach a terminal state in 40 minutes.", flush=True)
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
                print("✅ " + os.environ["JOB_NAME"] + " finished successfully.", flush=True)
            else:
                print(f"❌ {os.environ['JOB_NAME']} ended with {status}.", flush=True)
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
if [ "$NO_RW" = "1" ]; then
    log "⚠️  AI Risk objects skipped (SR-only start): purchase_risk is a RisingWave MV"
else
log "=== Creating the AI Risk demo objects (ai_risk UDF + purchase_risk MV) ==="
# The CREATE MV can hang FOREVER on the post-resume streaming-plane freeze
# (wire answers, the MV create never completes — seen 2026-12-27 twice,
# 1h35m once). Hard-timeout each attempt; between attempts bounce the five
# RW containers (the known cure — a bare resume was not enough) and wait
# for recovery before retrying.
for i in 1 2 3; do
    if timeout 180 psql -h localhost -p 4566 -U root -d dev -v ON_ERROR_STOP=1 -f sql/ai_decide_demo.sql >/dev/null 2>&1; then
        break
    fi
    if [ "$i" -lt 3 ]; then
        echo "   attempt $i failed or timed out (180s) — the known post-resume streaming-plane freeze; bouncing RW and retrying" >&2
        docker compose stop meta-node-0 frontend-node-0 compute-node-0 compactor-0 compactor-1 >/dev/null 2>&1
        docker compose start meta-node-0 frontend-node-0 compute-node-0 compactor-0 compactor-1 >/dev/null 2>&1
        until psql -h localhost -p 4566 -U root -d dev -c "SELECT 1;" >/dev/null 2>&1; do sleep 3; done
    fi
done
if psql -h localhost -p 4566 -U root -d dev -tAc "SELECT count(*) FROM purchase_risk" >/dev/null 2>&1; then
    log "✅ purchase_risk MV live (AI Risk tab: http://localhost:4000 → AI Risk)."
else
    echo "⚠️  AI Risk objects not created — the AI Risk tab will show 'Degraded'" >&2
fi
fi

# === SR AI twin + lake-write demo objects (apply_sr_ai_demo.sh) ===
# Runs on BOTH paths — the SR twin is SR-native. Idempotent (check-first
# guards: UDF via SHOW FUNCTIONS, task via the registry, tables via
# IF NOT EXISTS / SHOW TABLES), so re-clicks are no-ops. Needs
# purchases_direct (the setup job above created it); a fresh stack needs
# NO sentinel backfill — the task scores purchases live from birth.
# Non-fatal: a failure costs pages 14-15 and the dashboard's SR toggle
# (they degrade with messages), never the rest of the demo.
log "=== Creating the SR AI twin + lake-write demo objects ==="
for i in 1 2 3; do
    bash starrocks/apply_sr_ai_demo.sh && break
    echo "   attempt $i failed — retrying in 5s" >&2
    sleep 5
done
if docker exec starrocks-cn mysql --connect-timeout 5 -h starrocks -P9030 -uroot sr_local_db -N \
    -e "SELECT COUNT(*) FROM sr_purchase_risk" >/dev/null 2>&1; then
    log "✅ SR AI twin live (demo UI pages 14-15; dashboard AI Risk tab → 🪨 StarRocks — task)."
else
    echo "⚠️  SR AI twin not verified — pages 14-15 will show errors" >&2
fi

log "=== Starting producers (background, logs in /tmp) ==="
# LIVE pgrep, not the pre-pause snapshot: PRODUCER_RUNNING was captured
# before the producers were paused for the setup job, so trusting it here
# meant neither producer restarted after a pause (seen 2026-12-27 — the
# wallet twin came back, the funnel one didn't, and the chip said Stopped)
if pgrep -f "scripts/producer.py" >/dev/null 2>&1; then
    log "✅ Funnel producer already running (pid $(pgrep -f "scripts/producer.py" | head -1))."
else
    # start_new_session=True detaches the producer into its own process
    # group, so the runner cleaning up this script's process tree can't
    # take the producers down with it (plain nohup+disown does not).
    python3 -c "import subprocess; subprocess.Popen(['./bin/3_run_producer.sh', '1'], stdout=open('/tmp/funnel_producer.log','w'), stderr=subprocess.STDOUT, start_new_session=True)"
    log "✅ Funnel producer started at 1 TPS (log: /tmp/funnel_producer.log)."
fi
if pgrep -f "scripts/wallet_producer.py" >/dev/null 2>&1; then
    log "✅ Wallet producer already running (pid $(pgrep -f "scripts/wallet_producer.py" | head -1))."
else
    python3 -c "import subprocess; subprocess.Popen(['./bin/3_run_wallet_producer.sh', '1'], stdout=open('/tmp/wallet_producer.log','w'), stderr=subprocess.STDOUT, start_new_session=True)"
    log "✅ Wallet producer started at 1 TPS (log: /tmp/wallet_producer.log)."
fi

# Modern dashboard + ML serving (host processes, like the producers): started
# here so the whole app can be demoed right after this script finishes.
# Guarded by LISTEN-port checks so re-clicking the demo never restarts a
# running UI (a restart would blank the SSE state for a few seconds), and
# detached via start_new_session for the same reason as the producers.
# Started in EVERY mode (user request 2026-12-20): the dashboard's serving
# path reads the RW-free view (dashboard_funnel_serving_cached_direct); only
# its hot-window telemetry KPI degrades while RW is down (bounded pre-check).
log "=== Starting the modern dashboard + ML serving ==="
API_RUNNING=$(lsof -ti :8000 -sTCP:LISTEN 2>/dev/null | head -1)
UI_RUNNING=$(lsof -ti :4000 -sTCP:LISTEN 2>/dev/null | head -1)
ML_SERVING_RUNNING=$(lsof -ti :8001 -sTCP:LISTEN 2>/dev/null | head -1)

if [ -n "$API_RUNNING" ] && [ -n "$UI_RUNNING" ]; then
    log "✅ Modern dashboard already running (API :8000, UI :4000)."
else
    python3 -c "import subprocess; subprocess.Popen(['./bin/4_run_modern.sh'], stdout=open('/tmp/modern_dashboard.log','w'), stderr=subprocess.STDOUT, start_new_session=True)"
    log "Modern dashboard starting (log: /tmp/modern_dashboard.log)."
fi
if [ -n "$ML_SERVING_RUNNING" ]; then
    log "✅ ML serving already running (API :8001)."
else
    python3 -c "import subprocess; subprocess.Popen(['./bin/4_run_ml_serving.sh'], stdout=open('/tmp/ml_serving.log','w'), stderr=subprocess.STDOUT, start_new_session=True)"
    log "ML serving starting (log: /tmp/ml_serving.log)."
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
        log "✅ Modern dashboard is up and serving (UI :4000, API :8000, ML :8001)."
        break
    fi
    if [ "$i" -eq 45 ]; then
        echo "⚠️  Dashboard/ML not fully up after 90s -- check /tmp/modern_dashboard.log and /tmp/ml_serving.log"
    fi
    sleep 2
done
# pgweb removed: CloudBeaver (started with the stack) covers Postgres browsing.

# StarRocks demo feature UI (host process, like the producers): one page per
# StarRocks feature, live charts straight from SR :9030. 4_run_starrocks_ui.sh
# is port-guarded + detached so re-clicking never restarts it and it survives
# this session ending — same reasoning as the producers above.
log "=== Starting the StarRocks demo feature UI ==="
./bin/4_run_starrocks_ui.sh || true

# One URL per line after the timing, no server-start banner below — same
# convention as 3_run_reverse_etl_demo.sh.
printf '\n\033[1;32m✅ Total startup time: %ds\033[0m\n\n' "$SECONDS"
echo "StarRocks demo UI: http://localhost:4003 — one page per feature, ←/→ to navigate"
echo "Superset: http://localhost:3002 — admin / sr_poc_admin_2026"
echo "Funnel Dashboard: http://localhost:3002/superset/dashboard/funnel-dashboard/"
echo "Wallet Upsert Demo: http://localhost:3002/superset/dashboard/wallet-upsert-demo/"
echo "Query Rewrite Demo: http://localhost:3002/superset/dashboard/query-rewrite-demo/"
echo "Redpanda console: http://localhost:9090"
echo "CloudBeaver (StarRocks): http://localhost:8978 — admin / Sr_poc_admin_2026"
echo "Dagster: http://localhost:3000"
echo "Modern dashboard: http://localhost:4000 (API :8000, ML predictions :8001)"
echo "StarRocks FE UI: http://localhost:8030 — root / blank password"
if [ "$NO_RW" = "1" ]; then
    echo "ℹ️  RisingWave: not started — click ⏯️ Pause/Resume RisingWave in the script runner; its resume builds page 9, AI Risk and the modern dashboard automatically"
fi
printf '\n' 
