#!/bin/bash

# Serve the reverse-ETL animation and the Jobotron panel with working buttons
# (launch each step's Dagster run, check the targets).
# Open http://localhost:4002/?sync=delta or http://localhost:4002/jobotron.
# First starts the containers the demo needs — Dagster, RisingWave and
# kafka-connect — plus the StarRocks serving stack by default (FE + CN and a
# one-shot catalog init without Lakekeeper); compose's depends_on pulls MinIO
# in automatically (via meta-node). The demo's Kafka seam is the STAGING
# cluster (KAFKA_OUTPUT_*), so local Redpanda runs only as the kafka-connect
# worker's cluster (its internal topics — the connector's consumer overrides
# its bootstrap to staging). redpanda-init (casino topics) and the console
# stay out, as does hms. Trino joins the set (2026-12-18: it serves the
# databricks_share catalog — the open Delta Sharing share's Iceberg face);
# hms stays down (Trino's delta.properties HMS catalog is unused by the demo).
# The rest of the stack (Superset, Grafana, Prometheus) stays down. It then runs
# bin/2_recover_demo_state.sh full, which restores whatever a fresh start
# wiped (CN registration, the five syncs, the
# StarRocks serving table) so the demo works right away, even straight after
# a Stop Everything — no surprises. Needs the VPN
# on, and a devbox shell for the Postgres check. .env is sourced for the
# environment the checks read (the Jobotron topic check needs KAFKA_OUTPUT_*).
# Stop Everything (6_down.sh) tears this set down like any other start: its
# `docker compose down` covers every container of the project.

PORT=${PORT:-4002}
SECONDS=0
# every milestone stamped with the script's own elapsed seconds — the startup
# breakdown is visible in the log instead of guessed at
log() { echo "[$((SECONDS))s] $*"; }

# --jobotron: load the full Dagster definitions and run the recovery's Jobotron
# warm-up (phase E). The default lean location omits Jobotron's jobs, so using
# its panel requires restarting with this flag. The runner's "Start Jobotron
# too" checkbox passes it.
JOBOTRON_WARMUP=0
for _arg in "$@"; do
    case "$_arg" in
        --jobotron) JOBOTRON_WARMUP=1 ;;
    esac
done
export JOBOTRON_WARMUP

# Jobotron needs the monolithic location. Without it, avoid loading dbt,
# Jobotron, casino, and dashboard definitions into every rebuild run worker.
if [ "$JOBOTRON_WARMUP" = "1" ]; then
    export DAGSTER_CODE_LOCATION=orchestration.definitions
else
    export DAGSTER_CODE_LOCATION=orchestration.reverse_etl_definitions
fi

log "=== Starting the demo's containers + the StarRocks serving stack ==="
log "Dagster code location: $DAGSTER_CODE_LOCATION"
# Redpanda is here as the KAFKA CONNECT WORKER's cluster (its internal
# offset/config topics; the connector's consumer overrides its bootstrap to the
# STAGING cluster via KAFKA_OUTPUT_*, which is the demo's data-path Kafka).
# redpanda-init (casino topics) and the console stay out. Lakekeeper and hms
# are also intentionally not started — the sync demo never touches them.
DEMO_SERVICES="redpanda kafka-connect meta-node-0 compute-node-0 frontend-node-0 compactor-0 dagster-webserver dagster-daemon starrocks starrocks-cn starrocks-reverse-etl-init cloudbeaver trino"
if ! ENABLE_LAKEKEEPER=0 docker compose up -d $DEMO_SERVICES; then
    echo "❌ Container start failed — are the images built? Run ./bin/1_up.sh once" \
         "on a working network (VPN off) to build/pull them, then retry." >&2
    exit 1
fi

# the two readiness gates are independent — wait for them concurrently instead
# of sequentially (saves the shorter of the two, ~30-90s on a cold start)
wait_dagster() {
    for i in $(seq 1 60); do
        state=$(docker inspect -f '{{.State.Health.Status}}' dagster-webserver 2>/dev/null || echo missing)
        if [ "$state" = "healthy" ]; then
            log "✅ Dagster is ready."
            return 0
        fi
        if [ "$i" -eq 60 ]; then
            log "❌ dagster-webserver did not become healthy after 2 minutes:" >&2
            docker compose ps $DEMO_SERVICES >&2
            return 1
        fi
        sleep 2
    done
}
wait_starrocks() {
    # starrocks-reverse-etl-init gates on both FE and CN healthchecks, so its exit code is the
    # single "fully ready" signal. On a re-start the container is already exited 0
    # (compose does not re-run a completed one-shot) and this loop returns at once.
    for i in $(seq 1 150); do
        state=$(docker inspect -f '{{.State.Status}} {{.State.ExitCode}}' starrocks-reverse-etl-init 2>/dev/null || echo missing)
        case "$state" in
            "exited 0")
                log "✅ StarRocks is ready."
                return 0
                ;;
            exited*)
                log "❌ starrocks-reverse-etl-init failed: $state" >&2
                docker logs --tail 80 starrocks-reverse-etl-init >&2 || true
                return 1
                ;;
        esac
        if [ "$i" -eq 150 ]; then
            log "❌ starrocks-reverse-etl-init did not complete after 5 minutes:" >&2
            docker compose ps starrocks starrocks-cn starrocks-reverse-etl-init >&2
            return 1
        fi
        sleep 2
    done
}
wait_trino() {
    # The JVM serves /v1/info before the coordinator accepts queries (~25-40s
    # after start); a real SELECT is the definitive ready signal. Trino serves
    # the demo's databricks_share catalog (the open Delta Sharing share).
    for i in $(seq 1 60); do
        if docker exec trino bash -c 'echo "SELECT 1" | trino --output-format CSV' 2>/dev/null | grep -q '^"1"$'; then
            log "✅ Trino is ready."
            return 0
        fi
        if [ "$i" -eq 60 ]; then
            log "❌ trino did not answer queries after 2 minutes:" >&2
            docker compose ps trino >&2
            docker logs --tail 40 trino >&2 || true
            return 1
        fi
        sleep 2
    done
}
log "=== Waiting for Dagster, StarRocks and Trino readiness (in parallel) ==="
wait_dagster & W_DAGSTER=$!
wait_starrocks & W_SR=$!
wait_trino & W_TRINO=$!
WAIT_FAIL=0
wait $W_DAGSTER || WAIT_FAIL=1
wait $W_SR || WAIT_FAIL=1
wait $W_TRINO || WAIT_FAIL=1
if [ "$WAIT_FAIL" -ne 0 ]; then exit 1; fi

# The share token's expiry, visible at every start (the profile carries it;
# the helper pill keeps the countdown live). Best-effort — no profile, no line.
if [ -f "$HOME/.databricks/shares/open_sharing_test.share" ]; then
    python3 - <<'PY' 2>/dev/null
import datetime
import json
import pathlib

profile = pathlib.Path.home() / ".databricks" / "shares" / "open_sharing_test.share"
expires = json.loads(profile.read_text()).get("expirationTime")
dt = datetime.datetime.fromisoformat(expires.replace("Z", "+00:00"))
days = (dt - datetime.datetime.now(dt.tzinfo)).days
print(f"ℹ️  share token expires {dt:%Y-%m-%d} ({days} days) — a rotated profile in ~/.databricks/shares lands on the next sync")
PY
fi

log "=== Recovering demo state (everything the demo needs) ==="
# 'full' mode: probes first, rebuilds only what a fresh start wiped (CN
# registration, federation catalog, the five syncs, the StarRocks serving
# table). After a Stop Everything this is the no-surprises path — the demo
# works when it finishes; mid-session re-clicks are seconds (probes only).
# Pass 'read' instead for the StarRocks/Flight read path only (fast, but the
# serving-path checks stay broken until a full run). See the phase table at
# the top of 2_recover_demo_state.sh.
if ! ./bin/2_recover_demo_state.sh full; then
    echo "❌ Demo state recovery failed — startup is NOT ready. Fix the error above and retry." >&2
    exit 1
fi

# CloudBeaver (SQL UI, :8978): finish its one-time setup over the
# API (admin user + the three demo connections) if a fresh workspace needs
# it; seconds and a no-op otherwise. Non-fatal — the UI stays manually
# usable if this fails.
log "=== Setting up CloudBeaver (admin + demo connections) ==="
python3 scripts/setup_cloudbeaver.py \
    || echo "⚠️  CloudBeaver setup failed — open http://localhost:8978 and configure manually" >&2

# One URL per line after the timing, no duplicate server-start banner below.
# The Jobotron panel is announced only when this start actually warmed it up.
printf '\n\033[1;32m✅ Total startup time: %ds\033[0m\n\n' "$SECONDS"
echo "Reverse-ETL demo: http://localhost:$PORT/?sync=delta"
if [ "$JOBOTRON_WARMUP" = "1" ]; then
    echo "Jobotron demo: http://localhost:$PORT/jobotron"
fi
echo "Dagster: http://localhost:3000"
echo "CloudBeaver SQL UI: http://localhost:8978 — admin / Sr_poc_admin_2026"
echo "StarRocks FE UI: http://localhost:8030 — root / blank password"
printf '\n'
set -a
. "$(dirname "$0")/../.env"
set +a
export PYTHONUNBUFFERED=1 PORT
# Supervised: if the demo server dies (or its accept loop wedges and the
# process exits — daemon_threads makes that case exit too), bring it straight
# back so a demo never loses the UI. Ctrl-C / runner-stop kills the whole
# group, so stopping the script still stops the server.
while true; do
    uv run python scripts/reverse_etl_demo_server.py
    rc=$?
    echo "⚠️  demo server exited (rc=$rc) — restarting in 2s" >&2
    sleep 2
done
