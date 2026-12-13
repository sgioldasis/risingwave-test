#!/bin/bash

# Serve the reverse-ETL animation and the Jobotron panel with working buttons
# (launch each step's Dagster run, check the targets).
# Open http://localhost:4002/?sync=delta or http://localhost:4002/jobotron.
# First starts the containers the demo needs — Dagster, RisingWave and
# kafka-connect — plus the StarRocks serving stack by default (FE + CN,
# one-shot catalog init, and Lakekeeper, which the init's CREATE EXTERNAL
# CATALOG lakekeeper_local loads at create time); compose's depends_on pulls
# MinIO in automatically (via meta-node). The demo's Kafka seam is the STAGING
# cluster (KAFKA_OUTPUT_*), so local Redpanda runs only as the kafka-connect
# worker's cluster (its internal topics — the connector's consumer overrides
# its bootstrap to staging). redpanda-init (casino topics) and the console
# stay out, as does hms (Trino-only). The rest of the stack (Trino, Superset,
# Grafana, Prometheus) stays down. It then runs
# bin/2_recover_demo_state.sh full, which restores whatever a fresh start
# wiped (CN registration, the five syncs, the
# StarRocks serving table) so the demo works right away, even straight after
# a Stop Everything — no surprises. Needs the VPN
# on, and a devbox shell for the Postgres check. .env is sourced for the
# environment the checks read (the Jobotron topic check needs KAFKA_OUTPUT_*).
# Stop Everything (6_down.sh) tears this set down like any other start: its
# `docker compose down` covers every container of the project.

PORT=${PORT:-4002}
# every milestone stamped with the script's own elapsed seconds — the startup
# breakdown is visible in the log instead of guessed at
log() { echo "[$((SECONDS))s] $*"; }

# --jobotron: run the recovery's Jobotron warm-up (phase E) — by default it is
# SKIPPED for a faster start, and the Jobotron panel comes up red until a cycle
# runs from the UI itself. The runner's "Start Jobotron too" checkbox passes
# this flag.
JOBOTRON_WARMUP=0
for _arg in "$@"; do
    case "$_arg" in
        --jobotron) JOBOTRON_WARMUP=1 ;;
    esac
done
export JOBOTRON_WARMUP

log "=== Starting the demo's containers + the StarRocks serving stack ==="
# Redpanda is here as the KAFKA CONNECT WORKER's cluster (its internal
# offset/config topics; the connector's consumer overrides its bootstrap to the
# STAGING cluster via KAFKA_OUTPUT_*, which is the demo's data-path Kafka).
# redpanda-init (casino topics) and the console stay out. Lakekeeper and hms
# are also intentionally not started — the sync demo never touches them.
DEMO_SERVICES="redpanda kafka-connect meta-node-0 compute-node-0 frontend-node-0 compactor-0 compactor-1 dagster-webserver dagster-daemon starrocks starrocks-cn starrocks-init cloudbeaver"
if ! docker compose up -d $DEMO_SERVICES; then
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
    # starrocks-init gates on both FE and CN healthchecks, so its exit code is the
    # single "fully ready" signal. On a re-start the container is already exited 0
    # (compose does not re-run a completed one-shot) and this loop returns at once.
    for i in $(seq 1 150); do
        state=$(docker inspect -f '{{.State.Status}} {{.State.ExitCode}}' starrocks-init 2>/dev/null || echo missing)
        case "$state" in
            "exited 0")
                log "✅ StarRocks is ready."
                return 0
                ;;
            exited*)
                log "❌ starrocks-init failed: $state" >&2
                docker logs --tail 80 starrocks-init >&2 || true
                return 1
                ;;
        esac
        if [ "$i" -eq 150 ]; then
            log "❌ starrocks-init did not complete after 5 minutes:" >&2
            docker compose ps starrocks starrocks-cn starrocks-init >&2
            return 1
        fi
        sleep 2
    done
}
log "=== Waiting for Dagster and StarRocks readiness (in parallel) ==="
wait_dagster & W_DAGSTER=$!
wait_starrocks & W_SR=$!
WAIT_FAIL=0
wait $W_DAGSTER || WAIT_FAIL=1
wait $W_SR || WAIT_FAIL=1
if [ "$WAIT_FAIL" -ne 0 ]; then exit 1; fi

log "=== Recovering demo state (everything the demo needs) ==="
# 'full' mode: probes first, rebuilds only what a fresh start wiped (CN
# registration, federation catalog, the five syncs, the StarRocks serving
# table). After a Stop Everything this is the no-surprises path — the demo
# works when it finishes; mid-session re-clicks are seconds (probes only).
# Pass 'read' instead for the StarRocks/Flight read path only (fast, but the
# serving-path checks stay broken until a full run). See the phase table at
# the top of 2_recover_demo_state.sh.
./bin/2_recover_demo_state.sh full

# CloudBeaver (StarRocks web UI, :8978): finish its one-time setup over the
# API (admin user + the three demo connections) if a fresh workspace needs
# it; seconds and a no-op otherwise. Non-fatal — the UI stays manually
# usable if this fails.
log "=== Setting up CloudBeaver (admin + demo connections) ==="
python3 scripts/setup_cloudbeaver.py \
    || echo "⚠️  CloudBeaver setup failed — open http://localhost:8978 and configure manually" >&2

# the Jobotron panel is only announced when this start actually warmed it up
# (--jobotron); the default start's output stays about the reverse-ETL demo
if [ "$JOBOTRON_WARMUP" = "1" ]; then
    log "=== Demos on http://localhost:$PORT/?sync=delta and http://localhost:$PORT/jobotron ==="
else
    log "=== Demo on http://localhost:$PORT/?sync=delta ==="
fi
echo "    (StarRocks web UI: http://localhost:8978 — CloudBeaver, admin / Sr_poc_admin_2026)"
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
