#!/bin/bash

# Non-destructive pause/resume of the RisingWave cluster, for the "what
# happens in Superset without RisingWave" demo moment.
#
#   stop  = docker compose stop -- containers killed cleanly; container
#           definitions AND all state (Hummock in MinIO) preserved.
#   start = docker compose start -- no recreate, no volumes touched; sources
#           resume from their committed offsets and replay everything the
#           producers wrote while RW was down (verified live 2026-11-14:
#           funnel_summary came back continuous, zero gap).
#
# Deliberately never `docker compose down` (removes containers) and never
# `down -v` (wipes state -- see bin/6_down.sh for the full teardown).
#
# Safe to click during a demo: the producers keep buffering into Redpanda
# the whole time, and on start RW catches up from its offsets.
#
# RESUME IS VERIFIED (2026-12-20): RW has a startup race -- meta runs
# cluster recovery the instant it boots; if compute hasn't registered its
# workers yet, recovery fails once ("no workers to assign; assignment is
# meaningless") and is NEVER retried. Every container then reports healthy
# while the entire streaming plane is frozen: sources stuck in backfill,
# sinks stalled, tables frozen (hit 3x on 2026-12-20; a meta-only restart
# does NOT fix it). So after starting the containers we wait for
# "recovery success" in the meta log and escalate on the failure
# signature: 1st failure -> restart meta (compute is registered by then);
# 2nd failure -> full clean stop/start, which gives recovery a clean run.

set -e

SERVICES=(meta-node-0 compute-node-0 frontend-node-0 compactor-0 compactor-1)

log_lines() { docker logs meta-node-0 2>&1 | wc -l; }
# only lines NEW since the start command -- an old "recovery success" from
# a previous cycle must never count as this cycle's proof
new_meta_logs() { docker logs meta-node-0 2>&1 | tail -n +"$((LOG_OFFSET_BEFORE_START + 1))"; }

wait_recovered() {
    local escalate=0 deadline
    while [ "$escalate" -le 2 ]; do
        deadline=$(( $(date +%s) + 75 ))
        while [ "$(date +%s)" -lt "$deadline" ]; do
            sleep 5
            if new_meta_logs | grep -q "recovery success"; then
                echo "    ✅ RW recovery completed — sources are replaying their backlog."
                return 0
            fi
            new_meta_logs | grep -q "recovery failed" && break
        done
        new_meta_logs | grep -q "recovery success" && \
            { echo "    ✅ RW recovery completed — sources are replaying their backlog."; return 0; }
        escalate=$((escalate + 1))
        if [ "$escalate" -eq 1 ]; then
            echo "    ⚠️  RW recovery failed (startup race: meta recovered before compute registered)."
            echo "       Restarting meta-node — compute is registered by now, so recovery can succeed."
            LOG_OFFSET_BEFORE_START=$(log_lines)
            docker restart meta-node-0 >/dev/null
        else
            echo "    ⚠️  Recovery failed again — full clean stop/start of the RW stack…"
            docker compose stop "${SERVICES[@]}" >/dev/null
            sleep 3
            LOG_OFFSET_BEFORE_START=$(log_lines)
            docker compose start "${SERVICES[@]}" >/dev/null
        fi
    done
    echo "    ❌ RW recovery did not complete after retries — the streaming plane may be frozen."
    echo "       Everything LOOKS healthy but nothing flows. Run ./bin/3_toggle_risingwave.sh"
    echo "       once more (stop, then resume), and check: docker logs meta-node-0 | grep recovery"
    return 1
}

resume_services() {
    LOG_OFFSET_BEFORE_START=$(log_lines)
    # up -d, not start: after an SR-only start (--no-rw) the RW containers
    # were never CREATED — start fails on missing containers, up creates
    # them (and merely starts stopped ones; state preserved either way)
    docker compose up -d "${SERVICES[@]}" >/dev/null
    echo "    Waiting for cluster recovery (the step that can silently fail)…"
    wait_recovered
    # SR part (user request 2026-12-20): when the StarRocks demo stack is up,
    # build any missing RW-dependent objects right here — no extra 📊 click.
    # --with-rw is REQUIRED here: the setup script defaults to SR-only, and
    # without this flag the resume's setup pass ran with SR-only semantics
    # (seen live 2026-12-20: adapter + AI Risk skipped, RW-dependent views
    # left unbuilt, summary even claimed "RisingWave: not started" mid-start).
    # NO blocking wire-wait: a dead wire can hold the resume for minutes
    # (seen live 2026-12-20 — 3.5 min of waiting, wire still down), which
    # defeats the fast-start purpose. The setup pass's own probe retries the
    # wire ~5x (~25s); if RW's wire is still not up it skips with a clear
    # note, and ANY later 📊 click self-heals (probe-driven).
    if [ "$(docker inspect -f '{{.State.Status}}' starrocks 2>/dev/null)" = "running" ]; then
        ./bin/3_run_starrocks_superset_demo.sh --setup-only --with-rw \
            || echo "    ⚠️  setup pass failed — re-click 📊 StarRocks Demo to retry" >&2
    fi
    echo ""
    echo "=== RisingWave resumed. ==="
    echo "    Sources replay from their committed offsets and catch up with"
    echo "    everything the producers wrote while RW was down (the replay"
    echo "    comes as one burst — a large table gap closes quickly)."
}

running=0
for svc in "${SERVICES[@]}"; do
    state=$(docker inspect -f '{{.State.Running}}' "$svc" 2>/dev/null || echo missing)
    [ "$state" = "true" ] && running=$((running + 1))
done

if [ "$running" -eq "${#SERVICES[@]}" ]; then
    echo "=== RisingWave is UP -- stopping (non-destructive pause) ==="
    echo "    Producers keep buffering into Redpanda; state preserved in MinIO."
    docker compose stop "${SERVICES[@]}"
    echo ""
    echo "=== RisingWave stopped. ==="
    echo "    Superset: RW-dependent charts fail fast; the RW-free cached pair"
    echo "    (Async MV + Direct-from-Kafka) keeps working -- that's the demo."
else
    if [ "$running" -eq 0 ]; then
        echo "=== RisingWave is DOWN -- starting (resume) ==="
    else
        echo "=== RisingWave in a mixed state ($running/${#SERVICES[@]} running) -- starting the stopped ones ==="
    fi
    resume_services
fi
