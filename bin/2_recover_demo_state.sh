#!/bin/bash

# Recover every piece of demo state that a fresh start wipes, so the reverse-ETL
# demo (bin/3_run_reverse_etl_demo.sh, the UI on port 4002) works right away
# after a Stop Everything (6_down.sh) + start. Idempotent: every phase probes
# first and skips what is already in place, so re-running it mid-session is a
# no-op beyond the probes.
#
# What gets wiped, and the phase that restores it:
#   A. StarRocks CN registration    -- FE metadata is container-local (no volume)
#   C. the five demo syncs          -- RisingWave/Postgres/state volumes wiped by
#                                      6_down.sh (the staging Kafka topics survive: external)
#   D. reverse_etl db + each configured PK table/Routine Load -- FE metadata again.
#                                      A recreated load starts at the topic's END, so an
#                                      empty table is replayed from offsets 0 (idempotent:
#                                      PK upserts), then the load is normalized back to no
#                                      offsets -- left-in offsets would make the next
#                                      schema-change rebuild replay the whole topic again.
#
# Needs: containers up with Dagster healthy (3_run_reverse_etl_demo.sh sequences
# this itself) and the VPN on for the sync rebuild. Safe to run standalone.
#
# Usage: 2_recover_demo_state.sh [read|full]   (default full)
#   read  -- phase A only: CN registration. The minimum for querying the
#           Databricks tables from StarRocks (databricks_uc serves them via
#           UC's Iceberg REST) and over Arrow Flight (seconds; no VPN needed).
#           Flight itself needs nothing: its port and JVM flag are set by the
#           entrypoints on every start.
#   full  -- also the five syncs (C) and the serving tables + Routine Loads (D),
#           i.e. the whole demo UI including the sync animation.

set -e
cd "$(dirname "$0")/.."

MODE="${1:-full}"
START=$SECONDS  # bash builtin — a total-time line at each exit path
# phase milestones stamped with the script's own elapsed seconds
log() { echo "[$((SECONDS))s] $*"; }

MYSQL="docker exec starrocks mysql -h starrocks -P 9030 -u root"

log "=== Probing demo state ==="
PROBES=$(docker exec -i dagster-webserver python - <<'PY'
import json

import psycopg2
import pymysql

def sr(query, db=None):
    conn = pymysql.connect(host="starrocks", port=9030, user="root", database=db, connect_timeout=5)
    try:
        with conn.cursor() as cur:
            cur.execute(query)
            if cur.description is None:
                return []
            names = [d[0] for d in cur.description]
            return [dict(zip(names, row)) for row in cur.fetchall()]
    finally:
        conn.close()

out = {}
try:
    out["cn_alive"] = sum(1 for row in sr("SHOW COMPUTE NODES") if str(row.get("Alive", "")).lower() == "true")
except Exception:
    out["cn_alive"] = 0
try:
    conn = psycopg2.connect(host="frontend-node-0", port=4566, user="root", dbname="dev", connect_timeout=5)
    with conn.cursor() as cur:
        # Existence, not rows: an existing-but-empty target (e.g. right after a
        # setup, before the first sync) must not trigger a full rebuild.
        cur.execute("SELECT 1 FROM information_schema.tables WHERE table_name = 'reverse_etl_avro_target'")
        out["risingwave"] = cur.fetchone() is not None
    conn.close()
except Exception:
    out["risingwave"] = False
out["serving_db"] = any(row.get("Database") == "reverse_etl" for row in sr("SHOW DATABASES"))
loads = sr("SHOW ROUTINE LOAD", db="reverse_etl") if out["serving_db"] else []
out["routine_loads"] = {row.get("Name"): row.get("State") for row in loads}
print(json.dumps(out))
PY
)
echo "$PROBES"

get() { echo "$PROBES" | python3 -c "import json,sys;print(json.load(sys.stdin).get('$1',''))"; }

# --- A. CN registration -----------------------------------------------------------
if [ "$(get cn_alive)" = "0" ]; then
    log "=== A. Registering the CN with the fresh FE ==="
    $MYSQL --execute 'ALTER SYSTEM ADD COMPUTE NODE "starrocks-cn:9050"'
    for i in $(seq 1 30); do
        [ "$($MYSQL --execute "SHOW COMPUTE NODES\G" 2>/dev/null | grep -c "Alive: true")" -gt 0 ] && break
        if [ "$i" -eq 30 ]; then
            echo "  CN not alive after registration — restarting it (stale FE address)"
            docker compose restart starrocks-cn
        fi
        sleep 2
    done
    for i in $(seq 1 30); do
        [ "$($MYSQL --execute "SHOW COMPUTE NODES\G" 2>/dev/null | grep -c "Alive: true")" -gt 0 ] && {
            echo "✅ CN registered and alive"
            break
        }
        if [ "$i" -eq 30 ]; then echo "❌ CN still not alive" >&2; exit 1; fi
        sleep 2
    done
else
    echo "✅ A. CN already registered ($(get cn_alive) alive)"
fi

# --- C. the five demo syncs (full mode only) ----------------------------------------
if [ "$MODE" != "full" ]; then
    echo "ℹ️  read mode: skipping the syncs and serving-table phases (run with 'full' for those)"
elif [ "$(get risingwave)" != "True" ]; then
    # C0. Control-plane readiness gate. Since the credential-free migration
    # (2026-12-11) the syncs read the sources through the WAREHOUSE (table_changes
    # via Statement Execution) and pre-check versions through the UC tables API --
    # no SP blob access exists or is needed anywhere (the vendable account grants
    # the SP no RBAC, by design). Probe the exact path the syncs use end-to-end --
    # the UC REST lookup of the company source's delta.lastUpdateVersion (it is
    # the existing-table sync, never dropped by the reset) -- and hold the rebuild
    # until it passes (the company source survives Stop Everything, so the table
    # is always there when this runs). The retry loop keeps its old job: right
    # after a cold start the first control-plane calls can fail while the network
    # path settles.
    log "=== C0. Control-plane readiness probe (SP -> UC REST version lookup) ==="
    PROBE=$(docker exec -i dagster-webserver python - <<'PY'
import os
import time

# docker exec python does not import orchestration.definitions, so load the .env
# the way definitions.py does (compose-injected env wins, same setdefault rule).
for _line in open("/workspace/.env"):
    _line = _line.strip()
    if _line and not _line.startswith("#") and "=" in _line:
        _key, _, _value = _line.partition("=")
        os.environ.setdefault(_key.strip().strip('"'), _value.strip().strip('"'))

# The wheel's aliases (see definitions.py): derive from the canonical secrets.
for _alias, _canonical in (
    ("MULTI_WORKSPACE_ARM_TENANT_ID", "DATABRICKS_AZURE_TENANT_ID"),
    ("MULTI_WORKSPACE_ARM_CLIENT_ID", "DATABRICKS_AZURE_CLIENT_ID"),
    ("MULTI_WORKSPACE_ARM_CLIENT_SECRET", "DATABRICKS_AZURE_CLIENT_SECRET"),
    ("OPENSHIFT_STG_KAFKA_PASSWORD", "KAFKA_OUTPUT_SASL_PASSWORD"),
):
    if _canonical in os.environ:
        os.environ.setdefault(_alias, os.environ[_canonical])

from kaizen_dagster_reverse_etl.core.connections import DatabricksApi

FQN = "de_dev.sr_poc_vented_test2.reverse_etl_company_source"
deadline = time.time() + 180
attempt = 0
while True:
    attempt += 1
    try:
        api = DatabricksApi(os.environ["DBT_DATABRICKS_HOST"])
        token = api.cached_token()
        version = api.table_version_cached(token, FQN)
        if version is None:
            raise RuntimeError(f"UC returned no delta.lastUpdateVersion for {FQN}")
        print(f"attempt {attempt}: {FQN} at version {version} -- ready", file=os.sys.stderr)
        print(1)
        break
    except Exception as error:  # noqa: BLE001 -- the probe classifies by retrying, not by type
        if time.time() > deadline:
            print(f"attempt {attempt}: still failing: {error}", file=os.sys.stderr)
            print(0)
            break
        print(f"attempt {attempt}: not ready yet ({type(error).__name__}) -- retrying in 3s", file=os.sys.stderr)
        time.sleep(3)
PY
    )
    if [ "$PROBE" != "1" ]; then
        echo "❌ C0. the UC control-plane path never came ready in 180s -- the syncs' version pre-checks would fail." >&2
        echo "   Check the VPN and the SP's Databricks access (DATABRICKS_AZURE_*), then re-run." >&2
        exit 1
    fi
    # C0b. Grants preflight (Jobotron only). The SP's SELECT on the market
    # schemas regresses repeatedly (Entra provisioning wipes SP-level grants);
    # a publish would fail mid-demo with [INSUFFICIENT_PERMISSIONS]. Probe each
    # schema the jobotron queries through the component's own auth path, BEFORE
    # the rebuild — but only when the Jobotron warm-up will actually run: the
    # reverse-ETL syncs never touch these schemas, and on a cold start the
    # probes cost a serverless warehouse resume for a phase that is skipped.
    if [ "${JOBOTRON_WARMUP:-0}" = "1" ]; then
    log "=== C0b. Grants preflight (SP -> SELECT probe on every market schema) ==="
    GRANTS=$(docker exec -i dagster-webserver python - <<'PY'
import os
import sys

for _line in open("/workspace/.env"):
    _line = _line.strip()
    if _line and not _line.startswith("#") and "=" in _line:
        _key, _, _value = _line.partition("=")
        os.environ.setdefault(_key.strip().strip('"'), _value.strip().strip('"'))

# The wheel's aliases (see definitions.py): derive from the canonical secrets.
for _alias, _canonical in (
    ("MULTI_WORKSPACE_ARM_TENANT_ID", "DATABRICKS_AZURE_TENANT_ID"),
    ("MULTI_WORKSPACE_ARM_CLIENT_ID", "DATABRICKS_AZURE_CLIENT_ID"),
    ("MULTI_WORKSPACE_ARM_CLIENT_SECRET", "DATABRICKS_AZURE_CLIENT_SECRET"),
    ("OPENSHIFT_STG_KAFKA_PASSWORD", "KAFKA_OUTPUT_SASL_PASSWORD"),
):
    if _canonical in os.environ:
        os.environ.setdefault(_alias, os.environ[_canonical])

from kaizen_dagster_jobotron.components.jobotron.source.authentication import (
    open_workspace_client,
    read_credentials,
)

client = open_workspace_client(os.environ["DBT_DATABRICKS_HOST"], read_credentials(os.environ))
# One probe per schema the three market queries read: the market shard's
# cCustomer plus the shared verification table.
PROBES = [
    "select 1 from de.voperdb_cy.cCustomer limit 1",
    "select 1 from de.voperdb_gr.cCustomer limit 1",
    "select 1 from de.voperdb_ro.cCustomer limit 1",
    "select 1 from de.metadatadb.mVerificationStatus limit 1",
]
failed = []
for statement in PROBES:
    response = client.statement_execution.execute_statement(
        warehouse_id=os.environ["DATABRICKS_WAREHOUSE_ID"], statement=statement, wait_timeout="20s"
    )
    state = response.status.state.value if response.status and response.status.state else "N/A"
    error = getattr(response.status.error, "message", "") if response.status and response.status.error else ""
    print(f"{statement.split(' from ')[1]}: {state} {error}".strip(), file=sys.stderr)
    if state != "SUCCEEDED":
        failed.append(statement)
print(0 if failed else 1)
PY
    )
    if [ "$GRANTS" != "1" ]; then
        echo "❌ C0b. the SP is missing SELECT on at least one market schema -- the jobotron publish would fail mid-demo." >&2
        echo "   Fix (per failing schema, by the SP's application id, via the personal CLI profile):" >&2
        echo "   databricks --profile personal experimental aitools tools query \"GRANT SELECT ON SCHEMA de.voperdb_<mkt> TO '<sp application id>'\"" >&2
        echo "   (de.metadatadb too if the verification-table probe failed.) Then re-run." >&2
        exit 1
    fi
    else
        echo "ℹ️  C0b. grants preflight skipped (Jobotron warm-up off — phase E owns it when enabled)"
    fi
    # C-conn. The Kafka Connect REST API must be serving before the reset jobs'
    # delete_connector steps hit it: a recreated kafka-connect (a compose config
    # change, or its redpanda dependency settling late) can still be booting its
    # worker while the recovery is already past the container readiness waits —
    # all five resets failed at 0s on connection refused (2026-12-13).
    log "=== C-conn. Kafka Connect API readiness probe ==="
    CONN_OK=$(docker exec -i dagster-webserver python - <<'PY'
import time

import requests

deadline = time.time() + 120
while True:
    try:
        r = requests.get("http://kafka-connect:8083/connectors", timeout=5)
        print(1 if r.status_code < 500 else 0)
        break
    except Exception:
        if time.time() > deadline:
            print(0)
            break
        time.sleep(3)
PY
)
    if [ "$CONN_OK" != "1" ]; then
        echo "❌ C-conn. the Kafka Connect API never came ready in 120s -- the reset jobs' connector steps would fail on connection refused." >&2
        exit 1
    fi
    log "=== C. Rebuilding the demo syncs (one rebuild job per sync, in parallel) ==="
    ./bin/3_rebuild_reverse_etl.sh avro cdf orders delta company
    # The rebuild job folds the whole chain: teardown, tables (with the watermark
    # baselined pre-seed), topic, seed, and ONE sync that reads exactly the seed's
    # commits — the demo is fully synced when the rebuilds land. The old C2 round
    # (a second sync run per sync) is gone with it.
else
    echo "✅ C. Demo syncs already in place (RisingWave target table present)"
fi

# --- D. StarRocks serving tables + Routine Loads (full mode only) -------------------
if [ "$MODE" != "full" ]; then
    echo ""
    echo "✅ Read-path recovery complete."
    echo "   Total recovery time: $((SECONDS - START))s"
    exit 0
fi
# Re-probe after phase C: each rebuild creates its own selected serving target.
# Missing targets are recovered through their Dagster jobs. If an FE wipe left an
# empty table over a non-empty topic, replay it through the SAME encoding-aware
# asset DDL as setup/schema propagation — never a second, Delta-only SQL mapping.
log "=== D. Checking every configured StarRocks serving target ==="
docker exec -i dagster-webserver python - <<'PY'
import json
import os
import time
import urllib.request
from pathlib import Path

import pymysql
import yaml

# docker exec does not load definitions.py, whose env loader normally supplies these.
for line in open("/workspace/.env"):
    line = line.strip()
    if line.startswith("KAFKA_OUTPUT_") and "=" in line:
        key, value = line.split("=", 1)
        os.environ[key] = value.strip().strip('"')

from orchestration.assets.reverse_etl_config import starrocks_target_config
from orchestration.assets.reverse_etl_initialized import _routine_load_caught_up
from orchestration.assets.reverse_etl_starrocks_target import (
    _STARROCKS_TYPE_BY_CONNECT_TYPE,
    _partitions,
    _routine_load_ddl,
    _routine_load_state,
    _stop_and_drop,
)
from orchestration.components.reverse_etl_cdf_demo import ReverseEtlCdfDemo

URL = "http://localhost:3000/graphql"


def configured_targets():
    targets = []
    for path in sorted(Path("/workspace/orchestration/defs").glob("reverse_etl_*/defs.yaml")):
        doc = yaml.safe_load(path.read_text()) or {}
        if not str(doc.get("type", "")).endswith(".ReverseEtlCdfDemo"):
            continue
        sync = ReverseEtlCdfDemo(**doc.get("attributes", {})).to_config()
        if "starrocks" in sync.targets:
            targets.append(
                starrocks_target_config(
                    sync.targets_config(), source_fqn=sync.source_fqn, read_engine=sync.read_engine
                )
            )
    return targets


def gql(query, variables=None):
    request = urllib.request.Request(
        URL,
        json.dumps({"query": query, "variables": variables or {}}).encode(),
        {"content-type": "application/json"},
    )
    return json.load(urllib.request.urlopen(request, timeout=120))["data"]


def launch_and_poll(cfg):
    print(f"=== D. Recreating {cfg.label}'s StarRocks table + {cfg.encoding} Routine Load ===", flush=True)
    repo = gql("{repositoriesOrError{... on RepositoryConnection{nodes{name location{name}}}}}")[
        "repositoriesOrError"
    ]["nodes"][0]
    # The named in-process job avoids a second code-server import for one asset.
    selector = {
        "repositoryLocationName": repo["location"]["name"],
        "repositoryName": repo["name"],
        "jobName": f"{cfg.sync_name}_starrocks_target_job",
    }
    out = gql(
        "mutation($s:JobOrPipelineSelector!){launchRun(executionParams:{selector:$s})"
        "{__typename ... on LaunchRunSuccess{run{runId}} ... on PythonError{message}}}",
        {"s": selector},
    )["launchRun"]
    if out["__typename"] != "LaunchRunSuccess":
        raise RuntimeError(f"{cfg.label}: target launch failed: {out}")
    run_id = out["run"]["runId"]
    query = "query($id:ID!){pipelineRunOrError(runId:$id){... on PipelineRun{status}}}"
    for _ in range(150):
        result = gql(query, {"id": run_id})["pipelineRunOrError"]
        status = result.get("status")
        if isinstance(status, dict):
            status = status.get("value")
        if status in ("SUCCESS", "FAILURE", "CANCELED"):
            if status != "SUCCESS":
                raise RuntimeError(f"{cfg.label}: target run {status} ({run_id}) — see Dagster")
            print(f"✅ D. {cfg.label}: serving asset run succeeded", flush=True)
            return
        time.sleep(2)
    raise RuntimeError(f"{cfg.label}: target run did not finish in 5 minutes ({run_id})")


def probe(cur, cfg):
    cur.execute("SELECT 1 FROM information_schema.schemata WHERE schema_name = %s", (cfg.starrocks_database,))
    if cur.fetchone() is None:
        return {"table": False, "rows": None, "job": {}}
    job = _routine_load_state(cur, cfg)
    cur.execute(
        "SELECT 1 FROM information_schema.tables WHERE table_schema = %s AND table_name = %s",
        (cfg.starrocks_database, cfg.starrocks_table),
    )
    table = cur.fetchone() is not None
    rows = None
    if table:
        cur.execute(f"SELECT COUNT(*) FROM `{cfg.starrocks_database}`.`{cfg.starrocks_table}`")
        rows = int(cur.fetchone()[0])
    return {"table": table, "rows": rows, "job": job}


def row_fields(cur, cfg):
    """Recover the builder's input from the table it created; no source read or DML."""
    cur.execute(
        "SELECT column_name, data_type FROM information_schema.columns "
        "WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position",
        (cfg.starrocks_database, cfg.starrocks_table),
    )
    by_starrocks_type = {value: key for key, value in _STARROCKS_TYPE_BY_CONNECT_TYPE.items()}
    fields = []
    for name, data_type in cur.fetchall():
        normalized = data_type.upper()
        if normalized.startswith("VARCHAR"):
            normalized = "VARCHAR(65533)"
        try:
            connect_type = by_starrocks_type[normalized]
        except KeyError as error:
            raise RuntimeError(f"{cfg.label}: cannot replay unsupported StarRocks type {data_type}") from error
        fields.append((name, connect_type, False))
    if not fields:
        raise RuntimeError(f"{cfg.label}: serving table has no columns")
    return fields


def recreate_load(cur, cfg, replay):
    job = _routine_load_state(cur, cfg)
    partitions = _partitions(job)
    if not partitions:
        raise RuntimeError(f"{cfg.label}: cannot determine the topic's partitions from its load")
    fields = row_fields(cur, cfg)
    offsets = ",".join("0" for _ in partitions.split(",")) if replay else ""
    _stop_and_drop(cur, cfg)
    cur.execute(_routine_load_ddl(cfg, fields, partitions, offsets))
    print(f"  {cfg.label}: load recreated ({'offsets 0' if replay else 'no offsets'})", flush=True)


targets = configured_targets()
conn = pymysql.connect(host="starrocks", port=9030, user="root", connect_timeout=5)
try:
    missing = []
    with conn.cursor() as cur:
        for cfg in targets:
            current = probe(cur, cfg)
            if current["table"] and current["job"]:
                print(
                    f"✅ D. {cfg.label}: table + {cfg.encoding} load already in place "
                    f"({current['job'].get('State')}, {current['rows']} rows)",
                    flush=True,
                )
            else:
                missing.append(cfg)
    for cfg in missing:
        launch_and_poll(cfg)

    # D2. Replay only an empty table over a topic that actually holds history.
    with conn.cursor() as cur:
        for cfg in targets:
            current = probe(cur, cfg)
            if not current["table"] or not current["job"]:
                raise RuntimeError(f"{cfg.label}: table or Routine Load is still absent after recovery")
            if current["rows"] != 0:
                print(f"✅ D2. {cfg.label}: {current['rows']} rows — no replay needed", flush=True)
                continue
            # A just-created load sits in NEED_SCHEDULE until the FE scheduler picks
            # it up, and until then LatestSourcePosition is empty — misread here as
            # "no history" (found live 2026-12-18: both loads self-scheduled and
            # converged a minute after the probe gave up). Wait for the scheduler
            # before deciding.
            scheduled = False
            deadline = time.time() + 120
            while time.time() < deadline:
                job = _routine_load_state(cur, cfg)
                if job.get("State") == "RUNNING" and (job.get("LatestSourcePosition") or "").strip() not in ("", "{}"):
                    scheduled = True
                    break
                time.sleep(5)
            if not scheduled:
                print(f"⚠️  D2. {cfg.label}: load never scheduled within 120s; cannot judge a replay — check the FE", flush=True)
                continue
            current = probe(cur, cfg)
            if current["rows"] != 0:
                print(f"✅ D2. {cfg.label}: {current['rows']} rows — no replay needed", flush=True)
                continue
            latest = json.loads(current["job"].get("LatestSourcePosition") or "{}")
            if not latest or all(int(position) == 0 for position in latest.values()):
                print(f"✅ D2. {cfg.label}: topic has no history to replay", flush=True)
                continue

            print(f"=== D2. {cfg.label}: empty table, topic has history — replaying from offsets 0 ===", flush=True)
            recreate_load(cur, cfg, replay=True)
            caught_up = False
            for _ in range(96):
                job = _routine_load_state(cur, cfg)
                if int(job.get("ErrorRows") or 0):
                    raise RuntimeError(f"{cfg.label}: Routine Load rejected rows during replay")
                if _routine_load_caught_up(job, 1):
                    caught_up = True
                    break
                time.sleep(5)
            current = probe(cur, cfg)
            print(f"  {cfg.label}: replay rows now: {current['rows']}", flush=True)
            if caught_up:
                recreate_load(cur, cfg, replay=False)
                print(f"✅ D2. {cfg.label}: replay caught up; load normalized", flush=True)
            else:
                print(
                    f"⚠️  D2. {cfg.label}: not caught up within 8 minutes; offsets-0 load keeps running. "
                    "Re-run recovery after it drains to normalize.",
                    flush=True,
                )

        summary = {}
        for cfg in targets:
            current = probe(cur, cfg)
            summary[cfg.label] = {"rows": current["rows"], "state": current["job"].get("State")}
        print("Serving targets: " + json.dumps(summary), flush=True)
finally:
    conn.close()
PY

# --- E. Jobotron warm-up (full mode only, opt-in) ------------------------------------
# The teardown's PostgreSQL drop (6_down.sh wipes every public table) also takes
# the jobotron mirror tables, and the Redpanda volume takes the topics — so the
# Jobotron panel comes up red until a cycle runs. Warm up ONE market (cy, the
# smallest ~50-row one) so the post-recovery state is demonstrably green in ~1
# minute; the demo UI's own buttons cover gr/ro on demand (ro alone is ~1.5k rows).
# By default the phase is SKIPPED (fast startup); JOBOTRON_WARMUP=1 runs it —
# the runner's "Start Jobotron too" checkbox passes --jobotron through.
if [ "${JOBOTRON_WARMUP:-0}" = "1" ]; then
log "=== E. Jobotron warm-up (cy: setup -> publish -> consume) ==="
python3 - <<'PY'
import json, sys, time, urllib.request

URL = "http://localhost:3000/graphql"
MARKET = "cy"
ASSET = f"jobotron_unverified_customers_{MARKET}"

def gql(query, variables=None):
    req = urllib.request.Request(URL, json.dumps({"query": query, "variables": variables or {}}).encode(),
                                 {"content-type": "application/json"})
    return json.load(urllib.request.urlopen(req, timeout=120))["data"]

repo = gql("{repositoriesOrError{... on RepositoryConnection{nodes{name location{name}}}}}")["repositoriesOrError"]["nodes"][0]
selector = {"repositoryLocationName": repo["location"]["name"], "repositoryName": repo["name"]}

def launch_and_poll(asset_path, config=None, what="", partition=None):
    params = {"selector": {**selector, "jobName": "__ASSET_JOB", "assetSelection": [{"path": asset_path}]}}
    if config:
        # The ops key is the FULL op name: the asset prefix folds in with a double
        # underscore — keyed by the bare name, Dagster silently ignores the config.
        params["runConfigData"] = {"ops": {"__".join(asset_path): {"config": config}}}
    if partition:
        # The one fan-out publish instance (jobotron/unverified_customers) is
        # partitioned by exact comCode; the dagster/partition run tag is what
        # context.partition_key reads (the same tag a sensor's partitioned run
        # request carries).
        params["executionMetadata"] = {"tags": [{"key": "dagster/partition", "value": partition}]}
    out = gql("mutation($p:ExecutionParams!){launchRun(executionParams:$p)"
              "{__typename ... on LaunchRunSuccess{run{runId}} ... on PythonError{message}}}",
              {"p": params})["launchRun"]
    if out["__typename"] != "LaunchRunSuccess":
        raise SystemExit(f"{what}: launch failed: {out}")
    run_id = out["run"]["runId"]
    q = 'query($id:ID!){runOrError(runId:$id){... on Run{status}}}'
    for _ in range(80):
        d = gql(q, {"id": run_id})["runOrError"]
        if d["status"] in ("SUCCESS", "FAILURE", "CANCELED"):
            if d["status"] != "SUCCESS":
                raise SystemExit(f"{what}: run {d['status']} ({run_id}) — see the Dagster UI for the logs")
            print(f"  {what}: SUCCESS")
            return
        time.sleep(3)
    raise SystemExit(f"{what}: run did not finish in 4 minutes ({run_id})")

launch_and_poll([f"{ASSET}_setup"], {"dry_run": False}, "setup")
launch_and_poll(["jobotron", "unverified_customers"], {"dry_run": False}, "publish", partition="CYSTX")
launch_and_poll([f"{ASSET}_consume"], None, "consume")
PY
if [ $? -eq 0 ]; then
    echo "✅ E. cy mirror: $(psql -h localhost -p 5432 -U postgres -d postgres -t -A -c "SELECT count(*) FROM jobotron_unverified_customers_cy" 2>/dev/null || echo '?') rows"
else
    echo "❌ E. the jobotron warm-up failed — the reverse-ETL side is green, but run the" >&2
    echo "   Jobotron panel's cycle (or this script again) before the demo." >&2
    exit 1
fi
else
    echo "ℹ️  E. Jobotron warm-up skipped; its jobs are not loaded in lean mode — restart with 'Start Jobotron too' to use the panel"
fi

echo ""
echo "✅ Recovery complete."
echo "   Total recovery time: $((SECONDS - START))s"