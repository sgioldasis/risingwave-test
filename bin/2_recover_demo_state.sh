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
#   D. reverse_etl db + PK table + Routine Load -- FE metadata again. A recreated load
#                                      starts at the topic's END, so an empty table is
#                                      replayed from offsets 0 (idempotent: PK upserts),
#                                      then the load is normalized back to no offsets --
#                                      left-in offsets would make the next schema-change
#                                      rebuild replay the whole topic again.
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
#   full  -- also the five syncs (C) and the serving table + Routine Load (D),
#           i.e. the whole demo UI including the sync animation.

set -e
cd "$(dirname "$0")/.."

MODE="${1:-full}"
START=$SECONDS  # bash builtin — a total-time line at each exit path
# phase milestones stamped with the script's own elapsed seconds
log() { echo "[$((SECONDS))s] $*"; }

MYSQL="docker exec starrocks mysql -h starrocks -P 9030 -u root"
LOAD="reverse_etl_delta_rl"

# stop + drop + create the Routine Load; $1 = "replay" (offsets 0) or "normalize" (no offsets).
# The COLUMNS/jsonpaths mirror the asset's builder (reverse_etl_starrocks_target.py
# _routine_load_ddl) — keep in sync if the asset's mapping changes.
recreate_load() {
    docker exec -i dagster-webserver python - "$1" "$LOAD" <<'PY'
import json
import sys

import pymysql

mode, load = sys.argv[1], sys.argv[2]
env = {}
for line in open("/workspace/.env"):
    line = line.strip()
    if line.startswith("KAFKA_OUTPUT_") and "=" in line:
        k, v = line.split("=", 1)
        env[k] = v.strip().strip('"')
conn = pymysql.connect(host="starrocks", port=9030, user="root", database="reverse_etl", connect_timeout=5)
with conn.cursor() as cur:
    # Partition count from the live load (never assume a fixed topic shape).
    parts = []
    try:
        cur.execute(f"SHOW ROUTINE LOAD FOR `reverse_etl`.`{load}`")
        props = cur.fetchone()[cur.description and [d[0] for d in cur.description].index("DataSourceProperties")]
        parts = json.loads(props).get("currentKafkaPartitions", "").split(",")
    except Exception:
        parts = []
    if not parts:
        raise SystemExit("cannot determine the topic's partitions — is the load present?")
def ddl(with_offsets: bool) -> str:
    off = ""
    if with_offsets:
        off = ("  \"kafka_partitions\" = '" + ",".join(parts) + "',\n"
               "  \"kafka_offsets\" = '" + ",".join("0" for _ in parts) + "',\n")
    return (
        f"CREATE ROUTINE LOAD `reverse_etl`.`{load}` ON `reverse_etl_delta_target`\n"
        "COLUMNS (`rid_a`,`id`,`description`,`updated_at_raw`,`op`,`rid_b`,"
        "`rid`=if(`rid_a` IS NULL, `rid_b`, `rid_a`),"
        "`updated_at`=str_to_date(`updated_at_raw`, '%Y-%m-%dT%H:%i:%s.%fZ'),"
        "`__op`=if(`op` = 'd', 1, 0))\n"
        "PROPERTIES (\"format\" = \"avro\", \"jsonpaths\" = '[\"$.after.rid\", \"$.after.id\", "
        "\"$.after.description\", \"$.after.updated_at\", \"$.op\", \"$.before.rid\"]')\n"
        "FROM KAFKA (\n"
        f"  \"kafka_broker_list\" = '{env['KAFKA_OUTPUT_BOOTSTRAP']}',\n"
        "  \"kafka_topic\" = 'reverse_etl_delta_topic',\n"
        "  \"confluent.schema.registry.url\" = 'http://staging-schema-registry.kaizengaming.net/apis/ccompat/v7',\n"
        + off +
        "  \"property.security.protocol\" = 'SASL_SSL',\n"
        "  \"property.sasl.mechanism\" = 'SCRAM-SHA-512',\n"
        f"  \"property.sasl.username\" = '{env['KAFKA_OUTPUT_SASL_USERNAME']}',\n"
        f"  \"property.sasl.password\" = '{env['KAFKA_OUTPUT_SASL_PASSWORD']}'\n"
        ")"
    )
with conn.cursor() as cur:
    for stmt in (f"STOP ROUTINE LOAD FOR `reverse_etl`.`{load}`",
                 f"DROP ROUTINE LOAD FOR `reverse_etl`.`{load}`"):
        try:
            cur.execute(stmt)
        except pymysql.err.ProgrammingError:
            pass  # absent job on a fresh create
    cur.execute(ddl(with_offsets=(mode == "replay")))
conn.close()
print(f"{mode}: load recreated ({'offsets 0' if mode == 'replay' else 'no offsets'})")
PY
}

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
load, count = None, None
if out["serving_db"]:
    loads = sr("SHOW ROUTINE LOAD", db="reverse_etl")
    load = loads[0].get("State") if loads else None
    try:
        count = sr("SELECT COUNT(*) AS n FROM reverse_etl_delta_target", db="reverse_etl")[0]["n"]
    except Exception:
        count = None
out["routine_load_state"] = load
out["serving_rows"] = count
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
    log "=== C. Rebuilding the demo syncs (reset + setup, in parallel) ==="
    ./bin/3_rebuild_reverse_etl.sh avro cdf orders delta company
    # C2. The setup job's seed step runs AFTER its sync step, so a fresh rebuild
    # leaves the topics empty — and the Debezium sink only creates the Postgres
    # table on its first record. Push the seed rows through now, or every
    # target check fails with UndefinedTable until the user's first sync click.
    # This second round is REQUIRED, not an accident of ordering: the vended
    # sync's first run baselines at the table's CURRENT version when history
    # has aged out (UC managed tables age versions out fast — verified
    # 2026-12-13: a seed-before-sync reorder left the seeds undelivered), so
    # the seeds must land after the baseline sync and be carried by this one.
    log "=== C2. First sync per demo sync (seeds flow through the whole pipeline) ==="
    python3 - <<'PY'
import json
import threading
import time
import urllib.error
import urllib.request

URL = "http://localhost:3000/graphql"
def gql(query, variables=None):
    req = urllib.request.Request(URL, json.dumps({"query": query, "variables": variables or {}}).encode(),
                                 {"content-type": "application/json"})
    return json.load(urllib.request.urlopen(req, timeout=120))["data"]

def gql_retry(query, variables=None, attempts=24):
    # Dagster can blip mid-recovery (its code-server socket is the known weak
    # point); a connection refusal is worth retrying, not aborting the phase.
    # RuntimeError, not SystemExit: inside a worker thread SystemExit exits the
    # thread SILENTLY, the result is never recorded, and the summary KeyErrors.
    last = None
    for _ in range(attempts):
        try:
            return gql(query, variables)
        except (urllib.error.URLError, OSError) as e:
            last = e
            time.sleep(5)
    raise RuntimeError(f"Dagster unreachable after retries: {last}")

repo = gql_retry("{repositoriesOrError{... on RepositoryConnection{nodes{name location{name}}}}}")["repositoriesOrError"]["nodes"][0]

def run(sync, results):
    try:
        # the named in-process sync job: topic-first (self-heals a deleted topic) and
        # no per-step subprocess re-imports — five parallel syncs used to pay
        # 3 imports each on the multiprocess executor
        selector = {"repositoryLocationName": repo["location"]["name"], "repositoryName": repo["name"],
                    "jobName": f"reverse_etl_{sync}_sync_job"}
        launched = gql_retry("mutation($s:JobOrPipelineSelector!){launchRun(executionParams:{selector:$s})"
                             "{__typename ... on LaunchRunSuccess{run{runId}} ... on PythonError{message}}}", {"s": selector})["launchRun"]
        if launched["__typename"] != "LaunchRunSuccess":
            results[sync] = ("LAUNCH_FAIL", launched.get("message", ""))
            return
        run_id = launched["run"]["runId"]
        # say so per sync as it launches and lands: five ~60-90s runs in
        # parallel otherwise leave the log silent for minutes, which reads
        # exactly like a hang
        print(f"  {sync}: launched ({run_id[:8]})", flush=True)
        while True:
            info = gql_retry("query($i:ID!){runOrError(runId:$i){... on Run{status}}}", {"i": run_id})["runOrError"]
            if info["status"] in ("SUCCESS", "FAILURE", "CANCELED"):
                results[sync] = (info["status"], run_id)
                print(f"  {sync}: {info['status']}", flush=True)
                return
            time.sleep(3)
    except Exception as e:  # a crashed thread must not KeyError the summary
        results[sync] = ("FAILURE", repr(e))

# Parallel (the webserver's 3G limit gives the headroom; at 1.5G five parallel
# runs OOM-killed two of them live). Safety net: any failure gets ONE sequential
# retry — an OOM kill under pressure self-heals instead of failing the phase.
results = {}
threads = [threading.Thread(target=run, args=(s, results)) for s in ("avro", "cdf", "orders", "delta", "company")]
for t in threads:
    t.start()
for t in threads:
    t.join()
for s in ("avro", "cdf", "orders", "delta", "company"):
    print(f"  {results[s][0]:8} {s}", flush=True)
failed = [s for s in ("avro", "cdf", "orders", "delta", "company") if results.get(s, ("FAILURE", ""))[0] != "SUCCESS"]
for s in failed:
    print(f"  retrying {s} (sequential)", flush=True)
    run(s, results)
    print(f"  {results[s][0]:8} {s} (retry)", flush=True)
still_failed = [s for s in ("avro", "cdf", "orders", "delta", "company") if results.get(s, ("FAILURE", ""))[0] != "SUCCESS"]
if still_failed:
    raise SystemExit(f"first-sync runs failed: {still_failed}")
PY
else
    echo "✅ C. Demo syncs already in place (RisingWave target table present)"
fi

# --- D. StarRocks serving table + Routine Load (full mode only) ---------------------
if [ "$MODE" != "full" ]; then
    echo ""
    echo "✅ Read-path recovery complete."
    echo "   Total recovery time: $((SECONDS - START))s"
    echo "   Demo UI: http://localhost:4002/?sync=delta"
    exit 0
fi
if [ "$(get serving_db)" != "True" ] || [ -z "$(get routine_load_state)" ] || [ "$(get routine_load_state)" = "None" ]; then
    log "=== D. Recreating the StarRocks serving table + Routine Load (Dagster asset) ==="
    RUN_ID=$(python3 - <<'PY'
import json, urllib.request

URL = "http://localhost:3000/graphql"
def gql(query, variables=None):
    req = urllib.request.Request(URL, json.dumps({"query": query, "variables": variables or {}}).encode(),
                                 {"content-type": "application/json"})
    return json.load(urllib.request.urlopen(req, timeout=120))["data"]

repo = gql("{repositoriesOrError{... on RepositoryConnection{nodes{name location{name}}}}}")["repositoriesOrError"]["nodes"][0]
selector = {"repositoryLocationName": repo["location"]["name"], "repositoryName": repo["name"],
            "jobName": "__ASSET_JOB", "assetSelection": [{"path": ["reverse_etl_delta_starrocks_target"]}]}
out = gql("mutation($s:JobOrPipelineSelector!){launchRun(executionParams:{selector:$s})"
          "{__typename ... on LaunchRunSuccess{run{runId}} ... on PythonError{message}}}", {"s": selector})["launchRun"]
if out["__typename"] != "LaunchRunSuccess":
    raise SystemExit(f"launch failed: {out}")
print(out["run"]["runId"])
PY
)
    python3 - "$RUN_ID" <<'PY'
import json, sys, time, urllib.request

URL = "http://localhost:3000/graphql"
q = 'query($id:ID!){pipelineRunOrError(runId:$id){... on PipelineRun{status stepStats{stepKey status}}}}'
for _ in range(60):
    req = urllib.request.Request(URL, json.dumps({"query": q, "variables": {"id": sys.argv[1]}}).encode(),
                                 {"content-type": "application/json"})
    d = json.load(urllib.request.urlopen(req, timeout=30))["data"]["pipelineRunOrError"]
    st = d.get("status")
    if isinstance(st, dict):
        st = st.get("value")
    if st in ("SUCCESS", "FAILURE", "CANCELED"):
        if st != "SUCCESS":
            raise SystemExit(f"asset run {st} — see the Dagster UI for the logs")
        print("✅ serving asset run succeeded")
        break
    time.sleep(5)
else:
    raise SystemExit("asset run did not finish in 5 minutes")
PY
else
    echo "✅ D. Serving db + Routine Load already in place ($(get routine_load_state))"
fi

# --- D2. Replay when the table is empty but the topic is not ------------------------
ROWS=$($MYSQL -D reverse_etl --execute "SELECT COUNT(*) AS n FROM reverse_etl_delta_target" 2>/dev/null | tail -1 | tr -d ' ')
if [ "$ROWS" = "0" ]; then
    # A full rebuild (phase C) leaves the topics empty by design: the reset drops
    # the Databricks sources, the setup recreates them seeded, and the demo grows
    # from make-change clicks. Only replay when the topic actually holds history
    # (the mid-session FE-wipe case: syncs intact, serving table wiped).
    EMPTY=$($MYSQL -D reverse_etl --execute "SHOW ROUTINE LOAD\G" 2>/dev/null | python3 -c "
import sys
latest = None
for line in sys.stdin:
    if line.strip().startswith('LatestSourcePosition:'):
        latest = line.split(':', 1)[1].strip()
import json
print(int(all(v == 0 for v in json.loads(latest).values())) if latest else 1)
")
    if [ "$EMPTY" = "1" ]; then
        echo "✅ D2. Topic is empty (fresh rebuild: sources recreated + seeded) — the load will" \
             "consume from offsets 0 as the demo produces. Nothing to replay."
    else
        log "=== D2. Table empty, topic has history — replaying the Routine Load from offsets 0 ==="
        recreate_load replay
    echo "  Waiting for the replay to catch up (up to 8 minutes)..."
    CONVERGED=0
    for i in $(seq 1 96); do
        # Converged once every partition's Progress equals LatestSourcePosition
        # (and is past OFFSET_ZERO, i.e. at least one consume task committed).
        # Parse both as JSON dicts: StarRocks orders their keys differently
        # (Progress 0-first, LatestSourcePosition 11-first), so raw string
        # equality never matches even when fully caught up.
        MATCH=$($MYSQL -D reverse_etl --execute "SHOW ROUTINE LOAD\G" 2>/dev/null | python3 -c "
import json
import sys
progress = latest = None
for line in sys.stdin:
    s = line.strip()
    if s.startswith('Progress:'):
        progress = s.split(':', 1)[1].strip()
    if s.startswith('LatestSourcePosition:'):
        latest = s.split(':', 1)[1].strip()
if progress is None or latest is None or 'OFFSET_ZERO' in progress:
    print(0)
else:
    p = {k: int(v) for k, v in json.loads(progress).items()}
    l = {k: int(v) for k, v in json.loads(latest).items()}
    print(int(p == l and bool(p)))
")
        if [ "$MATCH" = "1" ]; then CONVERGED=1; break; fi
        sleep 5
    done
    ROWS=$($MYSQL -D reverse_etl --execute "SELECT COUNT(*) AS n FROM reverse_etl_delta_target" 2>/dev/null | tail -1 | tr -d ' ')
    echo "  Replay rows now: $ROWS"
    if [ "$CONVERGED" = "1" ]; then
        echo "  Caught up — normalizing the load back to no offsets (asset-canonical form)"
        recreate_load normalize
    else
        echo "⚠️  Replay not caught up within 8 minutes — leaving the offsets-0 load running;" \
             "it keeps consuming in the background. Re-run this script once it drains to normalize."
    fi
    fi
else
    echo "✅ D2. Serving table already holds data ($ROWS rows) — no replay needed"
fi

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
    echo "ℹ️  E. Jobotron warm-up skipped by default (set JOBOTRON_WARMUP=1 or tick 'Start Jobotron too') — the panel's cycle runs from the UI on demand"
fi

echo ""
echo "✅ Recovery complete."
echo "   Total recovery time: $((SECONDS - START))s"
$MYSQL -D reverse_etl --execute "SELECT COUNT(*) AS serving_rows FROM reverse_etl_delta_target" 2>/dev/null || true
echo "   Demo UI: http://localhost:4002/?sync=delta"
