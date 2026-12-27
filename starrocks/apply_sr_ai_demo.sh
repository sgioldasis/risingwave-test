#!/bin/bash
# Idempotent setup for the SR-native AI twin (sql/ai_risk_sr_demo.sql), the
# lake-write demo table and the DuckDB bridge's SR-hot twin — called by
# 3_run_starrocks_superset_demo.sh after the setup job, so a from-scratch
# start (wiped volumes) is never missing them. Every statement is
# check-first guarded: existing objects are left untouched. Runs on BOTH
# start paths — the SR twin is SR-native, unlike the RW AI block it sits
# next to.
#
# NOT included here: the sentinel backfill (it exists only to skip the
# purchase backlog when the demo is adopted MID-STREAM; a fresh stack has
# no backlog, and the task scores purchases live from birth). See the
# comment block at the foot of sql/ai_risk_sr_demo.sql.
set -uo pipefail

# -i is load-bearing: without it docker exec doesn't forward the heredoc
# stdin and mysql executes NOTHING — silently (every statement no-ops with
# exit 0, and the success messages lie; seen live on the first applier run)
M() { docker exec -i starrocks-cn mysql --connect-timeout 5 -h starrocks -P9030 -uroot "$@"; }

# --- 1. the ai_risk UDF (needs enable_udf on the FE + the CN's Python env:
# both persisted — fe-entrypoint.sh / cn-entrypoint.sh; the runtime is baked
# into the derived CN image, sr-cn-py:4.2.1). Attempt-and-classify: SR's
# SHOW FUNCTIONS surface isn't relied on here, so "already exists" counts
# as success and any OTHER failure warns. ---
UDF_OUT=$(M sr_local_db <<'SQL' 2>&1 || true
CREATE FUNCTION ai_risk(STRING, STRING) RETURNS STRING
type = 'Python' symbol = 'ai_risk' file = 'inline'
AS $$
import json, urllib.request
def ai_risk(state, questions):
    body = json.dumps({
        "state": json.loads(state),
        "model": "glm-5.3-flash",
        "questions": json.loads(questions),
    }).encode()
    req = urllib.request.Request(
        "http://host.docker.internal:8011/v1/systemone",
        body,
        {"content-type": "application/json",
         "authorization": "Bearer demo-dummy-key"},
    )
    with urllib.request.urlopen(req, timeout=60) as resp:
        return json.dumps(json.load(resp)["answers"])
$$
SQL
)
if echo "$UDF_OUT" | grep -qi "already exists"; then
    echo "   ai_risk UDF already present."
elif [ -z "$UDF_OUT" ]; then
    echo "   ai_risk UDF created."
else
    echo "   ⚠️  ai_risk UDF: ${UDF_OUT:0:160}" >&2
fi

# --- 2. the verdict store + unpacking view (both idempotent forms) ---
M sr_local_db <<'SQL' >/dev/null 2>&1 \
    && echo "   sr_purchase_risk_raw table + view ready." \
    || echo "   ⚠️  verdict table/view failed" >&2
CREATE TABLE IF NOT EXISTS sr_local_db.sr_purchase_risk_raw (
    user_id BIGINT,
    event_time DATETIME,
    amount DECIMAL(38, 9),
    verdict STRING,
    decided_at DATETIME
) PRIMARY KEY (user_id, event_time) DISTRIBUTED BY HASH(user_id);
CREATE OR REPLACE VIEW sr_local_db.sr_purchase_risk AS
SELECT user_id, event_time, amount,
       get_json_double(verdict, '$.high_risk.probability') AS high_risk,
       get_json_string(verdict, '$.team.choice')           AS team,
       get_json_double(verdict, '$.urgency.score')         AS urgency,
       decided_at
FROM sr_local_db.sr_purchase_risk_raw
WHERE verdict != '{"skipped": true}';
SQL

# --- 3. the adjudication task (needs purchases_direct, which the setup job
# created; a fresh table simply means the task idles until purchases flow).
# SUBMIT TASK has no IF NOT EXISTS — guard on the task registry. ---
if [ "$(M -N -e "SELECT COUNT(*) FROM information_schema.tasks WHERE TASK_NAME='sr_purchase_risk_adjudicate'" 2>/dev/null)" = "0" ]; then
    M sr_local_db <<'SQL' >/dev/null 2>&1 \
        && echo "   sr_purchase_risk_adjudicate task submitted (10s schedule)." \
        || echo "   ⚠️  task submission failed" >&2
SUBMIT TASK sr_purchase_risk_adjudicate
SCHEDULE EVERY (INTERVAL 10 SECOND) AS
INSERT INTO sr_local_db.sr_purchase_risk_raw
SELECT p.user_id, p.event_time, p.amount,
       ai_risk(
           json_object('user_id', p.user_id, 'amount', p.amount,
                       'minute_of_day', minute(p.event_time)),
           '{"high_risk": {"type": "noul", "instructions": "Does this purchase look like bot or fraud activity? Consider whether the amount is unusual (very high or suspiciously round like 99.00/100.00) for an e-commerce funnel event."}, "team": {"type": "choice", "instructions": "Which team should review this purchase?", "options": ["payments", "fraud", "none"]}, "urgency": {"type": "score", "instructions": "How urgently should this purchase be reviewed?", "levels": ["routine", "today", "immediate"]}}'
       ),
       now()
FROM sr_local_db.purchases_direct p
LEFT JOIN sr_local_db.sr_purchase_risk_raw r
       ON p.user_id = r.user_id AND p.event_time = r.event_time
WHERE r.user_id IS NULL
SQL
else
    echo "   sr_purchase_risk_adjudicate task already present."
fi

# --- 4. the lake-write demo table (page 17; SR created it through the
# Lakekeeper REST catalog — recreated here if the catalog is empty) ---
if [ "$(M -N -e "SHOW TABLES FROM lakekeeper_local.public LIKE 'sr_lake_write_demo'" 2>/dev/null | wc -l)" -eq 0 ]; then
    M <<'SQL' >/dev/null 2>&1 \
        && echo "   sr_lake_write_demo table created on Lakekeeper." \
        || echo "   ⚠️  lakekeeper demo table creation failed" >&2
CREATE TABLE lakekeeper_local.public.sr_lake_write_demo
  (id BIGINT, country STRING, revenue DOUBLE)
SQL
else
    echo "   sr_lake_write_demo table already present."
fi

# --- 5. the DuckDB bridge's SR-hot twin (page 15) — the SR-side stand-in
# for the cross-catalog join; ids deliberately match the share's
# reverse_etl_avro_source rows (1 and 2 land, 3 has no counterpart) ---
M sr_local_db <<'SQL' >/dev/null 2>&1 \
    && echo "   bridge_demo_hot table ready." \
    || echo "   ⚠️  bridge_demo_hot creation failed" >&2
CREATE TABLE IF NOT EXISTS sr_local_db.bridge_demo_hot (
  id INT NOT NULL, item VARCHAR(32) NOT NULL, qty INT, price DOUBLE
) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 3
  PROPERTIES('replicated_storage'='true')
SQL
if [ "$(M -N -e "SELECT COUNT(*) FROM sr_local_db.bridge_demo_hot" 2>/dev/null)" = "0" ]; then
    M sr_local_db <<'SQL' >/dev/null 2>&1 \
        && echo "   bridge_demo_hot seeded (3 rows)." \
        || echo "   ⚠️  bridge_demo_hot seed failed" >&2
INSERT INTO sr_local_db.bridge_demo_hot VALUES
  (1,'widget',5,9.99),(2,'gadget',2,24.5),(3,'doohickey',7,3.75)
SQL
else
    echo "   bridge_demo_hot already seeded."
fi

echo "SR AI twin + lake-write + bridge demo objects verified."
