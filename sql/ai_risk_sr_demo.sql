-- The ai_decide demo's StarRocks twin (2026-12-25).
--
-- RisingWave adjudicates every purchase as it STREAMS (ai_risk UDF inside a
-- materialized view, sql/ai_decide_demo.sql). StarRocks cannot host that
-- architecture — its 4.2 native ai_complete() is gated behind a two-layer
-- SSRF guard that rejects every private endpoint (our LLM gateway is
-- internal-only by design), and ai_function_on_error from the docs is
-- absent from the 4.2.1 build. But SR 4.2 has Python UDFs (type='Python'),
-- and the SSRF guard gates only the engine's OWN AI client — user code is
-- trusted exactly like RW's embedded UDFs. So the same UDF contract runs
-- here: one HTTP call per purchase to the System One adapter (:8011, the
-- only token holder), the same strict /v1/systemone schema, the same three
-- typed questions, the same answer shape.
--
-- The scheduling differs by design: RW's MV is per-event streaming; SR
-- adjudicates in batches via SUBMIT TASK (the page-3 pattern) every 10s
-- (SR's minimum task interval — 5s is rejected: "schedule interval is too
-- small, the minimum value is 10 SECONDS"),
--
-- NOTE the UDF is created db-scoped in sr_local_db and named ai_risk — the
-- SAME name and signature as RisingWave's, so the dashboard's AI Risk tab
-- can toggle between engines without changing the story.
--
-- Prereqs (one-time, currently inside the running CN container — the
-- durable form is a derived CN image):
--   python3.12 + a /opt/pyenv interpreter env (bin/python3, full stdlib,
--   pyarrow + grpcio in dist-packages), python_envs = /opt/pyenv on the CN,
--   enable_udf = true on the FE.

-- NOTE: parameters are STRING (untyped VARCHAR is rejected: "Varchar size
-- must be > 0"), and they must be POSITIONAL (a named param like
-- (state VARCHAR) makes the parser end the statement after the signature).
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
$$;

-- The verdict store: PRIMARY KEY so re-adjudication (a replayed purchase)
-- upserts instead of duplicating. The RW MV stores verdicts the same way —
-- as rows with a JSON verdict column, unpacked at read time.
CREATE TABLE IF NOT EXISTS sr_local_db.sr_purchase_risk_raw (
    user_id BIGINT,
    event_time DATETIME,
    amount DECIMAL(38, 9),
    verdict STRING,
    decided_at DATETIME
) PRIMARY KEY (user_id, event_time) DISTRIBUTED BY HASH(user_id);

-- The dashboard's read: verdict JSON unpacked into the same three typed
-- columns the RW tab renders (verdict->'high_risk'->>'probability' in RW,
-- get_json_double here). Unanswered questions surface as NULL exactly like
-- RW's (the adapter may refuse any question).
CREATE OR REPLACE VIEW sr_local_db.sr_purchase_risk AS
SELECT user_id, event_time, amount,
       get_json_double(verdict, '$.high_risk.probability') AS high_risk,
       get_json_string(verdict, '$.team.choice')           AS team,
       get_json_double(verdict, '$.urgency.score')         AS urgency,
       decided_at
FROM sr_local_db.sr_purchase_risk_raw
WHERE verdict != '{"skipped": true}';

-- The adjudication task: every 10 seconds, purchase rows the table has never
-- seen are scored (LEFT JOIN anti-join = only new keys). The engine runs
-- the schedule — no cron, no orchestrator; the UDF calls fan out across
-- the CN's Python workers (the 740-purchase backlog adjudicated in ~90s,
-- ~8 calls/s). NOTE the AS before the statement — without it the parser
-- rejects the body ("Unexpected input 'INSERT'").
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
WHERE r.user_id IS NULL;

-- One-time sentinel backfill: existing purchases are recorded with a
-- skipped verdict so the task only ever adjudicates purchases that arrive
-- AFTER this demo is set up (backfilling 700+ rows would hammer the LLM
-- gateway; RW never had this problem because it adjudicated them live when
-- they streamed through). The view excludes skipped rows.
--   INSERT INTO sr_local_db.sr_purchase_risk_raw (user_id, event_time, amount, verdict)
--   SELECT user_id, event_time, amount, '{"skipped": true}' FROM sr_local_db.purchases_direct;
-- RACE, seen live: the task's first tick fires within ~1 minute of SUBMIT —
-- if the sentinel runs after it, the first batch adjudicates the whole
-- backlog (~90s for 740 rows, healthy but loud). Run the sentinel FIRST,
-- or accept the warm-up batch.
--
-- Operational note: a CN outage PAUSES every Routine Load (they never
-- self-resume — seen live 2026-12-25, all ten loads PAUSED after the CN
-- crash loop; RESUME ROUTINE LOAD FOR <name> each). The adjudicate task
-- survives the same outage silently: its runs queue as PENDING and merge
-- until the CN returns, then the next tick catches up.
