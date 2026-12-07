-- ai_decide demo: LLM adjudication of the live purchase stream.
--
-- RW ships ai_decide() natively from v3.1.2; our pinned v3.2.0-alpha
-- (2026-11-07, chosen for UC rest_rust) predates that merge, so the same
-- thing runs as an embedded Python UDF: same adapter on :8011, same typed
-- questions, same streaming MV. When the RW image catches up, swap this
-- UDF for the native ai_questions()/ai_decide() call.
--
-- (Port note: :8010 belongs to the starrocks container's published Arrow
-- Flight port, so the adapter deliberately uses :8011 to keep them apart.)
--
-- Prereq: bin/4_run_ai_adapter.sh running on :8011. The gateway token lives
-- only in the adapter's env — 'demo-dummy-key' style auth never carries it.

CREATE FUNCTION IF NOT EXISTS ai_risk(state jsonb, questions jsonb)
RETURNS jsonb
AS $$
def ai_risk(state, questions):
    import json
    import urllib.request

    body = json.dumps({
        "state": state,
        "model": "glm-5.3-flash",
        "questions": questions,
    }).encode()
    req = urllib.request.Request(
        "http://host.docker.internal:8011/v1/systemone",
        body,
        {"content-type": "application/json",
         "authorization": "Bearer demo-dummy-key"},
    )
    with urllib.request.urlopen(req, timeout=60) as resp:
        return json.load(resp)["answers"]
$$ LANGUAGE python;

-- The typed question set (constant): probability / choice / score, mirroring
-- ai_prob_question / ai_choice_question / ai_score_question.
CREATE MATERIALIZED VIEW IF NOT EXISTS purchase_risk AS
SELECT
    user_id,
    amount,
    event_time,
    ai_risk(
        jsonb_build_object(
            'user_id', user_id,
            'amount', amount,
            'minute_of_day', date_part('minute', event_time)
        ),
        '{
            "high_risk": {
                "type": "noul",
                "instructions": "Does this purchase look like bot or fraud activity? Consider whether the amount is unusual (very high or suspiciously round like 99.00/100.00) for an e-commerce funnel event."
            },
            "team": {
                "type": "choice",
                "instructions": "Which team should review this purchase?",
                "options": ["payments", "fraud", "none"]
            },
            "urgency": {
                "type": "score",
                "instructions": "How urgently should this purchase be reviewed?",
                "levels": ["routine", "today", "immediate"]
            }
        }'::jsonb
    ) AS verdict
FROM src_purchase;

-- Act 1: inspect one adjudicated row (the streaming MV does this continuously).
-- SELECT user_id, amount, verdict FROM purchase_risk LIMIT 1;
-- Unpacked:
-- SELECT user_id, amount,
--        verdict->'high_risk'->>'probability'            AS high_risk,
--        verdict->'team'->>'choice'                      AS team,
--        verdict->'team'->'probabilities'->>'fraud'      AS fraud_probability,
--        verdict->'urgency'->>'score'                    AS urgency
-- FROM purchase_risk LIMIT 1;

-- Act 3: the live alert queue.
-- SELECT user_id, amount,
--        verdict->'high_risk'->>'probability' AS high_risk,
--        verdict->'team'->>'choice'           AS team,
--        verdict->'urgency'->>'score'         AS urgency
-- FROM purchase_risk
-- WHERE (verdict->'high_risk'->>'probability')::double precision >= 0.5
-- ORDER BY (verdict->'urgency'->>'score')::double precision DESC
-- LIMIT 10;
