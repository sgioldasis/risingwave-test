---
title: AI Risk Demo — LLM adjudication inside the streaming database
description: Every purchase adjudicated by an LLM as a RisingWave column; System One adapter, typed question contract, dashboard tab
ms.date: 2026-12-09
ms.topic: how-to
---

# AI Risk Demo — LLM adjudication inside the streaming database

Every purchase in the `purchases` stream is adjudicated by an LLM **as it flows through
RisingWave** — the verdicts (fraud probability, reviewing team, urgency score) are
queryable SQL columns, not free text. The dashboard's **AI Risk tab** (http://localhost:4000)
shows the most recent 200 verdicts, with flagged rows (risk ≥ 0.5) highlighted red and a
"Needs review" toggle that hides rows the model routed to `none`.

```
Producer (1 TPS, ~2% suspicious round amounts)
  └─► Kafka `purchases` ──► RisingWave source src_purchase
        └─► MV purchase_risk: ai_risk(state, questions)  ← embedded Python UDF
              └─► POST http://host.docker.internal:8011/v1/systemone
                    └─► System One adapter (:8011) — forces schema-valid JSON,
                        holds the only LLM gateway token
                          └─► LLM gateway (GLM-5.3, Anthropic-style API)
```

## Components

| Piece | File | Notes |
|---|---|---|
| Adapter | `scripts/systemone_adapter.py` | stdlib HTTP server on **:8011**. Bridges RW's System One protocol (`{state, model, questions}` → `{"answers": {…}}`) to the team's Anthropic-style gateway. Retries until the model returns schema-valid JSON; refusal per question is valid and surfaces as SQL NULL. Holds the **only** gateway token — RisingWave passes a dummy `Bearer demo-dummy-key`. |
| Adapter launcher | `bin/4_run_ai_adapter.sh` | Supervised (`while true`), port-guarded. Token resolution order: environment → repo `.env` (`ANTHROPIC_BASE_URL` / `ANTHROPIC_AUTH_TOKEN`, gitignored) → `~/.claude/settings.json`. Clean failure with instructions if none found. |
| SQL objects | `sql/ai_decide_demo.sql` | `ai_risk(state jsonb, questions jsonb)` embedded Python UDF + `purchase_risk` MV over `src_purchase`. Idempotent (`IF NOT EXISTS`). Act 1/3 example queries at the bottom (flagged alert queue: `WHERE verdict->'high_risk'->>'probability' >= 0.5`). |
| Producer injection | `scripts/producer.py` | ~2% of purchases get suspicious round amounts ($99.00/$100.00/$499.00/$999.00/$1000.00) so the flag threshold fires roughly once every 8–10 minutes at 1 TPS. |
| Dashboard | `modern-dashboard/frontend/src/components/RiskTab.jsx` | Polls `/api/risk/current` every 5s. Backend: `modern-dashboard/backend/api.py` `GET /api/risk/current` (200-row window + stats; degrades gracefully when RisingWave is down — every other card keeps working). |

## The typed question contract

Three questions (SQL constant in `ai_decide_demo.sql`), mirroring the native
`ai_prob_question` / `ai_choice_question` / `ai_score_question`:

- **`high_risk`** (`noul`) — probability in [0, 1]; SQL gates alerts on `>= 0.5`.
- **`team`** (`choice`) — exactly one declared label: `payments` / `fraud` / `none`.
- **`urgency`** (`score`) — fractional position on ordered levels `routine → today → immediate` (0/1/2), not a probability.

The model may refuse any question (`{"type": "refusal"}`), which surfaces as SQL NULL —
**unanswered ≠ zero**: refused risk never counts as safe.

## Running it

One click: **StarRocks Superset Demo** in the Kaizen Demo Runner (http://localhost:4001) —
it starts the adapter (port-guarded), applies the SQL after the setup job creates
`src_purchase`, and starts the producers + dashboard. Everything is idempotent, so
re-clicks are fast.

Manual, piece by piece:

```bash
./bin/4_run_ai_adapter.sh                    # adapter on :8011 (supervised)
psql -h localhost -p 4566 -U root -d dev -f sql/ai_decide_demo.sql
./bin/3_run_producer.sh 1                    # 1 TPS funnel producer
```

`./bin/6_down.sh` stops the adapter along with everything else.

## Gotchas (learned live)

- **RW embedded Python UDF bodies need `def` at column 0** — the body is module source;
  indenting it raises `IndentationError` at function creation.
- **A Python UDF returning a string into a jsonb column gets double-encoded** — return the
  dict, not `json.dumps(...)`.
- **MV binds the function body**: changing the UDF (e.g. the adapter URL) requires
  `DROP MATERIALIZED VIEW` + `DROP FUNCTION` + re-running the SQL — `IF NOT EXISTS`
  will silently keep the old body.
- **Port 8011, not 8010** — 8010 is the StarRocks container's published Arrow Flight port;
  on OrbStack its helper holds the wildcard listener on the host.
- **Threshold is 0.5, not 0.8**: the model scores the injected round amounts 0.55–0.8
  (all routed to `fraud`), so a strict `> 0.8` gate never fired. Normal purchases score
  0.05–0.35, so ≥ 0.5 separates cleanly.
- **Rows emitted before the adapter was reachable keep empty verdicts forever** — RW
  evaluates the UDF once per row and never retries. They age out of the 200-row window;
  if you want them gone sooner, drop + recreate the MV.

## Native path (when RW catches up)

`ai_decide()` / `ai_questions()` ship in RW v3.1.2+. Our pinned image
(`v3.2.0-alpha.20261107`, chosen for UC `rest_rust` — see
[`DATABRICKS_ICEBERG_SINK.md`](DATABRICKS_ICEBERG_SINK.md) §20–21) predates the merge, so
the demo runs the same thing as an embedded Python UDF. Upgrade the image, swap the UDF
call for the native one — same adapter, same MV shape.

## The StarRocks twin (source toggle in the dashboard tab)

The same adjudication runs on StarRocks too — `sql/ai_risk_sr_demo.sql`, surfaced by the
**🪨 StarRocks — task** toggle in the dashboard's AI Risk tab (the RW view is untouched;
the toggle switches `/api/risk/current?source=sr|rw` and the per-engine explainer).

The architecture could NOT be SR's native `ai_complete()`: its two-layer SSRF guard
(FE vetoes private IP literals at planning; the CN re-checks the resolved IP class at
request time) silently NULLs every call to an internal endpoint, `ai_function_on_error`
from the docs is absent from the 4.2.1 build, and our LLM gateway is internal-only by
design. But SR 4.2 has **Python UDFs** (`type = 'Python'`), and the guard gates only the
engine's own AI client — user code is trusted exactly like RW's embedded UDFs. So the
**identical contract** runs there: same `/v1/systemone` route, same three typed
questions, same schema-valid answers — one HTTP call per purchase to the adapter.

Differences by design:

| | RisingWave | StarRocks |
|---|---|---|
| Trigger | per-event, streaming (MV column) | `SUBMIT TASK` every 10s (SR's floor), anti-join on unseen keys |
| Store | `purchase_risk` MV | `sr_purchase_risk` view over `sr_purchase_risk_raw` (PK table) |
| UDF | RW embedded Python | SR `type='Python'` worker on the CN |
| Throughput | per-event | ~8 calls/s observed (740-row backlog in ~90s) |

SR-side setup gotchas (all learned live, all in the SQL file's comments):

- The CN validates `python_envs` **at startup** and exits cleanly (silent crash loop) if
  the env lacks `bin/python3`; the worker then runs with `PYTHONHOME` set to that env, so
  it needs a FULL interpreter tree (a venv dies with `No module named 'encodings'`) plus
  `pyarrow` + `grpcio` in `dist-packages` (Ubuntu's `site.py` looks for dist-packages,
  not site-packages).
- `enable_udf = true` on the FE (fe.conf + restart; not runtime-mutable).
- `CREATE FUNCTION` params must be positional `STRING` — named or bare `VARCHAR` fails
  parsing/validation; `SUBMIT TASK ... AS <statement>` needs the `AS`.
- A CN outage pauses all ten Routine Loads and they never self-resume; the adjudicate
  task queues its runs as PENDING through the same outage and catches up afterwards.
- These are provisioned durably: the Python runtime is **baked into a derived CN image**
  (`starrocks/cn-Dockerfile`, compose builds `sr-cn-py:4.2.1`), and the entrypoints
  persist `enable_udf = true` (FE) + `python_envs = /opt/pyenv` (CN), each guarded on
  its own key. Verified by recreating the CN mid-demo: the UDF kept working and the
  adjudicate task caught up (its runs queue PENDING through CN downtime and merge).
