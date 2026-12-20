---
title: StarRocks Superset Demos — Step-by-Step Runbook
description: Exact script runner / Dagster / Superset steps to bring up each of the three Superset-based StarRocks demos from a cold stack
---

<!-- markdownlint-disable-file -->

## Which demo is which

Three Superset dashboards, all reading from StarRocks, each proving a
different thing:

| Dashboard | Proves | Deep-dive doc |
|---|---|---|
| **Funnel Dashboard** | Live (RisingWave) + historical (Databricks) funnel data served through one StarRocks view, zero-copy — plus an `AGGREGATE KEY` table-model add-on (viewers/carters/purchasers continuously summed at the storage layer from raw Kafka events, no MV) | [SR_POC_LIVE_DEMO_RUNBOOK.md](SR_POC_LIVE_DEMO_RUNBOOK.md), [SR_POC_ICEBERG_COUNTRIES_MIGRATION.md](SR_POC_ICEBERG_COUNTRIES_MIGRATION.md), [SR_POC_FUNNEL_AGGREGATE_KEY_DEMO.md](SR_POC_FUNNEL_AGGREGATE_KEY_DEMO.md) |
| **StarRocks Query Rewrite Demo** | StarRocks transparently redirects a query against a raw Iceberg table to a pre-aggregated materialized view, ~10x faster, no query changes | [SR_POC_QUERY_REWRITE_DEMO.md](SR_POC_QUERY_REWRITE_DEMO.md) |
| **Wallet Upsert Demo** | StarRocks Primary Key table upsert semantics (a reversal event overwrites the original row, `COUNT(*) == COUNT(DISTINCT transaction_id)`) — plus: a side-by-side comparison of the same live data ingested via RisingWave vs. direct Kafka → StarRocks Routine Load; a partial-column-update comparison (an independent writer updating only `status` via `partial_update`); a live-SQL `UPDATE`/`DELETE` demo bypassing the event pipeline entirely; and a synchronous (zero-lag, no-`REFRESH`-ever) rollup MV over a Duplicate Key log table, contrasted against this project's async MVs | [SR_POC_WALLET_UPSERT_DEMO.md](SR_POC_WALLET_UPSERT_DEMO.md) |

This doc is the "what do I click, in what order" guide. For *why* things are
built the way they are, or the real bugs found while building them, follow
the links above.

## 0. One-time understanding: how these dashboards get onto a fresh machine

The Superset dashboards/charts/datasets/database connections are **not**
stored anywhere in git by default — Superset keeps them in the
`superset-home` Docker volume, which is local to whichever machine created
them. To make them reproducible:

- [`superset/assets/export/`](../superset/assets/export/) is a git-tracked,
  human-readable YAML export of every dashboard/chart/dataset/database
  connection (produced via Superset's own `/api/v1/dashboard/export/` API).
- `superset-init` (in `docker-compose.yml`) re-imports that bundle on
  **every** stack startup, via `superset import-dashboards`. It's
  idempotent — re-importing over existing objects (matched by UUID) updates
  them in place rather than duplicating, so this is safe to run repeatedly,
  including against a machine that already has these dashboards.
- If you edit a dashboard/chart/dataset in the live Superset UI and want
  that change to persist for the next person (or the next fresh volume),
  run:
  ```bash
  ./superset/export_assets.sh
  ```
  then `git add superset/assets/export/ && git commit`. Until you do this,
  your edit only exists in your local `superset-home` volume.

You do not need to think about this to *run* a demo — it happens
automatically as part of `1_up.sh`/`superset-init`. It only matters if
you're *editing* a dashboard and want the edit to survive.

## 1. Prerequisites (do this once per session)

```bash
devbox shell          # sets up venv, starts local Postgres, loads .env
```

Use a **fresh** `devbox shell` if one has been open since before any `.env`
change — a long-lived shell doesn't pick up `.env` edits (see the trap
documented at the bottom of
[SR_POC_LIVE_DEMO_RUNBOOK.md](SR_POC_LIVE_DEMO_RUNBOOK.md)).

```bash
./bin/0_script_runner.sh   # opens the Script Runner web UI, port 4001
```

From here on, "Script Runner" means clicking a button at
http://localhost:4001; "Dagster" means http://localhost:3000; "Superset"
means http://localhost:3002 (login: `admin` / `sr_poc_admin_2026`, unless
overridden via `SUPERSET_ADMIN_USERNAME`/`SUPERSET_ADMIN_PASSWORD`).

## 2. Start the stack

**Script Runner → 🚀 Start all services** (`1_up.sh`).

Brings up every container: RisingWave, Redpanda, StarRocks, Lakekeeper,
MinIO, Dagster, Trino, Grafana, Postgres, Superset. Takes 30-90s depending
on whether images need pulling.

**Check:**
```bash
docker ps --format 'table {{.Names}}\t{{.Status}}'
```
Everything should be `Up`/`healthy`. At this point Superset already has all
three dashboards imported (via `superset-init`, see §0) — but every chart
will show empty results or errors, because none of the underlying
RisingWave/StarRocks objects have been built yet. That's expected; the next
step creates them.

## 3. Build the pipeline objects (Dagster)

**Single entry point (recommended): Dagster UI → Jobs →
`starrocks_demo_setup_job` → Launchpad → Launch Run.**

One click builds everything for all three dashboards — it's the union of
the two more narrowly-scoped jobs described below (`modern_dashboard_setup_job`
`|` `wallet_pipeline_setup_job`). The Query Rewrite Demo's MV needs no warm-up
step — the dbt build's post-hook refreshes it on rebuild, and it
auto-refreshes every 5 minutes besides. Dagster automatically dedupes the one
asset the two selections share (`sr_local_db.wallet_transactions`, pulled in
transitively by `starrocks_unified_dbt_assets` — see the note under 3b) so it
only runs
once. **Run this before starting any producers**, not while one is already
writing — see the concurrent-rebuild caveat under 3a.

The two component jobs (`modern_dashboard_setup_job`,
`wallet_pipeline_setup_job`) still exist and are useful on their own if you
only want to rebuild one demo without touching the other — documented below
for that case.

### 3a. Funnel Dashboard + StarRocks Query Rewrite Demo

**Dagster UI → Jobs → `modern_dashboard_setup_job` → Launchpad → Launch
Run.**

Creates RisingWave sources/sinks for the funnel pipeline, the StarRocks
external catalogs (`databricks_uc`, `lakekeeper_local`, `risingwave`), and
all `dbt_starrocks` models — including `dashboard_funnel_serving` (the
Funnel Dashboard's data source) and `mv_funnel_daily_country_rollup` (the
Query Rewrite Demo's materialized view) — **and** `funnel_daily_totals_agg`
(a Dagster asset, not dbt — see
[SR_POC_FUNNEL_AGGREGATE_KEY_DEMO.md](SR_POC_FUNNEL_AGGREGATE_KEY_DEMO.md)
for why), an `AGGREGATE KEY` table fed by three Routine Load jobs on the
raw `page_views`/`cart_events`/`purchases` topics, continuously summing
`viewers`/`carters`/`purchasers` at the storage layer with no MV at all.

**Expected outcome:** run status `SUCCESS`. If this job is run while the
wallet producer/Routine Load jobs are actively writing, the unrelated
`starrocks_unified_dbt_assets` step can fail trying to drop
`wallet_transactions` (StarRocks refuses if it has in-flight
transactions) — not destructive, the table survives unchanged; just retry
once write traffic settles, or stop the wallet producer first if
rebuilding both demos together.

**No manual step needed for the Query Rewrite Demo anymore:**
`mv_funnel_daily_country_rollup` now auto-refreshes every 5 minutes
(`REFRESH SCHEDULE EVERY (INTERVAL 5 MINUTE)`, changed from `MANUAL` on
2026-09-14 after "Rewrite ON"/"Rewrite OFF" were seen drifting apart over
a long session; lengthened same-day from an initial 1-minute schedule
after profiling showed each refresh takes 20-46s regardless of tuning, so
1 minute meant live queries too often landed inside a slow refresh window
— see the model file's own comment for the full tradeoff). The MV is
therefore always at most 5 minutes stale, with no warm-up step needed.
(A force-refresh asset that used to run at the end of
`modern_dashboard_setup_job` was removed on 2026-11-13 as redundant —
on a cold stack its PCT partition sync cost ~8 minutes for zero new
partitions. The Funnel Dashboard never needed any of this — its view
reads both sources live, no cache to warm.)

**If this fails with `Kafka topic 'funnel' is unavailable`:** see the same
snag documented in
[SR_POC_LIVE_DEMO_RUNBOOK.md](SR_POC_LIVE_DEMO_RUNBOOK.md#step-2--build-everything-dagster-before-starting-anything-else).

### 3b. Wallet Upsert Demo

**Dagster UI → Jobs → `wallet_pipeline_setup_job` → Launchpad → Launch
Run.**

Creates the RisingWave source (`src_wallet_transactions`), the
RisingWave → StarRocks upsert sink, and the StarRocks Primary Key table
(`wallet_transactions`) — **and**, independently, the direct-Kafka
comparison path: a second StarRocks Primary Key table
(`wallet_transactions_direct_kafka`) plus a StarRocks Routine Load job
(`wallet_direct_kafka_load`) reading the same Kafka topic with no
RisingWave involved at all — **and** a third Routine Load job
(`wallet_status_update_load`) on that same direct-Kafka table, reading an
independent `wallet_status_updates` topic and writing only the `status`
column via `partial_update`, demonstrating a genuinely different write
pattern (partial-column update by an independent writer) than the full-row
upsert both other paths use — **and** a fourth path: a Duplicate Key log
table (`wallet_transactions_log`, keeps every event as a separate row, no
upsert) fed by yet another Routine Load job on the same
`wallet_transactions` topic, plus a **synchronous** rollup MV
(`mv_wallet_type_rollup`) that updates in lockstep with every write — no
`REFRESH` statement exists for it, unlike every other MV in this project.
See
[SR_POC_WALLET_UPSERT_DEMO.md](SR_POC_WALLET_UPSERT_DEMO.md#add-on-comparison-synchronous-rollup-materialized-view-no-risingwave-2026-09-13)
for the full detail, including two real StarRocks gotchas found while
building it.

**Expected outcome:** run status `SUCCESS`. The RisingWave-mediated table
exists but has **zero rows** immediately after — this job's
`materialized='table'` model always drops and recreates the table on every
run (this is expected, not a bug; see
[SR_POC_WALLET_UPSERT_DEMO.md](SR_POC_WALLET_UPSERT_DEMO.md#rebuilding-the-job-wipes-the-starrocks-table-expected-not-a-bug)).

Once the producer runs, the RisingWave-sink table and the direct-Kafka
table never show the exact same newest row at the same moment: the sink
lands rows per checkpoint while Routine Load commits every 5s (the
StarRocks-enforced `max_batch_interval` floor), so
`wallet_transactions_direct_kafka` trails `wallet_transactions` by up to
~5s / a handful of rows on the side-by-side point-lookup charts —
expected pipeline latency, not missing data (verified 2026-11-14: exactly
5 rows / 5.0s behind at 1 TPS, converging).
The direct-Kafka table, by contrast, is **not** wiped on every run (the
Dagster asset is idempotent — it only creates the table/Routine Load job if
missing, and the Routine Load job itself replays from `OFFSET_BEGINNING`
the first time it's created) — it'll already have rows from the whole
topic history once the producer has been running a while. The next step
populates/keeps populating both.

**Don't use `uv run dg launch --job <name>` from a host shell for either
job** — it hits a DNS false-positive on Docker-internal hostnames (see
[SR_POC_WALLET_UPSERT_DEMO.md](SR_POC_WALLET_UPSERT_DEMO.md#dg-launch-from-the-host-hits-a-dns-false-positive-not-a-real-limitation)).
Always launch through the Dagster UI (or its GraphQL API), which runs
inside the same Docker network.

**Optional live-demo extra, no job needed:** once the producer has been
running a minute or two, you can also demo a plain SQL `UPDATE`/`DELETE`
against `wallet_transactions` (or `wallet_transactions_direct_kafka`)
directly — no script, no Dagster asset, bypasses the event pipeline
entirely. See
[SR_POC_WALLET_UPSERT_DEMO.md](SR_POC_WALLET_UPSERT_DEMO.md#add-on-comparison-pk-table-update-and-delete-via-plain-sql-no-pipeline-at-all-2026-09-13)
for the exact SQL and the timing caveat (pick a row past its reversal/
status-update window first).

## 4. Start the producers (Script Runner)

| Demo | Producer | Script Runner button |
|---|---|---|
| Funnel Dashboard, Query Rewrite Demo | `scripts/producer.py` | 🚀 Start Producer (`3_run_producer.sh`) |
| Wallet Upsert Demo | `scripts/wallet_producer.py` | 💳 Start Wallet Producer (`3_run_wallet_producer.sh`) |

One wallet producer run is enough to feed **all three** Wallet Upsert Demo
write paths — it emits to two separate Kafka topics: `wallet_transactions`
(feeds both the RisingWave-mediated and direct-Kafka point-lookup charts)
and `wallet_status_updates` (feeds the partial-update chart only). No need
to run anything separately for the partial-update comparison.

Both producer buttons accept a TPS value. The Query Rewrite Demo doesn't strictly need the
funnel producer running (its two charts read Databricks history + the
already-refreshed MV, not live RisingWave data) — start it anyway if you're
also showing the Funnel Dashboard in the same session.

**Wait before checking results:**
- Funnel: `funnel_summary` is a 1-minute tumbling window with
  `EMIT ON WINDOW CLOSE` — allow ~60-70s before the first row appears.
- Wallet: each transaction gets a reversal ~5s later (configurable via
  `--reversal-delay`); allow at least that long before checking that
  reversed rows show up correctly upserted.

## 5. View it in Superset

> **Prefer a guided tour?** The StarRocks demo feature UI
> (http://localhost:4003, started with the demo stack) walks the same
> features one page at a time — native charts, the explanation each
> dashboard's title couldn't fit, and the exact SQL. See
> [`SR_POC_DEMO_UI.md`](SR_POC_DEMO_UI.md).

**Superset → Dashboards** (http://localhost:3002/dashboard/list/) — all
three should already be listed (imported automatically in §2):

- **Funnel Dashboard** (`/superset/dashboard/funnel-dashboard/`)
- **StarRocks Query Rewrite Demo** (`/superset/dashboard/query-rewrite-demo/`)
- **Wallet Upsert Demo** (`/superset/dashboard/wallet-upsert-demo/`)

Open each and hit refresh. If a chart shows an error instead of data, it
almost always means one of the steps in §3/§4 hasn't run yet or hasn't had
time to produce data — check the underlying table directly before assuming
Superset itself is broken:

```bash
# Wallet: are there any rows at all yet?
docker exec starrocks mysql -h127.0.0.1 -P9030 -uroot -e \
  "SELECT COUNT(*) FROM sr_local_db.wallet_transactions;"

# Query Rewrite Demo: is the MV rewrite-eligible?
# (QUERY_REWRITE_STATUS_REASON no longer exists on the fe-ubuntu images --
# do not select it; see SR_POC_QUERY_REWRITE_DEMO.md)
docker exec starrocks mysql -h127.0.0.1 -P9030 -uroot -e \
  "SELECT QUERY_REWRITE_STATUS FROM information_schema.materialized_views WHERE TABLE_NAME='mv_funnel_daily_country_rollup';"

# RisingWave: do the expected sources/sinks exist?
psql -h localhost -p 4566 -U root -d dev -c "SHOW SOURCES;"
psql -h localhost -p 4566 -U root -d dev -c "SHOW SINKS;"
```

If those all look right and a chart still errors, it's more likely a
Superset-side issue (stale dataset pointing at a dropped/renamed table,
broken `position_json`, etc.) — see §0 and the "Superset dashboard" section
of each demo's deep-dive doc for the specific bugs already found and fixed
in this project.

## 6. Tearing down

**Script Runner → ⛔ Stop Everything** (`6_down.sh`) stops all containers
and the producers (both `scripts/producer.py` and
`scripts/wallet_producer.py` are matched and killed). The `superset-home`
volume is **not** wiped by this — your local Superset edits survive a
normal stop/start cycle. Only an explicit `docker volume rm
risingwave-test_superset-home` wipes it, in which case §0's auto-import
mechanism rebuilds everything from `superset/assets/export/` on next
startup.
