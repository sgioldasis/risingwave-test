{{
  config(
    materialized='materialized_view',
    distributed_by=['day'],
    properties={'query_rewrite_consistency': 'loose',
                'partition_refresh_strategy': 'force'},
    refresh_method="ASYNC EVERY (INTERVAL 1 MINUTE)"
  )
}}

-- The old post_hook (REFRESH … WITH SYNC MODE) is GONE (2027-01-01, cold
-- start work): it forced a second, BLOCKING full refresh inside the dbt
-- build — this MV's refresh is a full INSERT OVERWRITE over the external
-- Iceberg table that SR's task machinery prices at 20-46s per pass (see
-- below), and measured on the 2027-01-01 cold start the model alone took
-- 64.3s of the dbt step's 81.9s. The 1-minute ASYNC schedule already
-- populates the MV right after CREATE (its own comment below: "a
-- scheduled refresh both populates immediately on CREATE"), so the sync
-- pass double-paid the rebuild in the demo's critical path. The cost of
-- dropping it: the setup job reports SUCCESS ~1 minute before this MV
-- holds data — page 20's "Rewrite ON" starts empty and fills on the
-- first tick, which the page renders as the intended drift.
--
-- refresh_method="ASYNC EVERY (INTERVAL 1 MINUTE)" (2026-09-14): changed
-- from the previous MANUAL default after live use showed "Rewrite ON"
-- (this MV) and "Rewrite OFF" (the raw table) drifting apart over a long
-- session -- the raw scan always reflects current Databricks state, but
-- this MV was frozen at whatever it looked like when last refreshed by
-- hand, so a long-running demo could show the two diverging in row count,
-- not just latency, which read as a bug rather than the intended
-- rewrite-vs-raw contrast. 1 minute roughly matches
-- sink_funnel_to_databricks's own ~60s commit cadence
-- (commit_checkpoint_interval = 15, ~4s checkpoints in this project's
-- tuned config) -- refreshing much more often would just re-scan the
-- external Iceberg table before it could possibly have new data.
-- Confirmed live: a scheduled refresh both populates immediately on
-- CREATE (no need to wait for the first interval tick) and picks up
-- newly-landed base-table rows automatically on the next tick, no manual
-- REFRESH needed for either.
--
-- Lengthened to 5 minutes (still 2026-09-14, same day): the refresh
-- itself is a full, non-incremental `INSERT OVERWRITE` (this MV has one
-- unpartitioned partition, so StarRocks' partition-change-tracking always
-- rebuilds the whole thing) and, confirmed via profiling, that task
-- consistently takes 20-46s regardless of resource-group CPU weight
-- (tried 1%, 20%, 80% -- no meaningful difference) even though the
-- equivalent SELECT alone takes ~3s and an equivalent INSERT OVERWRITE
-- into a plain table takes ~6s. The extra cost is specific to StarRocks'
-- MV-refresh task machinery (locking/coordination, not CPU or Iceberg
-- metadata size -- both ruled out separately). At a 1-minute schedule
-- that meant a third to most of every window was spent in a slow
-- refresh, during which "Rewrite ON" queries could be caught behind it
-- and run as slow as "Rewrite OFF". 5 minutes keeps the periodic-refresh
-- benefit (no manual step, no long-session drift) while cutting how often
-- a live query can land inside that window.
--
-- Tradeoff, stated explicitly: this MV is no longer static for a whole
-- demo session the way MANUAL was -- numbers can now shift between two
-- queries several minutes apart. Accepted deliberately in exchange for
-- "Rewrite ON" staying in sync with "Rewrite OFF" without a manual step.
--
-- partition_refresh_strategy="force" (2026-11-15): the scheduled refresh
-- stopped picking up new rows -- every 5-minute tick reported SUCCESS with
-- refreshMode=PCT and basePartitionsToRefreshMap={} (zero partitions
-- selected), so "Rewrite ON" froze at its last full refresh while the raw
-- scan kept moving. PCT had worked when this comment's 2026-09-14 notes
-- were written; something upstream changed (table recreated RW-style,
-- Databricks-side snapshot churn) and change detection now never fires
-- for this UC REST Iceberg base table. The "force" strategy bypasses PCT:
-- every scheduled tick does a full rebuild (same 20-46s cost as before --
-- the no-op ticks were already spending that on metadata walks). Applied
-- live via ALTER MATERIALIZED VIEW ... SET and verified: next tick ran
-- with forceRefresh=true and the MV jumped to current. This config entry
-- makes it survive rebuilds. (SUBMIT TASK with a REFRESH body is NOT an
-- alternative -- the task-body grammar only accepts INSERT/CREATE/
-- EXPLAIN, and CREATE TASK/CREATE JOB don't parse at all on 4.1.7.)
--
-- Back to 1 minute (2026-11-15, same day, user request): with the force
-- strategy above the scheduled refresh is useful every tick instead of a
-- no-op, so the 5-minute spacing is no longer buying much -- the original
-- 1-minute concern (live queries landing inside the 20-46s rebuild) is
-- re-accepted deliberately: "Rewrite ON" may briefly run at raw-scan
-- speed while a refresh is in flight, and the chart can be up to ~2
-- minutes behind the base table (schedule interval + rebuild time).

-- Daily pre-aggregation over the Databricks cold history table, built
-- specifically to demonstrate StarRocks' transparent query rewrite: a
-- query against the raw base table below, grouped/filtered compatibly
-- with this MV's shape, gets silently redirected here by the optimizer.
--
-- Deliberately NOT built from mv_unified_funnel_summary or hot_funnel_summary
-- -- those involve CURRENT_TIMESTAMP()-relative filters and a UNION across
-- a JDBC source, which StarRocks reports as QUERY_REWRITE_STATUS=INVALID /
-- UNSUPPORTED_DEFINITION (confirmed 2026-09-06). This MV is a plain SPJG
-- rollup with no volatile predicates and a single external-Iceberg source,
-- which is the pattern StarRocks' rewrite optimizer actually supports.
SELECT
  -- DATE(window_start), NOT date_trunc('day', window_start): Superset runs
  -- every dataset SQL through sqlglot with the MySQL dialect before sending
  -- it, and sqlglot transpiles date_trunc('day', x) into DATE(x) -- so the
  -- SQL that actually reaches StarRocks from the Rewrite-demo charts uses
  -- DATE(), whatever the dataset YAML says. StarRocks' rewrite requires the
  -- query's day expression to match the MV's exactly (CAST(x AS DATE) is
  -- not unified either -- tested 2026-11-13), so with a date_trunc MV the
  -- "Rewrite ON" chart silently scanned raw Iceberg exactly like the "OFF"
  -- chart (confirmed via fe.audit.log: identical ScanBytes/ScanRows, 6-7s
  -- both). Building the MV on DATE() makes the transpiled chart SQL
  -- rewrite-eligible. Verified via a throwaway MV before this change.
  DATE(window_start) AS day,
  country,
  SUM(viewers) AS viewers,
  SUM(carters) AS carters,
  SUM(purchasers) AS purchasers
FROM {{ source(var('lake_read_catalog'), 'funnel_summary_historical') }}
GROUP BY day, country

-- depends_on: {{ ref('dim_users') }}
-- RESOURCE-ORDERING edge, not a data dependency (2026-12-27): this MV's
-- post-hook sync refresh ran CONCURRENTLY with dim_users' 100M-row insert
-- on a cold start (both started 0.2s apart, dbt threads) and the combined
-- memory blew the CN's process limit mid-refresh ("Memory of process
-- exceed limit ... Used 6.128GB, Limit 6.088GB" — the only failed model of
-- 20). This edge serializes the heavy backfill after the heavy load; the
-- cost is ~25s on cold starts only (warm rebuilds don't re-run dim_users).
