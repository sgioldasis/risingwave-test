-- WHAT: a synchronous (rollup) MV over purchases_direct: the day's purchase
--   event count, maintained by the storage engine itself.
-- FEATURE: the synchronous materialized view (rollup) -- an engine-maintained
--   single-table aggregate index with no REFRESH statement at all, updated in
--   the SAME transaction that lands the raw row.
-- WHY: page 2's twin-funnel comparison needs an ingest-maintained aggregate
--   that can NEVER disagree with the raw tables it aggregates. The AGGREGATE
--   KEY table (funnel_daily_totals_agg) is fed by three INDEPENDENT Kafka
--   consumers, so a snapshot catches their offset gap -- comparing two live
--   consumers compares offsets, not data. This MV rides the raw tables' own
--   load transaction: one consumer, identical numbers at all times, realtime.
--   COUNT(event_time), not COUNT(*) -- sync MVs reject const expressions
--   (confirmed live, see mv_wallet_type_rollup.sql).
-- WHERE: page 2 (Ingest-maintained aggregates); created by the
--   funnel_sync_mv_setup Dagster asset. NOT standalone-queryable -- sync MVs
--   are rewrite indexes: query the BASE table with this shape and the
--   optimizer serves the cells (seen live 2026-12-20 on the wallet rollup).
CREATE MATERIALIZED VIEW {schema}.mv_funnel_purchasers_daily_sync AS
SELECT date_trunc('day', event_time) AS day, COUNT(event_time) AS purchases
FROM {schema}.purchases_direct
GROUP BY date_trunc('day', event_time)
