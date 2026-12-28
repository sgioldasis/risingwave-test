"""Synchronous (rollup) MVs over the funnel raw tables — the realtime,
never-disagrees ingest-maintained aggregate for page 2's twin-funnel
comparison.

Three day-grain rollups (mv_funnel_viewers_daily_sync over
page_views_direct, mv_funnel_carters_daily_sync over cart_events_direct,
mv_funnel_purchasers_daily_sync over purchases_direct), one per raw table
because synchronous MVs are single-table (confirmed against StarRocks docs
when building the wallet rollup). Each is maintained by the storage engine
in the SAME transaction that lands the raw row — one consumer, zero lag,
no REFRESH — which is exactly what the AGGREGATE KEY table
(funnel_daily_totals_agg, fed by three INDEPENDENT Routine Load consumers)
cannot promise: comparing two live consumers compares offsets, not data.

Sync MVs are rewrite indexes, not standalone tables: queries go against
the base table with the rollup's shape and the optimizer serves the cells
(seen live 2026-12-20 on the wallet rollup). Creation uses the same
DESC <table> ALL existence check as wallet_sync_mv_setup.py —
CREATE MATERIALIZED VIEW IF NOT EXISTS does NOT suppress the
"already exists" error for sync MVs, and SHOW ALTER TABLE ROLLUP history
survives a DROP TABLE + recreate (both confirmed live; see that asset for
the full story).
"""

import os

from dagster import AssetExecutionContext, AssetKey, asset
from sqlalchemy import create_engine, text

from .sql_loader import load_sql

SCHEMA = "sr_local_db"

SYNC_MVS = [
    ("mv_funnel_viewers_daily_sync", "page_views_direct"),
    ("mv_funnel_carters_daily_sync", "cart_events_direct"),
    ("mv_funnel_purchasers_daily_sync", "purchases_direct"),
]


@asset(
    name="funnel_sync_mvs",
    group_name="starrocks",
    deps=[AssetKey(["page_views_direct"]), AssetKey(["cart_events_direct"]),
          AssetKey(["purchases_direct"])],
    description=(
        "Three synchronous (rollup) MVs over the funnel raw tables — "
        "engine-maintained day cells updated in the raw load's own "
        "transaction (one consumer, zero lag, no REFRESH). Page 2's "
        "twin-funnel comparison reads these so both sides can never "
        "disagree, unlike the AGGREGATE KEY table whose three independent "
        "Kafka consumers carry an offset gap."
    ),
)
def funnel_sync_mvs(context: AssetExecutionContext) -> dict:
    starrocks_url = os.environ.get(
        "STARROCKS_URL",
        "mysql+pymysql://root@starrocks:9030",
    )
    engine = create_engine(
        starrocks_url,
        connect_args={"connect_timeout": 5},
        pool_pre_ping=True,
        isolation_level="AUTOCOMMIT",
    )
    built = []
    with engine.connect() as connection:
        for mv_name, base_table in SYNC_MVS:
            # sync MVs are indexes on the base table — DESC <base> ALL is
            # the only reliable existence check (see wallet_sync_mv_setup
            # for why SHOW ALTER TABLE ROLLUP history lies across rebuilds)
            index_rows = connection.execute(
                text(f"DESC {SCHEMA}.{base_table} ALL")).fetchall()
            if any(row[0] == mv_name for row in index_rows):
                context.log.info("Sync MV %s already exists", mv_name)
            else:
                connection.execute(text(load_sql(mv_name, schema=SCHEMA)))
                context.log.info("Created sync MV %s over %s",
                                 mv_name, base_table)
            built.append(mv_name)
    return {"sync_mvs": built}
