"""Completion gate for setup/rebuild jobs: a materialized target is not enough —
the fresh snapshot must be visible in every selected target before startup ends."""

import json
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack

import psycopg2
from dagster import AssetExecutionContext, AssetIn, AssetKey, MetadataValue, asset

from . import reverse_etl_connections as connections
from .reverse_etl_config import ReverseEtlSyncConfig, starrocks_target_config
from .reverse_etl_health import _consumer_lag_with_clients
from .reverse_etl_starrocks_target import _routine_load_state


def initialized_asset_name(cfg: ReverseEtlSyncConfig) -> str:
    return f"{cfg.sync_name}_initialized"


def _count(connectable, table: str, quote: str = '"') -> int:
    conn = connectable.connect()
    try:
        with conn.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM {quote}{table}{quote}")
            return int(cur.fetchone()[0])
    finally:
        conn.close()


def _routine_load_caught_up(job: dict, expected_rows: int) -> bool:
    state = str(job.get("State") or "").upper()
    if state not in ("RUNNING", "NEED_SCHEDULE"):
        return False
    if expected_rows == 0:
        return True
    try:
        progress = json.loads(job.get("Progress") or "{}")
        latest = json.loads(job.get("LatestSourcePosition") or "{}")

        # StarRocks reports Progress as the last CONSUMED offset and
        # LatestSourcePosition as the next WRITE offset. Empty partitions use
        # OFFSET_ZERO in the former and numeric zero in the latter.
        def consumed(value) -> int:
            return -1 if value == "OFFSET_ZERO" else int(value)

        return bool(latest) and all(
            partition in progress and consumed(progress[partition]) + 1 >= int(position)
            for partition, position in latest.items()
        )
    except TypeError, ValueError:
        return False


def build_initialized_asset(cfg: ReverseEtlSyncConfig):
    target_deps = [
        *([cfg.risingwave_asset] if "risingwave" in cfg.targets else []),
        *([cfg.sink_asset] if "postgres" in cfg.targets else []),
        *([f"{cfg.sync_name}_duckdb_target"] if "duckdb" in cfg.targets else []),
        *([f"{cfg.sync_name}_starrocks_target"] if "starrocks" in cfg.targets else []),
    ]
    sr_cfg = (
        starrocks_target_config(
            cfg.targets_config(),
            source_fqn=cfg.source_fqn,
            read_engine=cfg.read_engine,
            sharing_profile=getattr(cfg, "sharing_profile", ""),
            sharing_share=getattr(cfg, "sharing_share", ""),
        )
        if "starrocks" in cfg.targets
        else None
    )

    def risingwave_status() -> int:
        try:
            return _count(
                connections.risingwave(), cfg.risingwave_table, quote=""
            )
        except psycopg2.errors.UndefinedTable:
            # CREATE returns before every frontend connection can resolve
            # the new streaming table. This is pending readiness, not failure.
            return 0

    @asset(
        name=initialized_asset_name(cfg),
        group_name=cfg.group_name,
        ins={"snapshot_rows": AssetIn(key=AssetKey(cfg.sync_asset))},
        deps=[AssetKey(name) for name in target_deps],
        description=(
            f"Wait until {cfg.sync_name}'s fresh snapshot is visible in every target "
            "and Kafka consumers have caught up. Setup/rebuild succeeds only after this gate."
        ),
    )
    def initialized(context: AssetExecutionContext, snapshot_rows: int) -> None:
        lag_consumer = None
        offset_admin = None
        starrocks_conn = None

        def postgres_status() -> tuple[int, int]:
            lag = _consumer_lag_with_clients(lag_consumer, offset_admin, cfg)
            try:
                count = _count(connections.state_postgres(), cfg.postgres_table)
            except psycopg2.errors.UndefinedTable:
                # Debezium can report RUNNING before its auto-created table is
                # visible. The gate should poll, not fail the delivered snapshot.
                count = 0
            return lag, count

        def duckdb_status() -> int:
            import duckdb

            conn = duckdb.connect(cfg.duckdb_target_path, read_only=True)
            try:
                return int(
                    conn.execute(
                        f"SELECT COUNT(*) FROM {cfg.kafka_topic}"
                    ).fetchone()[0]
                )
            finally:
                conn.close()

        def starrocks_status() -> tuple[dict, int]:
            with starrocks_conn.cursor() as cur:
                job = _routine_load_state(cur, sr_cfg)
                cur.execute(
                    f"SELECT COUNT(*) FROM `{sr_cfg.starrocks_database}`.`{sr_cfg.starrocks_table}`"
                )
                return job, int(cur.fetchone()[0])

        deadline = time.monotonic() + 180
        previous = ""
        with ExitStack() as cleanup, ThreadPoolExecutor(max_workers=4) as pool:
            if "postgres" in cfg.targets:
                kafka = connections.kafka()
                lag_consumer = kafka.consumer(cfg.consumer_group)
                cleanup.callback(lag_consumer.close)
                offset_admin = kafka.output_admin_client()
            if "starrocks" in cfg.targets:
                starrocks_conn = connections.starrocks().connect()
                cleanup.callback(starrocks_conn.close)
            while True:
                problems: list[str] = []
                counts: dict[str, int] = {}
                lag: int | None = None
                futures = {
                    name: pool.submit(status)
                    for name, status in (
                        ("postgres", postgres_status),
                        ("risingwave", risingwave_status),
                        ("duckdb", duckdb_status),
                        ("starrocks", starrocks_status),
                    )
                    if name in cfg.targets
                }
                if "postgres" in futures:
                    lag, counts["postgres"] = futures["postgres"].result()
                    if lag != 0:
                        problems.append(f"JDBC lag={lag}")
                if "risingwave" in futures:
                    counts["risingwave"] = futures["risingwave"].result()
                if "duckdb" in futures:
                    counts["duckdb"] = futures["duckdb"].result()
                if "starrocks" in futures:
                    job, counts["starrocks"] = futures["starrocks"].result()
                    if not _routine_load_caught_up(job, snapshot_rows):
                        problems.append(
                            f"Routine Load state={job.get('State')} is still catching up"
                        )
                wrong_counts = {
                    name: count for name, count in counts.items() if count != snapshot_rows
                }
                if wrong_counts:
                    problems.append(f"target rows {wrong_counts}, expected {snapshot_rows}")
                if not problems:
                    context.add_output_metadata(
                        {
                            "expected_rows": MetadataValue.int(snapshot_rows),
                            "target_rows": MetadataValue.json(counts),
                            "jdbc_lag": MetadataValue.int(lag or 0),
                        }
                    )
                    context.log.info(
                        f"Initialization verified: {counts}, JDBC lag {lag or 0}"
                    )
                    return
                message = "; ".join(problems)
                if message != previous:
                    context.log.info(f"Waiting for initialization: {message}")
                    previous = message
                if time.monotonic() > deadline:
                    raise TimeoutError(
                        f"{cfg.sync_name} did not initialize within 180s: {message}"
                    )
                time.sleep(0.25)

    return initialized
