"""Tear down a reverse-ETL CDF sync so the demo can start again from a known state.

The teardown lives in ONE asset per sync (`reverse_etl_<sync>_reset_all`, built by
build_reset_asset) that the rebuild job chains ahead of the setup selection — see
reverse_etl_defs.py. The old op-based reset job is gone: the rebuild job made it
unreachable from the UI and the recovery, and the asset runs the identical sequence
through the same shared functions. See docs/poc/REVERSE_ETL_DEBEZIUM_JDBC_SINK.md,
section 14.3.

Destructive, but only against the sync's own named objects, and only after the
guard in _assert_reset_allowed() confirms every name matches the config's
reset_name_prefixes allowlist and reset_schema.
"""

import time

from .databricks_cost_meter import reset as meter_reset
from dagster import AssetExecutionContext, AssetKey, asset

from . import reverse_etl_connections as connections
from .reverse_etl_config import ReverseEtlSyncConfig
from .reverse_etl_state import build_sync_state
from .reverse_etl_debezium_sink import CONNECT_URL


def _assert_reset_allowed(cfg: ReverseEtlSyncConfig) -> None:
    """Refuse to run if any name this job drops stops looking like it belongs to
    the sync (for example after a careless rename in the config). The allowlist is
    its own config field, so widening it is a deliberate edit."""
    names = [
        cfg.kafka_topic,
        cfg.connector_name,
        cfg.postgres_table,
        cfg.risingwave_table,
        cfg.source_table,
        cfg.state_table,
    ]
    if cfg.encoding == "avro":
        names += [cfg.key_subject, cfg.value_subject]
    bad = [n for n in names if not n.startswith(cfg.reset_name_prefixes)]
    if bad or cfg.schema != cfg.reset_schema:
        raise RuntimeError(
            f"Refusing to reset {cfg.sync_name}: these do not match {cfg.reset_name_prefixes}: {bad}, "
            f"schema {cfg.schema} (allowed: {cfg.reset_schema})"
        )


# The six teardown bodies, as plain functions: the op-based reset job (the UI's
# Reset button) and the reset_all asset (the rebuild job's first step) share them
# so the two shapes cannot drift. Each takes the config and a dagster logger.


def _reset_connector(cfg: ReverseEtlSyncConfig, log) -> None:
    http = connections.http()
    resp = http.delete(f"{CONNECT_URL}/connectors/{cfg.connector_name}", timeout=30)
    if resp.status_code == 404:
        log.info(f"{cfg.connector_name} did not exist")
    elif resp.ok:
        log.info(f"Deleted connector {cfg.connector_name}")
    else:
        raise RuntimeError(f"Deleting {cfg.connector_name} failed ({resp.status_code}): {resp.text[:500]}")


def _drop_risingwave_table(cfg: ReverseEtlSyncConfig, log) -> None:
    conn = connections.risingwave().connect()
    try:
        with conn.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS {cfg.risingwave_table}")
        conn.commit()
    finally:
        conn.close()
    log.info(f"Dropped RisingWave table {cfg.risingwave_table} (if it existed)")


def _drop_postgres_table(cfg: ReverseEtlSyncConfig, log) -> None:
    conn = connections.state_postgres().connect()
    try:
        with conn.cursor() as cur:
            cur.execute(f'DROP TABLE IF EXISTS "{cfg.postgres_table}"')
        conn.commit()
    finally:
        conn.close()
    log.info(f"Dropped Postgres table {cfg.postgres_table} (if it existed)")


def _delete_kafka_topic_and_group(cfg: ReverseEtlSyncConfig, log) -> None:
    admin = connections.kafka().admin_client()
    group = cfg.consumer_group
    topic = cfg.kafka_topic

    # The group only becomes deletable once the connector's consumer has left it.
    for attempt in range(6):
        try:
            admin.delete_consumer_groups([group])[group].result()
            log.info(f"Deleted consumer group {group}")
            break
        except Exception as e:
            text = str(e)
            if "GROUP_ID_NOT_FOUND" in text:
                log.info(f"Consumer group {group} did not exist")
                break
            if attempt == 5:
                raise RuntimeError(f"Could not delete consumer group {group}: {text[:300]}") from e
            time.sleep(5)

    if topic in admin.list_topics(timeout=20).topics:
        admin.delete_topics([topic], operation_timeout=30)[topic].result()
        log.info(f"Delete requested for topic {topic}; waiting for it to disappear")
    # Topic deletes are asynchronous (about 6s observed); the setup job must not
    # try to recreate it while it is still listed.
    deadline = time.monotonic() + 90
    while topic in admin.list_topics(timeout=20).topics:
        if time.monotonic() > deadline:
            raise RuntimeError(f"Topic {topic} still listed after 90s")
        time.sleep(3)
    log.info(f"Topic {topic} is gone")


def _delete_registry_subjects(cfg: ReverseEtlSyncConfig, log) -> None:
    http = connections.http()
    # Soft delete, then permanent: a soft-deleted subject still blocks re-registering a different schema.
    for subject in (cfg.key_subject, cfg.value_subject):
        url = f"{cfg.schema_registry_url}/subjects/{subject}"
        for params in ({}, {"permanent": "true"}):
            resp = http.delete(url, params=params, timeout=30)
            if resp.status_code == 404:
                log.info(f"Registry subject {subject} did not exist ({params or 'soft'})")
            elif resp.ok:
                log.info(f"Deleted registry subject {subject} ({'permanent' if params else 'soft'})")
            else:
                raise RuntimeError(f"Deleting subject {subject} failed ({resp.status_code}): {resp.text[:500]}")


def _drop_databricks_tables(cfg: ReverseEtlSyncConfig, log) -> None:
    postgres, databricks = connections.state_postgres(), connections.databricks()
    # Cleared FIRST, before any Databricks call: the drops below can fail (for example a
    # source table the service principal does not own), and a watermark left behind by a
    # failed reset stalls the next sync silently once the source is recreated at version 0
    # (docs/poc/REVERSE_ETL_EXISTING_TABLE.md, "The drop+recreate trap"). A watermark cleared
    # while the source survives only makes the next sync backfill, which upserts by key.
    # The state table lives in Postgres for the SQL backends (reverse_etl_sync_state);
    # for the delta backend cfg.state_fqn IS the live UC state table (its DROP below is
    # the teardown, and setup recreates it). For the SQL backends the DROP is legacy
    # cleanup for state tables created before the move.
    # The Postgres state table is SHARED by every sync (keyed by sync_name),
    # so a reset must delete only this sync's rows — dropping the table
    # would wipe every other sync's watermark too (bit us live: a delta
    # reset erased the avro rows).
    try:
        log.info(build_sync_state(cfg, postgres, databricks).clear(cfg.sync_name))
    except RuntimeError as error:
        # A reset may run before the state table ever existed (first setup, or the delta
        # backend's UC lookup failing on an unregistered table): nothing to clear is the
        # expected outcome then, not a failure. The SQL backends' clear() already
        # tolerate a missing store internally; only the delta lookup can raise here.
        log.info(f"State clear skipped: {str(error).splitlines()[0]}")
    # Dropping + recreating moves the managed tables to new storage locations,
    # so any cached location now points at the DEAD tables — a sync right
    # after this reset would pre-check "no new commits" against them (a green
    # no-op that silently skips everything until the cache expires). The
    # cache file lives in dagster_storage, shared with the sync's run workers.
    databricks.clear_location_cache()
    log.info("Cleared the sync's location cache (the tables are about to move)")
    databricks.require_env()
    token = databricks.token()
    meter_reset()
    # An existing-table sync (source_columns unset) has a source the demo did not create
    # and its setup only verifies — dropping it here would brick the sync until a manual
    # CTAS brings it back (bit us live: the company reset dropped the source its setup
    # cannot recreate). Such a reset tears down everything around the source and leaves
    # the source itself.
    tables = (cfg.source_fqn, cfg.state_fqn) if cfg.source_columns else (cfg.state_fqn,)
    for table in tables:
        databricks.run_sql(token, f"DROP TABLE IF EXISTS {table}")
        log.info(f"Dropped {table} (if it existed)")


def reset_all_asset_name(cfg: ReverseEtlSyncConfig) -> str:
    """The one-asset teardown's name — table_setup's optional dep keys on this, so the
    rebuild job's selection enforces reset-before-setup through the graph."""
    return f"{cfg.sync_name}_reset_all"


def build_reset_asset(cfg: ReverseEtlSyncConfig):
    """The whole teardown as ONE asset: the rebuild job selects this ahead of the setup
    selection, and table_setup's dep on it enforces the ordering in the graph. The
    op-based reset job (the UI's Reset button) keeps its own shape — same functions,
    separate run."""

    @asset(
        name=reset_all_asset_name(cfg),
        group_name=cfg.group_name,
        description=(
            f"Tear down {cfg.sync_name}'s connector, RisingWave/Postgres tables, Kafka topic "
            "and group, registry subjects (Avro) and Databricks tables — the reset job's "
            "sequence as one step, ahead of the setup chain in the rebuild job."
        ),
    )
    def reset_all(context: AssetExecutionContext) -> None:
        _assert_reset_allowed(cfg)
        _reset_connector(cfg, context.log)
        _drop_risingwave_table(cfg, context.log)
        _drop_postgres_table(cfg, context.log)
        _delete_kafka_topic_and_group(cfg, context.log)
        if cfg.encoding == "avro":
            _delete_registry_subjects(cfg, context.log)
        _drop_databricks_tables(cfg, context.log)

    return reset_all
