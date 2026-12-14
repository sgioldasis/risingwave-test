"""RisingWave table sourced from the reverse-ETL CDF POC's Kafka topic (APR-233).

See docs/poc/REVERSE_ETL_CDF_POC_PLAN.md. Ingests the reverse-ETL topic
(the sync's KAFKA_TOPIC, from the library's wire module) via FORMAT DEBEZIUM ENCODE JSON -- this is
the payoff of producing Debezium-style before/after/op envelopes (see
the library's wire.to_debezium_events): RisingWave applies the
before/after/op stream as real upserts and deletes against this table's own
storage, keyed by `id`, rather than needing a window-function MV to
reconstruct "current state" from an append-only event log. The messages embed
a Kafka Connect schema (for the Debezium JDBC sink); RisingWave unwraps the
payload and reads typed values from it.
"""

import os
import time

from dagster import AssetExecutionContext, AssetKey, MetadataValue, asset

from kaizen_dagster_reverse_etl.core.wire import DATE, ZONED_TIMESTAMP, RowField, register_avro_schemas

from . import reverse_etl_connections as connections
from .reverse_etl_config import RisingwaveTargetConfig

# Kafka Connect schema type -> RisingWave type. int8 and int16 both map to
# SMALLINT (RisingWave has no 1-byte integer).
_RISINGWAVE_TYPE_BY_CONNECT_TYPE = {
    "int8": "SMALLINT",
    "int16": "SMALLINT",
    "int32": "INT",
    "int64": "BIGINT",
    "float": "REAL",
    "double": "DOUBLE PRECISION",
    "boolean": "BOOLEAN",
    "string": "VARCHAR",
    ZONED_TIMESTAMP: "TIMESTAMPTZ",
    DATE: "DATE",
}

# information_schema.data_type (lowercased) back to the Avro connect type, for columns whose type the
# sync did not read from the source this run -- a renamed or dropped column still on the table while a
# registration has to keep it (see _registration_fields).
_CONNECT_TYPE_BY_RW_DATA_TYPE = {
    "character varying": "string",
    "varchar": "string",
    "bigint": "int64",
    "integer": "int32",
    "int": "int32",
    "smallint": "int16",
    "double precision": "double",
    "double": "double",
    "real": "float",
    "boolean": "boolean",
    "date": DATE,
}


def _registration_fields(cfg: RisingwaveTargetConfig, row_fields: list[RowField], existing: dict[str, str]) -> list[RowField]:
    """row_fields plus every live table column the registration would otherwise shed, as RowFields.

    RisingWave rebinds the whole table against the registry's latest schema on every ADD COLUMN and
    rejects the statement while any non-generated table column is missing from that schema. When a
    rename or drop is still pending -- the source already carries the new name / no longer has the
    column, but the targets do -- a registration built from row_fields alone sheds the old name from
    the registry and fails every ADD in the same sync (verified live: 'Column "description" is defined
    in SQL but not found in the source'). The extra columns ride along with their RisingWave type
    mapped back to the Avro connect type; the registration after the rename or drop has landed sheds
    them again. Generated <col>_ts companions are exempt: RisingWave never required them in the
    registry schema."""
    known = {field[0] for field in row_fields}
    extras: list[RowField] = []
    for name, data_type in existing.items():
        if name in known or name.endswith("_ts"):
            continue
        extras.append((name, _CONNECT_TYPE_BY_RW_DATA_TYPE.get(data_type.lower(), "string"), True))
    return list(row_fields) + extras


def _quote(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def _kafka_connector_options(cfg: RisingwaveTargetConfig) -> str:
    """WITH (...) clause options for the Kafka connector, matching
    kafka_topics_setup.py's _admin_client() credential convention (same
    OUTPUT_TOPICS-scoped credentials this topic lives under)."""
    bootstrap = os.environ.get("KAFKA_OUTPUT_BOOTSTRAP", "")
    if not bootstrap:
        raise ValueError("KAFKA_OUTPUT_BOOTSTRAP must be set in .env")

    options = [
        "connector = 'kafka'",
        f"topic = '{cfg.kafka_topic}'",
        f"properties.bootstrap.server = '{bootstrap}'",
        "scan.startup.mode = 'earliest'",
    ]
    username = os.environ.get("KAFKA_OUTPUT_SASL_USERNAME", "")
    if username:
        password = os.environ.get("KAFKA_OUTPUT_SASL_PASSWORD", "")
        mechanism = os.environ.get("KAFKA_OUTPUT_SASL_MECHANISM", "SCRAM-SHA-512")
        options.extend([
            "properties.security.protocol = 'SASL_SSL'",
            f"properties.sasl.mechanism = '{mechanism}'",
            f"properties.sasl.username = '{username}'",
            f"properties.sasl.password = '{password}'",
        ])
    return ",\n    ".join(options)


def _column_defs(cfg: RisingwaveTargetConfig, field: RowField) -> list[str]:
    """Column definition for one field. The Avro wire carries timestamps as epoch
    microseconds under the timestamp-micros logical type (library 0.2.7), which RW
    3.1.2 ingests as TIMESTAMPTZ natively (verified live 2026-12-12) -- the old
    VARCHAR + generated <column>_ts workaround is retired with the ISO-string wire."""
    name, connect_type, _ = field
    return [f"{_quote(name)} {_RISINGWAVE_TYPE_BY_CONNECT_TYPE[connect_type]}"]


def _create_table_sql(cfg: RisingwaveTargetConfig, row_fields: list[RowField]) -> str:
    """CREATE TABLE with *all* live columns up front. Creating with only a
    few and adding the rest afterwards would race the table's
    scan.startup.mode='earliest' read of the topic: a column added a moment
    later misses the messages already read (they keep NULL)."""
    column_defs = [
        column_def + (" PRIMARY KEY" if field[0] == cfg.key_column else "")
        for field in row_fields
        for column_def in _column_defs(cfg, field)
    ]
    if cfg.encoding == "avro":
        row_format = f"FORMAT DEBEZIUM ENCODE AVRO (schema.registry = '{cfg.schema_registry_url}')"
    else:
        row_format = "FORMAT DEBEZIUM ENCODE JSON"
    return f"""
        CREATE TABLE IF NOT EXISTS {cfg.risingwave_table} (
            {", ".join(column_defs)}
        )
        WITH (
            {_kafka_connector_options(cfg)}
        )
        {row_format}
    """


def add_missing_columns(
    risingwave, registry, cfg: RisingwaveTargetConfig, row_fields: list[RowField]
) -> list[str]:
    """Add any of `row_fields` the table lacks, with the matching RisingWave
    type; returns the names added. A no-op (returns []) if the table doesn't
    exist yet.

    Must run *before* messages carrying a new column are produced: RisingWave
    only fills a column from messages read after it exists, so a row ingested
    earlier keeps NULL. With Avro the new schema version is registered first.
    """
    conn = risingwave.connect()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT column_name, data_type FROM information_schema.columns "
                "WHERE table_schema = 'public' AND table_name = %s",
                (cfg.risingwave_table,),
            )
            existing = {row[0]: row[1] for row in cur.fetchall()}
            if not existing:
                return []
            missing = [field for field in row_fields if field[0] not in existing]
            if missing and cfg.encoding == "avro":
                # RisingWave checks a new column against the registry schema, so the new version comes
                # first -- and it must keep every column the table still has (a pending rename's old
                # name, a pending drop), see _registration_fields.
                register_avro_schemas(
                    registry.client(cfg.schema_registry_url), cfg, [cfg.key_column], _registration_fields(cfg, row_fields, existing)
                )
            for field in missing:
                for column_def in _column_defs(cfg, field):
                    cur.execute(f"ALTER TABLE {cfg.risingwave_table} ADD COLUMN {column_def}")
        conn.commit()
        return [name for name, _, _ in missing]
    finally:
        conn.close()


def drop_columns_from_risingwave(
    risingwave, cfg: RisingwaveTargetConfig, dropped_fields: list[str]
) -> list[str]:
    """Drop `dropped_fields` — and their <name>_ts generated companions — from the
    RisingWave table; returns the names actually dropped. A no-op (returns [])
    if the table doesn't exist.

    The caller passes only fields recorded in the state table's last_schema and
    absent from the current source read (see _propagate_column_drops), so this
    can never touch a column the source didn't genuinely drop. The companion
    goes first: RisingWave refuses to drop a column a generated column still
    depends on."""
    conn = risingwave.connect()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = 'public' AND table_name = %s",
                (cfg.risingwave_table,),
            )
            existing = {row[0] for row in cur.fetchall()}
            if not existing:
                return []
            removed: list[str] = []
            for name in dropped_fields:
                for column in (f"{name}_ts", name):
                    if column in existing and column != cfg.key_column:
                        cur.execute(f"ALTER TABLE {cfg.risingwave_table} DROP COLUMN {_quote(column)}")
                        removed.append(column)
        conn.commit()
        return removed
    finally:
        conn.close()


def rename_columns_in_risingwave(
    risingwave,
    registry,
    cfg: RisingwaveTargetConfig,
    renames: list[tuple[str, str]],
    row_fields: list[RowField],
) -> list[str]:
    """Rename columns on the RisingWave target, preserving their data; returns the
    renames applied, as "old -> new".

    RisingWave has no RENAME COLUMN (v3.1 rejects it: 'Feature is not yet
    implemented', verified live), so a rename is: ADD the new column (the
    matching type, plus the <new>_ts generated companion for Avro timestamps),
    UPDATE it from the old column — UPDATE works on connector-ingesting tables,
    verified live — then drop the old companion and the old column. The data
    survives; the column moves to the end of the table.

    Each DDL commits before the next statement runs, keeping a partially failed
    run resumable. Idempotent: a rename already applied (new exists, old gone)
    is skipped, so a retried run cannot re-add a half-built column; and when the
    add path has already created the new column (a rename pending while events
    were produced), the UPDATE copy still runs and fills only its NULL values
    before the old column goes away."""
    conn = risingwave.connect()
    fields_by_name = {field[0]: field for field in row_fields}
    applied: list[str] = []

    def table_columns(cur) -> dict[str, str]:
        cur.execute(
            "SELECT column_name, data_type FROM information_schema.columns "
            "WHERE table_schema = 'public' AND table_name = %s",
            (cfg.risingwave_table,),
        )
        return {row[0]: row[1] for row in cur.fetchall()}

    try:
        with conn.cursor() as cur:
            existing = table_columns(cur)
            if not existing:
                return []
            if any(old in existing for old, _ in renames) and cfg.encoding == "avro":
                # RisingWave rebinds the whole table against the registry's latest schema on ADD, so
                # the registration keeps every column the table still has -- the old names included
                # (see _registration_fields).
                register_avro_schemas(
                    registry.client(cfg.schema_registry_url), cfg, [cfg.key_column], _registration_fields(cfg, row_fields, existing)
                )
            for old, new in renames:
                if old not in existing and new in existing:
                    applied.append(f"{old} -> {new}")
                    continue
                if old not in existing:
                    continue
                field = fields_by_name.get(new)
                if field is None:
                    continue
                for column_def in _column_defs(cfg, field):
                    if column_def.split()[0].strip('"') not in existing:
                        cur.execute(f"ALTER TABLE {cfg.risingwave_table} ADD COLUMN {column_def}")
                        conn.commit()
                        existing = table_columns(cur)
                # Backfill only the NULLs, for the same reason as the Postgres dance
                # (see reverse_etl_postgres_setup.py): a message carrying the
                # post-rename schema may already have filled the new column with
                # fresh values before this DDL ran -- copying unconditionally would
                # clobber them with the old column's stale data (seen live
                # 2026-11-08).
                cur.execute(
                    f"UPDATE {cfg.risingwave_table} SET {_quote(new)} = COALESCE({_quote(new)}, {_quote(old)})"
                )
                conn.commit()
                for gone in (f"{old}_ts", old):
                    if gone in existing and gone != cfg.key_column:
                        cur.execute(f"ALTER TABLE {cfg.risingwave_table} DROP COLUMN {_quote(gone)}")
                        conn.commit()
                        existing = table_columns(cur)
                applied.append(f"{old} -> {new}")
        return applied
    finally:
        conn.close()


def build_risingwave_table_asset(cfg: RisingwaveTargetConfig):
    """The RisingWave target asset. `source_fqn` is the one composition input the seam allows
    (decoupling plan section 13): the CREATE reads the source's columns and types once -- the
    same target-side schema care the demo hooks do inside the sync run. On the slim config it is
    a field (this target is the only one allowed it); the demo bridge composes it from the merged
    config, the component from its YAML."""
    if not cfg.source_fqn:
        raise ValueError("source_fqn is required for the risingwave target: the CREATE reads the source's columns")

    @asset(
        name=cfg.risingwave_asset,
        group_name=cfg.group_name,
        # The reusable default follows the sync for job-run narrative; the demo
        # overrides deps to topic + table setup so earliest-offset ingestion
        # starts before the snapshot. A team's YAML names its own ordering.
        deps=[AssetKey(dep) for dep in cfg.deps],
        description=(
            f"Create a RisingWave table ingesting {cfg.kafka_topic} via "
            "FORMAT DEBEZIUM ENCODE JSON -- a live upsert/delete table (keyed by "
            f"{cfg.key_column}), not a derived view, with the source table's current "
            "columns and types. See docs/poc/REVERSE_ETL_CDF_POC_PLAN.md."
        ),
    )
    def risingwave_table(context: AssetExecutionContext):
        databricks, risingwave, registry = connections.databricks(), connections.risingwave(), connections.registry()
        databricks.require_env()
        started = time.monotonic()
        token = databricks.cached_token()
        token_seconds = time.monotonic() - started
        started = time.monotonic()
        row_fields = connections.source_row_fields(databricks, token, cfg)
        schema_seconds = time.monotonic() - started
        started = time.monotonic()
        if cfg.encoding == "avro":
            register_avro_schemas(registry.client(cfg.schema_registry_url), cfg, [cfg.key_column], row_fields)
        registry_seconds = time.monotonic() - started

        started = time.monotonic()
        conn = risingwave.connect()
        try:
            with conn.cursor() as cur:
                cur.execute(_create_table_sql(cfg, row_fields))
            conn.commit()
            create_seconds = time.monotonic() - started
            context.log.info(f"{cfg.risingwave_table} ready, sourced from {cfg.kafka_topic}")

            started = time.monotonic()
            with conn.cursor() as cur:
                cur.execute(f"SELECT COUNT(*) FROM {cfg.risingwave_table}")
                count = cur.fetchone()[0]
            count_seconds = time.monotonic() - started
        finally:
            conn.close()
        context.log.info(
            f"RisingWave setup timings: token={token_seconds:.2f}s "
            f"schema={schema_seconds:.2f}s registry={registry_seconds:.2f}s "
            f"create={create_seconds:.2f}s count={count_seconds:.2f}s"
        )

        context.add_output_metadata(
            {
                "table": MetadataValue.text(cfg.risingwave_table),
                "kafka_topic": MetadataValue.text(cfg.kafka_topic),
                "row_count_at_setup_time": MetadataValue.int(count),
            }
        )

    return risingwave_table
