# Databricks notebook source
# Reverse-ETL CDF -> Kafka (APR-233), PySpark version of the Dagster asset
# reverse_etl_cdf_to_kafka (orchestration/assets/reverse_etl_cdf_setup.py).
#
# Reads the source table's Change Data Feed since the last watermark, turns it into
# Debezium-style before/after/op events, produces them to Kafka (the same bytes the Dagster asset
# sends), then advances the watermark. The `encoding` widget picks the format: "json" is Kafka
# Connect JSON with the schema embedded in every message; "avro" is the Confluent wire format with
# the schemas in the registry (registered here, under <topic>-key and <topic>-value).
#
# Differences from the Dagster asset:
#   - It does not add new columns to the RisingWave table (a notebook cannot reach the
#     local RisingWave). After adding a column in Databricks, run
#     ALTER TABLE reverse_etl_<label>_target ADD COLUMN ... in RisingWave *before*
#     running this notebook, or RisingWave leaves that column NULL for the new rows.
#   - The source and state tables must already exist (reverse_etl_<label>_table_setup).
#
# One notebook serves every sync: set the `label` widget (for example cdf or orders) and
# the table, watermark and topic names are derived from it.
#
# Kafka credentials come from a Databricks secret scope, never from the notebook.
# The cluster needs a network path to the Kafka brokers.

# COMMAND ----------

# The names are derived from `label` exactly as ReverseEtlSyncConfig.for_name does in
# orchestration/assets/reverse_etl_config.py (reverse_etl_<label>_<role>). This notebook runs in
# Databricks and cannot import it, so change both together. The four override widgets below
# are normally left empty; fill one in only for a sync that overrides that name in its defs.yaml.
dbutils.widgets.text("label", "cdf")
dbutils.widgets.text("catalog", "de_dev")
dbutils.widgets.text("schema", "sr_poc_external")
dbutils.widgets.text("source_table", "")  # default reverse_etl_<label>_source
dbutils.widgets.text("state_table", "")   # default reverse_etl_<label>_state
dbutils.widgets.text("sync_name", "")     # default reverse_etl_<label>
dbutils.widgets.text("kafka_topic", "")   # default reverse_etl_<label>_topic
dbutils.widgets.text("kafka_bootstrap", "stg-ocp-kfk01-bootstrap.kaizengaming.net:9096")
dbutils.widgets.text("secret_scope", "rw_poc")
dbutils.widgets.text("secret_key_username", "kafka_output_username")
dbutils.widgets.text("secret_key_password", "kafka_output_password")
dbutils.widgets.text("backfill_from_version", "")  # optional first-run override
dbutils.widgets.text("encoding", "json")  # json or avro; the Databricks job passes the sync's setting
dbutils.widgets.text("schema_registry_url", "http://staging-schema-registry.kaizengaming.net/apis/ccompat/v7")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
LABEL = dbutils.widgets.get("label").strip()
if not LABEL:
    raise ValueError("The label widget is required (for example cdf or orders)")
BASE = f"reverse_etl_{LABEL}"
SOURCE_TABLE = dbutils.widgets.get("source_table").strip() or f"{BASE}_source"
STATE_TABLE = dbutils.widgets.get("state_table").strip() or f"{BASE}_state"
SYNC_NAME = dbutils.widgets.get("sync_name").strip() or BASE
KAFKA_TOPIC = dbutils.widgets.get("kafka_topic").strip() or f"{BASE}_topic"
KAFKA_BOOTSTRAP = dbutils.widgets.get("kafka_bootstrap")
SECRET_SCOPE = dbutils.widgets.get("secret_scope")
BACKFILL_FROM = dbutils.widgets.get("backfill_from_version").strip()
ENCODING = dbutils.widgets.get("encoding").strip()
if ENCODING not in ("json", "avro"):
    raise ValueError(f"The encoding widget must be json or avro, got {ENCODING!r}")
REGISTRY_URL = dbutils.widgets.get("schema_registry_url").strip().rstrip("/")

SOURCE = f"{CATALOG}.{SCHEMA}.{SOURCE_TABLE}"
STATE = f"{CATALOG}.{SCHEMA}.{STATE_TABLE}"
KEY_COLUMNS = ["rid"]  # identity column on the source table; must match key_column in the sync's defs.yaml (default rid)

# UTC so timestamps render as 2026-10-03T03:41:08.345678Z (microseconds, as stored in Databricks).
spark.conf.set("spark.sql.session.timeZone", "UTC")

# COMMAND ----------

import datetime
import json
import struct
from itertools import zip_longest

import requests
from pyspark.sql import functions as F
from pyspark.sql.avro.functions import to_avro
from pyspark.sql import types as T

CHANGE_TYPE = "_change_type"
COMMIT_VERSION = "_commit_version"
COMMIT_TIMESTAMP = "_commit_timestamp"
CDF_COLUMNS = (CHANGE_TYPE, COMMIT_VERSION, COMMIT_TIMESTAMP)

# Same envelope name convention as the Dagster asset (what the Debezium sink recognises).
ENVELOPE_SCHEMA_NAME = f"{SYNC_NAME}.{SCHEMA}.{SOURCE_TABLE}"

# Databricks SQL type -> Kafka Connect type; everything else travels as a string.
CONNECT_TYPE = {
    "TINYINT": "int8", "SMALLINT": "int16", "INT": "int32", "INTEGER": "int32",
    "BIGINT": "int64", "LONG": "int64", "FLOAT": "float", "DOUBLE": "double", "BOOLEAN": "boolean",
    "TIMESTAMP": "zoned_timestamp", "DATE": "date",
}

# "zoned_timestamp" is not a Connect type: it marks an ISO-8601 string with a timezone whose schema field
# is named io.debezium.time.ZonedTimestamp, so the Debezium sink creates a timestamptz column.
ZONED_TIMESTAMP = "zoned_timestamp"
ZONED_TIMESTAMP_SCHEMA_NAME = "io.debezium.time.ZonedTimestamp"

# "date" is not a Connect type either: it marks a DATE column, carried as days since 1970-01-01 (int32) so the
# Debezium sink creates a date column (JSON: schema name io.debezium.time.Date; Avro: logicalType date).
# Spark hands dates over as ISO strings (as_json_friendly); coerce converts them.
DATE = "date"
DATE_SCHEMA_NAME = "io.debezium.time.Date"
EPOCH = datetime.date(1970, 1, 1)

# COMMAND ----------

# Live columns of the source table, so a column added in Databricks flows into the
# message schema (and from there into Postgres) with no code change.
columns_df = spark.sql(
    f"SELECT column_name, data_type, is_nullable FROM {CATALOG}.information_schema.columns "
    f"WHERE table_schema = '{SCHEMA}' AND table_name = '{SOURCE_TABLE}' ORDER BY ordinal_position"
)
ROW_FIELDS = [
    (r.column_name, CONNECT_TYPE.get(str(r.data_type).upper(), "string"), str(r.is_nullable).upper() != "NO")
    for r in columns_df.collect()
]
if not ROW_FIELDS:
    raise RuntimeError(f"No columns found for {SOURCE}")
print("Columns:", ROW_FIELDS)

# COMMAND ----------

# Watermark and first-run decision (same logic as the asset). The state table is
# append-only (the asset appends one row per run), so the read must order and take
# the freshest — a bare .first() could resume from a stale row.
state_rows = spark.sql(
    f"SELECT last_commit_version FROM {STATE} WHERE sync_name = '{SYNC_NAME}' "
    "ORDER BY last_commit_version DESC LIMIT 1"
).collect()
last_version = int(state_rows[0].last_commit_version) if state_rows else None

history = spark.sql(f"DESCRIBE HISTORY {SOURCE}")
current_version = history.agg(F.max("version")).first()[0]
earliest_version = history.agg(F.min("version")).first()[0]

if last_version is None:
    if BACKFILL_FROM:
        start_version = int(BACKFILL_FROM)
    elif earliest_version == 0:
        start_version = 0  # full history intact: back-fill from the beginning
    else:
        start_version = None  # history aged out: baseline at the current version, sync nothing
else:
    start_version = last_version + 1

print(f"last_version={last_version} current_version={current_version} start_version={start_version}")

# COMMAND ----------

def as_json_friendly(df):
    """Render every column as the Statement Execution API did: timestamps as
    ISO-8601 UTC strings, other non-primitive types as strings; numbers and
    booleans stay typed (they are coerced again below)."""
    exprs = []
    for field in df.schema.fields:
        c = F.col(field.name)
        if isinstance(field.dataType, T.TimestampType):
            c = F.date_format(c, "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'")
        elif not isinstance(field.dataType, (T.NumericType, T.BooleanType, T.StringType)):
            c = c.cast("string")
        exprs.append(c.alias(field.name))
    return df.select(*exprs)


if start_version is not None and start_version <= current_version:
    # ORDER BY _commit_version: commits for one key must go out oldest-to-newest.
    changes = as_json_friendly(
        spark.sql(f"SELECT * FROM table_changes('{SOURCE}', {start_version}) ORDER BY {COMMIT_VERSION}")
    )
    rows = [r.asDict() for r in changes.collect()]
else:
    rows = []  # nothing new (or baselining): table_changes() errors past the latest version
print(f"{len(rows)} CDF row(s)")

# COMMAND ----------

def row_without_cdf_columns(row):
    return {k: v for k, v in row.items() if k not in CDF_COLUMNS}


def to_debezium_events(rows, key_columns):
    """One Debezium-style envelope per logical change. CDF's update_preimage /
    update_postimage pair (same key and commit version) collapses into one event;
    pairing is positional so duplicate-keyed rows still yield one event each."""
    groups, order = {}, []
    for row in rows:
        group_key = (tuple(row.get(c) for c in key_columns), row.get(COMMIT_VERSION))
        if group_key not in groups:
            groups[group_key] = {}
            order.append(group_key)
        groups[group_key].setdefault(row.get(CHANGE_TYPE), []).append(row)

    events = []
    for group_key in order:
        group = groups[group_key]
        any_row = next(iter(next(iter(group.values()))))
        source = {"commit_version": group_key[1], "commit_timestamp": any_row.get(COMMIT_TIMESTAMP)}
        for r in group.get("insert", []):
            events.append({"before": None, "after": row_without_cdf_columns(r), "op": "c", "source": source})
        for r in group.get("delete", []):
            events.append({"before": row_without_cdf_columns(r), "after": None, "op": "d", "source": source})
        for pre, post in zip_longest(group.get("update_preimage", []), group.get("update_postimage", [])):
            events.append({
                "before": row_without_cdf_columns(pre) if pre is not None else None,
                "after": row_without_cdf_columns(post) if post is not None else None,
                "op": "u",
                "source": source,
            })
    return events


def coerce(value, connect_type):
    if value is None:
        return None
    if connect_type.startswith("int"):
        return int(value)
    if connect_type in ("float", "double"):
        return float(value)
    if connect_type == "boolean":
        return value if isinstance(value, bool) else str(value).lower() == "true"
    if connect_type == DATE:
        return (datetime.date.fromisoformat(str(value)[:10]) - EPOCH).days
    return value


def coerce_row(row):
    if row is None:
        return None
    return {name: coerce(row.get(name), ctype) for name, ctype, _ in ROW_FIELDS}


def coerce_avro_value(value, connect_type):
    # The Avro wire's timestamp: epoch MICROSECONDS under the timestamp-micros logical
    # type (the JSON encoding keeps the ISO string — see coerce). Exact integer
    # arithmetic: float seconds lose microsecond precision at 2026-era magnitudes.
    if value is None or connect_type != ZONED_TIMESTAMP:
        return coerce(value, connect_type)
    dt = datetime.datetime.fromisoformat(str(value))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=datetime.UTC)
    return (dt - datetime.datetime(1970, 1, 1, tzinfo=datetime.UTC)) // datetime.timedelta(microseconds=1)


def coerce_avro_row(row):
    if row is None:
        return None
    return {name: coerce_avro_value(row.get(name), ctype) for name, ctype, _ in ROW_FIELDS}


def connect_field(name, connect_type, optional):
    if connect_type == ZONED_TIMESTAMP:
        return {"field": name, "type": "string", "name": ZONED_TIMESTAMP_SCHEMA_NAME, "optional": optional}
    if connect_type == DATE:
        return {"field": name, "type": "int32", "name": DATE_SCHEMA_NAME, "optional": optional}
    return {"field": name, "type": connect_type, "optional": optional}


def row_schema(optional):
    return {
        "type": "struct",
        "name": f"{ENVELOPE_SCHEMA_NAME}.Value",
        "optional": optional,
        "fields": [connect_field(n, t, o) for n, t, o in ROW_FIELDS],
    }


FIELD_TYPES = {n: t for n, t, _ in ROW_FIELDS}


def build_message(event):
    """(key, value) as Kafka Connect JSON with the schema embedded in every message."""
    row_for_key = event.get("after") or event.get("before") or {}
    key = {
        "schema": {
            "type": "struct", "name": f"{ENVELOPE_SCHEMA_NAME}.Key", "optional": False,
            "fields": [connect_field(c, FIELD_TYPES[c], False) for c in KEY_COLUMNS],
        },
        "payload": {c: coerce(row_for_key.get(c), FIELD_TYPES[c]) for c in KEY_COLUMNS},
    }
    value_schema = {
        "type": "struct",
        "name": f"{ENVELOPE_SCHEMA_NAME}.Envelope",
        "optional": False,
        "fields": [
            {"field": "before", **row_schema(True)},
            {"field": "after", **row_schema(True)},
            {"field": "op", "type": "string", "optional": False},
            {
                "field": "source", "type": "struct", "optional": True,
                "fields": [
                    {"field": "commit_version", "type": "int64", "optional": True},
                    {"field": "commit_timestamp", "type": "string", "optional": True},
                ],
            },
        ],
    }
    source = event.get("source") or {}
    payload = {
        "before": coerce_row(event.get("before")),
        "after": coerce_row(event.get("after")),
        "op": event["op"],
        "source": {
            "commit_version": coerce(source.get("commit_version"), "int64"),
            "commit_timestamp": source.get("commit_timestamp"),
        },
    }
    return (
        json.dumps(key, default=str, sort_keys=True),
        json.dumps({"schema": value_schema, "payload": payload}, default=str),
    )


# Avro (Confluent wire format). The schema matches the Dagster asset's (_avro_schemas in
# orchestration/assets/reverse_etl_cdf_setup.py): every row column is a nullable union defaulting to
# null; timestamps are epoch microseconds declared BOTH as timestamp-micros and as io.debezium.time.MicroTimestamp
# (the two consumers key on different annotations: RisingWave the logical type, the Debezium JDBC connector the
# Connect name — either alone lands as a raw bigint in the other), and dates are ints with logicalType date. Spark's registry mode (to_avro with subject=) did not
# work on DBR 19.x, so the schema is registered here and the 5-byte header (a zero byte and the schema
# id) is added by hand. Schemas are registered as compact JSON with the namespace only on the top-level
# record: the registry matches a schema by its exact string, and the Confluent converter looks the schema
# up in the Avro library's canonical form.
AVRO_TYPE = {
    "int8": "int", "int16": "int", "int32": "int", "int64": "long", "float": "float",
    "double": "double", "boolean": "boolean", "string": "string",
    ZONED_TIMESTAMP: {"type": "long", "logicalType": "timestamp-micros",
                      "connect.name": "io.debezium.time.MicroTimestamp"},
    DATE: {"type": "int", "logicalType": "date"},
}
SPARK_TYPE = {
    "int8": "tinyint", "int16": "smallint", "int32": "int", "int64": "bigint", "float": "float",
    "double": "double", "boolean": "boolean", "string": "string", ZONED_TIMESTAMP: "bigint", DATE: "int",
}


def avro_schemas():
    ns = ENVELOPE_SCHEMA_NAME
    key = {"type": "record", "name": "Key", "namespace": ns,
           "fields": [{"name": c, "type": AVRO_TYPE[FIELD_TYPES[c]]} for c in KEY_COLUMNS]}
    row = {"type": "record", "name": "Value",
           "fields": [{"name": n, "type": ["null", AVRO_TYPE[t]], "default": None} for n, t, _ in ROW_FIELDS]}
    source = {"type": "record", "name": "Source", "fields": [
        {"name": "commit_version", "type": ["null", "long"], "default": None},
        {"name": "commit_timestamp", "type": ["null", "string"], "default": None}]}
    value = {"type": "record", "name": "Envelope", "namespace": ns, "fields": [
        {"name": "before", "type": ["null", row], "default": None},
        {"name": "after", "type": ["null", "Value"], "default": None},
        {"name": "op", "type": "string"},
        {"name": "source", "type": ["null", source], "default": None}]}
    return key, value


def schema_string(schema):
    return json.dumps(schema, separators=(",", ":"))


def register_schema(subject, schema):
    """Register (a no-op if the same schema is already there) and return the schema id."""
    resp = requests.post(
        f"{REGISTRY_URL}/subjects/{subject}/versions",
        json={"schema": schema_string(schema)},
        headers={"Content-Type": "application/vnd.schemaregistry.v1+json"},
        timeout=30,
    )
    resp.raise_for_status()
    return resp.json()["id"]


def avro_messages_df(events):
    """DataFrame (key, value) of Avro bytes in the Confluent wire format, in event order."""
    key_schema, value_schema = avro_schemas()
    key_id = register_schema(f"{KAFKA_TOPIC}-key", key_schema)
    value_id = register_schema(f"{KAFKA_TOPIC}-value", value_schema)
    print(f"Registered {KAFKA_TOPIC}-key (id {key_id}) and {KAFKA_TOPIC}-value (id {value_id})")

    row_ddl = ", ".join(f"`{n}` {SPARK_TYPE[t]}" for n, t, _ in ROW_FIELDS)
    key_ddl = ", ".join(f"`{c}` {SPARK_TYPE[FIELD_TYPES[c]]}" for c in KEY_COLUMNS)
    ddl = (f"idx long, key struct<{key_ddl}>, before struct<{row_ddl}>, after struct<{row_ddl}>, "
           "op string, source struct<commit_version: bigint, commit_timestamp: string>")
    data = []
    for i, event in enumerate(events):
        row_for_key = event.get("after") or event.get("before") or {}
        source = event.get("source") or {}
        data.append((
            i,
            {c: coerce_avro_value(row_for_key.get(c), FIELD_TYPES[c]) for c in KEY_COLUMNS},
            coerce_avro_row(event.get("before")),
            coerce_avro_row(event.get("after")),
            event["op"],
            {"commit_version": coerce(source.get("commit_version"), "int64"),
             "commit_timestamp": source.get("commit_timestamp")},
        ))

    def framed(column, schema, schema_id):
        header = bytes([0]) + struct.pack(">I", schema_id)  # Confluent wire format: magic byte + schema id
        return F.concat(F.lit(header), to_avro(column, jsonFormatSchema=schema_string(schema)))

    return spark.createDataFrame(data, ddl).select(
        "idx",
        framed(F.col("key"), key_schema, key_id).alias("key"),
        framed(F.struct("before", "after", "op", "source"), value_schema, value_id).alias("value"),
    )


events = to_debezium_events(rows, KEY_COLUMNS)
messages = [build_message(e) for e in events] if ENCODING == "json" else []
op_counts = {}
for e in events:
    op_counts[e["op"]] = op_counts.get(e["op"], 0) + 1
print(f"{len(events)} event(s): {op_counts}")

# COMMAND ----------

# Produce. A failed write raises, so the watermark below is not advanced and the
# next run re-sends (the sink and RisingWave upsert by key, so replays are harmless).
if events:
    username = dbutils.secrets.get(SECRET_SCOPE, dbutils.widgets.get("secret_key_username"))
    password = dbutils.secrets.get(SECRET_SCOPE, dbutils.widgets.get("secret_key_password"))
    # The Kafka client in Databricks Runtime is shaded: note the kafkashaded. prefix.
    jaas = (
        'kafkashaded.org.apache.kafka.common.security.scram.ScramLoginModule required '
        f'username="{username}" password="{password}";'
    )
    # idx + sortWithinPartitions keeps each key's events in commit order; Kafka's key
    # hashing then keeps one key on one partition.
    if ENCODING == "avro":
        messages_df = avro_messages_df(events)
    else:
        messages_df = spark.createDataFrame(
            [(i, k, v) for i, (k, v) in enumerate(messages)], "idx long, key string, value string"
        )
    out = messages_df.repartition("key").sortWithinPartitions("idx").select("key", "value")
    (
        out.write.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("kafka.security.protocol", "SASL_SSL")
        .option("kafka.sasl.mechanism", "SCRAM-SHA-512")
        .option("kafka.sasl.jaas.config", jaas)
        .option("topic", KAFKA_TOPIC)
        .save()
    )
    print(f"Produced {len(events)} {ENCODING} message(s) to {KAFKA_TOPIC}")

# COMMAND ----------

# Advance the watermark: highest commit version seen, else the current version on a
# first run with nothing to sync, else leave it unchanged.
versions = [int(r[COMMIT_VERSION]) for r in rows if r.get(COMMIT_VERSION) is not None]
if versions:
    new_version = max(versions)
elif last_version is None:
    new_version = current_version
else:
    new_version = last_version

spark.sql(f"""
    MERGE INTO {STATE} AS target
    USING (SELECT
             '{SYNC_NAME}' AS sync_name,
             {new_version} AS last_commit_version,
             '{SOURCE}' AS source_fqn,
             '{LABEL}' AS label
           ) AS source
    ON target.sync_name = source.sync_name
    WHEN MATCHED THEN UPDATE SET
        target.last_commit_version = source.last_commit_version,
        target.source_fqn = source.source_fqn,
        target.label = source.label
    WHEN NOT MATCHED THEN INSERT (sync_name, last_commit_version, source_fqn, label)
        VALUES (source.sync_name, source.last_commit_version, source.source_fqn, source.label)
""")
print(f"Watermark: {last_version} -> {new_version}")

# COMMAND ----------

# Show what was sent: the first 3 messages exactly as produced, schema included (JSON), or their
# payloads (Avro, whose schema is in the registry).
for event in events[:3] if ENCODING == "avro" else []:
    print(json.dumps(event, indent=2, default=str))
for key, value in messages[:3]:
    print(json.dumps({"key": json.loads(key), "value": json.loads(value)}, indent=2))
