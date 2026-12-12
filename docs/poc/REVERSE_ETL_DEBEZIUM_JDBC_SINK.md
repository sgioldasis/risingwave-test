# Reverse-ETL CDF POC: Debezium JDBC sink into Postgres

Date: 2026-10-02 (updated 2026-10-07). Since the first version: a **single topic** read by both RisingWave and
the Debezium sink (sections 2, 3, 10.2), a surrogate **`rid` key** (4.6), real **timestamp** types (4.3), a
**reset job** (14.3), a **Databricks notebook** version of the sync (10.3), tested behaviour for column
drops and type changes (10.4), and, since 2026-10-04, a **reusable Dagster component** with uniform
`reverse_etl_<label>_<role>` names, a **seed asset**, a **second sync** (10.5, 14.4), and a **label-driven
notebook** with a **Dagster job** that triggers it (10.3, 10.6), and, since 2026-10-05, **microsecond
timestamps** (4.3), the Databricks job definition in git (10.6), a per-sync `tasks.max` with a throughput test (13),
an Avro spike and then an **Avro trial sync** (`avro` label, 14.1, 14.1.1), a comparison with the drt
reverse-ETL tool in [`REVERSE_ETL_DRT_COMPARISON.md`](REVERSE_ETL_DRT_COMPARISON.md), and, since 2026-10-07, a
fix for **partial reads of large Databricks results** (13), a **sink health check** (11) and a partial
**Databricks cost measurement** (14.1.2). Since 2026-10-14 the sync itself runs on OSS Delta (zero Databricks
compute) and the APR-233 tool evaluation is closed in
[`REVERSE_ETL_TOOL_EVALUATION.md`](REVERSE_ETL_TOOL_EVALUATION.md). Since 2026-11-09, a **protobuf feasibility
investigation** (14.5 — producer-feasible, RisingWave and StarRocks blocked). Names in sections that
describe earlier runs may be the older ones; section 14.4 has the current names.
Branch: `feature-sr`
Demo script: [`REVERSE_ETL_LIVE_DEMO.md`](REVERSE_ETL_LIVE_DEMO.md).
Related: [`REVERSE_ETL_CDF_POC_PLAN.md`](REVERSE_ETL_CDF_POC_PLAN.md) (APR-233), which describes the
Databricks Change Data Feed (CDF) -> Kafka half of this pipeline. This document covers the second half:
consuming that Kafka topic with the **Debezium JDBC sink connector** on **Kafka Connect** and upserting /
deleting the changes in a **host PostgreSQL** table.

---

## 1. Goal and outcome

**Goal.** Take the Debezium-shaped change events that the reverse-ETL POC already publishes to Kafka and
apply them to a Postgres table, using the real Debezium JDBC sink (not a hand-rolled consumer and not a
RisingWave sink).

**Outcome.** Working end to end. After a Databricks table change and one run of the Dagster asset
`reverse_etl_cdf_to_kafka` (or the equivalent notebook, section 10.3), the change appears in host Postgres
table `reverse_etl_cdf_target` and in the RisingWave table within seconds. Inserts, updates and deletes are all
applied, and added columns flow through to both targets.

Evidence from a live run (host Postgres after reset, setup, seeding and syncing, 2026-10-03):

```
 rid | id |     value      |         updated_at
-----+----+----------------+----------------------------
   1 |  1 | first          | 2026-10-03 17:16:35.578+03
   2 |  2 | second-updated | 2026-10-03 17:16:38.324+03
```

Before any live run, the same connector configuration was verified locally (section 9) against a scratch
Postgres and a local Redpanda topic, covering insert, update and delete.

---

## 2. Architecture

```
 Databricks (de_dev.sr_poc_external.reverse_etl_cdf_source, CDF enabled)
        |
        |  Dagster asset reverse_etl_cdf_to_kafka  OR  the Databricks notebook of the same name
        |  (BATCH, manual / on demand; section 10.3)
        |  reads the changes since the stored watermark -- reconstructed from Delta storage alone
        |  (per-commit-version snapshot diffs via delta-rs; zero Databricks compute for the reads,
        |  one small SQL statement advances the watermark) -- see docs/poc/REVERSE_ETL_DBU_COST_NOTES.md
        |  groups CDF rows into Debezium before/after/op events
        v
 External Kafka cluster (SASL_SSL)    <-- KAFKA_OUTPUT_BOOTSTRAP
   '-- reverse_etl_cdf_topic   Debezium JSON + embedded Connect schema   (ONE topic, two readers)
         |                                |
         |                                |  kafka-connect container
         v                                |  consumer.override.* -> external SASL_SSL cluster
   RisingWave table                       |  worker internal topics -> LOCAL Redpanda
   reverse_etl_cdf_target            v
   (FORMAT DEBEZIUM ENCODE JSON,    Host PostgreSQL (host.docker.internal:5432, db "postgres")
    typed columns, PK: rid)         table: public.reverse_etl_cdf_target   (PK: rid)
```

Key properties:

- **Batch half, streaming half.** Databricks -> Kafka only moves when the Dagster asset (or the notebook) runs. Kafka ->
  Postgres is continuous: the connector is always running and applies messages within seconds of arrival.
- **One topic, two readers.** Every event is produced once, with an embedded Connect schema (section 4).
  RisingWave and the Debezium sink both read it. (It started as two topics, one schemaless for RisingWave and one
  with a schema for the sink; consolidated on 2026-10-03 after confirming RisingWave reads the embedded-schema
  format, including typed columns. The topic was later renamed `reverse_etl_cdf_topic`.)
- **Split Kafka usage in Connect.** The Connect worker's own bookkeeping topics live on the *local* Redpanda;
  only the connector's consumer talks to the external cluster. This means Connect does not need
  topic-creation rights on the external cluster.
- **Target is host Postgres, not `postgres-0`.** The compose service `postgres-0` is RisingWave's metadata
  store and must not be written to. The target is the devbox / host Postgres reached through
  `host.docker.internal`, the same one the existing `sink_funnel_to_postgres` model uses.

---

## 3. Decision log (how we got here)

| Question | Decision | Why |
|---|---|---|
| Is "Debezium consuming Kafka" a thing? | Use the **Debezium JDBC sink connector** | Debezium proper captures DB changes *into* Kafka. Reading Kafka and writing to a database is the JDBC **sink** connector, which runs on Kafka Connect. |
| Existing alternatives | Rejected for this task | RisingWave already has a JDBC sink (see `dbt/models/sink_funnel_to_postgres.sql`) and would need no new infrastructure, but the requirement was the real Debezium JDBC sink. |
| Redpanda Connect (Benthos) | Rejected | A separate Go stream processor; cannot host Kafka Connect (Java) plugins, so it cannot run the Debezium JDBC sink. |
| Redpanda Connectors (Kafka Connect packaged by Redpanda) | Rejected | The self-managed image bundles only the MirrorMaker2 connectors, no JDBC sink and no Debezium. Custom plugins can be mounted via `CONNECT_PLUGIN_PATH`, but that is the same setup as Debezium's own image on a less common base. (Source: Redpanda docs for the Connectors Docker image, partly the 24.2 version; the current page is titled "Deploy Kafka Connect in Docker".) |
| Runtime | `quay.io/debezium/connect:3.7.0.Final` plus the JDBC plugin | 3.7.0.Final is the current release on Maven Central and quay.io as of 2026-10-02. |
| Message format | **JSON with embedded schema** (`{"schema": ..., "payload": ...}`) | The sink requires schema information on every record. The original topic was a hand-rolled, schemaless envelope, which the sink would reject. Avro would need a schema registry reachable from every producer and consumer (the asset, the notebook, Connect and RisingWave); embedded JSON needs nothing extra. Avro was tried afterwards as a trial on the `avro` label and works (14.1.1); `cdf` and `orders` stay on JSON. |
| Change the existing topic or add one? | **Initially a second topic; consolidated to one on 2026-10-03** | At first the existing schemaless topic fed a verified RisingWave `FORMAT DEBEZIUM` table, and re-encoding it risked breaking that parser, so the events went to a new `_jdbc` topic as well. A local test then showed RisingWave parses the embedded-schema messages (insert, update, delete, and typed `DOUBLE` / `INT` / `BOOLEAN` columns), so the schemaless topic was retired and RisingWave reads the `_jdbc` topic. This removes the second produce, the non-atomic double write, and the `VARCHAR`-only restriction for RisingWave columns. |
| Distributed vs standalone Connect | Distributed, with internal topics on **local Redpanda** | Avoids needing topic-create ACLs on the external cluster while keeping the standard Debezium image behaviour. |
| How to reach the external SASL_SSL cluster | Per-connector `consumer.override.*` | Requires `connector.client.config.override.policy=All` on the worker. |
| Secrets | `${env:NAME}` references via Kafka's `EnvVarConfigProvider` | Secret values never appear in the stored connector config or the REST API. |
| Key | The business **`id`** (the surrogate identity column `rid` was retired 2026-12-12 — the UniForm migration had made it a nullable passenger, and the natural key keys the demo now) | Originally `rid` because the source table does not enforce unique ids and a delete by key removed a different row that shared the id (section 4.6); the duplicate-key hazard is unchanged and handled in the envelope path. Delta row tracking was tested and cannot be used (its row id is not in the change feed). |
| `TIMESTAMP` columns | JSON: `io.debezium.time.ZonedTimestamp` strings; Avro (`avro`/`delta`): epoch microseconds declared as `timestamp-micros` **and** `io.debezium.time.MicroTimestamp` | JSON gives `timestamp with time zone` in Postgres and `TIMESTAMPTZ` in RisingWave; Avro gives `timestamp` (UTC wall-clock) in Postgres and `TIMESTAMPTZ` in RisingWave (2026-12-12; sections 4.3, 14.1). |
| Trigger for the sync | Dagster asset by default; a PySpark notebook as an alternative | The notebook needs a classic cluster that can reach Kafka and does not add RisingWave columns (section 10.3). |
| Column drops and type changes | Not propagated; documented and tested | The sink only adds columns, and Databricks needs an opt-in before it allows either (sections 10.4, 14.4). |

---

## 4. Message format

This section describes the default format, Kafka Connect JSON with the schema embedded in each message, which
`cdf` and `orders` use. A sync with `encoding: avro` sends the same envelope as Avro with the schemas in a
registry (section 14.1.1).

### 4.1 What the Debezium JDBC sink requires

Verified in the Debezium source (`KafkaDebeziumSinkRecord` in the `debezium-sink` module):

- A record is treated as a Debezium message if its **value schema name** is a Debezium envelope name
  (following the `<server>.<schema>.<table>.Envelope` convention), **or** the schema has no name but has an
  `op` field.
- A record is a delete when `op` is `"d"`. For a delete the row is read from `before`; otherwise from `after`.
- The record **key** must be a primitive or a `Struct`. With `primary.key.mode=record_key` the key struct
  supplies the primary key columns.
- Deletes are applied only when `delete.enabled=true` **and** the primary key mode is `record_key`,
  `record_value` or `record_header`.

### 4.2 Schema names used

Built from the sync's config (`ReverseEtlSyncConfig.envelope_schema_name` =
`<sync_name>.<schema>.<source_table>`), shown here for the POC:

```
reverse_etl_cdf.sr_poc_external.reverse_etl_cdf_source.Envelope   value (the envelope)
reverse_etl_cdf.sr_poc_external.reverse_etl_cdf_source.Value      before / after row struct
reverse_etl_cdf.sr_poc_external.reverse_etl_cdf_source.Key        key struct
```

### 4.3 Row columns

The row schema is **derived at sync time** from the source table's current columns, not hardcoded:
`_get_row_fields()` runs

```sql
SELECT column_name, data_type, is_nullable
FROM de_dev.information_schema.columns
WHERE table_schema = 'sr_poc_external' AND table_name = 'reverse_etl_cdf_source'
ORDER BY ordinal_position
```

each time `reverse_etl_cdf_to_kafka` produces events, and builds the Connect schema from the result. A column
added in Databricks therefore reaches the message schema, and from there Postgres, with no code change
(section 10.1). If `information_schema` returns no columns the asset fails rather than guessing.

At the time of writing the table has these columns:

| Column | Connect type | Optional | Resulting Postgres type |
|---|---|---|---|
| `rid` | `int64` | no | `bigint` (primary key; identity column, see 4.6) |
| `id` | `int64` | no | `bigint` (not unique) |
| `value` | `string` | yes | `text` |
| `updated_at` | `string`, named `io.debezium.time.ZonedTimestamp` | yes | `timestamp with time zone` |

Databricks type to Connect type mapping (`_CONNECT_TYPE_BY_DATABRICKS_TYPE`):

| Databricks type | Connect JSON type | Postgres type created by the sink (verified) |
|---|---|---|
| `TINYINT` / `SMALLINT` | `int8` / `int16` | not tested |
| `INT` / `INTEGER` | `int32` | `integer` |
| `BIGINT` / `LONG` | `int64` | `bigint` |
| `FLOAT` | `float` | not tested |
| `DOUBLE` | `double` | `double precision` |
| `BOOLEAN` | `boolean` | `boolean` |
| `TIMESTAMP` | `string` with schema name `io.debezium.time.ZonedTimestamp` (ISO-8601 with timezone) | `timestamp with time zone` |
| `DATE` | `int32` with schema name `io.debezium.time.Date` (days since 1970-01-01); Avro `logicalType: date` | `date` (verified 2026-10-25, JSON and Avro) |
| anything else (`STRING`, `DECIMAL`, ...) | `string` | `text` |

Kafka Connect's JSON schema type names are `float` and `double`, not `float32` / `float64`. An earlier draft of
the mapping used the latter and the converter rejected the message (`Unknown schema type: float64`); this was
caught by the local end-to-end test before any live use.

RisingWave reads the same messages, so its table uses real types too. Connect type to RisingWave type
(`_RISINGWAVE_TYPE_BY_CONNECT_TYPE` in `reverse_etl_risingwave_setup.py`):

| Connect type | RisingWave type | Tested |
|---|---|---|
| `int8` / `int16` | `SMALLINT` | no |
| `int32` | `INT` | yes |
| `int64` | `BIGINT` | yes |
| `float` | `REAL` | no |
| `double` | `DOUBLE PRECISION` | yes |
| `boolean` | `BOOLEAN` | yes |
| `string` | `VARCHAR` | yes |
| `string` named `io.debezium.time.ZonedTimestamp` (internal marker `zoned_timestamp`) | `TIMESTAMPTZ` | yes |
| `int32` named `io.debezium.time.Date` / Avro `logicalType: date` (internal marker `date`) | `DATE` | Avro: yes (2026-10-25 probe) |

The Statement Execution API returns every value as a string, so values are cast to the declared Connect type
(`_coerce()`) before they are written into the payload. Row payloads contain exactly the schema's fields, in
schema order. `source.commit_version` is cast to an integer as well (in the first version it was sent as a string
into an `int64` field, which Connect's JSON converter reads as 0; the sink ignores `source`, so it went unnoticed).

`TIMESTAMP` columns are sent as ISO-8601 strings with a timezone and **six fractional digits** (for example
`2026-10-03T03:41:08.345678Z`), and
the schema field carries the name `io.debezium.time.ZonedTimestamp`, which the Debezium sink maps to
`timestamp with time zone`. The RisingWave column is `TIMESTAMPTZ`. Verified live on 2026-10-03 after reset and
setup: both targets have `timestamp with time zone` and hold identical instants (displayed in each session's
timezone). Earlier versions sent `updated_at` as a plain string, giving `text` / `VARCHAR`; switching needed the
tables recreated. `TIMESTAMP_NTZ` is still carried as a plain string (not tested as typed).
In the code the marker is `ZONED_TIMESTAMP`; `_connect_field()` (and its copy in the notebook) turns it into the
named schema field.

**`DATE` columns (2026-10-25).** A `DATE` column is carried as days since 1970-01-01 (`int32`), so both targets
get a real date: the JSON schema field is named `io.debezium.time.Date`, the Avro field is
`{"type": "int", "logicalType": "date"}`. The delta-rs reader hands dates over as ISO strings and `_coerce()`
converts them. Before this, `DATE` was a plain string (`text` / `VARCHAR`), so changing it needs the sync's
targets recreated. Tested with throwaway Avro and JSON syncs (insert, update, delete), 2026-10-25: Postgres
`date` and RisingWave `date` in both encodings, updates and deletes applied, and then on the real
`reverse_etl_company` sync (32 rows, reset and rebuilt end to end). The JSON path needs no extra handling:
RisingWave reads `io.debezium.time.Date` natively. The drt path maps `date` to a Postgres `date` column too
(`_POSTGRES_TYPE_BY_CONNECT_TYPE`); drt binds values client-side through psycopg2, and the same
`INSERT ... ON CONFLICT` shape accepts ISO strings, Python dates and nulls into a `date` column (checked on a
temp table). Verified end to end on the `company` drt sync (`reverse_etl_company_drt_to_postgres`, mirror
mode): 32 rows with real `date` values, identical to the Debezium target.

A `DATE` column also works as the **key** on both encodings (JSON key schemas go through `_connect_field`, so
the key field gets its schema name too; tested 2026-10-25 with scratch syncs: Postgres `date` primary key,
update and delete applied, RisingWave matching).

**The notebook producer (not run).** `notebooks/reverse_etl_cdf_to_kafka.py` now maps `DATE` the same way
(epoch days, `io.debezium.time.Date` in JSON, `logicalType: date` in Avro, key schema through `connect_field`).
This was written without running it on Databricks (that needs a cluster). What was checked locally, with
Spark and `dbutils` stubbed: the notebook's JSON key and value come out identical (as parsed JSON) to the
asset's for a `DATE` key plus `DATE`, string, int and timestamp columns, and its Avro key and value schema
strings are byte-identical to the asset's. Not checked: the Spark side of the Avro path (`to_avro` on an
`int` column against the `logicalType: date` schema) and the Kafka write. The notebook is still behind the
asset in one respect: it keeps its watermark in a Delta state table `<sync>_state` that the setup job no
longer creates (the asset moved the watermark to Postgres), so it cannot run against a sync set up by the
current code until that is reconciled.

**Precision (changed 2026-10-05).** Until then timestamps were sent with three fractional digits (the earlier
examples in this document, such as `...23.009Z` below, show that), although Databricks stores microseconds: the
Statement Execution API returns three digits, and the notebook formatted with `.SSS`. `_read_changes()` in
`reverse_etl_cdf_setup.py` now lists the columns explicitly and formats each `TIMESTAMP` column and
`_commit_timestamp` with `date_format(..., "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'")` (the column list comes from
`_get_row_fields()`, one extra API call per read), and the notebook's `as_json_friendly` uses the same format.
Tested: a source value `02:55:42.345053` arrived unchanged in Postgres and RisingWave for the `cdf` sync, and
`02:58:14.167726` for `orders`; the notebook was tested on DEV for `cdf` (the STG copy has the change but was not
run). Rows synced earlier keep three digits until they change again. See
[`REVERSE_ETL_DRT_COMPARISON.md`](REVERSE_ETL_DRT_COMPARISON.md) section 3.3.

### 4.4 Example: an insert (`op = "c"`)

Key:

```json
{
  "schema": {
    "type": "struct",
    "name": "reverse_etl_cdf.sr_poc_external.reverse_etl_cdf_source.Key",
    "optional": false,
    "fields": [{"field": "rid", "type": "int64", "optional": false}]
  },
  "payload": {"rid": 1}
}
```

Value (schema abbreviated to the field list):

```json
{
  "schema": {
    "type": "struct",
    "name": "reverse_etl_cdf.sr_poc_external.reverse_etl_cdf_source.Envelope",
    "optional": false,
    "fields": [
      {"field": "before", "type": "struct", "optional": true, "name": "...Value", "fields": ["rid", "id", "value", "updated_at"]},
      {"field": "after",  "type": "struct", "optional": true, "name": "...Value", "fields": ["rid", "id", "value", "updated_at"]},
      {"field": "op",     "type": "string", "optional": false},
      {"field": "source", "type": "struct", "optional": true,
       "fields": [{"field": "commit_version", "type": "int64"}, {"field": "commit_timestamp", "type": "string"}]}
    ]
  },
  "payload": {
    "before": null,
    "after": {"rid": 1, "id": 1, "value": "first", "updated_at": "2026-10-02T04:18:23.009Z"},
    "op": "c",
    "source": {"commit_version": 5, "commit_timestamp": "..."}
  }
}
```

- **Update (`op = "u"`):** both `before` and `after` are populated; the sink upserts `after`.
- **Delete (`op = "d"`):** `before` holds the deleted row, `after` is `null`; the sink issues a `DELETE` by key.
- The message **key** is built from `after` (insert/update) or `before` (delete), so a delete still carries the
  key it needs. Per-key ordering is preserved because the key determines the partition.

### 4.5 Where the events come from

`_to_debezium_events()` (unchanged) turns Databricks CDF rows into one logical event per change: CDF's
`update_preimage` + `update_postimage` pair collapses into a single `u` event, and CDF's four `_change_type`
values map to Debezium's `c`/`u`/`d`. The key column is cast to an integer because the Databricks Statement Execution
API returns numerics as JSON strings (timestamps are formatted in the query, section 4.3). See [`REVERSE_ETL_CDF_POC_PLAN.md`](REVERSE_ETL_CDF_POC_PLAN.md) section "3c" for the full reasoning.

### 4.6 Key: why `rid` and not `id`

The source table does not enforce uniqueness of `id` (Unity Catalog primary keys are informational only), so two
rows can share an `id`. Keyed by `id`, that loses data downstream: deleting one of two rows with `id = 14` sent a
delete for key 14, which removed the *other* row from Postgres and RisingWave while Databricks still had it
(seen live, 2026-10-03).

The source table therefore has `rid BIGINT GENERATED ALWAYS AS IDENTITY`: Databricks assigns it on insert and
never changes it, and it appears in the change feed like any column. Everything is keyed on it. `id` is just a
column that may repeat, as in the source.

Alternatives tested and rejected: Delta **row tracking** gives each physical row a stable `_metadata.row_id`, but
neither the SQL `table_changes()` nor the Spark `readChangeFeed` reader exposes it, so it cannot be a key; a
**duplicate-key check** would only turn the loss into a failed sync.

Verified live after reset, setup and seed: inserting two rows with `id = 14` (`rid` 4 and 5) and deleting one by
value left the other present and identical in Databricks, Postgres and RisingWave.

---

## 5. What was changed in the repo

All changes are on branch `feature-sr` (see `git log`). The first rows are a change log: module-level constants
they mention (`KAFKA_TOPIC`, `KEY_COLUMN`, `ENVELOPE_SCHEMA_NAME`, `SYNC_NAME`, ...) were later replaced by fields
of `ReverseEtlSyncConfig`, and the last rows describe the current structure.

| File | Change |
|---|---|
| `orchestration/assets/kafka_topics_setup.py` | `OUTPUT_TOPICS` no longer lists the reverse-ETL topic: each sync now creates its own (section 14.4). It originally listed `rw_poc_reverse_etl_cdf_out_jdbc`, which the original `rw_poc_reverse_etl_cdf_out` had replaced. |
| `orchestration/assets/reverse_etl_cdf_setup.py` | The sync now writes to the single topic. Added `ENVELOPE_SCHEMA_NAME`, `_get_row_fields()` (live column list from `information_schema`), `_coerce()` / `_coerce_row()`, `_connect_row_schema()` and `_build_connect_json_message()`; `_produce_to_kafka()` produces each event once, in that format. Removed the old schemaless `_build_kafka_message()` and the `NUMERIC_ROW_COLUMNS` cast of `id` (now handled by `_coerce()`). `_message_previews()` shows each message's payload only; `_raw_messages()` returns the first three messages complete with their embedded schema. |
| `Dockerfile.debezium-connect` (new) | `FROM quay.io/debezium/connect:3.7.0.Final`, downloads `debezium-connector-jdbc-3.7.0.Final-plugin.tar.gz` from Maven Central, verifies its **sha512**, extracts it into `$KAFKA_CONNECT_PLUGINS_DIR`. |
| `docker-compose.yml` | New `kafka-connect` service (section 6). |
| `orchestration/assets/reverse_etl_risingwave_setup.py` | The RisingWave table now reads the single topic. `reverse_etl_cdf_risingwave_target` creates it from the live Databricks columns with real types (`_create_table_sql()`), so no column is added after the table starts reading. `add_missing_columns()` (called by `reverse_etl_cdf_to_kafka` before it produces) adds later-appearing columns with their types. |
| `orchestration/assets/reverse_etl_debezium_sink.py` (new) | Dagster asset `reverse_etl_cdf_jdbc_sink` that registers the connector via the Connect REST API and waits until it is `RUNNING` (section 7). |
| `orchestration/definitions.py` | First imported the new asset and added it to the setup job. Later the reverse-ETL assets and jobs moved out: it now merges `load_defs(...)` of `orchestration/defs/` (section 14.4). |
| `orchestration/assets/reverse_etl_cdf_setup.py` (later changes) | Added `KEY_COLUMN = "rid"` (the identity column, section 4.6): the source table is created with `rid BIGINT GENERATED ALWAYS AS IDENTITY` and the sync's `key_columns` is `[KEY_COLUMN]`. Added `_raw_messages()` and the `kafka_messages_raw` output metadata (first three messages with their embedded schema). `TIMESTAMP` columns use the `ZONED_TIMESTAMP` marker and `_connect_field()` (section 4.3). `reverse_etl_risingwave_setup.py` and `reverse_etl_debezium_sink.py` import `KEY_COLUMN` for the RisingWave primary key and `primary.key.fields`; the RisingWave type map gains `TIMESTAMPTZ`. 2026-10-05: `_read_changes()` lists the columns and formats timestamps with six fractional digits (section 4.3). |
| `orchestration/assets/reverse_etl_reset.py` (new) | Op job `reverse_etl_cdf_reset_job` (section 14.3), built by `build_reset_job(cfg)`. |
| `_with_all_chunks()` in `reverse_etl_cdf_setup.py` (new, 2026-10-07) | `_run_sql()` now fetches every result chunk of a Databricks statement and fails if the rows read differ from `total_row_count` or the result is truncated (section 13). |
| `orchestration/assets/reverse_etl_health.py` (new, 2026-10-07) | The `sink_healthy` asset check on each sync's sink asset, and its job and 5-minute schedule, built by `build_reverse_etl_defs` (section 11). |
| `notebooks/reverse_etl_cdf_to_kafka.py` (new) | PySpark version of the sync for Databricks (section 10.3). Since 2026-10-04 one notebook serves every sync through a `label` widget. 2026-10-05: timestamps formatted with six fractional digits (section 4.3). |
| `databricks/reverse_etl_notebook_sync.json` (new) | The definition of the Databricks job that runs the notebook, with placeholders for the cluster id and notebook path (section 10.6). |
| `orchestration/assets/reverse_etl_notebook_job.py` (new) | The Dagster job `reverse_etl_notebook_sync_job` that triggers the notebook's Databricks job with a `label` (section 10.6), registered in `definitions.py`. |
| `orchestration/assets/reverse_etl_config.py` (new) | `ReverseEtlSyncConfig`: the one place that names a sync (Databricks catalog, schema, source and watermark tables, key column, Kafka topic, connector name, Postgres and RisingWave table names, plus derived values such as the consumer group and envelope schema name). The sync, RisingWave, connector, reset and topic modules read it. It also names the Dagster assets, jobs and group built for the sync, the source table's column DDL, and the reset job's safety allowlist (`reset_name_prefixes`, `reset_schema`). `ReverseEtlSyncConfig.for_name(label, ...)` derives every name as `reverse_etl_<label>_<role>` so two syncs cannot collide. |
| `orchestration/assets/reverse_etl_defs.py` (new) | `build_reverse_etl_defs(cfg)` returns `Definitions` with the four assets, the setup job and the reset job for one sync (plus its own topic asset if `create_topic_asset` is set), and, since 2026-10-07, the sink health check with its job and schedule (section 11). The `ReverseEtlCdfSync` component calls it for each YAML instance (section 14.4). |
| Asset factories (refactor) | In `reverse_etl_cdf_setup.py`, `reverse_etl_risingwave_setup.py`, `reverse_etl_debezium_sink.py` and `reverse_etl_reset.py` the functions take the config as a parameter and the assets and the reset job are built by `build_*` factories. Dependencies between assets use `AssetKey` from the config, so a sync can depend on the shared `kafka_output_topics_setup` without importing it. The reset job's op names start with the sync name (`reverse_etl_cdf_delete_connector`, ...) because Dagster needs unique op names across jobs; the names of the POC's assets and jobs have since changed with the uniform naming (section 14.4). |
| `orchestration/components/reverse_etl_cdf_sync.py`, `orchestration/defs/` (new) | The `ReverseEtlCdfSync` Dagster component and the folder of its YAML instances: `defs/reverse_etl_cdf/` (the POC), `defs/reverse_etl_orders/` (the second sync) and `defs/reverse_etl_avro/` (the Avro trial). `definitions.py` merges `load_defs(...)` of that folder (section 14.4). |
| `build_seed_asset` in `reverse_etl_cdf_setup.py` (new) | The optional `reverse_etl_<label>_seed` asset, the last step of a sync's setup job, running the `seed_statements` from its YAML. It replaced `scripts/reverse_etl_poc_seed.py`, `bin/3_run_reverse_etl_seed.sh` and the script-runner entry "Seed Reverse-ETL POC", which were deleted. |
| `orchestration/assets/kafka_topics_setup.py` (later) | The reverse-ETL topic was removed from `OUTPUT_TOPICS`; `reverse_etl_<label>_topic_setup` creates each sync's topic. |
| `docker-compose.yml` (later) | `dagster-webserver` memory limit raised from `1G` to `1536M` after the webserver restarted itself once during a code-location reload (cause not found; it was not OOM-killed). |
| Avro trial (2026-10-05, section 14.1.1) | `ReverseEtlSyncConfig` and the component gained `encoding` (`json` default, or `avro`) and `schema_registry_url`. `reverse_etl_cdf_setup.py` builds the Avro key and envelope schemas and serializes with `AvroSerializer` (`_avro_schemas`, `_build_avro_message`, `_register_avro_schemas`); `reverse_etl_debezium_sink.py` switches the converters to `io.confluent.connect.avro.AvroConverter`; `reverse_etl_risingwave_setup.py` uses `ENCODE AVRO`, a `VARCHAR` plus generated `<column>_ts` for timestamps, and registers the new schema version before adding a column; `reverse_etl_reset.py` deletes the registry subjects; `reverse_etl_notebook_job.py` sends `encoding` as a job parameter; the notebook has `encoding` and `schema_registry_url` widgets. |
| `Dockerfile.debezium-connect`, `docker/kafka-connect-avro/pom.xml` (new) | A Maven build stage resolves Confluent's `AvroConverter` (7.7.1, checksums verified, jackson jars left out) and copies it into the Connect plugin path. |
| `orchestration/defs/reverse_etl_avro/defs.yaml` (new) | The `avro` sync: the `cdf` data and seed with `encoding: avro`, its own source table, topic, connector and target tables. |
| `databricks/reverse_etl_notebook_sync.json` (later) | Gained the `encoding` job parameter (default `json`). |

Verification of the factory refactor: the constants, generated RisingWave DDL, connector config, topic list and message bytes are identical to before the change, the definitions load with the same POC asset and job names, and a second dummy sync merges into the same `Definitions` with no name collisions. A live reset, setup, seed and sync run after this change gave the expected result in both targets (ids 1 and 2, id 3 deleted, same instants in Postgres and RisingWave). At that point there was no second real sync; two syncs side by side were tested later (sections 10.6, 14.4). Dagster allows only one module-level `Definitions`, so `definitions.py` builds `defs` as one `Definitions.merge(Definitions(...), load_defs(...))` call (later changes: section 14.4).

---

## 6. The `kafka-connect` compose service

Built from `Dockerfile.debezium-connect`; container name `kafka-connect`.

| Setting | Value | Purpose |
|---|---|---|
| Port | `127.0.0.1:8083:8083` | Connect REST API, **localhost only** (the API can create connectors and read their config). |
| `BOOTSTRAP_SERVERS` | `redpanda:9092` | Worker internal topics use the **local** Redpanda. |
| `GROUP_ID` | `debezium-connect` | Connect cluster group. |
| Internal topics | `_connect_configs`, `_connect_offsets`, `_connect_statuses` | Created by Connect on local Redpanda (1 / 25 / 5 partitions). Replication factor 1 because Redpanda is single-node. |
| `KAFKA_HEAP_OPTS` | `-Xms256m -Xmx640m` | Heap bounded below the container limit. |
| Memory limit | `1G` | Consistent with the other services. |
| `CONNECT_CONNECTOR_CLIENT_CONFIG_OVERRIDE_POLICY` | `All` | Lets a connector override its consumer's bootstrap and SASL settings. |
| `CONNECT_CONFIG_PROVIDERS` | `env` | Enables `${env:NAME}` references in connector configs. |
| `CONNECT_CONFIG_PROVIDERS_ENV_CLASS` | `org.apache.kafka.common.config.provider.EnvVarConfigProvider` | The env provider implementation. |
| `CONNECT_CONFIG_PROVIDERS_ENV_PARAM_ALLOWLIST_PATTERN` | `^(KAFKA_OUTPUT_SASL_USERNAME\|KAFKA_OUTPUT_SASL_PASSWORD\|POSTGRES_PASSWORD)$` | Least privilege: a connector config can only read these three env vars. (`$$` in the compose file escapes the `$`.) |
| `KAFKA_OUTPUT_SASL_USERNAME`, `KAFKA_OUTPUT_SASL_PASSWORD` | passed through from the host shell | Names only in the compose file; values come from the environment (devbox loads `.env`). |
| `POSTGRES_PASSWORD` | `${POSTGRES_PASSWORD:-}` | Empty by default (host Postgres is trust-auth for local connections). |
| `extra_hosts` | `host.docker.internal:host-gateway` | Reach the host Postgres, same as the Dagster services. |
| Healthcheck | `curl -f http://localhost:8083/connectors`, `start_period: 60s` | Healthy after about a minute. |
| `depends_on` | `redpanda` (healthy) | Needs the local broker for its internal topics. |

---

## 7. The connector and the Dagster asset

Asset: `reverse_etl_cdf_jdbc_sink` (group `reverse_etl_cdf`), dependencies
`reverse_etl_cdf_topic_setup` and `reverse_etl_cdf_to_kafka`.

Behaviour:

1. Waits for the Connect REST API (`KAFKA_CONNECT_URL`, default `http://kafka-connect:8083`) for up to 120 s.
2. `PUT /connectors/reverse_etl_cdf_sink/config` with the generated config. PUT is idempotent: it creates
   the connector or updates it. A non-2xx response raises with the response text (truncated).
3. Polls `/status` for up to 90 s until the connector **and** its task are `RUNNING`. If anything reports
   `FAILED`, the asset fails with the first 1500 characters of the trace.
4. Records connector name, topic, target table and states as run metadata.

### Connector configuration

| Key | Value | Notes |
|---|---|---|
| `connector.class` | `io.debezium.connector.jdbc.JdbcSinkConnector` | |
| `tasks.max` | `1` (the config's `sink_tasks_max`; a `ReverseEtlCdfDemo` attribute) | One task is enough for a daily load; raise it for a backfill (see section 13, "Single task"). |
| `topics` | `reverse_etl_cdf_topic` | |
| `connection.url` | `HOST_POSTGRES_URL`, default `jdbc:postgresql://host.docker.internal:5432/postgres` | Same default as the existing dbt Postgres sink. |
| `connection.username` | `POSTGRES_USER`, default `postgres` | |
| `connection.password` | `${env:POSTGRES_PASSWORD}` | Resolved inside the Connect container. |
| `insert.mode` | `upsert` | |
| `primary.key.mode` | `record_key` | Key struct supplies the primary key. |
| `primary.key.fields` | `rid` | The surrogate identity column (section 4.6), not the business `id`. |
| `delete.enabled` | `true` | `op = "d"` becomes a `DELETE`. |
| `quote.identifiers` | `true` (since 2026-10-25) | Quotes table and column names so mixed-case source columns (`Company_ID`) keep their case in Postgres. The sink's default is `false`, which folds unquoted names to lowercase. Lowercase syncs are unaffected. |
| `schema.evolution` | `basic` | The sink creates the table (with the primary key) on first use and adds columns if the schema grows. No separate table-creation asset is needed. |
| `collection.name.format` | `reverse_etl_cdf_target` | Target table name. Without it the table would be named after the topic. |
| `key.converter` / `value.converter` | `org.apache.kafka.connect.json.JsonConverter` (default); `io.confluent.connect.avro.AvroConverter` when the sync has `encoding: avro` (section 14.1.1) | |
| `key.converter.schemas.enable` / `value.converter.schemas.enable` | `true` (JSON only) | Schema is read from each message. |
| `key.converter.schema.registry.url` / `value.converter.schema.registry.url` | The sync's `schema_registry_url` (Avro only) | Schemas are read from the registry by the id in each message. |
| `consumer.override.bootstrap.servers` | `KAFKA_OUTPUT_BOOTSTRAP` | Points the consumer at the **external** cluster. |
| `consumer.override.auto.offset.reset` | `earliest` | So messages produced before the connector was created are still consumed. |
| `consumer.override.security.protocol` | `SASL_SSL` | Only set if `KAFKA_OUTPUT_SASL_USERNAME` is set. |
| `consumer.override.sasl.mechanism` | `KAFKA_OUTPUT_SASL_MECHANISM`, default `SCRAM-SHA-512` | |
| `consumer.override.sasl.jaas.config` | `ScramLoginModule` (or `PlainLoginModule` when the mechanism is `PLAIN`) with `username="${env:KAFKA_OUTPUT_SASL_USERNAME}" password="${env:KAFKA_OUTPUT_SASL_PASSWORD}"` | The credentials are references, not values. |

The consumer group is `connect-reverse_etl_cdf_sink`. Once registered, nothing in the asset watches the connector;
the `sink_healthy` check on this asset does (section 11).

---

## 8. Security and compliance notes

- **No secrets in config.** SASL and Postgres credentials are `${env:...}` references; the stored connector
  config and `GET /connectors/<name>/config` show the references, not the values. No credentials are written to
  any file in the repo.
- **Env var allowlist.** The Connect worker's env provider can only resolve the three variables listed in
  section 6.
- **REST API bound to localhost.** The Connect API can create connectors and so is not exposed on the network.
- **Supply chain.** The JDBC plugin is downloaded from Maven Central and pinned by sha512
  (`b0596cc6...2600b95`). The pin was compared against Maven Central's published `.sha512` and matched, and the
  Docker build re-verifies it (`sha512sum -c`). A mismatch fails the build.
- **Notebook credentials.** The Databricks notebook reads the Kafka credentials from a Databricks secret scope
  (`rw_poc`), never from the notebook text. The values are copied from the shell environment straight into the
  scope (section 10.3), so they are not printed or typed into a command line.
- **Registry (Avro syncs).** The `avro` sync registers its schemas in the shared staging Apicurio, which allows
  anonymous read and write and is used by other teams. The subjects are unqualified `reverse_etl_<label>_topic-key` /
  `-value`; the reset job deletes only those, and the schemas carry column names and types, never row data.
- **Data minimisation.** The POC table holds synthetic sandbox rows in `de_dev.sr_poc_external`, not real E&A
  or customer data.
- **Environments.** This is a local/staging POC. Nothing here targets production infrastructure; any move
  beyond this needs the normal change-management reference.

---

## 9. How it was verified

### 9.1 Build-time

- `python3 -m py_compile` on all changed Python files.
- `docker compose config -q` (compose file valid).
- `docker compose build kafka-connect`: the in-build checksum check printed `OK`.

### 9.2 Worker smoke test (local Redpanda + `kafka-connect`)

- Container reached `healthy`.
- `GET /connector-plugins` listed `io.debezium.connector.jdbc.JdbcSinkConnector` (sink, 3.7.0.Final).
- Worker log showed the config-provider, allowlist and override-policy settings applied; no errors.
- `_connect_configs`, `_connect_offsets`, `_connect_statuses` created on local Redpanda.

### 9.3 End-to-end connector test with no external systems

Used a throwaway `postgres:17-alpine` container (trust auth) on the compose network and a local Redpanda topic,
with the **exact config the asset generates** (only topic, table name and Kafka bootstrap changed for the test):

1. Generated three insert events with the real `_to_debezium_events()` + `_build_connect_json_message()`, produced
   them with `rpk`, registered the connector. Result: connector and task `RUNNING`; table auto-created as
   `id bigint not null` (primary key at that time; the key is now `rid`, section 4.6), `value text`,
   `updated_at text` (since changed to a timestamp, section 4.3); three rows present. This also proved that
   `${env:POSTGRES_PASSWORD}` resolves when the variable is empty.
2. Produced an update (id 2 -> `two-v2`) and a delete (id 3). Result: id 2 updated, id 3 removed.
3. Cleaned up afterwards: connector deleted, test topic deleted, scratch Postgres removed, containers stopped.

### 9.4 Live run

The first live run (2026-10-02) ran the seed script and then the Dagster job; it exercised the external SASL_SSL
cluster, which the local tests could not. Later live verification is recorded where each feature is described:
the `rid` key (4.6), schema evolution (10.1), the notebook (10.3), column drops and type changes (10.4), and
the reset job (14.3).

---

## 10. How to run the demo

### One-time

1. Start the script runner from a **devbox shell** so the environment is loaded: `./bin/0_script_runner.sh`
   (port 4001). The shell must export `KAFKA_OUTPUT_SASL_USERNAME` and `KAFKA_OUTPUT_SASL_PASSWORD`, because
   compose passes them to the Connect container, and it starts host Postgres.
2. Script runner: **Start Services** (`1_up.sh`). Tick **Offline** if on VPN; this skips the rebuild and reuses
   the locally built images, including `risingwave-test-kafka-connect`. Wait about a minute for `kafka-connect`
   to be healthy (`docker compose ps kafka-connect`).
3. Dagster (http://localhost:3000), Jobs, `reverse_etl_cdf_setup_job`, Launch. This creates the Databricks
   source and watermark tables, creates the topic, runs a first sync (empty at this point, so it only records the
   table version as the watermark), creates the RisingWave table, registers and starts the connector, and last runs
   the seed asset `reverse_etl_cdf_seed` (insert, update, delete in Databricks; the rows are not synced yet).
4. Dagster: materialize `reverse_etl_cdf_to_kafka` (or run the notebook, section 10.3) to sync the seed rows.

### Every time after

1. Change the Databricks table (insert / update / delete).
2. Materialize **only** `reverse_etl_cdf_to_kafka` in Dagster (or run the notebook, section 10.3, or the Dagster job
   that triggers it, section 10.6; use one trigger per change, since they share a watermark). The connector is already running and consumes the new
   messages continuously, so the whole job does not need to run again.

The Databricks -> Kafka step is manual. The only thing that runs on a schedule for this pipeline is the sink
health check (section 11); the other existing schedules and sensor are for dbt and ML.

### Starting a new demo from a known state

Run, in this order:

1. Dagster: `reverse_etl_cdf_reset_job` (tears everything down, section 14.3).
2. Dagster: `reverse_etl_cdf_setup_job` (recreates the Databricks tables with the original columns, the topic,
   the RisingWave table and the connector). Its first sync runs against the empty source table, finds no
   changes, and only records the current table version as the watermark. Its last step, `reverse_etl_cdf_seed`,
   writes the demo rows to Databricks.
3. Dagster: materialize `reverse_etl_cdf_to_kafka`.

The schema is then always `rid`, `id`, `value`, `updated_at`, whatever columns earlier demos added. The Postgres
table `reverse_etl_cdf_target` does **not** exist after steps 1 and 2: the sink creates it when it receives the
first message, so it appears after step 3. A database client that still lists it is showing a cached tree
(refresh it); querying it before step 3 fails with "relation does not exist", which is expected.

### Seeing the Kafka messages

In Dagster, open the latest materialization of `reverse_etl_cdf_to_kafka` (Assets, Events tab, or the run's
log). Its metadata has `kafka_messages` (payloads of up to 50 messages) and `kafka_messages_raw` (the first
three messages exactly as sent, with the embedded `schema` listing the table's columns and types, and the
`payload`). `kafka_messages_raw` is empty on a run with no changes. For an Avro sync `kafka_messages` shows the same payloads and
`kafka_messages_raw` shows each message as hex (`key_hex`, `value_hex`): the zero byte, the 4-byte schema id and the
Avro payload.

### Checking results

```bash
# Connector and task state
curl -s localhost:8083/connectors/reverse_etl_cdf_sink/status

# Rows in the target
psql -h localhost -U postgres -d postgres -c "select * from reverse_etl_cdf_target order by rid"
```

### Images needed (VPN note)

No new pulls are needed once the image is built. A rebuild (`docker compose build kafka-connect` or
`up --build`) pulls `quay.io/debezium/connect:3.7.0.Final` and `maven:3.9-eclipse-temurin-17` (the stage that
resolves the Avro converter from Confluent's Maven repository) and downloads the JDBC plugin from Maven Central,
so do it off VPN.

### 10.1 Schema evolution demo (add a column in Databricks)

Because the message schema is derived from the table's current columns on every sync (section 4.3), a column
added in Databricks appears in Postgres without touching any code or connector config.

**Before you start:** the asset code changed, so make Dagster pick it up (Deployment, then Reload definitions in
the UI, or `docker compose restart dagster-webserver dagster-daemon`). The Debezium connector itself needs no
restart or change.

**Steps** (Databricks SQL editor or UI, then Dagster, then `psql`):

```sql
-- 1. Databricks: add a column (additive change, supported by Change Data Feed)
ALTER TABLE de_dev.sr_poc_external.reverse_etl_cdf_source ADD COLUMN region STRING;

-- 2. Databricks: write a row that uses it (explicit column list)
INSERT INTO de_dev.sr_poc_external.reverse_etl_cdf_source (id, value, updated_at, region)
VALUES (10, 'evolved', current_timestamp(), 'eu');
```

3. Dagster: materialize `reverse_etl_cdf_to_kafka`.
4. Postgres:

```bash
psql -h localhost -U postgres -d postgres -c '\d reverse_etl_cdf_target' \
     -c 'select * from reverse_etl_cdf_target order by rid'
```

Expected: a new `region text` column; rows that existed before show `NULL` in it; the new row shows `eu`.
Other column types work the same way: a `DOUBLE`, `INT` or `BOOLEAN` column becomes `double precision`,
`integer` or `boolean`, in both Postgres and RisingWave.

**Cautions**
- The `ALTER TABLE` changes your sandbox table permanently. Dropping a column or changing its type later is a
  *non-additive* change: Databricks refuses it until an opt-in is enabled, a change feed read that spans it fails,
  and the targets do not follow it. What was tested is in section 10.4. Treat the new column as permanent, or use
  the reset and setup jobs to start over.
- **Running the notebook instead of the asset?** It cannot reach RisingWave, so run
  `ALTER TABLE reverse_etl_cdf_target ADD COLUMN <name> <type>` there first (section 10.3).
- The seed statements (in `defs.yaml`) use explicit column lists, so they keep working after the `ALTER`.
- **The RisingWave table picks the column up too, with the matching type.** Before producing events,
  `reverse_etl_cdf_to_kafka` calls `add_missing_columns()` (in `reverse_etl_risingwave_setup.py`), which compares
  the live Databricks columns with `reverse_etl_cdf_target` and runs `ALTER TABLE ... ADD COLUMN <name>
  <type>` for each one the table lacks (type mapping in section 4.3). It does nothing if the table doesn't exist
  yet. Check with `psql -h localhost -p 4566 -U root -d dev -c "describe reverse_etl_cdf_target"`; the run's
  Dagster metadata also lists `risingwave_columns_added`.
  - **Typed, as in Postgres.** RisingWave reads the same typed, schema-embedded messages as the sink, so a
    `DOUBLE` column is `double precision` in both. (Before the single-topic change it had to be `VARCHAR`,
    because the old schemaless topic carried values as strings.)
  - **It must happen before the events are produced.** RisingWave fills a column only from messages it reads
    after the column exists; a row ingested earlier keeps `NULL` even if its message carried a value. That is
    why the sync runs inside `reverse_etl_cdf_to_kafka`, ahead of the produce step, so the everyday "materialize
    just that asset" flow stays correct.
  - **Coupling.** When there are events to send, the asset now needs RisingWave reachable (errors propagate
    rather than being swallowed). Without RisingWave, Postgres would not be updated either.

**What was verified**
- Locally, with the real message builder and a real connector, against a scratch Postgres: rows with three
  columns, then rows with four extra columns (`string`, `double`, `int`, `boolean`). The sink issued the
  `ALTER TABLE` itself, created `text`, `double precision`, `integer` and `boolean` columns, left earlier rows
  `NULL`, applied a delete from the same batch, and the connector stayed `RUNNING`.
- Live, read-only: `_get_row_fields()` run in the Dagster container returns the table's three columns with the
  expected types.
- RisingWave, on the local instance with a throwaway Kafka-connector table (`FORMAT DEBEZIUM ENCODE JSON`):
  messages carrying fields the table has no column for are ingested normally (the extra fields are ignored);
  `ALTER TABLE ... ADD COLUMN` works on such a table; messages read after the `ALTER` fill the new column while
  already-ingested rows keep `NULL`; deletes still apply. `add_missing_columns()` itself was run from the
  Dagster container against a throwaway table: it added the missing columns, was a no-op on a second call and on
  a missing table, and handled a column name needing quotes (`my col`).
- Single-topic consolidation, local only (throwaway RisingWave tables and a local Redpanda topic; the real
  RisingWave table and connector were not touched):
  - RisingWave's `FORMAT DEBEZIUM ENCODE JSON` parsed the schema-embedded messages: inserts, an update and a
    delete applied; typed `DOUBLE PRECISION`, `INT` and `BOOLEAN` columns filled from the payload.
  - From the Dagster container, with the production `_produce_to_kafka()` pointed at the local topic: the table
    created by `_create_table_sql()` had `double precision` / `integer` / `boolean` columns and
    `add_missing_columns()` found nothing to add (no race); after two new source columns appeared,
    `add_missing_columns()` added `country varchar` and `weight double precision` before the next produce, the new
    values arrived typed, an update upserted, and a delete removed the row.
  - Live migration (2026-10-03, local stack): Dagster definitions reloaded, the real
    `reverse_etl_cdf_target` dropped (nothing depended on it) and recreated by materializing
    `reverse_etl_cdf_risingwave_target` (run succeeded). The new table reads `reverse_etl_cdf_topic`, was
    created with `region` from the start, and its four rows (ids 1, 2, 10, 11, including `region` = `eu` / `us` on
    10 and 11) matched the Postgres table exactly. The Debezium connector stayed `RUNNING` throughout.
  - Live new-column test on the single topic (2026-10-03): in Databricks, `ALTER TABLE ... ADD COLUMN country
    STRING`, a `MERGE` of ids 20 (`GR`) and 21 (`DE`), and an `UPDATE` of id 10 to `FR`; then `reverse_etl_cdf_to_kafka`
    was materialized. The run read the change feed across the `ALTER`, logged `Added column(s) to the RisingWave
    table: ['country']` *before* producing, and produced 3 events (2 creates, 1 update). Result: `country` appeared
    as `text` in Postgres and `character varying` in RisingWave; ids 20, 21 and 10 carried `GR`, `DE` and `FR` in
    both tables; every older row had `NULL`; the connector stayed `RUNNING`. This was a `STRING` column; typed
    (`DOUBLE` / `INT` / `BOOLEAN`) columns were verified locally only.
- **Live, end to end (2026-10-02):** `ALTER TABLE ... ADD COLUMN region STRING` and an insert of ids 10 and 11
  (`evolved-eu`, `evolved-us`) were run in Databricks, then `reverse_etl_cdf_to_kafka` was materialized. Postgres
  got the new `region` column with `eu` / `us` on those rows, so Change Data Feed carried the added column
  through as the Databricks documentation says (an additive change; batch reads use the latest table schema).
  `add_missing_columns()` then added `region` to the RisingWave table (logged as `Added column(s) to the
  RisingWave table: ['region']`), and after the fix-up below the RisingWave rows showed the values as well.

**Gotcha seen during the live run: rows ingested before the column exists stay `NULL` in RisingWave.**
The first sync of ids 10 and 11 ran on an earlier code version that had the Postgres schema logic but not
`add_missing_columns()`. RisingWave ingested those two rows (07:20) while its table had no `region` column, and
it does not re-read old messages for a column added later (RisingWave `_rw_timestamp` showed 07:20 for ids 10/11;
the column was added by a later run at 07:29). Postgres was unaffected because the sink adds columns itself. With
the current code this cannot happen for a *new* column, because the RisingWave column is added before the events
carrying it are produced. To repair rows that were ingested too early, make a real change to them so fresh events
are produced, then materialize `reverse_etl_cdf_to_kafka`:

```sql
UPDATE de_dev.sr_poc_external.reverse_etl_cdf_source
SET region = region, updated_at = current_timestamp()
WHERE id IN (10, 11);
```

Alternatively, rebuild the RisingWave table, which fills every row from the topic (section 10.4).
`updated_at` is changed on purpose: an update that changes nothing may not produce a change event. The same
situation would arise if a recreated table were created with fewer columns than the topic carries: with
`scan.startup.mode = 'earliest'` it starts re-reading the topic immediately, so a column added a moment later
misses the messages already read. The asset therefore creates the table with all current columns up front
(section 10.2), which avoids this.

### 10.2 Migrating an existing RisingWave table to the single topic

A RisingWave table's Kafka topic is fixed when the table is created, so a `reverse_etl_cdf_target` created
before the consolidation still reads the retired schemaless topic and will no longer receive new events. To
move it:

1. Reload Dagster's definitions (or restart the Dagster containers) so the new asset code is loaded.
2. Drop the table: `psql -h localhost -p 4566 -U root -d dev -c "DROP TABLE reverse_etl_cdf_target"`.
3. Materialize `reverse_etl_cdf_risingwave_target` (or run `reverse_etl_cdf_setup_job`). It recreates the table
   from the live Databricks columns, with real types, reading the topic from the beginning.

Notes:
- The Debezium connector and the Postgres table are unaffected: they already read that topic.
- RisingWave rebuilds its state from that topic's contents, which is also exactly where Postgres' contents came
  from, so the two stay consistent. Anything that only ever existed on the retired topic does not reappear.
- The retired topic `rw_poc_reverse_etl_cdf_out` is left in place on the staging cluster, unused; it is no longer
  produced to or created by anything.
- Create the table with all columns up front (the asset now does) rather than adding columns after it starts
  reading, for the reason given in section 10.1.
- The same drop-and-recreate is the repair for rows left `NULL` by a column added late (section 10.4).

### 10.3 Running the sync as a Databricks notebook

`notebooks/reverse_etl_cdf_to_kafka.py` is a PySpark version of `reverse_etl_cdf_to_kafka`, in Databricks
source format. It reads the change feed since the watermark, builds the same Debezium-style events and Connect
JSON messages with the embedded schema (or Avro with the schema in the registry, when its `encoding` widget is
`avro`), writes them with Spark's Kafka writer, and advances the watermark. A
local test showed the events and message bytes equal the Dagster asset's for inserts, updates and deletes.

Verified live on 2026-10-03: an insert with a new `country` value (row 13) went Databricks -> notebook -> Kafka
-> Postgres and RisingWave, the watermark moved from version 8 to 9, and timestamps matched the Dagster format.
Verified again on 2026-10-04 with the renamed objects: a `country STRING` column added in Databricks and set on one
row, `ALTER TABLE reverse_etl_cdf_target ADD COLUMN country VARCHAR` run by hand in RisingWave first, then the
notebook. Postgres added `country text` itself, both targets showed `GR` on that row and NULL on the other, the
connector stayed `RUNNING`, and the watermark (5) equalled the table version.

**Where it runs.** Import it into workspace `adb-1608121643336927` (the one the pipeline uses; Unity Catalog
`de_dev.sr_poc_external` is readable there) and attach a **classic cluster**:
- **Serverless compute cannot resolve the staging Kafka hostname** (`gaierror: Name or service not known`,
  and `No resolvable bootstrap urls` from the Kafka client), in either workspace.
- **The `databri-pltf-stg` workspace (`adb-2241475393894655`) was only tried on serverless**, where it failed
  the same way: no DNS for Kafka, and HTTP 403 `AuthorizationFailure` from the `de_dev` storage account (probably
  because its firewall does not allow serverless). Whether a classic cluster there works was not tested. Its copy of the notebook was updated to the label-driven version on 2026-10-04 and again on 2026-10-07 (with the Avro option); a check on 2026-10-07 found the copy identical to the repo file (no diagnostic cell left in it). It has not been run there.

**Setup.**
1. Import the notebook (UI: Create, Import, or `databricks workspace import ... --format SOURCE --language PYTHON`).
2. Create the secret scope `rw_poc` in that workspace, with the Kafka credentials copied from your shell
   environment so the values never appear on screen or in a command line:
   ```bash
   databricks --profile personal secrets create-scope rw_poc
   printenv KAFKA_OUTPUT_SASL_USERNAME | tr -d '\n' | databricks --profile personal secrets put-secret rw_poc kafka_output_username
   printenv KAFKA_OUTPUT_SASL_PASSWORD | tr -d '\n' | databricks --profile personal secrets put-secret rw_poc kafka_output_password
   ```
   (`tr -d '\n'` matters: a trailing newline would be stored in the value.)
3. Run it: Run all. The `label` widget picks the sync (`cdf` by default, `orders`, or `avro`): the source and watermark
   tables, the sync name and the topic are derived from it as `reverse_etl_<label>_<role>`, the same rule as
   `ReverseEtlSyncConfig.for_name`. The other widgets (catalog, schema, bootstrap, secret names, optional
   `backfill_from_version`) keep their defaults; four optional widgets (`source_table`, `state_table`,
   `sync_name`, `kafka_topic`) are empty by default and override a derived name only if a sync's `defs.yaml` does.
   An empty label fails with a clear error. As Databricks job parameters: `label` and `encoding` (section 10.6).

**Differences from the Dagster asset.**
- It does **not** add new columns to the RisingWave table (a notebook cannot reach the local RisingWave). After
  adding a Databricks column, run `ALTER TABLE reverse_etl_cdf_target ADD COLUMN <name> <type>` in
  RisingWave *before* the notebook, or RisingWave leaves the column `NULL` for the new rows. For an Avro sync do
  not do that by hand: RisingWave rejects a column the registry schema does not have yet, so use the Dagster job
  in section 10.6, which registers the new schema version first (section 14.1.1).
- The source and state tables must exist (`reverse_etl_cdf_table_setup`); the notebook does not create them.
- A failed Kafka write raises before the watermark moves, so the next run re-sends (the sink and RisingWave
  upsert by key, so replays are harmless). The Dagster asset advances the watermark even if a delivery failed.
- **Do not run both for the same change:** they share one watermark (`sync_name`) and one topic.
- **To trigger it from Dagster, for any sync, and have the RisingWave columns added first, use the job in section 10.6.**

### 10.4 Dropping a column or changing a type (tested)

Tested on 2026-10-03 in two steps. The Databricks behaviour (the tables below) was tested on throwaway tables in
`de_dev.sr_poc_external` with Change Data Feed enabled, dropped afterwards. The effect on the pipeline was then
tested live on the demo table, which was restored with the reset and setup jobs.

| Operation | Result |
|---|---|
| `DROP COLUMN` on a plain table | Refused: `DELTA_UNSUPPORTED_DROP_COLUMN`; column mapping (`delta.columnMapping.mode = 'name'`) must be enabled first |
| Enable column mapping, then `DROP COLUMN` | Works (two separate table versions) |
| `INT` to `BIGINT` without type widening | Refused: `DELTA_UNSUPPORTED_ALTER_TABLE_CHANGE_COL_OP` |
| `STRING` to `INT` | Refused, even with type widening |
| Enable type widening (`delta.enableTypeWidening`), then `INT` to `BIGINT` | Works; values beyond the old `INT` range can then be inserted |

**Change feed reads across the change.** For a drop at version D:

| `table_changes()` range | Result |
|---|---|
| Ends before D | Works; the dropped column is still returned with its old values |
| Starts before D and spans it | **Fails**: `DELTA_CHANGE_DATA_FEED_INCOMPATIBLE_SCHEMA_CHANGE` |
| Starts at D or later | Works; the column is gone |

A type change behaves the same way (a read spanning it fails with the same error). The information schema
then reports the widened type (`LONG` for `BIGINT`), which `_CONNECT_TYPE_BY_DATABRICKS_TYPE` already maps to
`int64`.

**What this means for the sync.** The sync reads from `last_commit_version + 1`, and the watermark only advances
when a sync reads data rows. Enabling column mapping or type widening is a table commit with no data, so it
does not move the watermark, and the drop or retype that follows is then still ahead of the next read's
starting version. Confirmed on a scratch table: with the watermark at version 1, a read starting at version 2
(the no-data upgrade commit, before a drop at 3) fails with `DELTA_CHANGE_DATA_FEED_INCOMPATIBLE_DATA_SCHEMA`,
while a read starting at the drop (3) works. If the sync fails this way it fails on every run until the
watermark is moved to the change's version, which skips any earlier unsynced changes. Safe order: **enable
column mapping / type widening, make one data change, sync (the watermark now passes the upgrade), make the
schema change, sync again.**

**Live run on the demo table (2026-10-03), using that order.** Column mapping was enabled and a row inserted,
then synced; then `region` was dropped, a row inserted and another updated, then synced. The sync succeeded and
the connector stayed healthy. The targets kept the column and disagreed afterwards:

| Row | Databricks | Postgres `region` | RisingWave `region` |
|---|---|---|---|
| Written before the drop (id 16) | column gone | `eu` | `eu` |
| Updated after the drop (id 15) | column gone | `eu` (stale; the upsert did not write the missing field) | `NULL` (the upsert replaced the row) |
| Inserted after the drop (id 17) | column gone | `NULL` | `NULL` |

The same run for a type change: `score INT` was added and synced (Postgres `integer`, RisingWave `integer`),
then type widening enabled, a row synced, `score` widened to `BIGINT`, and a row with `score = 9999999999`
inserted. The Dagster sync reported success, but:
- **Postgres:** the sink's insert failed because the value did not fit the `integer` column. The connector
  reported `RUNNING` while its **task was `FAILED`**, and no later message was applied. The connector state alone
  looks healthy; check `tasks[].state` in `GET /connectors/<name>/status`.
- **RisingWave:** the row arrived with `score = NULL`, silently (no error).
- **Recovery for Postgres:** `ALTER TABLE reverse_etl_cdf_target ALTER COLUMN score TYPE bigint`, then
  `POST /connectors/reverse_etl_cdf_sink/tasks/0/restart`; the task resumed from its offset and the row
  appeared with the right value.
- **RisingWave cannot be repaired in place** (no column type change): the table must be recreated, in practice
  with the reset job and then setup, which also restores the original schema and removes the column-mapping
  and type-widening upgrades from the demo table.

**Update (2026-10-17): the zero-DBU sync now self-heals.** The `oss_spark` reader pins its read to the
watermark's end version and, on `DELTA_CHANGE_DATA_FEED_INCOMPATIBLE_SCHEMA_CHANGE` (or the `_DATA_SCHEMA`
variant), **bisects the range and concatenates the segments** — a single-version range always starts at its own
schema, so the recursion terminates. Verified live on the delta source (after a reset, an add *and* a drop both
committed before one sync): the read split `[1,6]` → `[1,3]` + `[4,6]`; `[4,6]` failed too — **a drop at the
range's end boundary counts, so even the split the error message itself suggests needs one more level** — and
the reader split it again into `[4,5]` + `[6,6]`, produced the seed events plus the add-cycle's update, and
advanced the watermark correctly. The warehouse path (`table_changes()`, the notebook) does *not* bisect and
still needs the safe order above. The watermark note's "fails on every run" also no longer applies to
`oss_spark`: a no-data commit behind the read range is passed on the next sync, which reads it as an empty
range and moves the watermark to the table's current version. **Renames** (also live, 2026-10-17, now
data-preserving): `RENAME COLUMN description TO title` on the delta source committed fine (column mapping) and
emitted no change-feed rows — but the sync now tells a rename from a drop by each column's
`delta.columnMapping.id`, which survives the rename while the name changes (the ids come from the delta log's
newest `metaData` action; the state table's `last_schema` records them alongside the names). RisingWave, which
has no `RENAME COLUMN` in v3.1, gets an `ADD COLUMN` + `UPDATE` copy from the old column + a drop of the old
name. Postgres gets a native `RENAME COLUMN` — or, when the sink's own schema evolution already created the new
column (empty) while the rename was pending, a copy of the data across and a drop of the old column, mirroring
the RisingWave dance and likewise leaving the new column last (the evolution appends) — and the sync **restarts
the sink connector's task** immediately after either path: the
sink's in-memory schema cache still held the old name, and the next message would fail the task exactly like
the manual-drop incident above; restarted from its committed offsets, the task rebuilds the cache from the real
table and keeps writing (verified: an update right after the rename landed on both targets, task RUNNING
throughout). One registry subtlety bit twice before it was fixed: RisingWave rebinds the **whole table**
against the registry's latest schema on every `ADD COLUMN` and rejects the statement while *any* table column
is missing from it — so every registration (the rename's and the add path's) now keeps the columns the targets
still have. Registering only the new name failed with `Column "title" is defined in SQL but not found in the
source`, and — when a rename was pending while an add was produced — with the failure on the *old* name,
`Column "description" is defined in SQL but not found in the source` (verified live, both). A rename's target
data therefore survives; the `source_columns`/seed must still be renamed with it in the sync's `defs.yaml`, or
the change ops reference a dead column.

**Why the targets keep a dropped column.** This is the Debezium JDBC sink's design, not a bug. Its only schema
operation is `ALTER TABLE ... ADD COLUMN` (`schema.evolution=basic`; the only other value, `none`, does nothing),
because dropping or retyping destroys data. It also could not tell that a drop happened: it receives records, not
DDL events, and the message schema describes the shape of that one record, which after a drop simply lacks the
field (our schema was correct: it is built from the live columns). Debezium source connectors publish DDL
changes on a separate schema-change topic, which the JDBC sink does not read and this pipeline does not
produce. RisingWave is not a Debezium component: it ignores fields it does not know, and our code only adds
missing columns (`add_missing_columns()`).

**Repairing rows that have `NULL` after a late column add.** `ALTER TABLE ... ADD COLUMN` in RisingWave fills the
column only from messages read afterwards, so rows already ingested stay `NULL`. Either update those rows in
Databricks (new change events carry the value) or rebuild the table: `DROP TABLE reverse_etl_cdf_target`,
then materialize `reverse_etl_cdf_risingwave_target`. It recreates the table with all live columns and re-reads
the topic from the start, so every row is filled. Verified live on 2026-10-03 (rows 10 and 11 had `region`
only in Postgres; after the rebuild both targets matched). The drop does not cascade, so it fails if anything
depends on the table; during the rebuild the table is briefly empty or partial.

### 10.5 Adding another sync

The second sync, `orders`, was added this way (see 14.4 for the names it gets):

1. Create `orchestration/defs/reverse_etl_<label>/defs.yaml` with a `ReverseEtlCdfDemo` instance: `name` (the
   label), `catalog`, `schema_name` (a scratch schema), `source_columns` (optional: only needed if the setup
   creates the table; leave it unset for an existing table, see step 2 of [REVERSE_ETL_VIEW_COPY.md](REVERSE_ETL_VIEW_COPY.md)), and optional `seed_statements` (SQL using `{source_table}`). Add `encoding: avro` for Avro messages
   (default `json`; section 14.1.1).
2. Reload the Dagster code location (no restart needed; the containers mount `./orchestration`). The group
   `reverse_etl_<label>`, its assets and `reverse_etl_<label>_setup_job` / `_reset_job` appear.
3. Run `reverse_etl_<label>_setup_job`: it creates the Databricks tables (with `rid` and CDF), the topic, the
   RisingWave table and the connector, and seeds if statements are given.
4. Materialize `reverse_etl_<label>_to_kafka`.

To start over, run `reverse_etl_<label>_reset_job`, then the setup job. To remove a sync, run its reset job first,
then delete its folder; deleting the folder alone leaves the objects behind. One notebook serves every
sync: set its `label` widget (section 10.3). Verified for `orders` on 2026-10-04 (below).
For a real, existing table: the setup only creates a table that does not exist, and the table needs a `rid`
identity column from creation (section 13). `source_columns` is optional (since 2026-10-25): leave it unset and the setup only
checks that the table exists, failing if it does not instead of creating it. A table made by hand also needs
`MANAGE` granted to the service principal or the reset job's drop is refused
([REVERSE_ETL_VIEW_COPY.md](REVERSE_ETL_VIEW_COPY.md)).

### 10.6 Triggering the notebook from Dagster, for any sync

Built and verified on 2026-10-04. Two pieces:

1. **A Databricks job** `reverse_etl_notebook_sync` in the DEV workspace (job id `511656297933301`). It was first
   created by hand with the CLI; its definition is now in git as `databricks/reverse_etl_notebook_sync.json`
   (the job itself still lives only in the workspace). One notebook task on the author's cluster
   `1003-042638-xe69ne7b`, job parameters `label` (default `cdf`) and `encoding` (default `json`, added 2026-10-05 for the Avro trial), `max_concurrent_runs = 1` (two concurrent
   runs would race on one watermark). It runs as its owner, the author. To recreate it, put your cluster id and
   notebook path in the two `<...>` placeholders of that file, then:
   ```bash
   databricks --profile personal jobs create --json @databricks/reverse_etl_notebook_sync.json
   ```
   The file was written from the live job's settings (`databricks jobs get`) and checked to be valid JSON; it was
   not used to create a job, so running it is untested. A newly created job has a new job id; the Dagster job finds
   it by name.
   The service principal Dagster uses (`DATABRICKS_AZURE_CLIENT_ID`) was granted **Can Manage Run on this job
   only** (`databricks permissions update jobs <job id> --json '{"access_control_list": [{"service_principal_name":
   "<client id>", "permission_level": "CAN_MANAGE_RUN"}]}'`), so it can trigger the job but not edit it.
2. **A Dagster job** `reverse_etl_notebook_sync_job` (`orchestration/assets/reverse_etl_notebook_job.py`) with one run
   config value, `label` (default `cdf`, the POC; set `orders` or `avro` for the others). It first adds any column the source table has and the RisingWave table lacks (the same
   `add_missing_columns()` the Dagster asset uses), then finds the Databricks job by name, starts it with `run-now`
   and `job_parameters = {"label": <label>, "encoding": <the sync's encoding>}`, waits, and reports the run id, result, run URL and
   `risingwave_columns_added` as metadata; a failed run fails the op with the Databricks state message. It finds the
   sync's names by reading the `defs.yaml` whose `name` equals the label (so overrides in it are honoured), and
   fails with the list of known labels if there is none. Launchpad config:
   ```yaml
   ops:
     reverse_etl_trigger_notebook_sync:
       config:
         label: orders
         # add_risingwave_columns: true   (default; false skips the RisingWave step)
   ```
   The label must be lowercase letters, digits and underscores starting with a letter (it becomes part of table and
   topic names); anything else is rejected before any call is made.

Notes and limits:
- **It runs as the job owner, on the job's cluster.** A `run-now` executes as the job's `run_as` identity, not the
  caller, so the author's cluster and the author's access to the secret scope `rw_poc` apply even though the
  service principal triggered it. The service principal cannot use that single-user cluster itself, and has no
  read access to the secret scope. If the owner's access changes or the cluster is deleted, the job breaks. A
  terminated cluster is started by the run.
- **One trigger per change.** The notebook, this job and the Dagster asset `reverse_etl_<label>_to_kafka` share the
  sync's watermark.
- **RisingWave columns are added by this job, not by the notebook.** The RisingWave step needs the Dagster
  container to reach RisingWave, like the asset. Running the notebook on its own still needs the manual `ALTER`
  (section 10.3), except for an Avro sync, where this job is the only safe way (section 14.1.1).
- **Verified:** with `label = orders`, after changing one orders row, the Dagster job succeeded, the Databricks run
  showed the job parameter `label = orders` and ran as its owner, the change appeared in Postgres and RisingWave, the
  orders watermark equalled the table version, and the POC tables and watermark were untouched. A second run added a `status STRING` column in
  Databricks and set it on one row, without any manual `ALTER` in RisingWave: the job logged `Added column(s) to
  RisingWave table reverse_etl_orders_target: ['status']` before the run, and both targets then showed `status`
  with `shipped` on that row (Postgres added `status text` itself). The `cdf` label was run the same
  way (a `priority STRING` column added in Databricks and set on one row): the job added `priority` to
  `reverse_etl_cdf_target` first, both targets showed `high` on that row, the connector stayed `RUNNING`, the cdf
  watermark equalled the table version, and the orders table and watermark were untouched. Not tested: a failed
  run, an invalid label (the label pattern was only checked offline), `add_risingwave_columns: false`, and the job
  on a cluster other than the author's.

---

## 11. Operating notes

- **Which asset to run when.** After any change to the Databricks table, materialize **only**
  `reverse_etl_cdf_to_kafka`: it reads the change feed since its watermark, adds any new column to the
  RisingWave table, and produces the events; the connector and the RisingWave table pick them up within
  seconds. Nothing is scheduled except the sink health check (below), so the sync only runs when triggered. The other assets in
  `reverse_etl_cdf_setup_job` are one-time setup (plus `reverse_etl_cdf_table_setup`, `reverse_etl_cdf_topic_setup`
  and the demo seed `reverse_etl_cdf_seed`, which do not move data either):
  - `reverse_etl_cdf_risingwave_target` creates the RisingWave table that reads the topic. Run it again only
    after dropping that table or changing its topic.
  - `reverse_etl_cdf_jdbc_sink` registers the connector with Kafka Connect, which then runs it on its own.
    Run it again only if Connect loses its state (for example its local Redpanda volume is wiped) or the
    connector configuration changes.
  Neither moves data; both sit after the sync in the job only for ordering.
- **Where the sync runs.** `reverse_etl_cdf_to_kafka` runs as Python in the Dagster container. Databricks is used
  only through the Statement Execution API (SQL, authenticated with the service principal) to read the change
  feed, the watermark table and `information_schema`; the grouping into events, the RisingWave column sync and
  the Kafka produce all happen in the container, which therefore needs a network path to the Kafka cluster (VPN
  today). A PySpark notebook that does the same work exists and was verified live (section 10.3); it is an
  alternative trigger, not a replacement, and the Dagster asset remains the default.
- **Sink health check (added 2026-10-07).** Kafka Connect shows a connector as RUNNING even when its task has
  FAILED, and does not restart the task, so Postgres can fall behind with every Dagster run green. That happened
  after a one-off DNS failure (`No resolvable bootstrap urls`) and went unnoticed. Each sync now has an asset
  check `sink_healthy` on its `..._jdbc_sink` asset (`reverse_etl_health.py`): ERROR if the connector or any task
  is not RUNNING (with the first `Caused by` line of a failed task), WARN if the sink's consumer-group lag on the
  topic is above 10,000 messages or cannot be read. A schedule `reverse_etl_<label>_sink_health_schedule` runs it
  every 5 minutes through `reverse_etl_<label>_sink_health_job`; pause the schedule in the Dagster UI to stop it.
  A failed check does not fail the run: it shows on the asset's Checks tab, and nobody is notified until an alert
  destination (Slack, email or incident.io) is added (not built). The lag is read with a consumer that uses the
  sink's group id only for `committed()` and never subscribes, so it does not join the group (the admin client's
  `list_consumer_group_offsets` timed out on this cluster). A single snapshot cannot tell a backlog that is
  draining right after a sync from a sink that is stuck, which is why lag is only a warning. It does not restart
  a failed task: do that with `POST /connectors/<name>/tasks/0/restart` on Connect.
  Tested 2026-10-07: healthy (pass), connector paused (ERROR), mocked FAILED task, missing connector, Connect
  error and unreachable Connect; on first run it found the `cdf` and `orders` sink tasks FAILED with the DNS
  error. Not tested: a stuck-but-RUNNING task, and delivery of any alert.
- **Starting over.** Run `reverse_etl_cdf_reset_job`, then `reverse_etl_cdf_setup_job` (which seeds), then
  the sync (section 10, "Starting a new demo from a known state"). To repair only the RisingWave table, rebuild it (section 10.4).
- **Which Kafka.** The data topic lives on Kaizen's staging Kafka cluster (SASL_SSL, SCRAM-SHA-512), named in
  [`REVERSE_ETL_CDF_POC_PLAN.md`](REVERSE_ETL_CDF_POC_PLAN.md) and read from `KAFKA_OUTPUT_BOOTSTRAP` at run time. The local Redpanda only holds
  Kafka Connect's own bookkeeping topics; no pipeline data passes through it.
- **Updating the Debezium version.** Change `DEBEZIUM_VERSION` in `Dockerfile.debezium-connect` and update
  `JDBC_PLUGIN_SHA512` to the value from
  `https://repo1.maven.org/maven2/io/debezium/debezium-connector-jdbc/<version>/debezium-connector-jdbc-<version>-plugin.tar.gz.sha512`.
  Keep the base image and plugin versions aligned.
- **Re-running the asset.** `reverse_etl_cdf_jdbc_sink` is idempotent; running it again updates the
  connector config in place.
- **Delivery semantics.** At-least-once from Kafka; upserts and deletes by primary key are idempotent, so a
  redelivered message gives the same end state.
- **Replaying from the start.** Stop the connector, reset its offsets with the Kafka Connect offsets API (or
  delete the connector and the `connect-reverse_etl_cdf_sink` consumer group), then restart. Because
  `auto.offset.reset=earliest`, a new consumer group re-reads the whole topic.
- **Removing the sink.**
  `curl -X DELETE localhost:8083/connectors/reverse_etl_cdf_sink`, then
  `drop table reverse_etl_cdf_target;` in host Postgres if the data should go too.

---

## 12. Troubleshooting

| Symptom | Likely cause and fix |
|---|---|
| Postgres table missing or empty after the job | The topic was empty: the CDF watermark had already advanced and there were no new table changes. Seed or change the Databricks table and re-run `reverse_etl_cdf_to_kafka`. Check the asset logged `Produced N event(s)` rather than `No new commits`. |
| Asset `reverse_etl_cdf_jdbc_sink` fails with "Kafka Connect not reachable" | `kafka-connect` is not up or not healthy yet. `docker compose ps kafka-connect`, `docker logs kafka-connect`. |
| Connector `FAILED` with an authentication / SASL error | `KAFKA_OUTPUT_SASL_USERNAME` / `KAFKA_OUTPUT_SASL_PASSWORD` were not exported in the shell that ran compose, or the mechanism is wrong (`KAFKA_OUTPUT_SASL_MECHANISM`). Fix the environment, recreate the container (`docker compose up -d kafka-connect`), re-run the asset. |
| Connector config rejected with a config-provider / "not allowed" error | The variable is not in the allowlist pattern. Only `KAFKA_OUTPUT_SASL_USERNAME`, `KAFKA_OUTPUT_SASL_PASSWORD` and `POSTGRES_PASSWORD` can be referenced. |
| Connector `FAILED` connecting to Postgres | Host Postgres is not running (start it via `devbox shell`), or `HOST_POSTGRES_URL` / `POSTGRES_USER` / `POSTGRES_PASSWORD` are wrong. `pg_isready -h localhost -p 5432`. |
| Messages rejected: "schema" / not a Struct errors | The message was not produced in the schema-embedded format (for example someone produced to the topic by hand with plain JSON). Only `_build_connect_json_message()` output is valid (an Avro sync, `encoding: avro`, uses the Avro converter instead and needs Avro messages). |
| Sink task `FAILED` with `The given schema does not match any schema under the subject ...` (Avro sync) | The schema in the registry is not in the Avro library's compact canonical form, which the converter looks up by exact string. Run the sync's reset job and setup job so the schemas are registered by the current code (section 14.1.1). |
| `ALTER TABLE ... ADD COLUMN` on an Avro sync's RisingWave table fails with `Column "<name>" is defined in SQL but not found in the source` | The registry schema does not have the column yet. Register the new schema version first (the asset and the Dagster notebook-trigger job do this); do not add the column by hand beforehand (section 14.1.1). |
| RisingWave table `reverse_etl_cdf_target` stops updating, or is missing new columns | It was created before the single-topic change and still reads the retired schemaless topic. Migrate it (section 10.2). |
| Deletes not applied | `delete.enabled` must be `true` and `primary.key.mode` must be `record_key`, and the message must have `op = "d"` with the row in `before`. |
| Connector shows `RUNNING` but rows stop arriving | Check the **task** state, not just the connector: `GET /connectors/reverse_etl_cdf_sink/status`. The `sink_healthy` asset check (section 11) does this every 5 minutes and shows the result on the sink asset's Checks tab. A `FAILED` task usually means a value the Postgres column cannot hold (for example a widened integer, section 10.4) or a transient network error (next row). Fix the cause, then `POST /connectors/reverse_etl_cdf_sink/tasks/0/restart`. |
| Sink task `FAILED` with `Failed to construct kafka consumer` / `No resolvable bootstrap urls` | The Connect container could not resolve the staging Kafka host when its consumer was created (seen 2026-10-07 on all three syncs; cause not found, and the name resolved fine afterwards). Restart the task (`POST /connectors/<name>/tasks/0/restart`); it resumes from its committed offsets. Connect does not restart it by itself. |
| Sync fails with `DELTA_CHANGE_DATA_FEED_INCOMPATIBLE_SCHEMA_CHANGE` | A column was dropped or retyped and the change feed read starts before it. Section 10.4: it fails every run until the watermark is moved past the change; or use the reset job. |
| Postgres table does not exist right after setup or reset | Expected: the sink creates it on the first message, so it appears after the first sync that has changes (section 10). |
| `INSERT` into the source table fails after reset and setup | The table now has an identity column `rid`; list the columns explicitly (`INSERT INTO t (id, value, ...) VALUES (...)`). |
| Notebook fails with `No resolvable bootstrap urls` / `Name or service not known` | The cluster cannot resolve the staging Kafka host. Use a **classic** cluster in the pipeline workspace, not serverless (section 10.3). |
| New column is `NULL` for rows ingested before RisingWave had the column | `ALTER` does not backfill. Rebuild the table or update those rows (section 10.4). |
| `reverse_etl_notebook_sync_job` fails with "Databricks job reverse_etl_notebook_sync not found, or the service principal cannot see it" | The service principal lacks Can Manage Run on that Databricks job, or the job was deleted or renamed (section 10.6 has the grant and the create command). |
| Port 8083 already in use | Another process is bound to 8083; stop it or change the host port mapping in compose. |

---

## 13. Known limitations and open items

- **Delivery errors are not inspected.** `_produce_to_kafka()` produces each event and flushes once; a failed
  delivery is not surfaced, and the watermark is still advanced afterwards (pre-existing behaviour).
- **Schema evolution is additive only.** Adding a column works end to end (section 10.1). Dropping a column or
  widening a type was run live (section 10.4): both need an opt-in on the Databricks side, and the sync only
  works if run in the safe order given there. A dropped column stays in both targets and they disagree on rows
  updated afterwards; a widened value that no longer fits fails the Postgres sink task and becomes `NULL` in
  RisingWave. Treat added columns as permanent, use a new column name for repeated demos, and use the reset and
  setup jobs to return to the original schema.
- **Type coverage.** Only the types in the mapping table (section 4.3) become typed Postgres columns; anything
  else (`TIMESTAMP_NTZ`, `DECIMAL`, ...) arrives as `text`; `DATE` is typed since 2026-10-25. `TINYINT`, `SMALLINT` and `FLOAT` mappings
  were not exercised end to end.
- **Key column is fixed.** `key_column` (default `"rid"`, a `ReverseEtlCdfDemo` attribute) is
  the key for the Kafka message, the RisingWave primary key and the connector's `primary.key.fields`; the
  notebook repeats it as `KEY_COLUMNS`. A different key means changing the config and the notebook and
  recreating the source table.
- **The notebook repeats the config's naming rule.** It runs inside Databricks and cannot import
  `reverse_etl_config.py`, so its `reverse_etl_<label>_<role>` derivation and `KEY_COLUMNS` must be kept equal to
  `ReverseEtlSyncConfig.for_name` by hand. They were checked equal for several labels when the label widget was
  added (by running the notebook's parameter cell with a stub `dbutils`); there is no automated check.
- **Three syncs have run together, no more.** The POC (`cdf`), `orders` (section 14.4) and the Avro trial `avro`
  (section 14.1.1) ran side by side on the single Kafka Connect worker. A column add on `orders` through the notebook
  trigger (section 10.6) and reset plus setup of `avro` were run live. Not exercised: more than three syncs on the
  one worker, and the notebook and the asset running for the same sync at once (they share a watermark).
  *Update 2026-10-17:* a fourth sync (`delta`, section on the plain-Delta trial) has run alongside the other
  three — four connectors on the one worker, all healthy; the notebook-plus-asset concurrency is still unexercised.
- **`rid` must exist from table creation.** An identity column cannot be added to an existing table, so this
  needs the reset job, then the setup job. Inserts into the source table must list their columns
  (`INSERT INTO t (id, value, ...)`); a column-less `INSERT ... VALUES` does not work, and Databricks restricts
  concurrent writers on tables with identity columns.
- **Schema repeated in every message.** JSON with embedded schema is larger than Avro with a registry (about 12.6
  times for a four-column update, section 14.1.1); fine for a POC, worth revisiting at volume. The `avro` label
  shows the alternative works; `cdf` and `orders` stay on JSON.
- **Avro trial limits (section 14.1.1).** The schema is built twice, in the asset and in the notebook, and the
  two must stay byte-identical (the registry matches by exact string; checked equal on 2026-10-05). Every row
  column is a nullable union, so Avro targets lose `NOT NULL`. The registry is the shared, anonymous staging
  Apicurio. RisingWave does not follow schema changes and rejects `ADD COLUMN` until the registry has the column.
  Throughput, a backfill, column drops and type changes were not run with Avro.
- **Single task, and it is enough.** `tasks.max` defaults to 1 and is now a per-sync setting
  (`sink_tasks_max` on the demo component, default 1, rejected below 1). A local throughput test on 2026-10-05 (300,000
  insert messages of about 1.7 KB, 12 partitions, local Redpanda and Postgres, scratch topic, connector and
  table) drained at roughly 35,000 to 40,000 rows a second with one task, about 92,000 with four, and
  `dialect.postgres.unnest.insert.enabled` and larger batches (`batch.size` and `max.poll.records` 2000) did not
  help (the larger batches were slower). A few million changes a day is tens of rows a second on average, so one
  task is far more than needed; raise it for a backfill (the topic has 15 partitions, so up to 15 tasks). Short
  runs (3 to 9 seconds, polled every second), inserts into an empty table, no network latency to a remote Kafka,
  and no updates, millions of rows or concurrent load: differences under about 30% are noise. A live check:
  setting `sink_tasks_max: 2` on the `orders` component and rerunning `reverse_etl_orders_jdbc_sink` gave
  `tasks.max = 2` and two RUNNING tasks; reverting gave one again.
- **The Dagster asset's reads had to be made complete (found and fixed 2026-10-07).** The Statement Execution
  API returns a large result in chunks; `_run_sql()` used only the first, so a sync whose change feed was larger
  than that silently lost the rest and still advanced the watermark. Found when the cleanup of a cost test
  (80,300 rows deleted in Databricks) produced 49,152 delete events, leaving exactly 31,148 stale rows in
  RisingWave; the API's own manifest for that query showed `total_row_count 80,300` in 2 chunks with
  `next_chunk_index: 1` on the first response. Runs of 10,000 rows or fewer were unaffected, and the notebook
  (Spark `collect()`) never was. `_with_all_chunks()` in `reverse_etl_cdf_setup.py` now fetches every chunk and
  raises if the rows read differ from `total_row_count` or the manifest says `truncated`, so a partial read
  can no longer move the watermark. Tested: 100,000 inserts and then 100,000 deletes through the `avro` sync
  arrived in full in Postgres and RisingWave (counts 100,002, then back to 2), and mocked results covering the
  merge of three chunks, a count mismatch and the truncated flag. Not tested: the roughly 25 MiB inline cap
  (from memory), and anything beyond 100,000 rows per run; a few million rows a day should use the notebook.
- **Manual trigger.** No schedule or sensor drives the Databricks -> Kafka step. Only the sink health check is
  scheduled (section 11).
- **No alerts.** A failed `sink_healthy` check, a failed run or a failed Databricks job notifies nobody; they show
  only in the Dagster and Databricks UIs. Slack, email or incident.io were discussed, none is built (an alert
  destination and its credentials are needed).
- **STG is not set up.** The STG workspace holds the notebook (re-uploaded 2026-10-07 with the Avro option,
  identical to the repo) but has no `reverse_etl_notebook_sync` job, because no cluster there is known to reach the
  Kafka brokers, and nothing has run on STG. The Dagster trigger only talks to the DEV workspace.
- **The notebook job is tied to one person.** The Databricks job `reverse_etl_notebook_sync` was created by hand
  and runs as its owner on the owner's single-user cluster; the Dagster job only triggers it (section 10.6). Its
  definition is in `databricks/reverse_etl_notebook_sync.json`, but nothing creates the job automatically, and the
  service principal's Can Manage Run grant is a separate manual step. If the owner's access changes or the cluster
  is deleted it stops working until someone recreates it.
- **Reset is destructive and total.** It drops the Databricks source table and its history, not only the
  downstream copies; it is meant for the sandbox schema `sr_poc_external` only.
- **Table created by the sink.** `schema.evolution=basic` auto-creates the table; there is no explicit DDL or
  migration for it.
- **Internal topics on local Redpanda.** The Connect worker depends on the local Redpanda; if its volume is
  wiped, the connector registration is lost and the asset must be re-run (the consumer group offsets on the
  external cluster remain, so a re-registered connector resumes where it left off).
- **Retired topic remains.** `rw_poc_reverse_etl_cdf_out` still exists on the staging cluster, unused.

---

## 14. Investigations and designs not adopted

### 14.1 Schema registry (Avro) instead of embedded JSON schema

Evaluated; **built as a trial on the `avro` label (2026-10-05, section 14.1.1)** and not adopted for `cdf` and
`orders`, which keep JSON with the schema embedded in each message (section 4).

- **Local Redpanda registry** is Confluent-API compatible (default `BACKWARD` compatibility): adding an optional
  field is accepted, adding a required field without a default is rejected with HTTP 409.
- **Staging Apicurio 2.6.8** exposes the Confluent-compatible API at `/apis/ccompat/v7` and its native v2 API,
  with anonymous read and write. Subjects qualified by a group (such as `bigdata/reverse-etl`) cannot be
  resolved through the ccompat API, so Confluent-style clients would need the native API or an unqualified name.
- **Connect image:** it ships the Apicurio 3.2.5 converters but no Confluent `AvroConverter`, so Avro needs an
  extra image layer (added since, section 14.1.1).
- **Test artifact (cleaned up):** a probe registered `bigdata/reverse-etl` in Apicurio staging on 2026-10-02
  (contentId 445, globalId 2635). It was unused and was deleted on 2026-10-03
  (`DELETE .../apis/registry/v2/groups/bigdata/artifacts/reverse-etl`, HTTP 204; a follow-up GET returns 404).

**Spike results (2026-10-05, local only, not adopted).** Avro was tried end to end on the local Redpanda and its
registry, with scratch topics, connectors and tables (all removed afterwards). The messages were hand-built with
confluent-kafka in the Debezium envelope shape (`before`, `after`, `op`, `source`) and Confluent wire format, not
produced by the pipeline's own code. **Not tested in this local part:** the Databricks notebook (it cannot reach a
registry on this laptop; see the notebook-side results below), message size and throughput.

- **Connect needs the Confluent `AvroConverter`.** The image has only the Apicurio converters. For the spike the
  converter and its dependencies were resolved with Maven from Confluent's repository (`kafka-connect-avro-converter`
  7.7.1, 30 jars, the converter jar's checksum equal to the published one), the jackson jars were left out, and the
  rest were copied into the running `kafka-connect` container under `/kafka/connect/confluent-avro-converter/`,
  followed by a worker restart. That copy was lost when the container was recreated; it is now built into
  `Dockerfile.debezium-connect` (section 14.1.1). A plugin zip from Confluent's hub did not match the
  repository's published checksum, so it was not used.
- **The sink works with Avro.** With `AvroConverter` for key and value, the Debezium JDBC sink applied inserts, an
  update and a delete, and created typed columns. Registering a second value-schema version with an added optional
  `country` field was accepted by the registry, and the sink added `country text` and wrote its value. The registry
  reported an added required field (no default) as incompatible.
- **RisingWave reads the Avro envelope** with `FORMAT DEBEZIUM ENCODE AVRO (schema.registry = '...')`: inserts, the
  update and the delete were applied.
- **RisingWave does not follow a registry schema change by itself.** Tested on a topic with schema v1 and then v2
  (an added optional `country`), with three tables: one with declared columns, one with only
  `PRIMARY KEY (rid)` and one with `(*, PRIMARY KEY (rid))` (the last two derive their columns from the registry).
  After the v2 message the row arrived in all three but **no table had a `country` column**. `ALTER TABLE ...
  ADD COLUMN country VARCHAR` fixed the declared table, and `ALTER TABLE ... REFRESH SCHEMA` fixed the two derived
  ones. The column was `NULL` for the row ingested before it existed (no backfill, as with JSON), and a message
  produced afterwards filled it. So the ordering rule of section 10.1 still holds with Avro: add the column in
  RisingWave (`add_missing_columns()` today, or `REFRESH SCHEMA` for a derived table) before the first message that
  carries it. A derived table would drop the column list, but its timestamp column is `VARCHAR` (the `ZonedTimestamp`
  string), so the timestamp workaround below still applies.
- **Timestamps were the problem: no single Avro form gave `timestamptz` with microseconds in both consumers**
  (2026-10 finding; superseded 2026-12-12 — see below).

  | Avro representation of `updated_at` | Debezium JDBC sink (Postgres) | RisingWave |
  |---|---|---|
  | String named `io.debezium.time.ZonedTimestamp` | `timestamptz`, microseconds | rejected for `TIMESTAMPTZ`; works as `VARCHAR`, or with a generated column (below) |
  | Long, logical type `timestamp-micros` | `bigint` (raw microseconds) | `TIMESTAMPTZ`, microseconds |
  | Long named `org.apache.kafka.connect.data.Timestamp` with `timestamp-millis` | `timestamp without time zone`, milliseconds | `TIMESTAMPTZ`, milliseconds; `TIMESTAMP` rejected |
  | Long named `io.debezium.time.MicroTimestamp` (no logical type) | `timestamp without time zone`, microseconds | `BIGINT` only |

  The JSON pipeline today gives `timestamptz` in both targets. The one combination that keeps that with Avro is the
  `ZonedTimestamp` string plus, in RisingWave, a plain `VARCHAR` column and a generated column over it, for example
  `updated_at VARCHAR, updated_at_ts TIMESTAMPTZ AS updated_at::timestamptz` (tested; the generated column must have
  a different name from the Avro field). The cost is a second column per timestamp field in RisingWave, which changes
  the table's shape and `_create_table_sql` / `add_missing_columns`. Other forms, such as `local-timestamp-micros`,
  were not tried.

  **Superseded 2026-12-12 (RW 3.1.2, Debezium JDBC connector 3.7.1): one form now covers both consumers** — a
  `long` declared BOTH as `logicalType: timestamp-micros` AND as `io.debezium.time.MicroTimestamp`. RisingWave keys
  on the logical type (`TIMESTAMPTZ`, microseconds, verified live through the demo's own envelope) and the Debezium
  JDBC connector keys on the Connect schema name (`timestamp without time zone`, microseconds — a probe table with
  the variants confirmed each engine ignores the other annotation; either property alone still lands as `bigint` in
  the other engine). The wire (library 0.2.8) emits exactly that shape, so the RisingWave `VARCHAR` +
  generated-column workaround is retired (one native `TIMESTAMPTZ` column again), and the StarRocks Routine Load
  converts the epoch via `from_unixtime(secs) + INTERVAL (micros) MICROSECOND` (bare `from_unixtime(micros / 1e6)`
  truncates the fraction — verified live on SR 4.1.7). The Postgres column becomes `timestamp without time zone`
  (UTC wall-clock, the connector's MicroTimestamp mapping) instead of the JSON path's `timestamptz`.
- **Notebook side (2026-10-05, run by hand in a scratch cell on the sync cluster, DBR 19.x, Spark 4 / Scala 2.13;
  the cells were removed afterwards).** The shared staging Apicurio is reachable from the cluster over HTTP with no
  credentials.
  - **Register and read back:** `POST /apis/ccompat/v7/subjects/<subject>/versions` with an unqualified test
    subject succeeded (HTTP 200, id 447) and the schema came back intact, `logicalType` / name annotations included.
  - **Spark's registry mode did not work.** `to_avro(data, subject=..., schemaRegistryAddress=...)` failed with
    `AVRO_ENCODE_FAILED ... Unrecognized token '<subject>'` from `AvroUtils.parseAvroSchema`: the subject was parsed
    as a JSON schema. The signature on this runtime is `to_avro(data, jsonFormatSchema=None, subject=None,
    schemaRegistryAddress=None, options=None)`. Whether the cause is the runtime or the call was not established
    (the code that was run on the failing attempt was not captured), so do not rely on this mode without retesting.
  - **Manual framing works.** Fetch the schema and its id from the registry (`GET .../subjects/<subject>/versions/latest`),
    call `to_avro(F.struct("before", "after", "op"), jsonFormatSchema=<schema>)` and prepend the 5-byte Confluent
    header (`0x00` plus the 4-byte big-endian id). The bytes started `00 000001BF` (id 447), and `from_avro` on
    `substring(value, 6)` with the same schema returned the original row, microsecond `updated_at` string
    included. The subject still had only version 1 afterwards, so nothing registered a second schema. The registered
    schema is used exactly as written, which keeps the timestamp annotations. The notebook would then own the
    framing and the schema refresh when the registry changes.
  - **Cleanup:** the test subject was deleted (soft, then `?permanent=true`) and a listing showed 0 occurrences.
  - **Not tested in this scratch test** (the notebook was tested for real afterwards, section 14.1.1): producing
    these bytes to Kafka, the pipeline's real envelope (including the `source` field and the `ZonedTimestamp` form),
    message size, and throughput.
- **What a switch involves** (all built for the `avro` label, section 14.1.1): a registry (the staging Apicurio's
  group-qualified subjects problem above still applies); the Dagster asset building the Avro schema from
  `_get_row_fields()` on each run and serializing with confluent-kafka's `AvroSerializer`, with every column a
  nullable union defaulting to null so that added columns stay backward compatible; the notebook doing the same from
  Spark; the Connect image and connector converter settings; `ENCODE AVRO` in the RisingWave DDL; the reset job
  also deleting the registry subjects; and decoding in the message-preview helpers. Converting an existing JSON
  sync would also need a new topic or a reset, because existing JSON messages cannot be read with an Avro
  converter. The gain is smaller messages (JSON about 1.7 KB each with the schema embedded; Avro measured in 14.1.1)
  and registry-enforced compatibility, at the price of a registry dependency, harder debugging and the timestamp
  workaround.

#### 14.1.1 The `avro` trial (built 2026-10-05)

A sync labelled `avro` carries the `cdf` data (own source table, topic, connector and target tables) with
`encoding: avro` in `orchestration/defs/reverse_etl_avro/defs.yaml`. `encoding` (default `json`) and
`schema_registry_url` (default the staging Apicurio's `/apis/ccompat/v7`) are fields of the sync config and the
demo component; `cdf` and `orders` are unchanged.

- **What it changes.** The asset builds the key and envelope schemas from the live columns
  (`_avro_schemas`) and serializes with confluent-kafka's `AvroSerializer`; the notebook does the same in Spark
  (schema registered by the notebook, header added by hand, see the notebook-side results above); the connector
  uses `io.confluent.connect.avro.AvroConverter`; the RisingWave table uses `FORMAT DEBEZIUM ENCODE AVRO`, with
  `updated_at VARCHAR` plus a generated `updated_at_ts TIMESTAMPTZ`; the reset job deletes the two subjects
  (`<topic>-key`, `<topic>-value`; soft, then permanent). `Dockerfile.debezium-connect` now adds the converter in a
  Maven build stage (`docker/kafka-connect-avro/pom.xml`, checksums verified, jackson jars left out).
  The Databricks job takes an `encoding` parameter, which the Dagster trigger sets from the sync's config.
- **Schemas must be registered in the Avro library's compact canonical form.** Apicurio matches a schema by its
  exact string, and the Confluent converter looks the schema up in that form; a schema registered with spaces made
  the sink task fail (`The given schema does not match any schema under the subject ...-key`, 40403). So schemas
  are compact JSON with the namespace only on the top-level record and nested records referenced by short name.
  The asset and the notebook produce the identical string, so the notebook registered nothing new.
- **With Avro the order of a column change is different.** RisingWave rejects `ALTER TABLE ... ADD COLUMN
  country` until `country` is in the registry schema (`Column "country" is defined in SQL but not found in the
  source`), so `add_missing_columns` registers the new schema version first, then adds the column, then the
  messages are produced. The same function serves the asset and the Dagster notebook-trigger job.
- **Verified (2026-10-05, DEV Databricks, local Connect and RisingWave, staging Apicurio).** Setup job, first
  sync and seed through Dagster: Postgres and RisingWave matched (the update applied, the delete applied,
  microseconds kept in `updated_at_ts`). Adding `country` in Databricks: registry version 2 accepted, the sink
  added the column, RisingWave added it, and the new value arrived in both. The notebook (Dagster trigger,
  label `avro`, `encoding=avro` job parameter) produced an update and an insert that appeared in both targets, and
  the `cdf` and `orders` triggers still succeeded with the new parameter. On 2026-10-07, 100,000 inserts and then
  100,000 deletes through the `avro` sync arrived in full in both targets (section 13, the partial-read fix).
- **Size.** For one update event with four columns: JSON 1,726 bytes (key 210, value 1,516), Avro 137 bytes
  (key 6, value 131), about 12.6 times smaller. Computed offline from the same event, not measured on the topic.
- **Not tested:** throughput, a backfill, dropping a column or changing a type with Avro, a registry compatibility
  rejection from the Dagster path, behaviour when the registry is unreachable, the STG workspace, and a
  registry other than the shared staging Apicurio (which is anonymous and shared with other teams).
- **Reset.** `reverse_etl_avro_reset_job` removes the sync's objects and its registry subjects.

#### 14.1.2 Cost of a sync on Databricks (measured 2026-10-07, billing read 2026-10-08)

Run on the `avro` sync in the DEV workspace to compare with the Auto CDC bridge pattern (Confluence "Auto CDC
API PoC"), which gives SCD2 history inside Databricks while this pipeline gives current state downstream.
- **Seven days of billing before the test** (system.billing.usage): the Dagster path's serverless SQL warehouse
  used about 25 DBUs over 10-02 to 10-05 and the notebook's all-purpose cluster about 5, but both include
  development, experiments and interactive use, so they bound the cost and do not give a per-sync figure.
  Statement text in `system.query.history` is redacted, so our SQL cannot be filtered out by text.
- **Test (03:03 to 03:18 UTC, 13 runs, all succeeded).** Dagster sync with 50 changed rows (5 runs) and 10,000
  (5 runs): about 17 s each, 6 warehouse statements, about 6 to 7 s of statement time and about 1 s of compute
  per run, the same at both sizes. Notebook with 10,000 rows (3 runs): 485 s for the first (the terminated
  cluster starting) and 36 s and 35 s after. The cluster auto-stops after 30 minutes, so one isolated trigger is
  billed roughly as start-up plus run plus up to 30 idle minutes (inferred from the setting, not billed data).
- **Billed DBUs (read 2026-10-08 from `system.billing.usage`; the records were not there at 06:13 UTC on 10-07 and
  were there at 11:16 UTC on 10-08, and the lag was irregular in between).** Serverless SQL warehouse `4d06eca1e71a9ccc`: 0.07 DBU in the
  02:00 hour, 2.61 in the 03:00 hour, 0.42 in the 04:00 hour and 0.39 in the 06:00 hour. All-purpose cluster
  `1003-042638-xe69ne7b`: 0.58 DBU in the 03:00 hour and nothing else. The warehouse figures also contain the
  test's own set-up, clean-up and my billing queries, so they are an upper bound for the sync.
- **What the warehouse figures mean (inferred from the numbers, not from a documented rate).** A lone burst of
  one or two statements at 04:27 (about 14 s) was billed 0.42 DBU and a lone burst at 06:13 was billed 0.39, which
  is about 6 minutes of a 4 DBU per hour warehouse: the busy minute plus an auto-stop tail of about 5 minutes.
  So one isolated Dagster sync costs about 0.4 DBU however small it is, and syncs run close together share that
  tail. The 10 Dagster runs (03:03 to 03:08) kept the warehouse up from about 02:58 to 03:13, which is about
  0.9 DBU, or about 0.09 DBU per sync when batched. The rest of the 03:00 hour (about 1.7 DBU) is the harness:
  the 03:16 to 03:35 statements (inserting and deleting the 10,000-row test data, creating tables, my checks)
  plus their auto-stop tail until about 03:40.
- **Notebook path.** The cluster billed 0.58 DBU for the whole lifecycle: start-up (485 s for the first run), three
  runs of 35 to 485 s, and the 30-minute idle tail before auto-termination. Only about 2 minutes of that is
  sync work, so one isolated notebook trigger costs about 0.6 DBU, and runs inside the idle window cost almost
  nothing extra. A sync that runs every few minutes would keep the cluster up continuously.
larger ones. The size of the change (50 or 10,000 rows) made no measurable difference.
- **Conclusion for the comparison:** both paths are small: roughly 0.4 DBU (warehouse) and 0.6 DBU (cluster) per
  isolated sync, and much less per sync when syncs are frequent, because the idle tail is shared. The cluster
  becomes the cost at a steady schedule, and the warehouse's 5-minute tail makes tiny syncs cost about the same as
  larger ones. The size of the change (50 or 10,000 rows) made no measurable difference.
- **2026-10-14: the notebook path verified live.** `reverse_etl_notebook_sync_job` (label cdf) triggered the
  Databricks job and the run finished SUCCESS in 8m38s wall (mostly auto-start of the terminated all-purpose
  cluster); the event landed in both targets and the notebook advanced the shared watermark 3 → 4 — confirming the
  workspace notebook also works against the plain-Delta state table. Two operational notes: the workspace copy of
  `notebooks/reverse_etl_cdf_to_kafka.py` lives under the user's folder (the SP cannot read it to check staleness —
  keep it in sync with the repo file manually), and from a laptop neutral-CWD run the job's step does not see the
  definitions `.env` parser's variables, so source `.env` explicitly (inside the container the dagster CLI injects
  it and no workaround is needed).
- **2026-10-14: this comparison is superseded for the Dagster side.** The sync reads the change feed and writes
  the watermark from Delta storage with zero Databricks compute per sync. The make-change SQL and the one-time
  setup/seed DDL are the only remaining cost. See
  [docs/poc/REVERSE_ETL_DBU_COST_NOTES.md](REVERSE_ETL_DBU_COST_NOTES.md) (sections 5 and 6, with billing-system actuals and the recurring-job audit).
- **2026-10-19 (superseded again):** the OSS Spark reader is deleted too — the syncs reconstruct changes with
  delta-rs alone (`reverse_etl_delta_reader.py`); the notebook path on this page is now the only Spark consumer.
  See [docs/poc/REVERSE_ETL_SPARK_FREE_FINDINGS.md](REVERSE_ETL_SPARK_FREE_FINDINGS.md).
- **Not measured:** dollar cost (the DBU price is not known here), the Auto CDC pipeline's cost, and the always-on
  Kafka, Connect, RisingWave and Postgres side (local in this demo).

### 14.2 Kafka delete permissions

Checked with throwaway objects only (a `..._permtest` topic and a `rw-poc-permtest-*` consumer group, never the
real ones). The principal can create and delete topics and delete consumer groups on the staging cluster. Deletes
are asynchronous: the topic stayed listed for about 6 seconds. The reset job (14.3) relies on this.

### 14.3 Reset job (built, verified live)

`reverse_etl_cdf_reset_job` (`orchestration/assets/reverse_etl_reset.py`) is a Dagster op job, not assets,
because it destroys state instead of materializing it. It runs these steps in order:

1. Delete the connector from Kafka Connect.
2. Drop the RisingWave table `reverse_etl_cdf_target`.
3. Drop the Postgres table `reverse_etl_cdf_target`.
4. Delete the consumer group `connect-reverse_etl_cdf_sink` (retried while the connector's consumer
   leaves it) and the topic `reverse_etl_cdf_topic`, then wait until the topic is gone from the
   metadata, since topic deletes are asynchronous.
5. For an Avro sync, delete its two registry subjects (soft, then permanent).
6. Drop the Databricks source and watermark tables (`reverse_etl_cdf_source`, `reverse_etl_cdf_state`).

The last step first clears this sync's watermark row in the shared Postgres state table and the location cache,
and only then drops the Databricks tables (changed 2026-10-25). Before, a failed Databricks drop (for example a
table the service principal does not own) left the old watermark behind, and the next sync after the source was
recreated at version 0 silently loaded nothing.

Dropping the Databricks tables, rather than only resetting the watermark, is what removes columns added during
a demo: `reverse_etl_cdf_table_setup` recreates them with `CREATE TABLE IF NOT EXISTS` and the original
columns. Every step tolerates a missing object, so a half-finished reset can be run again. A guard refuses to
run unless every name it drops starts with `reverse_etl_` and the schema equals the sync's `schema_name` (`sr_poc_external`). Each sync has its own reset job, with op names prefixed by its `sync_name`.

Verified live on 2026-10-03: reset, then setup (the first sync on the empty table succeeded), then seed and a
sync produced matching rows in Postgres and RisingWave. After the reset, the connector list, topic, consumer
group and both target tables were all absent, as expected.

### 14.4 Discussed and not built, and the Dagster component (built)

- **Propagating column drops to the targets.** In `reverse_etl_cdf_to_kafka`, after reading the live columns and
  before producing, compare them with each target's columns and run `ALTER TABLE ... DROP COLUMN` for any extra
  one (never the key). The Postgres side must first wait until the connector has no lag: older Kafka messages
  still carry the column, and the sink would add it straight back through `schema.evolution`. RisingWave has no
  such race (it ignores unknown fields) but dropping a column on this Kafka-backed table is untested. Guard it
  behind an explicit setting and report `columns_dropped` in the asset metadata. Renaming the column to
  `_dropped_<name>` instead keeps the data. The notebook cannot do this (it cannot reach Postgres or RisingWave).
  Type changes are harder: Postgres can widen in place, RisingWave cannot change a column type.
- **A separate column-sync job** (Dagster, which reaches both Databricks and RisingWave) that adds missing
  RisingWave columns, run before the notebook, on a schedule, or from a sensor watching the source table's history
  for `ADD COLUMNS`. Rows that arrive before the column exists still end up `NULL` until the table is rebuilt.
- **A one-click rebuild job** doing the two-step RisingWave rebuild above.
- **Enabling type widening in `reverse_etl_cdf_table_setup`.** Still not done on purpose: a retype is a change
  the targets cannot follow (Postgres can widen in place, RisingWave cannot change a column type), and it is a
  one-way table upgrade. Column mapping *is* now included on every table the setup creates (2026-10-17): it is
  what lets Delta take `DROP COLUMN`, which the pipeline follows since drop propagation landed.
- **Typed `TIMESTAMP_NTZ` columns** (still sent as plain strings, see section 4.3). `DATE` is typed since
  2026-10-25.
- **A Dagster component for the whole pipeline** (built; all four syncs run through it). Since the 2026-10-25
  split (docs/poc/REVERSE_ETL_COMPONENT_DECOUPLING_PLAN.md) the demo deploys `ReverseEtlCdfDemo`
  (`orchestration/components/reverse_etl_cdf_demo.py`), a regular `Component`, not state-backed, because the
  columns are read at run time; the reusable `ReverseEtlCdfSync` builds only the sync asset
  (docs/poc/REVERSE_ETL_COMPONENT_GUIDE.md). One instance per sync under `orchestration/defs/<folder>/defs.yaml`:

  ```yaml
  type: orchestration.components.reverse_etl_cdf_demo.ReverseEtlCdfDemo
  attributes:
    name: orders            # the label; every name below is derived from it
    catalog: de_dev
    schema_name: sr_poc_external
    source_columns: ["id BIGINT NOT NULL", "description STRING", "total DOUBLE", "updated_at TIMESTAMP"]
    # key_column: rid   (default); seed_statements: see defs/reverse_etl_orders/defs.yaml
  ```

  It calls `build_demo_defs(ReverseEtlSyncConfig.for_name(...))`. Every name is `reverse_etl_<label>_<role>`,
  shown here for the two JSON syncs (`cdf` is the POC, `orders` the second; `avro` follows the same rule):

  | Object | `cdf` | `orders` |
  |---|---|---|
  | Databricks source / watermark table | `reverse_etl_cdf_source` / `reverse_etl_cdf_state` | `reverse_etl_orders_source` / `reverse_etl_orders_state` |
  | Postgres and RisingWave table | `reverse_etl_cdf_target` | `reverse_etl_orders_target` |
  | Kafka topic | `reverse_etl_cdf_topic` | `reverse_etl_orders_topic` |
  | Connector (consumer group `connect-<connector>`) | `reverse_etl_cdf_sink` | `reverse_etl_orders_sink` |
  | Setup / reset job | `reverse_etl_cdf_setup_job` / `reverse_etl_cdf_reset_job` | `reverse_etl_orders_setup_job` / `reverse_etl_orders_reset_job` |
  | Assets (group `reverse_etl_<label>`) | `reverse_etl_cdf_table_setup`, `_topic_setup`, `_to_kafka`, `_risingwave_target`, `_jdbc_sink`, `_seed` | same with `orders` |
  | `sync_name` (watermark key, Debezium envelope prefix) | `reverse_etl_cdf` | `reverse_etl_orders` |
  | Sink health job / schedule (section 11) | `reverse_etl_cdf_sink_health_job` / `_schedule` | same with `orders` |

  `definitions.py` loads the `defs/` folder with `load_defs(..., project_root=...)` and merges it with the rest.
  The optional override fields (`source_table`, `sync_name`, `state_table`, `kafka_topic`, `connector_name`,
  `postgres_table`, `risingwave_table`, `group_name`, the asset and job names, `topic_asset`,
  `create_topic_asset`, `reset_name_prefixes`, `reset_schema`) replace a derived name, `sink_tasks_max` sets the sink's `tasks.max`, and `encoding` / `schema_registry_url` set the message format (section 14.1.1), for example to point
  `source_table` at an existing table; the `cdf` and `orders` instances use none, and `avro` sets `encoding`. Notes and limits:
  - **The POC has one definition.** `defs/reverse_etl_cdf/defs.yaml`, including its seed. There is no Python copy
    of the POC's names. `sync_name` is the watermark key, so changing it restarts that sync.
  - **Seeding.** `seed_statements` (a list of SQL strings, each may use `{source_table}`) makes the component add
    `reverse_etl_<label>_seed`, the last asset of the setup job. It runs after the first sync, so the rows wait in
    Databricks until `reverse_etl_<label>_to_kafka` runs. Both syncs use it (a MERGE, an UPDATE of id 2 and a DELETE
    of id 3). It replaces `scripts/reverse_etl_poc_seed.py`, which was deleted. Leave it unset for a real table.
  - **Each sync owns its topic.** `reverse_etl_<label>_topic_setup` creates the topic (15 partitions, replication
    1). The shared `kafka_output_topics_setup` no longer lists the POC topic.
  - **Layout.** Only this part is on the `dg` layout; the other assets stay in `definitions.py`. `project_root` is
    passed explicitly because the Dagster containers mount only `./orchestration`, so `load_defs` finds no
    `pyproject.toml` there (without it the code location failed to load).
  - **`dg` tooling does not see it.** `orchestration` is not an installed package, so `dg list components` and
    `dg scaffold defs` do not list the type; write the `defs.yaml` by hand. Runtime loading is unaffected.
  - **Field name.** `schema_name`, not `schema`, which would shadow a pydantic attribute.
  - **Reset allowlist.** The reset job refuses to run unless every name it drops starts with `reverse_etl_` and
    the schema equals `schema_name` (the config's `reset_name_prefixes` and `reset_schema`).
  - **History of the names.** The names above replaced earlier ones through three rounds of "reset under the old
    names, change the config, re-run setup", for example `reverse_etl_cdf_poc_source`, `reverse_etl_cdf_poc`,
    `reverse_etl_cdf_poc_current`, `rw_poc_reverse_etl_cdf_out_jdbc`, `reverse_etl_cdf_jdbc_sink` and
    `reverse_etl_poc_setup_job`. Older sections that describe past runs may still show some of them.
  - **Not exposed.** Kafka connection settings (the connection is still the `KAFKA_OUTPUT_*` env vars) and the
    sink health check's interval and lag limit, which are constants in `reverse_etl_health.py` (section 11).
  - **The orders table.** Its columns are `rid`, `id`, `description`, `total`, `updated_at` (in that order, which is
    the order of `source_columns` after the key). Verified live (2026-10-04) after reset, setup and a sync: both
    targets show ids 1 and 2 with those columns (`description` as text, `updated_at` as a timestamp with time
    zone in Postgres and `TIMESTAMPTZ` in RisingWave, id 3 deleted), and the connector and its task were
    `RUNNING`. Column order is fixed when the table is created, so changing `source_columns` needs the
    reset and setup jobs.
  - **Verified live** after the last rename: both syncs' reset jobs, setup jobs and syncs ran, an insert, update and
    delete on the orders table and the seeds reached Postgres and RisingWave in each, both connectors were
    `RUNNING`, and no objects under the old names remained (Databricks, Postgres, RisingWave, Connect). A column
    change on the orders sync was tested later through the notebook trigger (section 10.6).
  - **The notebook with `label=orders`** (2026-10-04). A one-time Databricks run of the DEV notebook, submitted with
    `base_parameters = {"label": "orders"}` on a classic cluster (as the author's own user), after updating one
    orders row in Databricks: the run succeeded, the row changed in both Postgres and RisingWave, the orders
    watermark moved to the table version, and the POC's watermark and tables were untouched. The STG copy of the
    notebook was updated to the label version afterwards but not run.

### 14.5 Protobuf instead of Avro (investigated 2026-11-09, not built)

Could the syncs offer `encoding: protobuf` as a third option alongside `json` and `avro`? Investigated only —
no code changed. **Verdict: feasible on the producer side, but two of the three demo targets structurally
cannot consume Debezium-shaped protobuf**, so the demo's three-target fan-out cannot work. Avro stays the only
encoding that feeds RisingWave, Postgres and StarRocks.

**Producer side — feasible, moderate work.**

- `confluent-kafka[protobuf]` 2.16.1 with protobuf 6.33.6 is already installed, `grpcio-tools` (protoc) is already
  a dependency, and the Confluent wire framing is the same 5-byte header as Avro's (magic byte + schema id, the
  payload prefixed with the message-index bytes). A `WireProtobufSerializer` following the
  `WireAvroSerializer` pattern (resolve the schema id once at construction, encode directly) ports directly.
- The structural difference from Avro: the envelope's row payload is built **dynamically** from the source's
  columns, so each registration means assembling a `FileDescriptorProto` from `row_fields` (or generating and
  compiling a `.proto`) rather than passing a schema dict. confluent-kafka's own `ProtobufSerializer` needs
  protoc-generated classes, so it would be a custom serializer either way.
- The library's `encoding` validation accepts `json | avro` only (config.py), and sync.py branches on `avro` in
  three places (`_message_previews`, `_raw_messages`, `_produce_to_kafka`) — protobuf would be a fourth shape to
  design for the previews (decoded JSON vs Avro hex vs protobuf bytes).

**Targets.**

- **RisingWave — blocked.** The formats matrix (`docs.risingwave.com/ingestion/formats-and-encoding-options.md`)
  lists `DEBEZIUM` with `JSON` and `AVRO` only; `PROTOBUF` exists only under `FORMAT PLAIN`, and `FORMAT UPSERT`
  also accepts JSON/AVRO only. So a Debezium protobuf topic cannot give the target its upsert/delete semantics
  (`FORMAT DEBEZIUM ENCODE AVRO` today); a `PLAIN` protobuf source is append-only with no deletes.
- **StarRocks — blocked.** Routine Load's `format` property supports CSV, JSON and Avro only (confirmed against
  the docs, 4.x); the target asset already refuses non-Avro encodings outright.
- **Kafka Connect → Postgres — possible but needs image work.** The Debezium JDBC sink consumes any Connect
  `Struct`, and Confluent's `io.confluent.connect.protobuf.ProtobufConverter` exists — but the jar is not in the
  image (only the Avro converter and the Apicurio converters; `protobuf-java` is present only as the Debezium
  connectors' runtime dependency). Adding it would repeat the section 14.1 converter-jar exercise.

**Schema evolution inverts the demo's story.** The live schema-change showcase (add/rename/drop with
propagation) leans on Avro's dynamic registration. In protobuf: adding a column (new field number, optional) is
compatibility-fine; **renaming is inherently breaking** (a field-name change is a delete + add under BACKWARD
compatibility — the registry rejects it unless compatibility drops to NONE); drops need `reserved`. The
rename-propagation demo in particular would need a compatibility exception. Registration also goes through a
different registry API path than the ccompat v6 Avro calls the demo uses today (Apicurio and Redpanda's built-in
registry both have protobuf support, on separate endpoints).

**What protobuf would buy, and why it does not apply here.** Protobuf's real advantages are ecosystem-shaped:
it is the lingua franca of gRPC and cross-team service APIs (one `.proto` serves both RPC and Kafka, with
`protoc` codegen in a dozen languages), it distinguishes field-absent from field-default (Avro reaches for
`["null", T]` unions instead), and its tooling outside the data stack is broader. None of these materialize
here: the events have no service-side consumers, the targets are data engines where Avro is the first-class
citizen (RW's `DEBEZIUM ENCODE AVRO`, SR's `format = "avro"`, Connect's `AvroConverter`), and compactness is a
wash — both are compact binary formats and the produce-path cost was 100% serializer overhead, not format
(§14.1 and the 2026-11-09 serializer work). The framing: Avro's schema model is "data first, schema describes
it" — built for pipelines whose shape is discovered at runtime; protobuf's is "contract first, data conforms"
— built for APIs whose shape is agreed in advance. A reverse-ETL sync whose source schema evolves live is
squarely the first kind. The calculus would change if the same Debezium events ever gained gRPC /
Go / Java service consumers.

---

## 15. References

- Debezium JDBC sink connector documentation (`debezium.io`, JDBC connector reference).
- Debezium source: `debezium-sink` module, `KafkaDebeziumSinkRecord` (envelope detection, delete handling).
- Maven Central: `io.debezium:debezium-connector-jdbc` (plugin archive and published checksums).
- Redpanda docs: "Deploy Kafka Connect in Docker" / "Deploy Redpanda Connectors in Docker".
- Confluence, "Auto CDC API PoC" (space DnA, page 1088651694): the Delta + Change Data Feed + Auto CDC bridge for
  SCD2 history, compared in section 14.1.2.
- drt, a reverse-ETL tool tried against the same source table: [`docs/poc/REVERSE_ETL_DRT_COMPARISON.md`](REVERSE_ETL_DRT_COMPARISON.md).
- In this repo: [`docs/poc/REVERSE_ETL_CDF_POC_PLAN.md`](REVERSE_ETL_CDF_POC_PLAN.md), `dbt/models/sink_funnel_to_postgres.sql`,
  `orchestration/assets/postgres_sink_setup.py`.
