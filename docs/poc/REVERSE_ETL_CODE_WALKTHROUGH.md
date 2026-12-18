# Reverse-ETL sync: a code walkthrough (Dagster side)

*Written 2026-10-16, against the code as of that date (OSS Delta extraction, Avro encoding, cost meter all in). Updated 2026-10-19 for the delta-rs reconstruction backend — the OSS-Spark and SQL-warehouse branches described in the original are gone ([`REVERSE_ETL_SPARK_FREE_FINDINGS.md`](REVERSE_ETL_SPARK_FREE_FINDINGS.md) has the why and the measurements). Updated 2026-11-05 for the then-new delta state backend, on 2026-12-14 for the UC Iceberg state selection, and on 2026-12-18: all five demo syncs now read over Infra's open Delta Sharing share (`read_engine: delta_sharing`, library 0.2.26) — the SQL and vended delta-rs readers remain in the library as fallbacks. The vendored library is 0.2.26.*

> **2026-11-09 — the sync engine moved to the vendored library.** The fork this
> walkthrough describes (`orchestration/assets/reverse_etl_cdf_setup.py`, then
> ~1,500 lines, plus `reverse_etl_delta_reader.py`) was ported to the library
> `kaizen-dagster-reverse-etl` (repo `dagster-workspace`, vendored as a wheel in
> `vendor/`) and the demo switched over to it; the fork retired, leaving only the
> Statement-Execution helpers in `reverse_etl_cdf_setup.py`, and
> `reverse_etl_delta_reader.py` was deleted. The machinery descriptions below
> (§4-§8) remain accurate — the library is a near-verbatim port — but read the
> paths as their new homes: the sync asset is
> `kaizen_dagster_reverse_etl.components.cdf_sync.sync.build_sync_asset`, the
> delta reader is `kaizen_dagster_reverse_etl.core.delta_reader`, the wire/Avro
> layer is `kaizen_dagster_reverse_etl.core.wire`, state is
> `…core.state`. Line numbers still refer to the fork as of the writing date.*

> Current runtime image versions and their 2026-12-14 live validation are recorded in
> [`REVERSE_ETL_LIVE_DEMO.md`](REVERSE_ETL_LIVE_DEMO.md#validated-runtime-images-2026-12-14).

This walks through the Dagster implementation of the reverse-ETL sync: how one
Databricks Delta table's changes flow to Kafka and on to RisingWave and Postgres,
and how a single config object generates the whole thing for any number of syncs.
It explains the code as it is — file by file, function by function — for someone
who has to maintain or extend it.

The other docs cover behaviour and evidence; this one covers structure:

- What the sync does and why: [`REVERSE_ETL_CDF_POC_PLAN.md`](REVERSE_ETL_CDF_POC_PLAN.md)
- The Debezium JDBC sink and message encodings: [`REVERSE_ETL_DEBEZIUM_JDBC_SINK.md`](REVERSE_ETL_DEBEZIUM_JDBC_SINK.md)
- Databricks cost of every piece (measured): [`REVERSE_ETL_DBU_COST_NOTES.md`](REVERSE_ETL_DBU_COST_NOTES.md)
- Live demo and operating notes: [`REVERSE_ETL_LIVE_DEMO.md`](REVERSE_ETL_LIVE_DEMO.md)
- Using the reusable component on your own table: [`REVERSE_ETL_COMPONENT_GUIDE.md`](REVERSE_ETL_COMPONENT_GUIDE.md)
- Tool choices (drt/dlt/SaaS/OSS): [`REVERSE_ETL_TOOL_EVALUATION.md`](REVERSE_ETL_TOOL_EVALUATION.md)
- The notebook (option B) internals: the notebook at
  `/Users/s.gioldasis-si@devkaizengaming.com/reverse_etl_cdf_to_kafka` in the DEV workspace

---

## The 60-second map

| File | Role |
|---|---|
| `orchestration/defs/<label>/defs.yaml` | One small YAML per sync — the only thing you write to add a sync |
| `orchestration/components/reverse_etl_cdf_sync.py` | The reusable sync component: reads the YAML, builds the sync asset, the topic asset and the bootstrap job (docs/poc/REVERSE_ETL_COMPONENT_GUIDE.md) |
| `orchestration/components/reverse_etl_targets.py` | The released target components: RisingWave, Postgres (with the sink health side) and DuckDB — one YAML per concern |
| `orchestration/components/reverse_etl_cdf_demo.py` | The demo component: the full demo attribute set; builds the sync plus every demo asset and job |
| `orchestration/assets/reverse_etl_connections.py` | The env contract: one env-fed function per connection, read at call time — no Dagster resources anywhere |
| `orchestration/assets/reverse_etl_topic.py` | The topic asset: creates the change topic compacted when the component does not reuse an existing one |
| `orchestration/assets/reverse_etl_config.py` | `ReverseEtlSyncConfig` — every name a sync needs, derived from a label |
| `orchestration/assets/reverse_etl_defs.py` | The demo's builder (`build_demo_defs`): turns one config into assets, jobs, checks and schedules |
| `orchestration/assets/reverse_etl_demo_assets.py` | The demo's own assets: table setup and seed — they create infrastructure, so they are not part of the reusable sync |
| `orchestration/assets/reverse_etl_cdf_setup.py` | The heart: the sync asset, event building, Kafka production, the watermark state |
| `orchestration/assets/reverse_etl_state.py` | The watermark's storage interface: UC Iceberg (every demo sync, via PyIceberg with vended credentials), UC Delta (the library fallback), Postgres, or a local DuckDB file, behind one small protocol |
| `orchestration/assets/reverse_etl_delta_reader.py` | The delta-rs backend: per-commit-version snapshot diffs reconstruct the change feed — no Spark, no CDF read, no Databricks compute |
| `orchestration/assets/reverse_etl_change.py` | Demo changes (insert / update / delete / add column) |
| `orchestration/assets/reverse_etl_risingwave_setup.py` | The RisingWave target table + schema evolution |
| `orchestration/assets/reverse_etl_postgres_setup.py` | Postgres-side schema care: renames/drops on the target table, sink-task restarts |
| `orchestration/assets/reverse_etl_debezium_sink.py` | The Kafka Connect Debezium JDBC sink (Postgres) |
| `orchestration/assets/reverse_etl_duckdb_target.py` | The DuckDB file mirror: a stateless consumer that drains the topic and upserts the latest event per key |
| `orchestration/assets/reverse_etl_health.py` | `sink_healthy` asset check + its 5-minute schedule |
| `orchestration/assets/reverse_etl_initialized.py` | Setup/rebuild readiness: consumer lag zero and the snapshot row count in every selected target |
| `orchestration/assets/reverse_etl_reset.py` | The teardown (`reverse_etl_<sync>_reset_all`): clears downstream objects and the watermark while preserving Databricks tables for setup's compatibility checks |
| `orchestration/assets/reverse_etl_notebook_job.py` | Option B: triggers the Databricks notebook job |
| `orchestration/assets/databricks_optimize.py` | Shared Databricks plumbing: tokens, `_submit`/`_poll`, retry |
| `orchestration/assets/databricks_cost_meter.py` | Per-run metering of Databricks compute |
| `orchestration/definitions.py` | Top-level `Definitions` — merges the base defs with every sync's defs |

Mental model in one sentence: **a frozen config object names everything
`reverse_etl_<label>_<role>`; factory functions build assets and jobs from it; the
sync asset reads a Change Data Feed from the watermark to the table's latest
version, reshapes CDF rows into Debezium envelopes, produces them to one Kafka
topic (Avro or JSON), then moves the watermark — and both targets converge by
consuming that topic independently.**

### The engine is a vendored wheel

The engine and state implementations (`DeltaSyncState`, `IcebergSyncState`, `delta_state_ddl`,
`iceberg_state_ddl`, `azure_storage_options`, `SyncState`) do not live in this repo: they are the
`kaizen-dagster-reverse-etl` library from the dagster-workspace checkout
(APR-302), vendored as a wheel in `vendor/` so clones, CI and image builds
install it offline — no GitLab dependency. `pyproject.toml` points
`[tool.uv.sources]` at the wheel file and `uv.lock` records that path, so a
plain `uv sync --frozen` works everywhere.

When the library changes, rebuild and replace (from this repo's parent
directory; the wheel lands in the library's `dist/` first):

```bash
cd ~/Projects/dagster-workspace/libraries/kaizen-dagster-reverse-etl && uv build
cp dist/kaizen_dagster_reverse_etl-<version>-py3-none-any.whl \
   ~/Projects/risingwave-test/vendor/
```

If the version stayed the same, force the venv to pick up the new file (uv
cannot tell a replaced wheel from a cached one):

```bash
uv sync --reinstall-package kaizen-dagster-reverse-etl
```

If the version changed, also update the wheel filename in `pyproject.toml`
(`[tool.uv.sources]`) and run `uv lock` (a plain `uv sync` updates the lock).
The Dagster containers install the wheel at image-build time, so a new wheel
only reaches them after `1_up.sh` rebuilds the image (the containers mount
`/workspace` for code, but the venv is baked into the image).

---

## 1. One config object generates everything

`orchestration/assets/reverse_etl_config.py` defines a frozen dataclass:

```python
@dataclass(frozen=True)
class ReverseEtlSyncConfig:
    sync_name: str            # e.g. "reverse_etl_avro" — also the watermark key
    catalog: str
    schema: str
    source_table: str         # "reverse_etl_avro_source"
    state_table: str          # "reverse_etl_avro_state" — this sync's own watermark table,
                              # explicit per sync since the explicit-names refactor
                              # (decoupling plan §11)
    key_column: str           # "id" (the natural key, see below)
    source_columns: tuple[str, ...]  # empty for an existing table: the setup then only checks it exists
    kafka_topic: str          # "reverse_etl_avro_topic"
    connector_name: str       # "reverse_etl_avro_sink"
    postgres_table: str       # "reverse_etl_avro_target"
    risingwave_table: str     # "reverse_etl_avro_target"
    ...
    encoding: str = "avro"          # or "json"
    state_backend: str = "delta"    # library fallback; every demo sync explicitly selects "iceberg"
                                    # in defs.yaml: a per-sync UC Iceberg table, read and written by
                                    # PyIceberg over vended credentials. "delta" uses a UC Delta
                                    # table through delta-rs; "postgres" uses the shared
                                    # reverse_etl_sync_state table; "duckdb" uses a local file.
    targets: tuple = ("risingwave", "postgres")  # which target assets the demo builds;
                                    # "duckdb" adds a local file mirror (needs duckdb_target_path)
```

`ReverseEtlSyncConfig.for_name("avro", ...)` derives **every** name from the
label — tables, topic, connector, assets, jobs — so syncs never collide and the
label is visible in every system (Databricks, Kafka, Connect, Postgres,
RisingWave, Dagster). Handy properties build the FQNs and the Debezium envelope
name (`<sync_name>.<schema>.<source_table>`), and the Connect consumer group
(`connect-<connector_name>`).

Three deliberate details:

- **`key_column = "id"`** is the natural key, as of the rid retirement
  (2026-12-12): the surrogate `rid` identity column was a Delta/UniForm demo
  artifact the seeds had to populate explicitly, and since the UniForm migration
  it was a nullable passenger — the demo's sources no longer carry it. The setup
  creates the table with the key column leading the DDL (`BIGINT NOT NULL`, no
  identity), deduped against `source_columns`; a duplicate-keyed row is still a
  real, reachable state, and `_to_debezium_events` handles it (see §4).
- **`reset_name_prefixes` + `reset_schema`** are the teardown's safety allowlist
  (§8): the reset asset drops tables, a connector and a topic, and refuses to touch
  anything outside the prefix/schema.
- The config imports nothing from the asset modules — every asset module imports
  the config — so there is no cycle at this level.

### The YAML and the components

You never build the dataclass by hand. Two Dagster components
(`dg.Component, dg.Model, dg.Resolvable`) read one `defs.yaml` per sync under
`orchestration/defs/<label>/`:

- **`ReverseEtlCdfSync`** (`orchestration/components/reverse_etl_cdf_sync.py`) is the
  reusable one: it takes the table, the key column and the topic as given, builds exactly one
  asset — the sync — and needs only the postgres, databricks, kafka and registry resources. It
  creates nothing. Teams use it directly; docs/poc/REVERSE_ETL_COMPONENT_GUIDE.md is its guide.
- **`ReverseEtlCdfDemo`** (`orchestration/components/reverse_etl_cdf_demo.py`) is what this PoC
  deploys: the demo's full attribute set, split at the sync/targets seam (plan section 13, option
  C) into a `sync:` block — the reusable component's fields verbatim — and a `targets:` block (the
  target names and the selection), with the Dagster naming and the reset at the top level. It
  builds the sync (through the demo hooks) plus the table setup, topic, the selected targets (the
  RisingWave table, the JDBC sink with its health check, and/or a DuckDB file mirror), seed,
  make-change, and the setup/rebuild/sync/health jobs. The company sync's file is the shortest complete
  example:

```yaml
type: orchestration.components.reverse_etl_cdf_demo.ReverseEtlCdfDemo
attributes:
  name: avro                 # the label; derives the Dagster object names
  # The sync's own side of the seam -- the infrastructure names, explicit, so the
  # YAML reads as the inventory of what the sync touches in every system:
  sync:
    sync_name: reverse_etl_avro          # the watermark key + Debezium envelope prefix
    source_table: reverse_etl_avro_source
    state_table: reverse_etl_avro_state
    state_schema: sr_poc_vented_test2
    state_backend: iceberg     # every demo sync; library fallback is delta
    read_engine: delta_sharing
    sharing_profile: /secrets/sharing/open_sharing_test.share
    sharing_share: open_sharing_test
    kafka_topic: reverse_etl_avro_topic
    encoding: avro             # Confluent wire format + staging registry
    propagate_drops: true
    catalog: de_dev
    schema_name: sr_poc_vented_test2
    source_columns: ["id BIGINT NOT NULL", "value STRING", "updated_at TIMESTAMP"]
    seed_statements: [...]     # optional demo rows (MERGE/UPDATE/DELETE)
  # The downstream side of the seam: the target names and the selection.
  targets:
    connector_name: reverse_etl_avro_sink
    postgres_table: reverse_etl_avro_target
    risingwave_table: reverse_etl_avro_target
```

The infrastructure names are explicit required attributes (plan section 11); only the
Dagster object names derive from the label, each overridable. `sync_name` is the watermark
key and the Debezium envelope prefix — changing it for an existing sync restarts that sync
from the beginning.

## 2. From YAML to Dagster definitions

`build_demo_defs(cfg)` (`reverse_etl_defs.py`) is the demo's assembly
point. Per sync it builds:

- **assets**: `table_setup`, `sync` (via `build_sync_asset`, §3), `risingwave_target`,
  `jdbc_sink`, optionally `topic_setup` and `seed`, plus the `make_change` asset;
- **the setup job** (`define_asset_job` with an explicit `AssetSelection` of the
  asset *names*) — selection by `AssetKey` name, not asset objects, so the shared
  topic asset built elsewhere can still be part of the job;
- **the reset job**, **the change job** (one-asset `define_asset_job`),
  **the health check** and its 5-minute schedule.

`orchestration/definitions.py` then does
`load_defs(reverse_etl_yaml_defs, ...)` over every `defs.yaml` and merges the
result into the project's `Definitions`. Adding a sync = adding one YAML file.

## 3. The sync asset — the heart

`build_sync_asset(cfg)` (`reverse_etl_cdf_setup.py`) builds the single sync
asset — since 2026-10-19 there is one backend, the delta-rs reconstruction
(§6); the former OSS-Spark and SQL-warehouse branches are deleted
([`REVERSE_ETL_SPARK_FREE_FINDINGS.md`](REVERSE_ETL_SPARK_FREE_FINDINGS.md) records why and what they measured).
The asset skeleton:

0. **Spark-free no-op pre-check**: before anything heavy, the sync reads the
   source's current version — through UC metadata for the SQL engine, or delta-rs for the
   delta-rs engine — and the watermark from the state backend (`precheck_versions`), and ends
   the run when they are equal: a schema change is always a commit, so an
   unchanged version cannot hide one. A no-op sync costs ~8s instead of ~17s,
   whose floor was the Spark session start. The token and the storage location
   it needs come from a small disk cache (`dagster_storage/`, TTLs 45min/10min —
   `_get_token_cached`/`get_table_location_cached`). The reset job **clears
   this cache** after dropping the tables — a drop+recreate moves them to new
   storage locations, and a cached location would point at the dead tables (a
   green no-op that silently skips everything; bit us live). An incremental check is
   bounded by a 5s watchdog and fails open — any problem with it simply runs the full
   sync. A forced snapshot instead waits for its mandatory version read on the same
   Delta session; timing that read out would only repeat work the snapshot must do.
1. **Read the watermark** from the state backend (`reverse_etl_state.py`). Every demo sync
   selects `state_backend: iceberg`: its own UC Iceberg table `cfg.state_fqn` (for example
   `de_dev.sr_poc_vented_test2.reverse_etl_avro_state`), read and written by PyIceberg through
   the UC Iceberg REST catalog with vended credentials — no direct storage identity and no
   steady-state warehouse statement. The library fallback is `delta` (a UC Delta table through
   delta-rs); Postgres and local DuckDB are also supported. All backends keep one append-only
   row per run and read the freshest.
   `last_commit_version` for this `sync_name`. `None` means first run. The state
   is **append-only**: every
   sync appends one row (a cheap single-commit insert — the read-modify-write
   `MERGE` this replaced cost ~2s per real sync), and the read takes the *freshest*
   row for the sync. History accumulates harmlessly — one auditable row per sync —
   and the no-op pre-check picks the max the same way. For Iceberg state, the first
   read reuses the table handle that `require()` has just loaded and schema-validated;
   every later operation reloads it, preserving read-your-write behavior.
2. **First-run policy**: if `REVERSE_ETL_BACKFILL_VERSION` is set, backfill from
   that explicit version (`_resolve_backfill_version`); else if the table's
   earliest available version is 0 (full history intact) backfill from the
   beginning; else *baseline* at the current version and sync nothing historical —
   the CDF only contains what retention kept.
3. **Read the changes** since `last_version + 1` (see the watermark note below),
   unless there are no new commits — checked *before* reading, because both
   `table_changes()` and `readChangeFeed` error past the table's latest version
   (`DELTA_CDC_START_VERSION_AFTER_LATEST`) rather than returning empty.
4. **Group CDF rows into Debezium envelopes** (`_to_debezium_events`, §4).
5. **Schema evolution (adds)**: for every event-bearing chunk, read the source's
   columns *pinned to that chunk's top commit* (`get_row_fields(source_location,
   version=chunk_to)`) and `add_missing_columns()` on RisingWave (and, when the
   sync selects the `starrocks` target, `add_missing_columns_to_starrocks` — the
   column ALTERed in, then the Routine Load rebuilt replaying from the topic's
   beginning so already-consumed events land) *before*
   producing — a reader only fills a column from messages read after the
   column exists. Per chunk, not once for the run: a schema change between
   chunks must reach the later chunks' envelopes, or the projection silently
   drops those values (verified live 2026-10-19, findings doc §2.7). The pin
   itself is not cosmetic either: a `RENAME COLUMN` committing between the data
   read and a "live" schema read names the envelope's columns with the new
   schema while the rows still carry the value under the old name, and the
   projection silently nulls it (findings doc §2.6).
6. **Produce to Kafka** (`_produce_to_kafka`, §5).
7. **Drop & rename propagation** (`_propagate_column_drops`, before the state write): when
   `propagate_drops` is on, diff the current source columns against `last_schema`
   — the JSON column list the state row has recorded since the previous sync. A
   column present there but absent from the current read is positive evidence of
   a change (a partial or failed schema read can never trigger one). A second
   diff — the schema the events were actually enveloped with against the final
   one — catches renames and drops landing *inside* the unsynced window, after
   the last data event, which `last_schema` (recorded before those columns
   existed) can never see; the two diffs' results are merged, with the event-era
   record adjusted by the state diff's changes first so nothing propagates
   twice. Since the
   ids landed in `last_schema`, the diff is rename-aware: the state records each
   column's `delta.columnMapping.id` (`{"name": ..., "id": ...}`; the reader
   tolerates the original name-only format), and the reader fetches the
   current ids with delta-rs (`get_column_ids` — Spark's DataFrame
   schema strips field metadata, verified back when the sync ran on OSS Delta
   Spark, but delta-rs preserves it, so this is a ~0.2s
   local read rather than a Spark log-scan; the id is what survives a
   `RENAME COLUMN`). A recorded column whose id reappears under a new name is a
   **rename**: RisingWave gets `rename_columns_in_risingwave` — `ADD COLUMN` the
   new name, `UPDATE` it from the old (data survives; the column moves to the
   end), then drop the old `<col>_ts` companion and the old column. Postgres
   gets `rename_columns_in_postgres` — a native `RENAME COLUMN`, or a copy of
   the data plus a drop of the old column when the sink's schema evolution
   already created the new one (empty) while the rename was pending — followed
   (when the sync selects the `starrocks` target, as the demo's `delta` sync
   does) by `propagate_schema_changes_to_starrocks` for StarRocks: a native
   rename, plus the Routine Load rebuilt pinned at the old job's progress so
   nothing replays — see [STARROCKS_SERVING_LAYER.md](STARROCKS_SERVING_LAYER.md)
   §12 —
   by a sink connector task restart: the JDBC sink caches the table schema in
   memory, and a rename behind its back fails the next message exactly like a
   manual column drop. In the copy-and-drop case the new column stays where the
   evolution put it — last — so on both targets a raced rename ends with the
   column at the end; positions are cosmetic, everything maps by name. Both
   registrations go through `_registration_fields`,
   which keeps every column the targets still have: RisingWave rebinds the
   whole table against the registry's latest schema on every `ADD COLUMN` and
   rejects the statement while a table column is missing from it, so a schema
   built from the source's new names alone would shed a pending rename's old
   name and fail the add path in the same sync (verified live). A recorded
   column with no surviving id is a
   **drop**: dropped from RisingWave (`drop_columns_from_risingwave`, which
   takes the pre-0.2.8 wire's generated `<col>_ts` companions down first, in
   case the table still carries them) and from Postgres
   (`drop_absent_columns`, the broader "not mirrored any more" rule, which also
   re-drops a column a sink replay might resurrect — the sink creates that table
   purely from message fields, so it has no designed extras). The
   warehouse/notebook path cannot read the ids (no column metadata in
   `information_schema.columns`), so renames stay drop + add there.
8. **Write the watermark and `last_schema`** — only after produce returned
   success, and only when the version actually moved (no-op syncs skip the
   write). The written `last_schema` carries the ids, so the next sync can tell
   a rename from a drop.
9. Emit run metadata (events synced, op counts, commit version, columns dropped
   and renamed, message previews, extraction, and the cost entries from the
   meter, §9).

**Watermark semantics** — the subtle part, commented in the asset:
the reconstruction's version range is **inclusive**, and
`last_version` was already fully processed by the previous run, so the next read
starts at `last_version + 1`. Resuming from `last_version` itself would re-deliver
that version's rows. On a first-run baseline with no rows, the watermark is set to
the table's *current* version so the run is still a real checkpoint. And when the
read comes back **empty but the version advanced**, the commits were schema-only —
the reconstruction emits no rows for an `ADD`/`DROP COLUMN` — so the watermark still
moves to the current version. (Letting it strand on the old watermark was a live
bug: the schema commit was re-read by every sync forever, and drop propagation
never saw it.)

The reads themselves are `read_changes()` in `reverse_etl_delta_reader.py` (§6):
file-set comparison per commit version, new files only for append-only commits,
full snapshot diff for rewrites. The comparison baseline for this path is the
Databricks **notebook** (`reverse_etl_notebook_sync_job`, Spark + `readChangeFeed`
inside the workspace) — the SQL-warehouse branch was deleted with the refactor,
its measurements preserved in [`REVERSE_ETL_DBU_COST_NOTES.md`](REVERSE_ETL_DBU_COST_NOTES.md) and
[`REVERSE_ETL_SPARK_FREE_FINDINGS.md`](REVERSE_ETL_SPARK_FREE_FINDINGS.md).

## 4. Building Debezium events — `_to_debezium_events`

CDF says an update is **two rows** (`update_preimage` + `update_postimage`,
sharing key and `_commit_version`). Consumers want one `before/after/op` envelope.
The function groups raw CDF rows by `(row key, commit version)` — by *group key*,
not by adjacency, because `table_changes()` documents no ordering — and pairs
pre/postimages with `zip_longest` *positionally*.

Why so careful: the source table has no enforced uniqueness on the business key,
so one commit can touch several physical rows sharing a key
(`UPDATE ... WHERE id = 1` matching two duplicates → two pre/postimage pairs, both
keyed `id=1`). Grouping accumulates **lists** per change type (an early dict-based
implementation silently kept only the last row of each type per commit) and pairs
positionally, reconstructing N update events for N duplicate rows.

Output shape, exactly what Debezium consumers expect:

```python
{"before": {...} | None, "after": {...} | None, "op": "c"|"u"|"d",
 "source": {"commit_version": int, "commit_timestamp": str}}
```

CDF's own `_change_type`/`_commit_*` columns move into `source` — Debezium puts
event metadata there, not in row content.

## 5. Producing to Kafka — `_produce_to_kafka`

One producer per producing run. Incremental runs create it before the CDF read
only when there is something to read, so an idle no-op opens no producer. In 0.2.22
a forced snapshot instead creates it **immediately after the topic check**, letting
its TLS/SASL handshake to the staging brokers (~9 s over VPN) overlap state/source
setup and the mandatory current-version read as well as the snapshot read. Encoding is
config: `avro` (Confluent wire format, schemas under `<topic>-key` /
`<topic>-value` on the staging Apicurio's `/apis/ccompat/v7`) or `json` (Kafka
Connect JSON with the schema embedded per message).

Schemas are **not re-registered when unchanged**: `_schema_already_registered`
compares the registry's latest version against the built schema (parsed, so key
order cannot false-negative), and when both subjects already hold identical
schemas the serializers run with `use.latest.version` instead of auto-registering.
On any registry error the check fails open — register anyway, exactly as before.

The delivery guard is the load-bearing detail:

```python
producer.produce(..., on_delivery=lambda err, msg: delivery_errors.append(str(err)) if err else None)
undelivered = producer.flush(timeout=120)
if undelivered or delivery_errors:
    raise RuntimeError(...)
```

`produce()` only enqueues; failures surface later in librdkafka's threads. The
callbacks + the bounded `flush` fail the run **before the watermark append that
follows**, so the next sync replays the same version instead of silently skipping
events that never reached the topic. Replays are harmless: both targets upsert by
key. (This was added after a broker blip proved the failure was silent — see
[`REVERSE_ETL_DEBEZIUM_JDBC_SINK.md`](REVERSE_ETL_DEBEZIUM_JDBC_SINK.md).) The producer itself is tuned for volume
syncs: lz4 compression on the wire, 50ms linger so librdkafka batches, and raised
queue/batch ceilings — the final `flush` absorbs the linger, and a one-event demo
sync never notices it. The chunked sync (`flush=False` per chunk) enqueues as it
reads and calls `_flush_producer` **once, after the last chunk**: the broker
transfers while the next chunk's Spark read runs instead of every chunk paying
its own round-trip.

## 6. The delta-rs backend — `reverse_etl_delta_reader.py`

The zero-Databricks-compute module. (Live proof across all four syncs, the
performance comparison against the Spark era, and the when-to-use-which
assessment live in [`REVERSE_ETL_SPARK_FREE_FINDINGS.md`](REVERSE_ETL_SPARK_FREE_FINDINGS.md).)

The reconstruction: for each commit version in the requested range, diff the
snapshot at v-1 against the snapshot at v (two column-pruned scans) and emit
CDF-shaped rows — `insert`, `update_preimage` + `update_postimage` pairs,
`delete` — ordered by `_commit_version`, which is what
`readChangeFeed`/`table_changes()` do internally for tables without the CDF
feature. Two design points worth keeping:

- **Per-version diffing is required for correctness.** A key deleted in one
  commit and reinserted in the next must emit both events; a diff over a whole
  range would net them out to nothing. The sync still chunks the range
  (`_version_chunks`, `REVERSE_ETL_CDF_CHUNK_VERSIONS`) and streams
  read → produce → read with `flush=False` and per-chunk heartbeat lines —
  that machinery lives in the sync asset body (`reverse_etl_cdf_setup.py`) and
  is unchanged from the Spark days.
- **Rewrite windows diff only the rewritten file pairs** (2026-10-19, after the
  full-snapshot wall was measured). A commit's log names exactly which files it
  removed and added; the changed rows live only in those pairs, so the rewrite
  path reads the removed files as the pre-image and the added files as the
  post-image and diffs those — memory and I/O sized by the touched files, not
  the table. Rows in untouched files cannot have changed, compaction's pairs
  diff to nothing, and a pre-image needs no carry-forward state: the removed
  files already hold the rows as of one version earlier. Partitioned tables
  and no-Azure-filesystem runs keep the full-snapshot diff as the fallback
  (correct at any shape). Verified live: update and delete windows emit the
  same events the full-snapshot diff emitted (findings doc §6).
- **Deletion vectors are read, not refused** (2026-10-20, after the reader
  spent its first weeks refusing them). A DV-only commit — Delta marking rows
  dead inside an existing file — re-adds the SAME data file, which path-set
  comparison reports as no change, so on DV tables the reader takes each
  commit's real actions from its JSON log entry (`_commit_actions`) and
  filters every touched file's rows through its deletion-vector keep-mask
  (`_dv_masks`: delta-rs's `deletion_vectors()` decodes the payloads). The
  mask must be the one in force at the diffed version — a file's DV evolves
  commit by commit — so pre-images read the masks of the version-1 handle,
  cached per version. Verified live on a Databricks DV table: DV deletes and
  updates emit correct events, a second DV on the same file diffs against the
  previous mask, and OPTIMIZE's compaction (which clears DVs) diffs to
  nothing. Partitioned DV tables read raw with their partition columns
  injected from the add actions' typed partition values (`_partition_values`:
  delta-rs reports them in their schema types — a DATE partition arrives as
  date32 — the same contract the snapshot read produces; verified live with a
  DATE + STRING partitioned DV table, full event replay matching the
  warehouse). DATE columns anywhere in a source are now normalized to ISO
  strings like the SQL path produced. One constraint remains: the Azure
  filesystem must be available — delta-rs's own scan of DV tables is not
  trusted for the sync (1.6's pyarrow engine refused them outright; 1.7's
  datafusion engine scans them with masks applied, but that path is not
  live-verified against ADLS yet), so a no-Azure DV source is refused with
  a clear message. The demo tables keep DVs off at creation (simpler
  protocol).
- **Schema changes need no bisection.** Snapshot reads do not error on
  incompatible schema changes the way CDF reads do: an added or dropped column
  reads as `None` on the other side and never false-positives an event (the
  row-diff compares values, treating an absent column as null). Drop
  propagation onto the targets is unchanged (evidence-gated via the state
  table's `last_schema`, `get_column_ids` for renames).

Function contract, mirroring the deleted Spark module:

- `read_changes(cfg, location, since_version, until_version)` — the
  reconstruction; the caller pins `until_version` to the source's current
  version so the read range matches the watermark exactly. Every `TIMESTAMP`
  column is rendered into a microsecond UTC string before comparison, so a
  datetime-vs-formatted-string mismatch can never read as a change.
- `_read_state` (in the library's sync asset) — the state read through the `SyncState`
  backend. Current demo: `IcebergSyncState` at the sync's own UC Iceberg table
  `cfg.state_fqn`, through PyIceberg with vended credentials. The library fallback is
  `DeltaSyncState`; Postgres and local DuckDB remain available. All four use append-only
  rows, freshest wins. The pre-check reuses its state values; `_read_state` is the fallback
  when that pre-check cannot run, and `_write_state()` appends through the same backend.
  The earlier migrations — Delta to Postgres, back to Delta, then to Iceberg — were driven
  first by writer-protocol constraints and finally by removing direct storage identity.
  The demo's Iceberg tables are created and unlocked at setup, then need no warehouse for
  steady-state reads or writes.
- `get_current_version` / `get_earliest_available_version` — `DeltaTable
  .version()` for the latest; a bisection on `load_as_version()` for the
  earliest, where "loadable" means exactly what the reconstruction needs: a
  version readable as a snapshot, through commit files or a checkpoint. Any
  load failure that does not look like an unavailable version re-raises — a
  wrong "earliest" would silently corrupt the first-run backfill decision.
- `get_row_fields(location, version=None)` / `get_column_ids(location,
  version=None)` — the schema reads, current by default. The sync passes the
  version it is reading: schema and data must come from the same commit, or a
  rename landing mid-run nulls values under the renamed column (findings doc
  §2.6).

Every versioned read goes through `_version_handle(location, version)` — a
fresh `DeltaTable` constructed *at* that version, so schema, add actions and
data are consistent by construction (a reused handle across `load_as_version()`
jumps is one less thing to reason about, at the cost of one handle construction
per version; log replay is checkpoint-bounded). Per-version commit timestamps —
the envelope's `source.commit_timestamp` — come from a `{version: timestamp}`
map built once per read from the *current* handle's full `history()`, keyed by
each entry's version field: on a version-pinned handle, `history()` mislabels
entries (the version field shifts by the pin, and `history(1)` reports the
newest commit's fields under the pinned version's label — findings doc §2.5).

One verified delta-rs finding shapes the read path: **1.6.6 does not apply the
columnMapping physical→logical rename for warehouse-written column-mapped
sources** (columnMapping as a writer feature, no reader features — verified on
both the UniForm v2 and the plain column-mapped flavor) — `to_pyarrow_table()`
returns the logical schema with every value None. The reader detects the
all-None scan and re-reads the snapshot's parquet files directly, renaming via
`delta.columnMapping.physicalName` with pyarrow's `AzureFileSystem` (the same
service principal); on DV tables the raw re-read also applies each file's
deletion-vector keep-mask, since the raw parquet still holds DV-deleted rows. The earlier claim that "OSS Delta reads column-mapped tables
fine" held for plain column-mapped tables and is wrong for this UniForm v2
shape — hence the fallback.

## 7. The SQL-warehouse plumbing — `databricks_optimize.py` + `_run_sql`

`databricks_optimize.py` holds the shared plumbing: `_get_token()` (client-credentials
against the tenant), and the Statement Execution API calls `_submit` / `_poll`
(with `_with_retry` — one retry on `ConnectionError`/`Timeout` for VPN blips; the
comment documents that a retried statement may execute twice, which every demo
statement tolerates). `_run_sql` in `reverse_etl_cdf_setup.py` wraps those in a
timed envelope that feeds the cost meter (§9) and `_with_all_chunks` pages the
result. `_rows_as_dicts` flattens a response into plain dicts.

## 8. The supporting assets and jobs

All factories take the config and return Dagster objects; all names come from it.

- **`build_table_setup_asset`** (`reverse_etl_demo_assets.py`) — validates existing source/state metadata and
  reuses compatible tables without warehouse DDL. It creates missing tables and recreates incompatible
  demo-owned ones; an incompatible external source fails without being dropped. Created sources have the
  properties the whole design rests on: `delta.enableChangeDataFeed`, column
  mapping, deletion vectors off — plus the identity key — and the watermark state
  table. Since 2026-12-13 the source shape is **per sync**: the four UniForm
  sources add UniForm/iceberg compat (StarRocks reads them through
  `databricks_uc` and the share's Iceberg face); the delta sync's source is
  **catalogManaged Delta without UniForm** — the real tables' shape — read by the
  `delta_sharing` engine, which handles catalogManaged natively (2026-12-18; before
  that the vended delta-rs engine required dropping UC's automatic
  `catalogManaged` upgrade right after CREATE — delta-io/delta-rs#4549 — and
  polling the log until the removal published, ~2s measured; the sharing engine
  needs none of that, so the asset keeps the stamp). For the delta backend the
  state table is the
  sync's own UC Delta table `cfg.state_fqn`, created with one warehouse
  statement — `delta_state_ddl()` with `delta.enableDeletionVectors` and
  `delta.enableRowTracking` disabled, the Databricks defaults delta-rs cannot
  read or write — because a managed UC table cannot be created through the UC
  REST API from outside Databricks; delta-rs does everything after that. The
  read or write — because a managed UC table cannot be created through the UC
  REST API from outside Databricks; delta-rs does everything after that. **All five demo syncs**
  use the **iceberg** state backend (a per-sync UC Iceberg table,
  `iceberg_state_ddl()` plus the unlock ALTER, read and written by pyiceberg over
  vended credentials; the demo patches the DDL with `IF NOT EXISTS` and tolerates
  the already-unlocked ALTER on re-runs). The Postgres state table
  (`reverse_etl_sync_state`, `get_postgres_connection`) is
  still created for the postgres backend.
- **`build_seed_asset`** — optional demo rows (the YAML's `seed_statements`,
  `{source_table}` substituted). Seeded demo sources run `TRUNCATE` plus one final-row
  `INSERT` in a single non-atomic `BEGIN ... END` request, preserving the two commits while
  avoiding a second warehouse round trip (`BEGIN ATOMIC` does not permit `TRUNCATE`). A live
  rebuild measured the scripted Delta seed at 2.45s versus 7.1s for the two requests, with
  `DESCRIBE HISTORY` confirming `TRUNCATE` then `WRITE` and exactly two final rows. Company
  has no seed asset and is never truncated. Setup/rebuild then forces a current-version
  snapshot instead of reconstructing those commits or older history.
- **`build_change_asset`** — one asset (in its own `define_asset_job`) applying a
  demo change: `insert`/`update`/`delete` target the row with max `id`; `add_column`
  `DESCRIBE`s first and only adds columns that don't exist, so re-clicking it is a
  no-op; `rename_column` flips the highest `new_col_<n>` to `renamed_col_<n>` (and
  clicking it again renames that back) so the demo cycle add → rename → drop composes;
  `drop_column` drops the highest-numbered `new_col_<n>` or `renamed_col_<n>`. The
  configured columns are never touched by the rename/drop ops. This is an *asset*
  (not an op) so its run metadata — including its measured warehouse seconds and the
  exact SQL it ran (`databricks_change_sql`, which the demo page shows under the
  result) — is queryable.
  The ops stay inside what Delta natively supports, which is narrower than it
  looks: **adding a column** is always allowed (metadata-only; existing rows read
  `NULL`); **dropping, renaming, and reordering columns require column mapping**
  (without it Delta refuses `DROP COLUMN` — legacy readers match columns by name
  and would break). With mapping (`delta.columnMapping.mode = name`, set on every
  demo table) a drop or rename is a logical schema edit: each column carries a
  stable `delta.columnMapping.id` and physical name, so old Parquet files stay
  readable and the change touches no data. **Type changes** are widening-only
  (`byte→short→int→long`, `float→double`, recent versions); anything lossy would
  need a table rewrite and has no `ALTER`.
- **`build_risingwave_table_asset`** — creates the RisingWave target
  (`CREATE ... INCLUDE timestamp AS rw_event_timestamp` style upsert/delete table,
  `FORMAT DEBEZIUM ENCODE AVRO/JSON` per encoding). `add_missing_columns()` is the
  schema-evolution helper the sync calls before producing; with Avro it registers
  the new schema version *before* altering the table, because RisingWave validates
  new columns against the registry schema — and the registration keeps every column
  the table still has (`_registration_fields`), since RisingWave rebinds the whole
  table against the registry's latest on every `ADD COLUMN` (a pending rename's old
  name or a pending drop must not be shed mid-flight). Registration must make the
  built schema the registry's *latest*, not just present: registries dedupe by
  content, so re-registering a schema whose bytes already exist as an older version
  (the demo's second add → rename → drop → add cycle) is a no-op that leaves the
  latest behind and RisingWave rejects the column. `_register_avro_schemas` decides
  from the register's returned schema id against a snapshot read BEFORE the write —
  the registry's latest-version read lags its writes by seconds, so a post-write
  verification raced its own register (seen live); when the returned id matches an
  older version, the versions after it are soft-deleted and the register repeats,
  landing the dedup on that version as the latest. Soft delete keeps the content
  resolvable by id, so messages already on the topic still deserialize (all
  verified live 2026-10-19; findings doc §2.8). The asset logs token, source-schema,
  registry, CREATE and row-count timings separately; one cold Delta breakdown was
  0.40s / 2.43s / 0.60s / 9.25s / 0.03s, identifying streaming-table creation—not
  the setup-time count—as the cost to investigate.
- **`build_debezium_sink_asset`** — PUTs the connector config to Kafka Connect
  (`reverse_etl_avro_sink`, Debezium JDBC sink, `tasks.max` from config), waits for
  Connect, then polls the connector every second until it reaches `RUNNING` (the old
  three-second poll added a fixed delay to every rebuild). Postgres-side schema
  evolution is the sink's own feature.
- **`build_sink_health_check` + `build_sink_health_job_and_schedule`** — an
  `@asset_check` on the sink asset: connector/task states via the Connect API and
  consumer-group lag via Kafka admin, on a 5-minute schedule. Setup/rebuild selections
  exclude this duplicate check; the final readiness gate is stronger and the standalone
  health job/schedule remain available. Reads no Databricks anything (verified in the
  cost audit, [`REVERSE_ETL_DBU_COST_NOTES.md`](REVERSE_ETL_DBU_COST_NOTES.md)).
- **`build_reset_asset`** — one `reset_all` asset the rebuild job chains ahead of setup:
  delete connector, drop RisingWave and Postgres tables, delete topic + consumer group,
  delete registry subjects, clear this sync's watermark, and clear the location cache.
  Connector deletion stays first; the independent Kafka/RisingWave/Postgres/registry
  cleanup branches then overlap in a four-worker thread pool. Standalone teardown clears
  the watermark only after every branch succeeds. Rebuild defers that delete for compatible
  sources: the forced snapshot writes a newer cursor after delivery. Table setup still clears
  an existing state store when it recreates a source, whose Delta version can restart at zero.
  Table setup, seeding, and the RisingWave/StarRocks target assets use the library's
  45-minute shared token cache instead of each requesting a fresh AAD token; a reset
  may invalidate that cache along with locations, and a fresh request remains the fallback.
  Setup/rebuild also opts into seed prefetch: after source/state validation, table setup
  starts the seed script on a per-run future so it overlaps JDBC/RisingWave setup. The
  background path uses the unmetered SQL helper to avoid corrupting the process-wide cost
  meter; the seed asset waits, records the statement durations and raises any error before
  the sync can start. Standalone table setup does not prefetch.
  Databricks source/state tables are deliberately preserved for setup's compatibility
  validation. Every demo sync uses Iceberg state: the clear runs through PyIceberg and
  tolerates a not-yet-created state table. For the SQL backends it is a
  `DELETE … WHERE sync_name = %s` on the shared `reverse_etl_sync_state` — never a
  `DROP TABLE`, which would wipe every other sync's watermark. Every name must match
  `reset_name_prefixes`/`reset_schema` or the asset raises before touching anything.
- **`build_initialized_asset`** — consumes the sync's returned snapshot event count and
  completes only when JDBC lag is zero and every selected target has exactly that many
  rows. The independent lag/count checks run concurrently in each polling round.
  StarRocks additionally needs a running Routine Load at the latest source position.
  This closes the old false-success window where startup ended with an empty
  serving table. StarRocks progress is the last consumed offset, so it is caught up at
  `Progress + 1 == LatestSourcePosition` (`OFFSET_ZERO` means no consumed offset). The
  demo Kafka Connect worker sets `OFFSET_FLUSH_INTERVAL_MS=1000`; the 60s default made
  otherwise-ready JDBC sinks hold this gate for about a minute. The reverse-ETL
  StarRocks init also sets `routine_load_scheduler_interval_millisecond=1000` and
  `routine_load_task_consume_second=1` (defaults 10000 and 15). Delta's own Routine Load
  overrides the consume window to 3s because cold remote-Kafka consumers repeatedly hit the
  1s limit before EOF. A full cold A/B cut Delta from 72.6s to 48.3s and readiness from 20.8s
  to 3.0s, with zero aborted tasks instead of three. Lowering the 12s Kafka timeout did not
  improve startup and is not changed. The Routine Load DDL uses
  `max_batch_interval = "5"`, the supported floor: SR 4.2 otherwise idles an empty
  pre-snapshot load for the default 10s before rescheduling. Lag checks batch latest
  and any needed earliest offsets through `AdminClient.list_offsets` instead of doing
  two per-partition queries. Each readiness asset also creates its Kafka consumer/admin
  and StarRocks connection once and closes them on exit; subsequent Kafka lag polls
  measured about 0.2s versus 1.9s with fresh clients, and StarRocks polls about 0.08s
  versus 0.3-0.45s. The readiness retry interval is 250ms so a consumer that finishes just
  after a check is not held for a full extra second. The standalone health check still uses
  a one-shot consumer. Faster Docker healthcheck polling was also tried, but two cold runs showed no
  measurable container-phase improvement, so those intervals remain unchanged.
  The demo also moves the
  JDBC, RisingWave and StarRocks targets upstream of the snapshot, so their consumers
  ingest while the sync reads and produces. A just-created Postgres or RisingWave table
  can briefly be absent from a fresh connection; readiness treats that as zero rows and
  retries rather than failing the run. The measured four-sync rebuild fell from 53s to
  45s, with Delta at 39.7s and readiness at about 2s. The subsequent full cold start
  took 103s: 43s for containers/readiness and 59s for recovery, including all five
  rebuilds in 56s. Cold Delta took 50.5s; its snapshot remained 16.3s, while cold
  RisingWave setup/catch-up and the extra StarRocks target accounted for the increase.
  Two later cold runs under heavier host/external load took 165s and 156s: their
  snapshot steps took 21-32s and RisingWave CREATE reached about 10s, so absolute cold
  totals remain highly environment-dependent. Delta initialization still fell from
  11.3s to 6.9s between those runs, and the final warm rebuild verified readiness in
  2.0-2.2s for CDF, orders and Delta. After scripted seeding and 250ms readiness retries,
  the final warm Delta check completed in 38s (41s wrapper), versus 42-44s before those
  changes. After seed prefetch and 0.2.21's single-session forced version read plus one-load
  Iceberg startup, a later warm Delta rebuild completed in **35s (39s wrapper)**. With 0.2.22's
  early forced-snapshot producer, a same-session Delta A/B measured 42s/49s and 41s/50s on
  0.2.21 versus 40s/48s, 39s/43s and 38s/41s on 0.2.22 (Dagster/wrapper). The subsequent
  four-sync rebuild passed every readiness gate in 61s overall. Full-demo StarRocks init and
  the reusable target component's default ordering are unchanged.
  A later full cold-start A/B with the warm worker disabled/enabled produced **87s/86s** rebuild
  wrappers and **94s recovery in both modes**, ruling out the idle worker as the rebuild regression.
  After a 157s cold start with 61s readiness and ~17s default launches, dangling-image/build-cache
  cleanup plus an OrbStack restart restored the same code to **105s total**: 43s readiness, 57s
  rebuild wrapper, 61s recovery, and 1s final setup, with launches back to **4.5-4.7s**. Delta's
  51.3s body was then above the previous 46s best body, leaving the total 2s above the then-record 103s. All
  readiness gates passed; peak webserver memory was 2.49 GiB with no OOM, memory-limit, or CPU
  throttling. These absolute times remain sensitive to host/Docker condition and remote latency.
- **Option B** (`reverse_etl_notebook_job.py`) — `reverse_etl_notebook_sync_job`
  finds the `reverse_etl_notebook_sync` Databricks job by name, optionally adds
  missing RisingWave columns first, runs it with the sync's label as a parameter,
  and waits. The notebook repeats the config's Databricks-side values as widget
  defaults (it cannot import this repo) — the config is the source of truth.
  Since 2026-11-05 it is no longer legacy: it derives the same per-sync state
  table name the asset uses (`reverse_etl_<label>_state`, the widget's default),
  so it runs against the current stack for every label as a comparison path.
  Caveat worth keeping: never trigger the notebook and the asset on fresh source
  changes at once — they share the watermark. The notebook upserts its watermark
  row (`MERGE`) while the asset appends; both reads take the freshest row
  (`ORDER BY last_commit_version DESC LIMIT 1` on the notebook side).

## 9. The cost meter — `databricks_cost_meter.py`

A per-process accumulator. `_run_sql` records every warehouse statement's wall
time; every instrumented asset/op calls `meter_reset()` at entry and emits
`databricks_warehouse_seconds` / `databricks_statements` (+ `databricks_compute`,
and `databricks_cluster_seconds` on the notebook path) as run metadata. The
delta-rs sync emits `0.0` for source reads **structurally** — it makes no compute calls.
The four SQL-engine syncs meter their warehouse reads instead. Iceberg watermark reads and
writes use PyIceberg with vended credentials in every demo sync, so state adds no steady-state
warehouse statement; setup's state-table DDL is the warehouse exception. The demo
helper reads the metadata back through GraphQL and shows it as the "Databricks
cost" chip; the semantics (seconds, not DBUs) are in
[`REVERSE_ETL_DBU_COST_NOTES.md`](REVERSE_ETL_DBU_COST_NOTES.md). Every demo job now
runs `in_process`, so the meter resets at every asset entry (the multiprocess
per-step isolation that used to split it is gone — see the executor-choice
gotcha in §11).

## 10. One change, end to end

| Step | Where |
|---|---|
| Demo change (e.g. `UPDATE`) commits → new source version | `reverse_etl_change.py` `make_change` |
| Sync materializes: watermark + `last_schema` read | `precheck_versions` through the configured state backend (PyIceberg + vended credentials in the demo), reused; `_read_state` only as the fail-open fallback |
| CDF rows read since `last_version + 1` | `sharing_reader.read_changes()` over the Delta Sharing share for every demo sync (delta format, zero DBU); the superseded readers remain in the library — `databricks_sql_reader.table_changes()` (warehouse) and `delta_reader.read_changes()` (vended delta-rs, non-catalogManaged tables only) |
| Rows → Debezium envelopes | `_to_debezium_events` |
| Source schema read (pinned to the chunk's top commit); RisingWave columns added | `get_schema(location, version=chunk_to)` (delta-rs, cached per run) or one SQL `information_schema` read per chunk → `reverse_etl_risingwave_setup.add_missing_columns` (once per unchanged schema per run) |
| Avro schemas registered; events produced, delivery verified | `_register_avro_schemas` → `_produce_to_kafka` |
| Watermark + `last_schema` written to the state table | `_write_state` (a PyIceberg append into the sync's UC Iceberg state table with vended credentials — every demo sync; the Delta backend uses delta-rs and Postgres a plain INSERT) |
| RisingWave applies the change (native Debezium + Avro) | RisingWave `reverse_etl_avro_target` |
| Postgres upserts/deletes via the JDBC sink | `reverse_etl_debezium_sink` (created) → connector |
| Health checked every 5 min | `reverse_etl_health.sink_healthy` |

## 11. Gotchas worth knowing before editing

- **Deletion vectors and the source (history + current state).** With the old
  Spark/CDF backend, DVs enabled on the source made a 1-row DELETE emit the
  *whole touched file* through the Change Data Feed: verified live 2026-10 —
  two single-row deletes on 100k-row files produced 200,000 delete + 100,000
  insert CDF rows, the sync relayed them verbatim, and the targets lost
  100,000 legitimate rows (900,002 instead of 1,000,000). That was the
  reason the source DDL set DVs off, and the delta-rs reader initially
  refused DV tables outright. Since 2026-10-20 the delta-rs reader is
  DV-aware (applies each file's keep-mask per version — see the design points
  above), so a DV-enabled unpartitioned source syncs correctly and keeps
  Databricks' cheap point-DML. The demo tables still create with DVs off —
  simpler protocol, no need — but re-enabling them is no longer a sync
  hazard. The **state table** must keep DVs off regardless: the no-op
  pre-check reads it with delta-rs, which rejects DV reader features.
- **Never read the source schema "live" inside the sync.** The read range is
  pinned from the pre-check; the schema used to name the envelope and detect
  renames must be pinned to the same commit (`get_row_fields(location,
  version=...)`, `get_column_ids(location, version=...)`). A `RENAME COLUMN`
  committing between the two reads names the envelope's columns with the new
  schema while the rows carry the value under the old name — the projection
  nulls it, and because the state row then records the new schema, no later
  sync can even detect the rename. Verified live 2026-10-19: a populated value
  was lost exactly this way, and recovered only by a new populate event after
  the fix.
- **delta-rs `history()` lies on version-pinned handles.** Pinned below the
  latest version, every entry's `version` field shifts by the pin and
  `history(1)` carries the newest commit's operation and timestamp. Per-version
  commit metadata must come from a current handle's full `history()`, keyed by
  each entry's version field.
- **Lazy imports are load-bearing.** `reverse_etl_risingwave_setup` imports
  `reverse_etl_cdf_setup`; the sync asset imports it back *inside the function
  body*. Same for pyspark/delta (not installed everywhere definitions load) and
  for the notebook job importing the component. Keep heavy or circular imports
  inside functions.
- **Executor choice**: every demo job runs `in_process` (fast, shared session
  state) — the setup, change, sync (`reverse_etl_<sync>_sync_job`), and rebuild
  (`reverse_etl_<sync>_rebuild_job`) jobs. The default multiprocess executor
  spawns a fresh subprocess **per step** that re-imports dagster + the library
  (~15-27s on this VM) before doing ~1s of work; in-process cut a no-op sync
  from ~89s to ~26s. Which is also why the meter resets per asset entry, not
  per process.
- **Lean code location**: reverse-ETL-only startup loads
  `orchestration.reverse_etl_definitions`, which builds the five sync YAML components directly
  without scanning the Jobotron folders or importing dbt/casino/dashboard definitions. The
  notebook, consumer, and DRT comparison definitions are included. Five concurrent definition
  imports measured 3.14s versus 12.54s for the monolithic location. The Dagster
  entrypoint also skips `dbt parse` for this location, so lean startup does not
  generate an unused manifest or run dbt's on-run-start UDF hooks. Compose passes
  the selected location into both Dagster containers; after editing the baked
  entrypoint, rebuild with `docker compose build dagster-webserver` (the daemon
  shares that image). `--jobotron` retains the full location because the panel
  needs those jobs.
- **Persistent warm run worker** (2026-12-14): `orchestration/reverse_etl_run_launcher.py`
  subclasses `DefaultRunLauncher`; `scripts/reverse_etl_demo_server.py:_launch_run` adds an idempotent
  `reverse_etl/interactive=true` tag without mutating launch params or dropping Jobotron's partition. Only a
  tagged lean run with `REVERSE_ETL_WARM_ENABLED=1` and a live lock/fresh heartbeat is accepted into the warm
  queue. Acceptance is a durable run-tag write followed by a confirming reload; after acceptance there is no
  gRPC fallback. Untagged, full-location, scheduled, scripted, recovery, and worker-unavailable launches call
  the inherited default launcher.
  `orchestration/reverse_etl_warm_worker.py` preloads the lean definitions and polls the existing run rows
  FIFO (`accepted → claimed → active → succeeded|failed|canceled`). It executes one existing run at a time on its main thread by fully
  draining Dagster 1.13.33's `core_execute_run(..., inject_env_vars=True)` against the same persistent
  instance. There is no second run, submission broker, or direct asset invocation. A control thread publishes
  readiness and turns active `CANCELING` status into a main-thread interrupt; queued cancellation reports
  `CANCELED` without a `RUN_START`. Run `finally` cleanup clears the vended credential, resets both meters,
  and restores the post-preload environment. `DemoSyncHooks.run_start()` still resets its schema cache and
  meter normally. It also logs the watermark-read boundary after the library's startup state lookup and rename guard;
  the two HTML pages use that event to separate state-table and source-table animation.
  Every Dagster entrypoint first initializes shared SQLite storage under a volume-backed `fcntl` lock, before
  any code server, daemon, or warm worker can migrate concurrently and create duplicate Alembic heads. Demo
  startup now exits on recovery failure instead of announcing success; an empty repository gets an explicit
  code-location error. The lean webserver entrypoint starts the worker in its own process group and supervises it as a pair with
  the webserver. A worker exit kills the group before Docker restarts the pair, so Dagster step children cannot
  continue after recovery. Startup recovery dispatches only unclaimed `accepted + STARTING` work; claimed or
  active interrupted runs fail (or finish canceled) rather than replay external effects. The two HTML pages keep
  unaccepted/queued runs dimmed/static; an accepted sync starts state-table travelers immediately and continues them
  through `STARTING`/`STARTED`/`RUNNING` until the source-read event.
  Four-run alternating Delta A/B medians were **0.183s warm versus 9.241s default** for
  `RUN_STARTING → RUN_START`, **0.355s versus 9.444s** to the first step, and **13.405s versus 25.156s**
  launch-to-terminal. Real browser-server adoption/history/cost, queued/active cancellation, SIGKILL
  non-replay recovery, and four default parallel rebuilds (71s, all readiness gates) passed. The final suite
  passed **919 tests**, with **12/12 warm-worker/startup mutations caught**.
  The worker starts automatically on a normal lean stop/start. `bin/1_up.sh` hashes `uv.lock`,
  `Dockerfile.dagster`, `dagster.yaml`, and `docker-entrypoint-dagster.sh`, because the latter three are baked;
  use `1_up.sh --offline` on VPN to retain the current local image. Python worker/launcher edits require a
  Dagster container restart, while the demo server retains its existing supervised-restart rule.
  The Dockerfile now precompiles site-packages immediately after `uv sync`: the root-owned venv previously had
  zero Dagster `.pyc` files, so every cold default worker recompiled its imports. Precompiling 18,071 caches cut
  the isolated five-launch probe from 14.65-15.15s to 8.07-8.30s. On the real image, four standard rebuilds
  passed in 51s with 5.15-5.34s launches. A five-rebuild cold start produced 5.99-6.44s launches (previously
  11.2-11.6s) and an 82s → 74s rebuild wrapper, but total startup moved from 134s to 141s because readiness
  rose from 45s to 58s and remote work stayed slow; this is not an end-to-end record claim. Warm `SELECT 1`
  measured 0.89-1.14s and a post-idle statement 5.77s, so warehouse/API latency remains a separate constraint.
  One-time `OPTIMIZE` compaction also reduced each of the five Iceberg watermark tables to one file with every
  row unchanged and cut concurrent state reads from 4.990s to 2.766s. The 38s maintenance pass belongs outside
  startup, not in the cold-start critical path.
  A subsequent normal cold start set the **91s best total**: 43s readiness, 45s rebuild wrapper, 48s recovery,
  and 1s final setup, with every rebuild and readiness gate successful. Dagster launches were **1.542-1.620s**
  and bodies ranged from 31.379s to 41.920s (Delta 41.920s). This is 12s below the previous 103s record and
  14s below the earlier 105s result.
- **Laptop runs**: the `dagster` CLI loads `<CWD>/.env` and overrides real env —
  run from a neutral CWD with `PYTHONPATH=<repo>` (see [`REVERSE_ETL_LIVE_DEMO.md`](REVERSE_ETL_LIVE_DEMO.md)).
- **The notebook** cannot import this repo; its widget defaults must be kept equal
  to the config it serves.
- **Watermark + inclusive `startingVersion`**: any new reader of the state table
  must resume at `last_version + 1`, or the last synced version is re-delivered
  (harmless for upserts, wrong for deletes' audit trail).
- **Run-scoped metadata reuse (0.2.17).** SQL resolves the current schema once per
  chunk and reuses it for change detection, envelopes and final state when the event
  version is final. Avro serializers are cached by exact schema and shared with raw
  previews. `get_schema()` reads Delta fields and column-mapping IDs through one
  version-pinned handle, cached per version for the run; `read_changes()` also reuses
  its current handle for fields and history. The demo hooks still fire per chunk but
  inspect RisingWave/StarRocks only once per unchanged schema per run, resetting at
  `run_start` and caching only successful checks. No cache crosses a run or a Delta version.
- **Fresh-start snapshots (0.2.19; startup refined through 0.2.22).** Optional `force_snapshot`
  run config bypasses the idle
  return and emits the pinned current table as inserts for either reader. Setup/rebuild uses
  it after `TRUNCATE` + final seed rows, so no historical CDF deletes or topic messages are
  replayed. The forced path starts its producer immediately after the topic check, hiding the
  handshake behind state/source setup and the version read. The sync returns its emitted row
  count for the demo's readiness gate; ordinary sync jobs leave the flag false.
- **UniForm split** (updated 2026-12-18): the four SQL-engine sources stay
  UniForm (Iceberg readers); the delta source is **catalogManaged Delta without
  UniForm** — the real tables' shape — read by the `delta_sharing` engine
  (0.2.26), which handles catalogManaged natively. Previously it was plain Delta
  for the vended delta-rs engine (0.2.15's `storage_credential: vended`), which
  required a non-catalogManaged protocol (delta-io/delta-rs#4549), and the trade
  was StarRocks could not see the source (no Iceberg face) — SR serves the delta
  *target* instead; that trade still holds for the delta source, while the other
  four are also readable through the share's Iceberg face (`databricks_share`).
  A Delta-backend state table must keep a delta-rs-compatible protocol
  (deletion vectors and row tracking disabled). The demo instead uses UC Iceberg state:
  setup runs `iceberg_state_ddl()` (keeping `catalogManaged` for the sharing
  engine), then PyIceberg reads and
  writes with vended credentials. Before those backends, the constraint was dual-writer
  access, and `scripts/archive/convert_state_tables_plain_delta.py` migrated the first
  tables.
