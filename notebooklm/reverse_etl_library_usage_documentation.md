# Reverse-ETL Library Usage in RisingWave-Test — Documentation Compendium

**Snapshot date:** 2026-12-18

**Library:** `kaizen-dagster-reverse-etl` **0.2.26**

**Purpose:** one NotebookLM source consolidating the library README, the current technical design, and every `docs/poc/REVERSE_ETL*.md` document.

## Authority and reading order

This compendium preserves current guidance and historical design records without silently mixing their APIs. When documents disagree, use this order:

1. The released 0.2.26 source in `reverse_etl_library_usage_code.md` (and the existing `reverse_etl_library_code.md`).
2. Active project configuration and composition in `orchestration/defs/reverse_etl_*/defs.yaml`, `orchestration/components/reverse_etl_cdf_demo.py`, and `orchestration/assets/reverse_etl_defs.py`.
3. `REVERSE_ETL_LIVE_DEMO.md` for current demo operation and verification.
4. The remaining current guides for their specialized topics.
5. Design records and background appendices for rationale and history only.

### Critical API distinctions

- The released 0.2.22 `ReverseEtlCdfSync` builds **one sync asset**, writes **Kafka only**, and creates **no infrastructure**. A team supplies the existing source, topic, and watermark state.
- Current demo YAML uses **`ReverseEtlCdfDemo`**, not the released component directly. The demo wrapper creates demo-owned setup/reset/rebuild jobs and target assets, then calls the library's `build_sync_asset`.
- `orchestration/components/reverse_etl_cdf_sync.py` is a separate project wrapper. Its `create_topic`/bootstrap behavior and the project target components are not part of the released 0.2.26 library component.
- Demo-created source tables now declare an informational primary key on `cfg.key_column` in their generated `CREATE TABLE`. It is `NOT ENFORCED` and has no `RELY`; setup does not backfill existing tables, and the external company source remains untouched.
- All five active demo syncs explicitly use Iceberg watermark state. All five read over Infra's open Delta Sharing share (`read_engine: delta_sharing`, library 0.2.26); the SQL and vended delta-rs readers remain in the library as fallbacks. Avro/JSON encoding is independent of the source reader. Check each YAML rather than generalizing one example to every sync.
- The released component defaults `state_backend` to `delta`; the local project wrapper requires an explicit backend; the active demo explicitly selects `iceberg` for each sync.
- `CdfSyncConfig` and the demo's `SyncAttributes` expose `read_engine`, but the released 0.2.26 component class does not expose it as a direct YAML attribute. Direct component users should validate the released field surface instead of copying the demo's engine-switching YAML.
- Older examples may contain fields or defaults from earlier component generations. Do not paste historical YAML into a new deployment without validating it against the released component source.

### Known source drift

| Source | How to use it |
|---|---|
| `REVERSE_ETL_CODE_WALKTHROUGH.md` | Use the current wheel installation/update material. References to the retired in-repo fork and its old paths/line numbers are historical. |
| `REVERSE_ETL_COMPONENT_GUIDE.md` | Useful for prerequisites, naming, state, environment, scheduling, and limits. Validate all YAML against the released component because some examples mix the project wrapper and pre-release target design. |
| `REVERSE_ETL_EXISTING_TABLE.md` | Retain the source-validation, backfill, `catalogManaged`, scheduling, and rebaseline guidance. Its example YAML and setup behavior are substantially pre-release. |
| `reverse_etl_technical_design.md` | Broad architecture and operating reference. Where prose such as workspace/root mappings conflicts with the 0.2.26 source, the source is authoritative. |
| Release/port/decoupling plans and `REVERSE_ETL_LIBRARY_README.md` | Historical design context, not current API documentation. In particular, proposed target components and topic/bootstrap behavior were not released in the 0.2.x library. |

### Scope and preservation

The source documents are reproduced in full below with their original paths. Only Markdown heading levels are changed (demoted two levels outside code fences) to fit this compendium. Relative links remain as written in the originals; resolve them from each source document's directory.

The existing `notebooklm/reverse_etl_library_code.md` is not duplicated here because it is code, not prose. The new `reverse_etl_library_usage_code.md` is its project-usage companion. No `.env`, logs, credential payloads, slide decks, or generated presentation artifacts are included.

## Document index

### Part I — Current library and demo usage

1. `dagster-workspace/libraries/kaizen-dagster-reverse-etl/README.md` — 219 lines
2. `notebooklm/reverse_etl_technical_design.md` — 1162 lines
3. `docs/poc/REVERSE_ETL_JOURNEY.md` — 200 lines
4. `docs/poc/REVERSE_ETL_LIVE_DEMO.md` — 797 lines
5. `docs/poc/REVERSE_ETL_CODE_WALKTHROUGH.md` — 908 lines
6. `docs/poc/REVERSE_ETL_COMPONENT_GUIDE.md` — 341 lines
7. `docs/poc/REVERSE_ETL_EXISTING_TABLE.md` — 543 lines
8. `docs/poc/REVERSE_ETL_SQL_READER_DESIGN.md` — 172 lines
9. `docs/poc/REVERSE_ETL_DBU_COST_NOTES.md` — 649 lines
10. `docs/poc/REVERSE_ETL_DEBEZIUM_JDBC_SINK.md` — 1508 lines

### Part II — Design and release records

11. `docs/poc/REVERSE_ETL_RELEASE_DESIGN.md` — 542 lines
12. `docs/poc/REVERSE_ETL_PORT_PLAN.md` — 305 lines
13. `docs/poc/REVERSE_ETL_COMPONENT_DECOUPLING_PLAN.md` — 568 lines
14. `docs/poc/REVERSE_ETL_LIBRARY_README.md` — 63 lines

### Part III — Background, alternatives, and comparison paths

15. `docs/poc/REVERSE_ETL_CDF_POC_PLAN.md` — 550 lines
16. `docs/poc/REVERSE_ETL_DRT_COMPARISON.md` — 496 lines
17. `docs/poc/REVERSE_ETL_JOBOTRON.md` — 216 lines
18. `docs/poc/REVERSE_ETL_SPARK_FREE_FINDINGS.md` — 270 lines
19. `docs/poc/REVERSE_ETL_TOOL_EVALUATION.md` — 158 lines
20. `docs/poc/REVERSE_ETL_VIEW_COPY.md` — 238 lines
21. `docs/poc/REVERSE_ETL_VS_JOBOTRON.md` — 80 lines

**Total consolidated documents: 21.**

## Part I — Current library and demo usage

Start here. These documents describe the released library, current architecture, project operation, configuration, source adoption, engine/cost trade-offs, and downstream consumption. Some project guides retain pre-release examples; apply the precedence rules above.

## Document 1: `dagster-workspace/libraries/kaizen-dagster-reverse-etl/README.md`

**Original source:** `dagster-workspace/libraries/kaizen-dagster-reverse-etl/README.md`

### kaizen-dagster-reverse-etl

Batch reverse-ETL for Kaizen teams: read a Databricks Delta table's changes and put them
on Kafka as Debezium-style events — with zero Python files adopted per team and zero Dagster
resources anywhere. The library's only target is Kafka: what consumes the topic is the
consuming project's own code.

The engine reads Delta versions with **delta-rs over ADLS directly** (version-diff
reconstruction, not `readChangeFeed`): no Spark, no warehouse, no statement execution — the
zero-DBU seam. For tables the SP cannot reach over storage (UC-managed/vendable
locations), a second engine reads the same reconstruction through the SQL warehouse's
`table_changes()` — one statement per version chunk, the streamed snapshot producing in
batches, and every statement metered (`databricks_warehouse_seconds` in the run's
metadata). Both engines share the chunked, replay-safe flow: the sync's watermark lives
in a Postgres table, a local DuckDB file or a UC-named Delta table, append-only:
a failed run moves nothing, and the next run replays the same versions.

| If you want to                                                        | Go to                                                    |
| --------------------------------------------------------------------- | -------------------------------------------------------- |
| Set up a code location that has never used reverse-ETL                | [Quickstart](#quickstart)                                |
| Know which variables the assets need                                  | [The env contract](#the-env-contract)                    |
| Look up a field, a default, or a rule                                 | [Configuration reference](#configuration-reference)      |
| Check your configuration before deploying                             | [Verifying your setup](#verifying-your-setup)            |
| Fix an error you are seeing                                           | [Troubleshooting](#troubleshooting)                      |
| Understand why it behaves this way                                    | [Design notes](#design-notes)                            |
| Change the library itself                                             | [Working on the library](#working-on-the-library)        |

#### Quickstart

Adopting this library touches five files. `inverness` is the worked example throughout.
`devops/scripts/check-workspace.sh` verifies the dependency and wiring in steps 2 and 3 and
reports whatever is missing; a missing registry entry is caught when the component loads.

##### 1. Own the topic and the state table

The component creates no infrastructure at all — the sync asset is everything it builds.
The topic and the state table are the deployment's (platform/IaC or a setup job): a missing
topic or a missing `reverse_etl_sync_state` table fails the run with what to create (the DDL
is in the failure message). The topic wants compaction (`cleanup.policy=compact`) — a
Debezium-style change topic's documented default.

##### 2. Depend on the library

Three additions to `projects/<name>/pyproject.toml`:

```toml
[project]
dependencies = [
  "dagster==1.13.17",
  "dagster-cloud==1.13.17",
  "kaizen-dagster-reverse-etl",
]

[tool.uv.sources]
kaizen-dagster-reverse-etl = { path = "../../libraries/kaizen-dagster-reverse-etl", editable = true }

[tool.dg.project]
root_module = "<name>"
registry_modules = ["kaizen_dagster_reverse_etl.components.*"]
```

##### 3. Wire the image and CI

One `COPY` line in `projects/<name>/Dockerfile` (the build context is the repository root):

```dockerfile
COPY libraries/kaizen-dagster-reverse-etl /app/libraries/kaizen-dagster-reverse-etl
```

The location's path gate in `devops/.gitlab-ci.yml`, so a library edit rebuilds its
consumers:

<!-- prettier-ignore -->
```yaml
      library_paths:
        - libraries/kaizen-dagster-reverse-etl/src/**/*
        - libraries/kaizen-dagster-reverse-etl/pyproject.toml
```

And the location's `basedpyright` hook in `.pre-commit-config.yaml`, widened so a library
edit type-checks its consumers:

<!-- prettier-ignore -->
```yaml
        files: ^(projects/<name>/|libraries/kaizen-dagster-reverse-etl/)
```

##### 4. Write the component instance

Create `projects/<name>/src/<name>/defs/reverse_etl/defs.yaml`. The folder name is free —
`load_from_defs_folder` picks up whatever is under `defs/`. One document, the sync:

```yaml
# $schema: ../../../../../../../.schemas/components/cdf_sync.json
type: kaizen_dagster_reverse_etl.components.cdf_sync.component.ReverseEtlCdfSync

attributes:
  name: int_transaction
  catalog: de_dev
  schema_name: their_schema
  source_table: int_transaction
  key_column: transaction_id
  state_backend: postgres
```

The `# $schema:` comment is what makes an editor validate and complete the file. Minimal
attributes only: the label `name`, the source's location, the key column, the state backend.
Everything `reverse_etl_<name>[_<role>]` is derived (naming policy: **minted names are
derived, owned names are typed**).

##### 5. Check it loads

```bash
uv run --project projects/<name> dg check defs
```

#### The env contract

The components declare **no Dagster resources** — one defs.yaml deploys to staging and
production, and the environment is the only layer that differs. Connections resolve through
env-fed functions (`core/connections.py`) that read `os.environ` **at call time** (never
import time), so a reconfigured process picks values up on the next call:

| Connection | Variables |
| --- | --- |
| State Postgres (the sync's watermark) | `POSTGRES_HOST` (**required** — no default: `host.docker.internal` does not resolve on a macOS host, so one value cannot serve both the containers and the host), `POSTGRES_PORT` (5432), `POSTGRES_DB` (postgres), `POSTGRES_USER` (postgres), `POSTGRES_PASSWORD` ("") |
| Databricks (delta-rs storage + control plane) | `DATABRICKS_HOST` (the workspace URL the UC location lookups need), `DATABRICKS_AZURE_TENANT_ID`, `DATABRICKS_AZURE_CLIENT_ID`, `DATABRICKS_AZURE_CLIENT_SECRET` — **service principal, never a SAS token** (a SAS token expires and silently broke every MV refresh once); PATs are org-banned |
| Kafka output cluster (the sync's producer and topic check) | `KAFKA_OUTPUT_BOOTSTRAP` (**required** — the producer config raises without it), optional `KAFKA_OUTPUT_SASL_USERNAME`/`_MECHANISM`/`_PASSWORD` |
| Schema registry | none — the URL is a config field with an org-specific default |

The rule the table follows: **names and decisions in files, values in the environment.**
Everything env-adjacent that is not a credential stays in YAML or config; no
environment-specific value ever lives in a component YAML (a filled-in URL would make a
branch deploy write to production's database).

#### Configuration reference

##### `ReverseEtlCdfSync`

| Attribute | Default | Notes |
| --- | --- | --- |
| `name` | — | The label every derived name comes from |
| `catalog`, `schema_name`, `source_table` | — | The existing Delta table; the sync never creates or alters it |
| `key_column` | — | Identifies a row downstream; one column |
| `state_backend` | — | `postgres` (the shared table), `duckdb` (a local file) or `delta` (a UC-named Delta table, read/written with delta-rs — no compute); required, no default — restart semantics are the author's decision |
| `state_table` | `reverse_etl_sync_state` | The state table's name (Postgres) or UC table name (Delta) |
| `state_path` | — | DuckDB backend only; required with it (fails at load) |
| `state_schema`, `state_catalog` | the source's | Delta backend only: where the UC state table lives; empty inherits the source's schema/catalog, so one YAML resolves per environment through the UC lookup |
| `kafka_topic` | `reverse_etl_<name>_topic` | |
| `sync_name` | `reverse_etl_<name>` | The watermark key. **Pinned when given**: renaming it for an existing sync restarts that sync, so the sync refuses to do that silently (the watermark guard) |
| `encoding` | `json` | `json` (Connect JSON, schema embedded) or `avro` (Confluent wire format) |
| `schema_registry_url` | the org's staging registry | Avro only |
| `group_name`, `sync_asset` | derived | Overrides for the minted Dagster names |
| `asset_key_prefix` | `[]` | Dagster asset-key segments prepended to every asset key the component mints (the databricks job orchestration component's field, so a location's assets nest under it in a multi-location catalog). Never touches external names (topic, watermark key) or job names. The sync's own `deps` are team asset keys and are not prefixed |
| `deps` | `[]` | Upstream asset keys, so the sync can run after a team's own assets |

#### Verifying your setup

`uv run --project projects/<name> dg check defs` loads the location through the production
path with no resources bound — the env contract makes that possible. The generated
per-component JSON schemas (`.schemas/components/*.json`) are what the `# $schema:` headers
point at; they are regenerated by pre-commit whenever a component changes.

#### Troubleshooting

| Symptom | Cause | Fix |
| --- | --- | --- |
| The sync fails naming the topic as unreachable | Topic missing or credentials wrong | Create it (compacted — `cleanup.policy=compact`); check `KAFKA_OUTPUT_*` |
| The sync fails with `ALTER TABLE reverse_etl_sync_state ...` in the message | A pre-guard state table | Run the printed ALTERs (or let the host's setup run `create()`), then re-run |
| `the label was renamed ... Pin sync_name in the YAML` | A derived `sync_name` moved | Pin the old `sync_name` in the YAML to keep the watermark, or delete the old rows to start fresh |
| `state_path is required for the duckdb state backend` | DuckDB backend without a path | Set `state_path`; fails at load, before any run |

#### Design notes

**Replay safety is the contract.** The watermark is append-only and freshest-row-wins; a
failed run (delivery rejected, hook failed) moves nothing, and the next run replays the same
versions. Duplicates are harmless: consumers upsert by the key column.
`tests/test_state_backends.py` pins this for both backends.

**The sync writes to Kafka and its state, and nothing else.** The library ships no target
components and creates no infrastructure: a target is the consuming project's own code — its
own YAML, its own assets, its own connector — reading the topic the sync produces to. That
is what makes a target additive (the consumer side appears, it starts draining) and what
keeps the sync's blast radius to one topic.

**The state backend is pluggable, and the delta option needs no Postgres at all.** The
watermark semantics (append-only, freshest-row-wins, the guard columns) are identical across
the three backends, pinned by the same tests. The `delta` backend addresses the state table
by its UC name — the YAML stays environment-neutral, and the sync resolves its storage
through the same cached lookup the source uses; the table itself is the deployment's
one-time setup (one CREATE TABLE), and every read/write is delta-rs over storage: no compute,
no DBUs. `tests/test_state_backends.py` pins all three.

**No CDF requirement.** The engine diffs Delta versions (skipping table changes at schema
commits); it works on plain Delta tables and never calls `readChangeFeed`, which would
re-introduce compute cost and a source-table prerequisite.

**History aging out baselines, never backfills.** When the log retention has eaten the
commits between the watermark and the oldest available version, the sync silently baselines
at the current version — a silently incomplete picture is never backfilled.

**The boundary rule.** The library imports nothing from any team's project and nothing
demo-shaped (demo assets, demo hooks, change/reset scaffolding). Enforced by
`tests/test_import_hygiene.py`: the released component's import graph is walked statically,
and nothing in it may reach a demo-shaped module.

#### Working on the library

```bash
uv run pytest -q          # the suite, no services needed (fakes + delta-rs temp tables)
uv run basedpyright       # recommended mode, 0 errors / 0 warnings / 0 notes
uv run ruff check .
```

The engine lives in `core/` (delta_reader, state, wire, connections); the component in
`components/cdf_sync`.
`tests/test_sync_config_surface.py` pins the config surface: every `cfg.<attr>` the sync
module reads must exist on `CdfSyncConfig`, so a demo-only attribute cannot sneak back into
the engine.

---

## Document 2: `notebooklm/reverse_etl_technical_design.md`

**Original source:** `notebooklm/reverse_etl_technical_design.md`

### Reverse-ETL technical design — every decision and its reason

Design record for **kaizen-dagster-reverse-etl 0.2.26** (the library) and the demo
deployment built on it in the `risingwave-test` repository. Companion file:
`reverse_etl_library_code.md` — the complete library source, every module, which this
document references by module name. Read the two together: this document says *why*;
the code file says *what, exactly*.

---

#### 1. What the library is — and deliberately is not

**Is:** a Dagster component library that moves one Delta table's changes to one Kafka
topic as Debezium-style events. Batch, not streaming: each run reads the commits since
the last watermark, produces them, and advances the watermark. The sync asset is the
only asset the component builds; its connections come from environment-fed functions.

**Deliberately is not:**

- **Not a Spark job, no JVM, no Databricks compute in the delta-rs engine.** The
  original sin the library was built to escape: the first implementations used either
  the OSS Spark `readChangeFeed` (a local JVM) or `table_changes()` on a warehouse
  (DBUs). The delta-rs engine (core/delta_reader.py) reconstructs the change feed by
  diffing per-version snapshots — the same thing Spark's CDF read does internally —
  with no warehouse and no JVM. Reason: the library's summary line is "zero Databricks
  compute", and the delta-rs engine is what makes that literal.
- **Not an infra creator.** The component creates no topic, no state table, no
  connector. The topic and the state store are the deployment's to provide, and both
  are *checked before anything runs* — a missing one fails the sync with the exact
  statement to create it (the Postgres DDL rides in the error message). Reason: a
  reusable component that silently creates shared infrastructure becomes the thing
  teams fear; fail-fast with the remedy keeps ownership explicit.
- **Not schema-management for downstream.** Column adds/drops/renames on the *source*
  are detected and propagated, but the downstream tables' schema lifecycle is a
  consuming project's concern (the hooks exist exactly for that). Reason: the core
  stays deployable without any specific target.
- **Not multi-key.** One key column (the surrogate that identifies a row downstream).
  Reason: the Debezium JDBC sink resolves the primary key from `record_key`, and every
  consumer upserts by that one key; composite keys complicate the envelope and the
  upsert story for no demo need.

**The one target is Kafka.** Everything downstream (Postgres via Debezium JDBC sink,
RisingWave via `FORMAT DEBEZIUM ENCODE AVRO`, StarRocks via Routine Load, DuckDB in
tests) consumes the topic independently. Reason (a rejected alternative): routing
predictions/reads through StarRocks or JDBC directly was tried and reverted — Kafka as
the single fan-out point keeps the sync's contract tiny, keeps targets decoupled, and
lets each reader keep its own offset/pace.

---

#### 2. The context that shaped every credential decision

Infra's position (APR-351, comment 22436461): the service principal's direct RBAC on
the storage account (`sr-poc-cont1`) will be removed after the PoC and will never exist
in production. Everything the sync does must go through UC permissions + vended
credentials or Databricks compute. Every major architectural move in the library's
0.1.x–0.2.x line is a step down that cliff:

| Step | What moved | Why |
|---|---|---|
| Watermark state → UC Iceberg + pyiceberg over **vended credentials** (0.1.6) | The state table's delta-rs-over-storage reads/writes | No direct storage identity; the catalog's short-lived tokens serve the data plane |
| CDF read → **Statement Execution** `table_changes()` (0.2.3, "option b") | The sync's read path, the last direct-storage dependency | The warehouse serves the data; UC serves the permissions; no storage credential is ever presented. Cost: ~2–8s of 2X-Small PRO time per sync — the deliberate trade for credential-freedom |
| Delta-federation → **databricks_uc** (retired 2026-12-12) | How StarRocks reads the sources | UniForm's Iceberg REST over UC with vending replaced an HMS-shim catalog and its self-healing |
| Static ADLS creds → **commented out** (SR restarted with zero storage credentials) | StarRocks's ADLS identity | Every table it reads is migrated to `sr_poc_vented_test2` with vending |
| Source read → **delta-rs over a per-run vended credential** (0.2.15, `storage_credential: vended`) | The sync's source reads — the last DBU-costing path | Zero DBU, no storage identity anywhere: UC vends a short-lived, table-scoped SAS per run (§8.5). Live: 59s sync, warehouse 0.0s |

The vended delta-rs engine was **shipped in 0.2.15/0.2.16** after having been parked as
blocked. The blocker was real: Delta's `catalogManaged` protocol feature makes delta-rs
demand the max catalog version, which the deltalake Python binding (1.7.0) exposes no
`with_max_catalog_version` for (tracked upstream as delta-io/delta-rs#4549). The
resolution did not wait for upstream — it made the *source* plain Delta:

- **UC auto-upgrades managed tables on its own storage to `catalogManaged` at CREATE**
  (the feature is stamped into the create commit; declaring it `unsupported` is rejected
  outright). The demo's setup asset runs `ALTER TABLE … DROP FEATURE catalogManaged`
  right after the CREATE — reverting the auto-upgrade, which is what keeps the source
  plain. Vending itself does NOT re-stamp it (verified).
- **Versions below the drop commit are permanently unloadable to delta-rs** (the kernel
  refuses any version whose metadata carries `catalogManaged`). The drop commit is the
  first clean one, and CDF-from-scratch on such a table is impossible with this binding —
  so 0.2.16 added `Max catalog version` to `delta_reader._VERSION_LOAD_FAILURE`: the
  earliest-version bisection now reads the refusal as *unreadable history* and the first
  run **baselines at the first loadable version**, exactly like aged-out retention
  (honest: those early commits are protocol-only, zero data rows).
- **The drop's log publication is fast** (~2s, measured) — the setup polls the head
  with the sync's own read path (vend + delta-rs open) before finishing, because a sync
  started in the un-published window fails at its first read.
- The trade: any UC capability gated on `catalogManaged` (nothing the demo uses) and
  the guarantee that no storage-credentialed writer can bypass the catalog. UC could
  re-stamp the feature on a future upgrade; the setup re-drops on every run, and a
  mid-life re-stamp fails the sync visibly (one ALTER fixes it).

---

#### 3. Architecture: modules, dependency rules, extension points

```
components/cdf_sync/
  component.py   the Dagster Component: defs.yaml instance → CdfSyncConfig → one sync asset
  config.py      CdfSyncConfig: the frozen, resolved config (keyword-only dataclass)
  naming.py      the naming policy: reverse_etl_<label>[_<role>]
  sync.py        build_sync_asset(): the sync engine itself
core/
  delta_reader.py          delta-rs engine: version-range reconstruction of the CDF
  databricks_sql_reader.py warehouse engine: table_changes() over Statement Execution
  wire.py                  the wire contract: Debezium envelopes, JSON + Avro encodings
  state.py                 the watermark: four backends behind one Protocol
  warehouse_meter.py       per-process warehouse-seconds meter
  connections.py           the env contract: one env-fed function per connection
```

Dependency rules, and why:

- `config.py` imports nothing from the other modules, so any of them can import it
  without cycles. The config is the one value everything takes — the engine, state and
  wire modules "take nothing else".
- `wire.py` touches no Kafka client, no Dagster, no environment. Reason: it makes the
  wire-format tests possible without services — golden files pin the output byte for
  byte.
- The asset declares **no Dagster resources** (see §11).
- The component builds exactly one asset; a deployment wires its own table-setup and
  topic assets in via `deps`.

Extension points: `SyncHooks` (run_start / before_produce / after_delivery, §13) and
per-sync config (`read_engine`, `state_backend`, `encoding`, `asset_key_prefix`). The
hooks reach their connections through the same env-fed functions — nothing new to bind.

---

#### 4. The sync run, end to end — every step and its reason

A run of `cdf_to_kafka` (components/cdf_sync/sync.py) proceeds:

##### 4.1 Preconditions and the idle pre-check

1. **Meter reset** — the warehouse meter zeroes per run so the metadata reports the
   run's own usage.
2. **Topic check** (`_require_topic`) — the topic must exist; the sync never creates
   one. The topic wants `cleanup.policy=compact` (a change topic's documented default —
   keyed upserts, the log is a per-key history).
3. **State precondition** (`state.require()`) — Postgres fails with the DDL; DuckDB
   creates its file (a local file is not shared infrastructure, so the sync may create
   it — the one exception to "never creates").
4. **The watermark guard** (`check_watermark_identity`) before anything reads the
   source — see §7.3.
5. **Idle pre-check** — read (watermark, source's current version) with **zero
   warehouse compute** and end the run when nothing moved. Reasons:
   - `table_changes()` past the latest version **raises**
     `DELTA_CDC_START_VERSION_AFTER_LATEST` rather than returning empty — the idle
     question must be answered before any range read.
   - A schema change is always a commit, so an unchanged version cannot hide one —
     version equality is a sufficient idle test.
   - The delta-rs path runs an incremental pre-check in a **watchdog thread with a 5s join**:
     "a hung pre-check must not make a no-op slower than the sync it would have saved,
     and fail-open on any error: the pre-check is an optimization, never a gate."
     A forced snapshot needs the current version regardless, so 0.2.21 waits for that
     read on the same Delta session rather than abandoning and repeating it.
   - The pre-check's result is **reused** for the main path ("re-reading both costs
     two snapshot loads for the same answer"); on pre-check failure the fallback
     re-reads only the state row ("the only fallback that does not repeat whatever
     broke the pre-check").

The version probe itself has a history of decisions (see §8.4): the UC tables API's
`delta.lastUpdateVersion` property **lags warehouse commits by minutes** on
catalogManaged tables (live: property said 1, DESCRIBE HISTORY said 4 — syncs silently
idled on fresh commits), so 0.2.4 moved the probe to
`SELECT max(version) FROM (DESCRIBE HISTORY fqn)` (~1s), and 0.2.14 added a **delta-rs
version pre-check in front of the whole sync** (thread + 5s watchdog) so idle no-ops
cost zero warehouse statements again.

##### 4.2 First run: snapshot, never time travel

With no watermark row:

- **SQL engine:** read the CURRENT snapshot (`SELECT * FROM fqn`) as inserts, recorded
  at the latest version. Reason: `table_changes` from version 0 **fails on tables older
  than the 7-day retention**
  (`DELTA_UNSUPPORTED_TIME_TRAVEL_BEYOND_DELETED_FILE_RETENTION_DURATION`, verified on
  the company source). The snapshot needs no time travel and is "strictly better than
  the delta-rs path's behavior on the same scenario". The watermark baselines at the
  snapshot's version.
- **delta-rs engine:** if the log's earliest available version is 0 (full history
  intact) backfill from the beginning; otherwise baseline at the current version with
  no historical rows (history aged out). An env override
  (`REVERSE_ETL_BACKFILL_FROM_VERSION`) forces a start version either way.
- The **streamed snapshot** produces in `_SNAPSHOT_BATCH_ROWS` (50,000) batches. Reason:
  snapshot rows are ALL inserts — each row is its own create event, so a batch boundary
  cannot split anything `to_debezium_events` would pair — and "the driver's memory is
  one batch, not one table. A billion-row first run is bounded by the warehouse's
  statement deadline, not Python". The warehouse statement itself streams chunk-by-chunk
  behind the iterator; the manifest's `total_row_count` is verified when the stream is
  exhausted, so a short read fails the run after earlier batches were produced — safe by
  the replay contract (§5).

##### 4.3 Chunking: why 10 versions, and why the SQL engine reads one statement per chunk

`_version_chunks(start, end, _CDF_CHUNK_VERSIONS=10)` splits the unsynced version range
into inclusive sub-ranges of 10 versions. Reasons:

- **Memory ceiling:** a single huge commit still arrives as one chunk — "comfortable to
  ~100k rows on the 512m driver". The chunk, not the window, is the memory unit.
- **Streaming, not collecting:** a backlog of many commits streams through the driver
  instead of collecting every row up front. The SQL engine used to read the entire
  range in one statement — a many-commit backlog collected every row up front; 0.2.x
  made both engines read **one statement per version chunk** ("a wide backlog pays one
  statement per ten versions, which is the same change-proportional shape the reads
  themselves have").
- **No prefetch thread:** it measured **187s vs 126s on the 1M sync** — the reader
  thread's collect→dict conversion and the main thread's event building are both
  GIL-bound, so they contend instead of overlapping. The overlap that *does* pay is
  `flush=False` production: the broker transfers (GIL-free) while the next chunk's read
  runs.
- **Per-chunk heartbeats** (`Chunk 3/3: ... (total N)`) exist for the watching audience:
  "the pipeline is bursty by design (read 100k → build → enqueue → repeat), and without
  this line a watching audience just sees the counts plateau every chunk."

##### 4.4 Schema handling inside the window

The recorded `last_schema` (the previous run's columns) is compared against the current
columns:

- **SQL engine, schema changed inside the unsynced window → re-snapshot the whole
  window.** Reasons: Delta's CDF **refuses a span whose start and end schemas are
  incompatible** on a column-mapped table (a rename — found live 2026-12-12:
  `incompatible data schema at version N`), and where the span *does* read, it projects
  with the window's **START schema**, silently dropping the new column's values. The
  rescue re-snapshots as upserts under the CURRENT schema, with `before_produce` adding
  the column downstream before any message flows. Documented limit: a delete committing
  in the same window is the one case the snapshot misses (the target keeps the row).
- **delta-rs engine: split chunks at schema changes** (`_split_at_schema_changes`) —
  bisect every chunk whose columns differ between first and last version so each chunk
  has one schema. Reason: delta-rs sees real columnMapping ids (a rename is a genuine
  rename), and "a chunk spanning versions is read and enveloped with the schema of its
  top version: a row written before a rename in the same chunk would be produced under
  the new name with its value dropped". Bisection costs two schema reads per
  multi-version chunk "and a few more only where a schema really changed".
- **Per-chunk schema pinning:** the schema is resolved per EVENT-BEARING chunk, pinned
  to the chunk's top version, with hooks firing before any message. Reason (verified
  live 2026-10-19): set-once-and-reuse is wrong the moment the schema changes between
  chunks — "later chunks' events would be enveloped with the FIRST chunk's column list,
  and the wire's row projection would silently drop every value under a column the
  first chunk predated". Metadata previews likewise snapshot the events *as produced,
  with this chunk's schema* — re-projecting earlier chunks at metadata time would show
  nulls for columns those events never carried.

##### 4.5 The watermark advances for every chunk — including 0-row ones

Reason (verified live 2026-10-19): updating only for row-bearing chunks stranded the
watermark on the last EVENT-bearing chunk — "a RENAME committing after the last data
event in the same sync was read (0 rows) but never watermarked, deferring its
propagation to the next sync (Postgres kept the old column name after the rename
demo)". A 0-row chunk is a schema-only commit (DROP/ADD COLUMN emits no row events);
the watermark must reach the pinned top or the schema commit is re-read by every sync
forever and drop propagation never fires.

`_next_watermark` casts versions explicitly: the Statement Execution API returns every
column value as a **string** regardless of SQL type — `max()` over strings sorts
lexicographically, which would corrupt the watermark.

##### 4.6 Production and the single flush

- `produce()` is async (enqueues only); delivery failures surface in librdkafka's
  background threads. Delivery callbacks collect errors per message; the run fails on
  the **flush — before the watermark append** — "so the next sync replays from the same
  version instead of silently skipping events that never reached the topic (broker
  blip, rotated SASL credentials, recreated topic)". Duplicate replays are harmless:
  consumers upsert by key.
- **BufferError backpressure:** the queue ceiling (500k messages — "above any 100k-row
  sync but below a 1M-row one") raises `BufferError`; the loop serves delivery
  callbacks with `poll(0.1)` and retries, bounded by a **120s deadline** ("a wedged
  broker must fail the run, not hang it").
- **`flush=False` per chunk, one bounded `flush(30)` after the last chunk:** the
  overlap that pays (broker transfer during the next read). The streamed snapshot
  drains the queue **every batch** — an intermediate flush failing raises before the
  watermark moves (replay contract), and without the drain librdkafka would accumulate
  ~1 GB of queue on a streamed snapshot, "which would grow the driver with the window
  again — the very thing the streaming removed".
- The **Kafka producer is created before the reads** so the TLS/SASL handshake runs in
  librdkafka's background threads while the version-diff reads run. Incremental no-ops
  never create one. In 0.2.22 a forced snapshot starts the producer immediately after
  the topic check, so the handshake also overlaps state/source setup and the mandatory
  current-version read.

##### 4.7 The state write, hooks, and drop propagation

- The watermark write is **skipped when the version is unchanged**: "writing the same
  version costs a full snapshot + commit for nothing. A schema change is always a
  commit, so an unchanged version cannot hide one."
- `after_delivery` fires **after the flush succeeded, before the watermark write** —
  "a failing hook fails the run before the watermark moves, and the next run replays
  the same versions and re-runs it (every hook operation is idempotent)". This is where
  a deployment adds a column downstream (before any message uses it) and propagates
  drops/renames.
- The recorded `last_schema` is the table's **FINAL schema** (the version the
  watermark advances to), never the last event-bearing chunk's. Reason (verified live
  2026-10-19): a rename committing after the last data event would otherwise never
  leave that chunk's schema, the diff would see no change, and the rename would never
  reach the topic. Reading the column ids unconditionally at the same point keeps the
  state row from pairing one commit's names with another's ids ("the leak wrote state
  rows pairing one commit's names with another's ids (id=None), which would turn the
  next sync's diff into a bogus drop").

---

##### 4.8 Run-scoped metadata reuse (0.2.17)

The sync avoids repeating control-plane work without weakening version pinning:

- **SQL schema once per chunk:** the current `information_schema` answer serves the
  schema-change check and the snapshot/range envelope. When the last event chunk's
  version is the final version, that same answer also serves the state write; a later
  schema-only commit still forces a fresh final read.
- **Avro serializers by exact schema:** `serializers_for()` caches the key/value pair
  by `tuple(row_fields)` for one run, shared by production and raw previews. A fresh
  run constructs and revalidates against the registry, so no registry state leaks
  across runs.
- **Delta fields + IDs from one pinned handle:** `get_schema()` returns both from a
  single `DeltaTable` at an exact version. The run caches that pair for schema
  splitting, event envelopes and final state. `read_changes()` likewise uses its
  current handle for fields and history instead of reopening it. Handles never cross
  versions.
- **Demo target inspection by source schema:** `DemoSyncHooks` still receives every
  event-bearing chunk, but RisingWave/StarRocks `information_schema` checks happen
  only once per unchanged schema per run. `run_start` clears the cache, a changed
  `row_fields` invalidates it immediately, and only a successful target check is
  cached. A rebuilt or externally altered target is therefore checked on the next
  run's first chunk.

---

#### 5. The replay contract — the central invariant

> The watermark is appended only AFTER the final Kafka flush succeeded. A failed run
> moves nothing; the next run replays the same versions; consumers upsert by key, which
> makes the replay safe.

This contract shapes the whole module: the flush-before-watermark ordering, the
hooks' position (fail before the watermark), the streamed snapshot's short-read
behavior ("safe by the replay contract: the watermark moves only at the state write,
and consumers upsert by key"), and the error classification (anything unrecognized →
run fails, watermark unmoved). Every hook operation must be idempotent because the
replay re-runs it. Delivery semantics are therefore **at-least-once with idempotent
consumers** — deliberately not exactly-once: exactly-once needs transactional
coordination across Kafka and the targets that no target here provides, and the
upsert-by-key pattern gives the same effective result for table targets.

---

#### 6. The wire: the Debezium envelope and its two encodings

The wire contract (core/wire.py) is the thing consumers depend on; the builders are
"the contract's text".

##### 6.1 The envelope and CDF grouping

- CDF emits an update as **two rows** (update_preimage, update_postimage). The wire
  collapses them into one `before`/`after` envelope with `op` ∈ {c, u, d} — "audit-useful
  but redundant for any consumer that just wants current state, and isn't a shape most
  downstream systems (FORMAT DEBEZIUM sources, generic CDC consumers) understand
  natively".
- **Grouping by (key, commit version), not adjacency:** `table_changes()` documents no
  ordering guarantee, and the delta reader orders only by `_commit_version` — assuming
  preimage/postimage are adjacent would corrupt events.
- **Lists per change type, paired positionally (`zip_longest`):** the source table has
  no enforced key uniqueness ("a real, reachable state, not a theoretical one"), so one
  commit can touch N physical rows sharing a key; CDF emits each row's own preimage
  next to its own postimage, so positional pairing reconstructs N independent update
  events instead of silently collapsing them into one.
- CDF's metadata columns move into `source` — "which is where Debezium's own
  convention puts change-event metadata as opposed to row content".

##### 6.2 Two encodings, one envelope

- **Kafka Connect JSON with embedded schemas** (`{"schema": ..., "payload": ...}`) —
  what the Debezium JDBC sink consumes. The key is non-null so the sink can resolve
  the primary key; deletes carry the row in `before` with `op="d"`.
- **Confluent-wire Avro** with schemas registered under `<topic>-key`/`<topic>-value`.
  Every row column is a nullable union defaulting to null — "so a column added later
  is a backward-compatible schema change". Schemas are registered in the **compact
  canonical form** (compact JSON, namespace only on the top-level record): "the
  Confluent converter looks the schema up in the Avro library's compact canonical
  form" — any other spelling would miss the registry match.

##### 6.3 The timestamp decision (the one Avro/JSON divergence)

JSON carries timestamps as ISO-8601 ZonedTimestamp strings (the form that yields
`timestamptz` in the sink). Avro carries `long` epoch **microseconds**, declared BOTH
as the `timestamp-micros` logical type AND as `io.debezium.time.MicroTimestamp`.
Reason (verified live 2026-12-12): RisingWave 3.1.2 maps by the logical type onto
TIMESTAMPTZ, while the Debezium JDBC sink connector (3.7.1) maps by the Connect schema
name onto TIMESTAMP — "a shape with only one of the two lands as a raw bigint in the
other engine". The conversion uses exact integer arithmetic (`(dt - epoch) //
microsecond`) because "float seconds lose microsecond precision at 2026-era magnitudes
(float64 has ~256-micros granularity past 2^53 micros)".

##### 6.4 The hand-written Avro serializer (performance decision)

`WireAvroSerializer` replaces confluent-kafka's `AvroSerializer` — output byte-identical,
but the stock one "costs ~1.5 ms per message — at a 1M-row sync that is ~25 minutes of
pure overhead against ~0.01 ms/msg here (measured 2026-11-09: 1.46 ms/msg via
AvroSerializer, 0.009 ms/msg via fastavro.schemaless_writer)". The schema id resolves
**once at construction**: `use_latest=True` mirrors the conf the old path passed when
the schemas are already registered (get_latest_version), `use_latest=False` mirrors
`auto.register.schemas` (register at construction). Framing is hand-written (magic
byte 0, big-endian int32 schema id, payload).

##### 6.5 The registry dance (Apicurio's realities)

- **Check-before-register:** when both schemas already exist as the latest versions
  (one GET per subject), the serializers point at the registered id — "two fewer
  round-trips per unchanged sync". Comparison parses both sides first, so key-order or
  whitespace differences cannot false-negative; **any registry error counts as "not
  registered"** — "a registry blip can never skip a needed registration".
- **"Registered" is not enough — the built schema must BE the latest:** consumers
  validate a new column against the registry's latest version, and re-registering
  content that already exists as an OLDER version is a no-op that returns the old
  version's id.
- **Never read after write:** Apicurio's latest-version read lags its writes for
  seconds (seen live: a register returned a NEW version's id while get_latest_version
  still reported the old one past a 4s retry window). So the code takes a FRESH
  snapshot of the subject before the register, then trusts the register's returned
  schema id — "authoritative for what the register did".
- **Soft-delete rescue:** if the register deduped onto an OLDER version, the versions
  after it are soft-deleted and the register is retried — the dedup then lands on that
  version, now the latest. Soft delete keeps content resolvable by id, "so messages
  already on the topic still deserialize (verified live: ids of the deleted versions
  still answer GET /schemas/ids/<id>)".

---

#### 7. Watermark state: four backends, one semantics, and the guard

##### 7.1 The four backends (core/state.py)

| Backend | Design | Why it exists |
|---|---|---|
| `delta` (library default) | A UC-named Delta table resolved to storage through the same cached UC lookup the source uses | Zero compute, zero DBUs, no Postgres dependency; the YAML stays environment-neutral (the lookup failure carries the CREATE TABLE) |
| `iceberg` (the demo's choice) | A UC Iceberg table through the Iceberg REST catalog; pyiceberg requests **vended credentials** | No direct storage identity anywhere — the data plane rides the catalog's short-lived tokens. Table creation is not permitted for external engines over REST, so `create()` carries the warehouse statements |
| `postgres` | The shared table, keyed by sync_name | For deployments that prefer a database; the precondition fails with the DDL when absent |
| `duckdb` | A local file, one sync per file | Local, disposable, single-writer; created on first run (the one thing the sync may create) |

All four keep identical columns and semantics — **append-only writes, freshest-row-wins
reads** — "so a sync's replay behaviour does not depend on the backend". Append-only is
deliberate: "history accumulates harmlessly and the write is a cheap single-statement
insert" (no upsert-in-place, no table rewrite per sync). Every write also records
`source_fqn` and `label` beside `sync_name` — the watermark guard's stable anchor
("both sync_name and label move on a rename, the source table does not").

##### 7.2 The state's evolution (why it moved twice)

Delta-next-to-source → Postgres → Iceberg/UC. The original Delta state "was a Delta
table next to the source (full-snapshot scans, plain-Delta/protocol constraints, a
metered SQL write) — it moved to Postgres, which deleted all of that along with the
sync's last warehouse touch"; then the post-RBAC world moved it to UC Iceberg over
vended credentials, deleting the last direct-storage identity.

##### 7.3 The watermark guard (the rename/collision decision table)

An empty read for this sync's key must not silently restart the sync from the source's
current version. `check_watermark_identity` looks up rows for the same `source_fqn`:

| Situation | Behavior | Why |
|---|---|---|
| Rows exist for this sync_name | Continue | genuinely continuing |
| No rows for the source | Proceed | genuinely fresh |
| Derived sync_name, prior rows also derived | **Error**: "the label was renamed. Pin sync_name in the YAML to keep the watermark, or delete the old rows to start fresh" | a label rename mints a new identity; a silent fresh start would re-snapshot and duplicate |
| Derived sync_name, prior rows explicitly named | **Error**: "a deliberate sync already watermarks this source" | two syncs on one table need one deliberate identity, not two colliding ones |
| Explicitly pinned sync_name | Warn and proceed | "a deliberate identity: a pinned rename, or a legitimate second sync on one table" |

The derivation check reproduces the formula over the stored row's own label ("that
reproduces at read time whether the write's sync_name was minted or pinned"). The
naming policy behind it (naming.py): "minted names are derived, owned names are typed…
typing a minted name is how typos mint accidental identities."

---

#### 8. The two read engines

##### 8.1 delta-rs reconstruction (core/delta_reader.py) — the zero-DBU engine

Reconstructs the change feed **from snapshot diffs alone — no CDF read, no Spark, no
warehouse scans**:

> for each commit version v in the requested range: diff the snapshot at v-1 against
> the snapshot at v → insert / delete / update_preimage + update_postimage rows

"which is exactly what Spark's readChangeFeed does internally for tables without the
CDF table feature." **Per-version diffing is required for correctness:** "a key deleted
in one commit and reinserted in the next must emit both events, which an endpoint diff
over a range would net out to nothing." Performance comes from per-commit file-pair
fast paths: "either just the new files' rows (append-only commits) or two column-pruned
snapshot scans and a dict diff (rewrites)."

##### 8.2 The SQL warehouse engine (core/databricks_sql_reader.py) — the credential-free engine

Reads the *same* CDF rows via `table_changes()` on the warehouse. Reasons: post-RBAC
(APR-351) it is the only engine needing nothing but the SP's catalog-plane identity.
Cost (measured 2026-12-11): ~1.1s per statement warm, 2–8s per sync, ~16s once when
the warehouse cold-starts — "the deliberate trade for credential-freedom, and the
reversible direction is `read_engine: delta_rss` per sync".

Verified primitives that shaped the client:

- Version space identical to delta-rs's; start inclusive — resume is
  `last_version + 1` either way.
- Past-the-latest reads RAISE (hence the pre-check, §4.1).
- First-run time travel fails past 7-day retention (hence snapshots, §4.2).
- A 50k-row single-commit result is one 4.5MB response chunked by size.
- information_schema is per-catalog; `is_nullable` is 'YES'/'NO'; the fqn is a
  single-quoted STRING in `table_changes()` (backticks resolve as a column).
- Delta columnMapping **ids are invisible on every SQL surface** (information_schema,
  UC REST columns, table_changes — all verified) → recorded as `id: null`, which the
  guard already treats as "renames appear as drop + add". Consequence (documented
  trade-off): on column-mapped sources a rename no longer carries existing values in
  the mirror — the old column drops, the new one starts empty.
- Compound types (struct/map/array) travel as plain strings, same as the delta-rs
  engine's mapping.

##### 8.3 The Statement Execution client

- **Timing:** 50s inline wait (the API holds the HTTP open), then poll every 5s to a
  600s deadline, **cancelling on timeout** "so the warehouse stops billing for a result
  nobody reads". The values are the Jobotron's production values.
- **Chunk-following with completeness verification:** the client follows
  `next_chunk_index` and verifies the collected count against the manifest
  (`total_row_count`) — "the silent partial-chunk lesson, found live 2026-10-07". The
  streamed form (`run_iter`) verifies at stream exhaustion; a short read raises there —
  after earlier chunks were yielded — which is safe by the replay contract.
- **Presigned links must be downloaded WITHOUT an `Authorization` header** — "the
  header breaks the signature" (banked live lesson).
- One instance per sync run, built on the connection the sync already carries — "no
  extra configuration". A missing warehouse id fails **at call time, naming the
  variable** — "the config never carries it (one defs.yaml still deploys to stg and
  prd)".

##### 8.4 The version probe's evolution (three designs, two lessons)

1. UC tables API `properties.delta.lastUpdateVersion` — cached, ~200ms — **retired**:
   it LAGS warehouse commits by minutes on catalogManaged tables (live: property 1,
   DESCRIBE HISTORY 4), silently idling syncs on fresh commits.
2. `SELECT max(version) FROM (DESCRIBE HISTORY fqn)` — always fresh (~1s statement per
   sync).
3. 0.2.14 added the **delta-rs pre-check in front of everything** (thread + 5s
   watchdog, fail-open) so idle no-ops cost zero warehouse statements again — the
   warehouse probe now runs only when the sync is actually going to read.

##### 8.5 The credential axis: `storage_credential` — service_principal vs vended (0.2.15)

The delta-rs engine gained a second dimension: how it authenticates to the source's
storage. `service_principal` (the default) presents the env SP's client credentials via
`azure_storage_options` — the pre-0.2.15 contract. **`vended` presents no storage
identity at all:**

- **One vend per run, control-plane only:** `DatabricksApi.vended_read_credential`
  calls UC's `GET /tables` (for the **table_id** — the credentials API is id-keyed, a
  name-keyed request is rejected) and `POST /api/2.1/unity-catalog/temporary-table-credentials`
  with `operation: READ`, returning an Azure user-delegation SAS scoped to the table's
  own managed path (~2h life). The credential is never logged and never cached beyond
  the run.
- **The credential rides module state** (`delta_reader.set_vended_credential`), the
  same run-scoped pattern as the warehouse meter; the sync **resets it to None
  defensively at run start** so a non-vended run can never inherit a previous run's
  SAS (verified by a leak test).
- **pyarrow cannot read the vended container**: UC's managed-path abfss URIs carry a
  `container@account` form that pyarrow's AzureFileSystem rejects
  (`InvalidResourceName`). The engine therefore reads through **`_VendedFileReader`**
  — plain HTTPS GETs of log/data files with the SAS in the query string, container in
  the path, no Authorization header — fed to delta-rs as its FileSystemHandler. The
  SP-options path remains for the non-vended mode.
- **Config validation:** `vended` requires `read_engine: delta_rss` — "the SQL engine
  never touches storage, so there is nothing to vend".
- **Requires a plain-Delta source**: a `catalogManaged` table's reads must honor the
  catalog's max version, which the deltalake binding does not expose
  (delta-io/delta-rs#4549). See §2 for the lifecycle the demo's setup runs to keep the
  source plain (auto-upgrade → DROP FEATURE → publication poll), and the 0.2.16
  bisection contract that baselines a first run on a table whose early history is
  unloadable.
- The probe, the read, and the state table's pyiceberg access all ride vended
  credentials — a full sync run presents **no direct storage identity anywhere and
  costs zero DBUs** (live: warehouse 0.0s, cluster 0.0s).

##### 8.6 What schema evolution each engine can — and cannot — miss

The delta-rs engine **dominates on schema evolution**, because the Delta log shows it
what no SQL surface does:

- **Genuine renames.** `get_column_ids` reads the per-field columnMapping ids (stable
  across RENAME COLUMN, present only in the log — verified invisible on
  information_schema, UC REST columns and `table_changes`), so a rename is detected as
  a rename and propagates with data preserved (RW add+copy+drop, Postgres native
  rename, StarRocks rename with pinned offsets). The SQL engine records ids as null
  and sees every rename as drop+add — which is exactly why its schema-change rescue
  (§8.2's consequence) exists.
- **Version-pinned schemas.** The schema read is pinned to the same version as the
  data read, so a commit landing between them cannot misname the envelope and silently
  null values under a renamed column.
- **Per-chunk splits.** `_split_at_schema_changes` splits any chunk spanning a schema
  change, projecting each sub-chunk with one schema — the range path keeps the
  before-any-message hook contract per sub-chunk.
- **No rescue gap.** The SQL engine's one documented gap — a delete committing inside
  the re-snapshot window keeps the zombie row — **does not exist** on the delta-rs
  path, because there is no re-snapshot to straddle.

Residual gaps, honest inventory:

1. **Rename versions that carry no data** propagate late. A rename is a metadata-only
   commit — its diff yields zero rows — so if it is the last commit before the sync's
   current version, no events flow, the hooks do not fire, and the targets keep the
   old schema until the next data-carrying sync. Latency, not loss.
2. **Renames the sync never reads** — a first run baselines over them (aged-out
   history, the catalogManaged baseline, an explicit backfill override). The next
   sync's `last_schema` diff then sees drop+add: the new column starts **empty** for
   all pre-existing rows. Values lost in the mirror until rewritten.
3. **Sources without column mapping** degrade to drop+add even on delta-rs (no ids to
   read) — the same data loss for renamed columns. All demo sources enable mapping by
   design.
4. **Evolution inside compound types** (a field added to a struct/map/array) is
   invisible by design — compound types travel as strings, so nothing the sync
   observes changes and nothing can propagate.
5. **A pure type change under an unchanged column name** (int→string) is neither add,
   drop, nor rename, and neither engine's propagation handles it explicitly — an
   engine-agnostic edge, not a delta-rs one.

---

#### 9. Metering (core/warehouse_meter.py)

Every SQL-engine statement records its measured wall time (failed statements still
count) into a **per-process, module-level** accumulator; the sync asset resets it at
run start and emits `databricks_warehouse_seconds` / `databricks_statements` as run
metadata. Deliberately process-wide: "the reader builds a fresh `StatementExecution`
per call (version probe, columns, read), so only a process-wide accumulator sees the
whole run. Dagster's multiprocess executor runs each step in its own process, which
keeps the snapshots per-step." The idle path reports the meter too (a no-op's usage is
0 and saying so is the point). The demo's cost meter extends this with the run's
cluster seconds and a `databricks_compute` text line naming where the watermark state
lives. Since 2026-12-13 every demo job runs `in_process` (§13.4), so the accumulator
spans the whole run — the meter resets at every asset entry, not per subprocess.

---

#### 10. The env contract (core/connections.py)

**One env-fed function per connection; no Dagster resources anywhere.** "Names and
decisions live in files, values live in the environment." Every connection reads
`os.environ` at call time — never import time — "so a test (or a reconfigured process)
can change the environment between calls". Reason: "the same defs.yaml deploys to
staging and production with nothing for a team to bind" — the environment is the only
per-deployment layer (Vault → External Secrets Operator → container_context yaml).

Details with reasons:

- The workspace URL is an **argument, not env**: the sync component resolves
  `workspace:` against the root `databricks-workspaces.yaml` and passes it down.
- Credentials: **service principal, never a SAS token** ("a SAS token expires and
  silently broke every MV refresh once"), and PATs are org-banned.
- `POSTGRES_HOST` has **no default** — "host.docker.internal does not resolve on the
  macOS host, so one value cannot serve both the containers and the host".
- The registry URL is a **config field** with an org default — "everything
  env-adjacent that is *not* a credential stays in YAML or config".

---

#### 11. Naming policy (components/cdf_sync/naming.py)

"Minted names are derived, owned names are typed." Everything
`reverse_etl_<label>[_<role>]` comes from one formula (`dagster_names`), "so every
consumer of the sync's names derives byte-identical values by arithmetic, not
discipline". Infrastructure names (topic, watermark key) are never derived — explicit
in YAML — unless overridden; every derived field keeps an override "for migrations".
The watermark guard (§7.3) exists because the one name a replay silently depends on is
`sync_name`.

---

#### 12. Hooks (SyncHooks)

Two fixed points in the run, reached through the env contract:

- `run_start` — once per invocation, after the rename guard, before registry/Kafka
  setup. "Per-run telemetry resets belong here."
- `before_produce` — once per EVENT-BEARING chunk, after the chunk's schema resolves,
  before any of its messages. "A downstream column must exist before the first message
  that uses it" — this is how the demo adds a new column to RisingWave/StarRocks/Postgres
  before the wire carries it.
- `after_delivery` — once, after the final flush SUCCEEDED, before the watermark
  write. "A failing hook fails the run before the watermark moves, so the next run
  repeats it. Every hook operation must be idempotent, because that replay re-runs it."
- Neither hook fires on a run that produces nothing (such a run reports
  `idle_metadata()`).

Hook metadata merges into the run's metadata: lists extend (dedup, order kept), the
rest overwrite. "A sync run without hooks touches only Databricks storage, Kafka and
the state table — that is the reusable component's behaviour."

---

#### 13. The demo deployment built on the library

##### 13.1 Topology

Five sync instances (avro, cdf, orders, delta, company) defined as Dagster components;
the delta instance (the demo's protagonist): `state_backend: iceberg`,
`read_engine: delta_rss`, `storage_credential: vended`, `encoding: avro`, and since
2026-12-13 **`uniform: false` — a PLAIN Delta source** (CDF + `columnMapping.mode='name'`,
deletion vectors off, **no UniForm/Iceberg face**), read with delta-rs over a per-run
vended credential (§8.5) — the zero-DBU, no-storage-identity engine, live and verified
(sync 59s, warehouse 0.0s, cluster 0.0s). The other four sources stay Delta+CDF+**UniForm**
(`enableIcebergCompatV2=true`, `universalFormat.enabledFormats='iceberg'`, CDF on —
UniForm and CDF coexist by design) with their SQL-engine reads available. Watermark
state lives in per-sync UC Iceberg tables over vended credentials. StarRocks reads
Databricks through the `databricks_uc` catalog — the four UniForm sources via
UniForm's Iceberg REST face over UC, with vending — the HMS-shim `delta_federation` catalog was retired
2026-12-12 (UC metadata is always fresh; nothing to self-heal); the plain-Delta delta
source is deliberately **not visible** there (no Iceberg face) — StarRocks serves its
*target* table instead, and the source itself is browsable zero-DBU via delta-rs.
The three readers: Debezium JDBC sink →
Postgres; RisingWave `FORMAT DEBEZIUM ENCODE AVRO` (native Debezium handling, applies
each change, no connector); StarRocks Routine Load into a Primary Key table (deletes
via the before-image fallback and the `__op` marker). Delta and company select the
StarRocks target; the other demo syncs select RisingWave and Postgres. StarRocks accepts
Delta's Avro envelope directly and company's Connect JSON envelope under `payload`, so
enabling company did not require changing its producer or wire encoding.

##### 13.2 Schema-change propagation (the hooks in action)

- **Add:** the sync's hook adds the column to RisingWave and Postgres before the first
  message; StarRocks gets the column ALTERed in BEFORE the messages and its load
  **replays the topic's beginning**, so events consumed before the column existed land
  after all. Ordering constraint: the StarRocks ALTER must come after the new schema
  version is registered, "because a reader only fills a column from messages read
  after the column exists".
- **Drop:** the sync diffs the source schema against the state's `last_schema`; a
  column in last_schema absent from the current read is a drop. Drop propagation is on
  for every sync: RisingWave drops the column (and re-drops its `<col>_ts` generated
  companions from the pre-0.2.7 wire), Postgres drops and also re-drops anything a
  sink replay re-added, StarRocks gets the drop with its Routine Load rebuilt under
  the new mapping.
- **Rename:** the SQL engine records columnMapping ids as null, so renames appear as
  drop + add (§8.2 trade-off). RisingWave gets add + update-copy + drop (no
  `RENAME COLUMN`, data survives via the copy); Postgres a native rename plus an
  automatic sink task restart — "the JDBC sink's in-memory schema cache would fail the
  next message otherwise"; StarRocks a native rename with the load rebuilt pinned at
  its current offsets ("nothing replays, so the preserved values survive").
- **Rename vs drop detection** (the guard's sync-identity need) is unaffected by
  null ids — it keys on sync identity, not column ids.

##### 13.3 The bulk load generator (make_change)

The demo's `bulk_1m` change (name historical — it is parameterized, 1..10,000,000
rows) generates id/description/updated_at rows **split into commits of at most
BULK_COMMIT_ROWS = 100,000** ("so every commit stays at the proven-safe size for the
chunked CDF read: chunk_versions × rows_per_commit ≤ ~100k"), requiring
`REVERSE_ETL_CDF_CHUNK_VERSIONS=1` for the next sync (one commit per chunk). Each
commit's INSERT chains off the previous max(id) via a scalar subquery — "no pre-read is
needed and repeated loads append after the last bulk row". One description per
commit-chunk (constant within, distinct across) because "the MV-rewrite demo groups by
description, so per-row names would make every rollup group a single row". The 40k–210k
row loads the demo runs cost ~2–8s of warehouse time each and read back in 1–3 chunks
of the proven size. The reset flow clears the table when the demo is done.

##### 13.4 The demo's other deliberate choices

- **The rid columns were retired** (2026-12-12): identity columns blocked UniForm and
  served nothing downstream; the change droplet keys on `id`.
- **Demo-created source tables declare their logical key at creation** (2026-12-16): the generated
  `CREATE TABLE` appends `CONSTRAINT <source_table>_pk PRIMARY KEY (<key_column>) NOT ENFORCED`.
  This exposes the key to JDBC data editors such as CloudBeaver; it is informational only, with no
  uniqueness validation and no `RELY`, so the write path still owns duplicate prevention. The
  change affects only new tables created from `source_columns`: setup does not backfill existing
  tables, and the external company source remains untouched. Older demo-owned tables need the
  equivalent one-time `ALTER TABLE ... ADD CONSTRAINT`, followed by a client metadata refresh;
  the current Delta source already has `reverse_etl_delta_source_pk` on `id` (§13.4's CloudBeaver
  driver notes and the live runbook's editing section).
- **The sync labels/ops log and cost meter** (demo server) accumulate server-side so
  page reloads cannot reset them; the cards' rounded costs sum exactly to the total. The
  server also tracks every launched-but-unfinished run (`_ACTIVE_RUNS`) and reports it as
  `active` in `/api/operations`, so a hard refresh mid-run re-attaches the page to the
  in-flight run instead of orphaning it — and a run whose launching page died still has
  its terminal status reconciled (and its cost recorded) on the next page load.
- **Every demo job runs `in_process`** (2026-12-13): the setup, change, sync
  (`reverse_etl_<sync>_sync_job`), and rebuild (`reverse_etl_<sync>_rebuild_job`) jobs.
  The multiprocess default spawns a fresh subprocess **per step** that re-imports dagster
  + the library (~15-27s on this VM) before doing ~1s of work; in-process cut a no-op
  delta sync from ~89s to ~26s launch→terminal. The sync job runs the **topic asset
  first** (the component's own `_require_topic` contract): a topic deleted on the
  staging cluster self-heals on the next sync. Missing UC source/state tables need the
  rebuild — exercised for real the same day, when staging deleted
  `reverse_etl_delta_topic` and both delta UC tables while the other four syncs'
  artifacts survived.
- **The reverse-ETL-only startup uses a lean code location** (2026-12-14):
  `orchestration.reverse_etl_definitions` builds the five sync YAML components directly, without
  importing the monolithic location's dbt, Jobotron, casino, or dashboard definitions. The
  notebook, consumer, and DRT comparison definitions are included. Five concurrent imports
  measured 3.14s versus 12.54s. The Dagster entrypoint also skips `dbt parse` for this
  location, avoiding an unused manifest and dbt's on-run-start UDF hooks. Compose
  passes the selected location into both containers; rebuilding the shared Dagster
  image is required after editing the baked entrypoint. The `--jobotron` startup
  flag selects the full location instead, since lean mode deliberately omits
  Jobotron's jobs.
- **Interactive lean runs have one persistent warm worker** (2026-12-14): the remaining recurring
  `STARTING` delay was the code server spawning a fresh interpreter per run, not per-step execution. The demo
  server now adds `reverse_etl/interactive=true` at its one `_launch_run` seam (without mutating params or
  losing Jobotron's partition). `ReverseEtlWarmRunLauncher` routes only tagged lean runs with the feature flag
  and a live worker lock/fresh heartbeat; everything else, including recovery, scripts, schedules, full mode,
  and pre-ready launches, uses `DefaultRunLauncher`. Durable acceptance is a run-tag write plus confirming
  reload, after which fallback is forbidden. The run row is the queue — no broker, new run, or direct asset call.
  The worker preloads the lean definitions and polls accepted runs FIFO by storage ID, persists
  `accepted → claimed → active → succeeded|failed|canceled`, and drains the existing run through `core_execute_run` on its main thread.
  This retains Dagster's run IDs, start/step/materialization/terminal events, failure propagation, cost
  metadata, and demo-server adoption. Serial execution protects process-global meters. A control thread handles
  heartbeat and active cancellation; queued cancellation emits `CANCELED` without execution. Every run's
  cleanup clears vended credentials, resets both meters, and restores the post-preload environment; the normal
  `DemoSyncHooks.run_start()` reset still runs. Long-lived imports/configuration refresh only on restart.
  Every Dagster entrypoint serializes the initial shared SQLite migration under a volume-backed lock before
  the code server, daemon, or worker starts; concurrent fresh-volume constructors had otherwise stamped
  duplicate Alembic heads. Recovery failure now stops the startup script instead of producing a green total,
  and an empty repository response names the code-location problem rather than leaking an IndexError. The lean
  webserver supervises the worker in a separate process group and kills that group before Docker
  restarts a failed pair, covering Dagster step children as well as the worker. Recovery dispatches only
  unclaimed accepted work; claimed/active interruption fails conservatively (or completes cancellation), never
  blindly replaying external effects. Pending UI cards/nodes are dimmed and static until `STARTED`/`RUNNING`.
  A normal stop/start works because the launcher config and entrypoint are baked into the local image and the
  Python modules are bind-mounted. `bin/1_up.sh` hashes `uv.lock`, `Dockerfile.dagster`, and those baked files,
  so a pulled build/launcher/entrypoint change triggers a rebuild. `--offline` reuses the current image on VPN. The Compose
  default is `REVERSE_ETL_WARM_ENABLED=1`; zero disables warm routing after container recreation.
- **The rebuild job folds everything into one launch** (2026-12-13, optimized
  2026-12-14): teardown (`reset_all` asset) → validate/reuse compatible Databricks
  tables → topic → target setup and `TRUNCATE` + final seed rows for demo-owned sources →
  forced current-version snapshot → readiness verification. The four seeded syncs submit their
  seed writes as one non-atomic `BEGIN ... END` script, preserving the two Delta commits while
  saving one warehouse round trip; `BEGIN ATOMIC` rejects `TRUNCATE`. The JDBC connector,
  RisingWave table and Delta's offset-0 StarRocks Routine Load are upstream of the
  snapshot: their consumers ingest while the sync reads and produces. This measured
  45s for the four-sync rebuild versus 53s with post-snapshot JDBC/RisingWave setup.
  A full cold start then measured 103s (43s containers/readiness, 59s recovery with
  five rebuilds in 56s, and 1s CloudBeaver setup). Cold Delta took 50.5s: its snapshot
  was still 16.3s, with the increase concentrated in cold RisingWave setup/catch-up
  and Delta's additional StarRocks target. Two later cold runs under heavier
  host/external load took 165s and 156s, with snapshots at 21-32s and RisingWave
  CREATE around 10s. Delta initialization nevertheless improved from 11.3s to 6.9s;
  the final warm rebuild verified CDF, orders and Delta readiness in 2.0-2.2s. The
  final warm Delta check took 38s (41s wrapper), versus 42-44s before scripted seeding
  and 250ms readiness retries.
  The old three-run Reset-and-set-up chain became one run; the newer initialization
  removes the drop/recreate DDL, pre-seed state write and historical CDF/topic replay
  as well.
  Teardown without rebuilding is the `reset_all` asset. Within reset, connector deletion
  stays first while Kafka, RisingWave, Postgres, and registry cleanup overlap in a small
  thread pool; standalone watermark clearing remains last and runs only after every branch
  succeeds. Rebuild defers the clear for compatible sources, and table setup clears only
  when recreating a source whose version can reset to zero. Table setup, seeding, and
  RisingWave/StarRocks setup use the shared 45-minute token cache rather than fresh
  AAD requests; reset can invalidate the shared cache, with fresh fetch as fallback.
  Setup/rebuild opts into seed prefetch after source/state validation: the warehouse
  seed overlaps JDBC/RisingWave setup on a per-run future. The background SQL is
  unmetered so it cannot corrupt the process-wide meter; the seed asset waits, records
  each duration and propagates failure before the snapshot. Plain table setup does not
  prefetch. In 0.2.21 the Iceberg state's first read also reuses the table just loaded
  and validated by `require()`; every later operation reloads for read-your-write.
- **The forced snapshot is what makes a fresh start cheap and correct.** Standalone reset
  clears the watermark; rebuild preserves it for compatible sources until successful delivery.
  Setup/rebuild passes `force_snapshot: true` only to its sync step.
  Both readers then emit the pinned CURRENT table contents as inserts, even when no
  new commit exists, and bypass the idle no-op return. They never reconstruct the
  `TRUNCATE` or a previous bulk load, so a million-row prior demo restarts with only
  the two final seed rows. Ordinary sync jobs remain incremental. The graph enforces
  seed-before-sync, and selecting the ordinary sync alone remains unblocked.
- **A green run means initialized, not merely materialized.** The final
  `<sync>_initialized` asset consumes the sync's returned event count and waits for
  JDBC lag zero plus that exact row count in every selected target. For StarRocks it
  also requires a running Routine Load whose last-consumed progress reaches the
  next-write position (`Progress + 1`, with `OFFSET_ZERO` normalized). Independent
  target checks run concurrently, and setup/rebuild omits the redundant sink health
  check (its standalone job/schedule remains). A just-created Postgres or RisingWave
  table may briefly be invisible to a fresh connection; that polls as zero rows rather
  than aborting initialization. JDBC lag reads batch latest and any required earliest
  offsets with `AdminClient.list_offsets`, rather than two queries per partition. The
  readiness asset reuses one read-only Kafka consumer/admin pair and one StarRocks
  connection across rounds, closing them on every exit; subsequent Kafka polls measured
  about 0.2s versus 1.9s with fresh clients, and StarRocks polls about 0.08s versus
  0.3-0.45s. Readiness retries after 250ms rather than a full second, avoiding unnecessary
  sub-second stalls without relaxing any readiness condition. The standalone health check
  remains one-shot. Faster Docker healthcheck
  polling was tried too, but two cold runs showed no measurable container-phase
  improvement, so those intervals remain unchanged. Kafka Connect's demo worker flushes
  offsets every 1s instead of the 60s default, connector status and topic-deletion
  polls also use 1s instead of 3s, so this correctness gate does not add avoidable delay. Reverse-ETL-only StarRocks init similarly
  tunes the Routine Load scheduler and consume interval to 1s (defaults 10s and 15s;
  lowering the 12s Kafka timeout was measured to have no startup benefit).
  A wrong count or stuck consumer times out instead of letting the
  startup script announce an empty demo.
- **Animation completion uses terminal delivery evidence correctly** (2026-12-18): a
  preserved-watermark company rebuild can emit a forced snapshot without advancing the source
  version, so the library skips `after_delivery` and no Kafka-flush event exists. The stronger
  `Initialization verified` event now satisfies the UI's delivery gate, settles Source/Kafka to
  done, and appears under its own name rather than being mislabeled Kafka confirmation. Company
  shows its source working during setup even though the reset preserves it. The forced fresh-start
  snapshot log now emits the same `source_read` boundary as ordinary and first-run reads, so reset/setup
  shows step 3 before the Kafka batch. All selected target paths
  begin continuous checking motion together at the first non-empty batch, so a slower Postgres health/lag
  response no longer delays Kafka Connect particles behind RisingWave; independent observations still
  control badges and completion. Target delivery also
  emits one finite burst when first observed as delivered—previously fast Postgres was marked
  stopped before its burst and its particles were deleted. Continuous emission still stops, repeated
  delivered polls do not duplicate bursts, and in-flight particles finish naturally in both 2D and 3D.
  Kafka production and independent reader delivery now share step 4 because they overlap; there is no
  separate reader step 6. Step 5 and its Sync → State travelers require Kafka-delivery evidence, so an
  initialization-only company rebuild stays on combined step 4 rather than claiming a watermark move.
  The separate 3D Reset-and-set-up chain uses the same terminal handling instead of closing the narration
  on success.
- **StarRocks Routine Load accepts both demo encodings** (2026-12-18): Avro keeps
  `$.after` / `$.before` / `$.op` and epoch-microsecond timestamps. Connect JSON nests the
  envelope under `payload`, uses no registry, parses six-digit ISO timestamps with
  `str_to_date`, and maps epoch-day `DATE` integers with `date_add('1970-01-01', INTERVAL raw DAY)`.
  Both share the before-image delete-key fallback, `__op`, offset-pinned replay and schema-change
  rebuilds. Company therefore selects StarRocks without leaving JSON or adding source seed/DML.
  An isolated real-envelope smoke passed insert/update/delete, scalar/null/date/timestamp handling,
  catch-up and cleanup. The company-only rebuild then took 35s and delivered 33 rows to each target;
  StarRocks caught up with zero errors and 33 distinct keys while the source stayed at version 1.
  Recovery discovers every configured target and reuses `_routine_load_ddl`;
  it no longer carries a Delta-only Avro copy. The optional `description`/`updated_at` MV-rewrite
  demo remains Delta-only; company has no synthetic rollup MV.
- **The bulk generator serves every sourced sync** (2026-12-18): `bulk_1m` was delta-only by
  guards, not by code — the generator already derived its key and value shapes from each sync's
  `source_columns` (strings one distinct value per commit-chunk, timestamps `current_timestamp()`,
  numerics a decimal literal). Both guards are gone, and a type guard now names column families it
  cannot write (integer would truncate the decimal silently) instead of emitting broken SQL. The UI
  option reads "bulk insert rows", the 3D source label is per-sync (delta: plain Delta with vended
  reads; avro/cdf/orders/company: UniForm Delta), and 3D launch errors surface the helper's message
  instead of the bare status text. The Flight, DuckDB, and federation checks dropped their stale
  delta-only sync gates — all three read the avro sibling source (federation counts every UC source,
  with the delta source's "not in the Iceberg catalog" row as its documented steady state — the cards
  say Iceberg catalog, not just catalog, because the source exists in UC and simply has no UniForm
  face to serve) and the cards name
  it. The stale rid-identity
  comments in the four demo `defs.yaml`
  files were corrected (rid retired 2026-12-12). Measured on the current `databricks_uc` path:
  a 1M-row pull runs 3.10s over MySQL vs 0.70s over Flight (~4.4x; point lookups stay ~2.5x slower
  on Flight) — see `docs/SR_POC_ARROW_FLIGHT_SQL_DEMO.md`.
- **The StarRocks serving load pins offsets 0 on a fresh create** (2026-12-13): a
  fresh Routine Load without explicit offsets starts at the topic END, which can skip
  existing or future snapshot events depending on step order. With no old job to learn
  partitions from, the asset reads the partition list live from Kafka and pins
  `kafka_offsets = "0,0,…,0"`. The demo now puts this target BEFORE the sync, so the
  consumer's one-time external Kafka setup overlaps snapshot production safely.
- **The UI rail locks while anything runs** (2026-12-13): the inspect checks (readers,
  Postgres, Flight, DuckDB) joined the run/rebuild lock — and the lock's unlock had
  been silently throwing on the 3D page (an undeclared `helper` in a strict module),
  leaving the rail disabled forever after the first run; declared and wired to the
  helper pill. The DuckDB-over-Flight demo's SQL also still grouped by `description`
  (the delta source's column) while it reads the avro source — fixed to `value`.
- **The 3D detail panel preserves the scene** (2026-12-14): component details span the
  available scene width between the action and operations rails instead of using a
  narrow 430px card, and the text scrolls above 28vh rather than covering the pipeline
  with a 44vh panel. The bulk row-count input shares the rail controls' 5px bottom
  margin, keeping Make change in Databricks visually separated from the input.
- **The notebook path exists as a comparison only** — running syncs via the Dagster
  asset is the default (the notebook job starts a costly Databricks cluster; the
  notebook is how a Databricks-side engineer would run the identical flow).
- **Browsing the schema** (2026-12-13): CloudBeaver got the bundled-but-unlisted
  Databricks OSS JDBC driver enabled (patched jars + local wheel, the same recipe as
  the StarRocks driver) with the SP's AAD credentials as **driver properties** — the
  driver's URL parser drops URL params, so properties are the only working channel;
  the connection lands on `de_dev` and every query costs warehouse DBUs. The cost UI
  reports Databricks cost on **every** card — including the vended sync's `0s` chip,
  which is the proof, not an omission.
- **The Trino-direct route is architecturally closed** (attempted and retired
  2026-12-13): the delta source lives on UC's system-managed `__unitystorage` storage
  (the account is not in the customer's subscription at all), so no direct engine —
  Trino's delta connector, OSS Delta, anything — can reach it; and the four UniForm
  sources are on the same vended account, where Trino cannot consume UC's vending on
  Azure (trinodb/trino#23238) and the SP holds no direct RBAC (and cannot be granted
  any — the account is Databricks-managed). Trino's value in this stack is the local
  federation (RisingWave, Postgres, the Lakekeeper Iceberg, Kafka) plus the old
  casino-era tables on the customer-owned account. The enabler found and fixed en
  route: `catalog.management=dynamic` ignores file-based catalogs (static is required),
  and the SP credentials live under the `DATABRICKS_AZURE_*` env names.
- **Zero-DBU writes are closed by UC itself** (proven live 2026-12-13): the
  temporary-table-credentials API refuses `READ_WRITE` for any `TABLE_DELTA` kind —
  `Only TABLE_EXTERNAL… can be written externally` — so the gate sits above
  `catalogManaged` at the table-kind level. The only ask Infra could receive is
  `CREATE EXTERNAL TABLE` on an external location over customer-owned storage (where
  the SP already holds data-plane rights), which would also revive Trino-direct; it
  was deliberately not made — it reverses APR-351's RBAC direction for ~1–2s of
  warehouse per change. Reads free, writes on the warehouse: the architecture's
  floor, proven from UC's own API rather than documentation.

---

##### 13.5 Validated runtime images (2026-12-14)

The deployment's current image set is StarRocks FE/CN **4.2.0**, Redpanda
**26.3.2**, Lakekeeper **0.15.3**, Grafana **13.4.0**, Hive HMS **4.2.1**, and
Alpine **3.25.0** for the StarRocks/Lakekeeper init images. RisingWave stays at
**3.1.2**; the other deliberately pinned services were not changed. Dagster stays
on **Python 3.14.11**. A Python 3.15 image probe was rejected, not silently shipped:
the locked `pyarrow==25.0.1` fell back to a source build and failed for lack of the
Arrow C++ CMake package. No dependency pins were changed to force that upgrade.

The upgraded lean startup completed in **118s** (50s containers/readiness, 67s
recovery, 62s rebuild wrapper). All five rebuild jobs then passed after the full
Compose start: Avro/CDF/orders/Delta delivered exactly two rows to every configured
target, company delivered 33, JDBC lag was zero, and Delta's StarRocks Routine Load
reached the latest source positions. FE and CN reported 4.2.0, timestamps retained
microseconds, UC credential-vended reads worked, and ADBC Arrow Flight passed its
scan and 200-lookup smoke test. Lakekeeper passed a real create/insert/read/drop
round trip; Redpanda initialization and all five Kafka Connect tasks passed; Grafana
loaded five dashboards and five datasources. The offline suite finished with **900
passed, 2 deselected, 1 expected xfailed**.

A later Delta rebuild exposed a real SR 4.2 latency: a fresh load starts before the
snapshot, finds an empty topic, and waits the default `maxBatchIntervalS=10` to
reschedule. Setting the supported **`max_batch_interval = "5"` floor** cut readiness
from **11.7s to 2.3s** and the total run from **56.7s to 49.1s**. A repeat totaled
56.5s but kept readiness fast at 2.7s; the extra time moved to topic, RisingWave,
and StarRocks setup. Moving the StarRocks target after the snapshot was slower
(59.3s total, 10.6s readiness) and was reverted; the original upstream order stays.
CDF/orders runs also showed 7–26s of variable pre-snapshot latency, but direct cold probes of the same
Kafka topic check, Iceberg catalog/state reads, and `DESCRIBE HISTORY` returned to a
~10s total, and a repeated CDF rebuild returned to **41.0s** after the **64.5s**
outlier. That variance is external-service latency, not a persistent code path
introduced by the image upgrades. Seed prefetch then hid normal warehouse seeding behind
JDBC/RisingWave setup, while 0.2.21 removed the forced-snapshot watchdog/retry and a duplicate
Iceberg state-table load. A final warm Delta rebuild completed in **35s (39s wrapper)**.
One slow-seed run still took 47.1s: its seed asset waited 9.45s even after the overlapped
portion, illustrating why external latency remains visible. SR 4.2's `abortedTaskNum` can
also count benign empty pre-snapshot batches: its source deliberately cancels a zero-row,
zero-offset-movement batch because an empty stream-load pipe cannot finish. Exact counts,
committed rows and caught-up offsets remain the readiness evidence. All five rebuild jobs
passed again on 0.2.21 with the same exact counts and zero JDBC lag; the concurrent validation
runs took 46–72s under shared external load. The root offline suite finished with **903 passed,
2 deselected, 1 expected xfailed**, and the library suite with **526 passed**. A subsequent
cold-start bottleneck was more specific: the reverse-ETL init's 1s consume override let two
or all three remote-Kafka consumers time out before EOF on three consecutive tasks. Delta's
Routine Load now sets per-job **`task_consume_second = "3"`**, mirrored by recovery. A full cold
A/B reduced Delta from **72.6s to 48.3s**, readiness from **20.8s to 3.0s**, and aborted tasks
from **three to zero**. All five rebuilds retained exact counts and zero JDBC lag. A later
10s Delta-head-start experiment showed no benefit: two cold starts under heavier external
load took 201s and 180s overall, with Delta at 78.6s and 87.8s. The stagger was reverted;
partition reduction and additional target-setup concurrency were not pursued. The final
lean-stack suite finished with **899
passed, 4 skipped, 2 deselected, 1 expected xfailed**; all four skips require the full
location's dbt manifests, which the lean startup deliberately does not build.

Library 0.2.22 moves forced-snapshot producer creation to immediately after the topic check;
incremental no-ops remain producer-free. The cold handshake now overlaps Iceberg state loading,
credential vending and the current-version read, not just the subsequent snapshot read. A
same-session warm Delta A/B measured **42s/49s and 41s/50s on 0.2.21**, versus **40s/48s,
39s/43s and 38s/41s on 0.2.22** (Dagster/wrapper). This retains a modest current-baseline win,
not a claim to have beaten the historical 35.1s best. The four parallel rebuilds then passed
all readiness gates in **61s overall** (orders 38s, CDF 40s, Avro 43s, Delta 44s). The library
suite finished with **530 passed**, basedpyright reported **0 errors and 0 warnings**, and all
six sync-group mutations were caught, including the new producer-ordering mutation. The lean
project suite finished with **899 passed, 4 skipped, 2 deselected, 1 expected xfailed**.

The demo-only warm run worker then removed the separate run-launch overhead without changing library 0.2.22.
Four alternating no-op Delta syncs per mode produced warm/default medians of **0.183s/9.241s** for
`RUN_STARTING → RUN_START`, **0.355s/9.444s** to the first asset step, and **13.405s/25.156s** from client
launch to terminal. The real port-4002 path acknowledged in 0.285s and reached `RUN_START` in 0.089s, with
mid-run adoption and exactly-once terminal cost/history reconciliation. Queued cancellation had zero steps;
active cancellation completed normally. A real worker SIGKILL with eight recorded steps produced a conservative
failure, no replay and no later steps, followed by a successful rebuild. Four untagged parallel rebuilds passed
all readiness gates in 71s with the worker present; independent checks found two rows in every configured
Avro/CDF/orders/Delta target and a caught-up Delta StarRocks target. The final project suite passed **919
passed, 4 skipped, 2 deselected, 1 expected xfailed**, and the warm/startup mutation group caught **12/12** mutations.

A subsequent fresh-volume start verified the storage-initialization lock: the lean repository loaded, neither
Dagster container hit the duplicate-head failure, and full recovery completed all five rebuilds plus serving
checks in 58s (53s rebuild wrapper). Twenty-one focused warm/startup tests passed, including terminal-state
bookkeeping and the bytecode guard; all 12 warm/startup mutations were caught.

A full cold-start A/B with the warm worker disabled/enabled produced 87s/86s rebuild wrappers and 94s
recovery in both modes, ruling out the idle worker as the rebuild regression. After a 157s cold start
with 61s readiness and ~17s default launches, dangling-image/build-cache cleanup plus an OrbStack
restart restored the same code to **105s total**: 43s readiness, 57s rebuild wrapper, 61s recovery, and
1s final setup, with launches back to 4.5-4.7s. Delta's 51.3s body was then above the previous 46s best body,
leaving the total 2s above the then-record 103s. All readiness gates passed; peak webserver memory was
2.49 GiB with no OOM, memory-limit, or CPU throttling. These absolute timings remain sensitive to
host/Docker condition and remote latency.

The launch regression had a concrete image cause as well: the root-owned venv contained zero Dagster `.pyc`
files, so each cold default worker recompiled its imports. `Dockerfile.dagster` now precompiles site-packages
after `uv sync` (18,071 caches). The isolated five-launch probe improved from 14.65-15.15s to 8.07-8.30s; the
real image completed four standard rebuilds in 51s with 5.15-5.34s launches. A five-rebuild cold start produced
5.99-6.44s launches (previously 11.2-11.6s) and reduced the rebuild wrapper from 82s to 74s, while total startup
rose from 134s to 141s because readiness rose from 45s to 58s and remote work stayed slow. Warm `SELECT 1`
measured 0.89-1.14s and a post-idle statement 5.77s, so warehouse/API latency remains a separate constraint.

One-time `OPTIMIZE` compaction preserved every watermark row, reduced each of the five Iceberg state tables to
one file, and cut concurrent state reads from 4.990s to 2.766s. The maintenance pass took about 38s and belongs
outside the startup critical path.

A subsequent normal cold start set the **91s best total**: 43s readiness, 45s rebuild wrapper, 48s recovery,
and 1s final setup, with all five rebuilds and readiness gates successful. Dagster launches were **1.542-1.620s**
and bodies ranged from 31.379s to 41.920s (Delta 41.920s). This is 12s below the previous 103s record and 14s
below the earlier 105s result.

Hive 4.2 exposed one configuration incompatibility: its entrypoint renders
`/opt/hive/conf/core-site.xml`, which took precedence over the previous Hadoop config
path and selected the real Azure filesystem instead of the pass-through. The HMS image
now installs `hms/core-site.xml` as `/opt/hive/conf/core-site.xml.template`. A clean
rebuild verified Thrift access to all five preserved Delta registrations and resolved
both the configuration and instantiated filesystem to `shim.AbfsPassthroughFs`.
Historical 4.1.x findings elsewhere in the docs remain dated observations, not claims
about this runtime.

> **Later removed:** the `delta_federation` catalog retired 2026-12-12 (UniForm +
> `databricks_uc` over UC), and on 2026-12-20 the `hms` stack itself was deleted —
> service and `hms_derby` volume from compose, the `SERVICES` entry in
> `bin/3_run_starrocks_superset_demo.sh`, the `bin/6_down.sh` volume skip,
> `trino/catalog/delta.properties` (its only remaining reader), the `./hms/` build
> directory, and both images. Every live catalog is REST or JDBC; nothing resolves
> `thrift://hms:9083` anymore.

---

#### 14. Alternatives considered and rejected

| Alternative | Why rejected |
|---|---|
| Spark `readChangeFeed` (OSS or Databricks) | A JVM and/or DBUs; the delta-rs reconstruction replaces it byte-for-byte on the row contract |
| delta-rs + vended SAS, catalogManaged sources | Still blocked by `catalogManaged` (delta-rs needs `with_max_catalog_version`; upstream delta-io/delta-rs#4549). **Shipped for plain-Delta sources in 0.2.15** — `storage_credential: vended` (§8.5); the demo keeps its source plain with the setup's drop-at-create lifecycle. Flip `read_engine`/`storage_credential` per sync |
| HMS-shim federation (`delta_federation`) for StarRocks | Retired 2026-12-12: UniForm + `databricks_uc` over UC needs no shim, no self-healing, no static creds |
| Direct JDBC into StarRocks for serving (bypassing Kafka) | Rejected in planning: Kafka stays the fan-out point — targets decouple, each keeps its own pace; the sync's contract stays one topic |
| Routing ML predictions through StarRocks | Tried and reverted the same day: "too much operational complexity for the benefit" |
| Exactly-once delivery | Needs transactional coordination across Kafka + targets no target provides; at-least-once + upsert-by-key gives the same effective result for table targets |
| In-place watermark upserts | Append-only + freshest-row-wins: cheap single-statement writes, free history, identical semantics on all four backends |
| A prefetch thread for chunk reads | Measured 187s vs 126s (GIL contention); `flush=False` is the overlap that pays |
| confluent-kafka AvroSerializer | 1.46 ms/msg → 0.009 ms/msg hand-rolled (byte-identical output) |
| Reading the whole unsynced range in one statement | Collected every row up front on wide backlogs; per-chunk statements are change-proportional and bounded |

---

#### 15. Failure modes and what the system does

| Failure | What happens |
|---|---|
| Kafka delivery error / wedged broker | The bounded flush fails the run **before the watermark moves**; next run replays the same versions (upsert-by-key makes it safe) |
| Producer queue full > 120s | Run fails (bounded, never hangs) |
| Warehouse statement fails | Run fails; watermark unmoved; the meter still records the seconds |
| Unrecognized CDF read error | Run fails, watermark unmoved, next run replays (unchanged safety) |
| `DELTA_CDC_START_VERSION_AFTER_LATEST` | Classified as idle (defensive; the pre-check should prevent it) |
| `DELTA_UNSUPPORTED_TIME_TRAVEL_*` on an incremental read | Snapshot fallback (the stalled-sync > 7 days case) |
| Pre-check hangs | 5s watchdog, fail-open to the full sync |
| Hook fails | Run fails before the watermark; replay re-runs it (must be idempotent) |
| Short manifest read on a streamed snapshot | Raised at stream exhaustion, after earlier batches were produced — safe by the replay contract |
| Registry blip during the registration check | Treated as "not registered" → register anyway |
| Registry dedup onto an older version | Soft-delete the newer versions, register again (§6.5) |
| Label renamed (derived sync_name) | The watermark guard errors instead of silently restarting |
| Schema change inside the unsynced window | SQL engine: whole-window re-snapshot (documented limit: a delete in the same window keeps the row); delta-rs: chunk bisection |

---

#### 16. Testing philosophy

- **Fakes over services:** `tests/reverse_etl_fakes.py` implements the connection
  surfaces; the tests patch the env-fed functions. The four state backends share one
  test suite through the same protocol.
- **Golden files for the wire:** wire.py touches no Kafka/Dagster/env, so golden files
  pin the JSON/Avro output byte for byte.
- **A fake Statement Execution** (`FakeStatementExecution`) returns canned manifests +
  chunk payloads, covering idle pre-check, incremental read, chunk iteration, error
  classification, snapshot fallback, and watermark writes offline.
- **Live-gated tests** add one real `table_changes` round-trip against
  `sr_poc_vented_test2` (skipped without the warehouse).
- The demo adds a **mutation check** (`tests/mutation_check.py`): breaks the code in a
  temp copy; every mutation must fail a test.

---

#### 17. Known limits and cliff inventory

- One key column; the source's key has no enforced uniqueness (handled positionally,
  §6.1) but the *envelope* assumes the key identifies a row downstream.
- Compound types (struct/map/array) travel as strings on both engines.
- SQL-engine renames are drop + add (columnMapping ids invisible on SQL surfaces);
  the schema-change rescue's one gap is a delete committing inside the re-snapshot
  window (the target keeps the row).
- The SQL engine costs warehouse seconds by design (2–8s/sync at demo scale);
  `delta_rss` remains selectable per sync for zero-DBU deployments that still have
  storage identity.
- Statement Execution returns every value as a string (explicit casts everywhere);
  the JSON response's size is chunked by the API (the client follows and verifies).
- First runs baseline at the current version when CDF history has aged out of
  retention; `REVERSE_ETL_BACKFILL_FROM_VERSION` forces an explicit start.
- `catalogManaged` blocks the delta-rs+vending engine on such sources until upstream
  delta-io/delta-rs#4549 ships; the demo's delta source is created plain (UC's
  auto-upgrade is dropped at CREATE with a log-publication poll) and UC could re-stamp
  the feature on a future upgrade — the sync fails visibly then, and the fix is the
  one `ALTER TABLE … DROP FEATURE` the setup already runs. A first run on a table whose
  early versions carried `catalogManaged` baselines at the first loadable version
  (0.2.16): the kernel refuses those versions permanently, and CDF-from-scratch on
  them is impossible with this binding. The casino sources' UC Iceberg migration
  removed the demo's last static storage credentials.
- The warehouse statement deadline (~600s client-side) is the wall no client change
  removes; the bulk-baseline pattern (batched commits) answers it for large first runs.

## Document 3: `docs/poc/REVERSE_ETL_JOURNEY.md`

**Original source:** `docs/poc/REVERSE_ETL_JOURNEY.md`

### The reverse-ETL journey: from PoC to a released zero-DBU component

Summary of the batch reverse-ETL work (epic APR-233, component ticket APR-302):
what problem it solves, the road it took, the decisions that shaped it, the end
solution, and what it costs.

The paper trail, in reading order:

| Doc | What it covers |
| --- | --- |
| `REVERSE_ETL_CDF_POC_PLAN.md` | The original PoC plan |
| `REVERSE_ETL_TOOL_EVALUATION.md`, `REVERSE_ETL_DRT_COMPARISON.md`, `REVERSE_ETL_SPARK_FREE_FINDINGS.md` | How the engine was chosen |
| `REVERSE_ETL_DEBEZIUM_JDBC_SINK.md` | The wire-format + sink demo |
| `REVERSE_ETL_RELEASE_DESIGN.md` | The sync/target seam and naming policy |
| `REVERSE_ETL_PORT_PLAN.md` | The port to dagster-workspace (APR-302) |
| `REVERSE_ETL_COMPONENT_GUIDE.md`, `REVERSE_ETL_CODE_WALKTHROUGH.md` | How to use / read the component |

---

#### 1. The business use case

Curated Delta tables in Databricks are the system of record, but their
consumers live elsewhere: operational Postgres databases, dashboards on other
engines, downstream event pipelines. Getting warehouse data *out* into those
systems is reverse ETL — and the naive ways to do it all cost Databricks
compute or manual labour:

- A scheduled query on a SQL warehouse (or serverless) pays DBUs every run.
- A Spark job reading the table pays cluster cost for what is, at heart, a diff.
- `readChangeFeed` (CDF) avoids re-scanning but requires the feature enabled on
  the source table — a change to a governed table most teams cannot make.
- One-off ad-hoc scripts per team: no replay safety, no standard, no reuse.

**Goal:** a standardized component that moves a Delta table's changes to
consumers with **zero Databricks compute in the read path**, adoptable by any
team with one YAML file, and safe to re-run.

---

#### 2. The main steps

##### 2.1 PoC (this repo, risingwave-test)

The idea was proven in the casino/e-commerce PoC: a Python component family
(`ReverseEtlCdfSync` + Postgres/RisingWave/DuckDB targets) reading Delta
changes, wrapping them in Debezium-style envelopes, and producing to Kafka;
a Debezium JDBC sink connector draining the topic into Postgres with upserts
and tombstone deletes.

##### 2.2 Choosing the engine — the zero-DBU seam

The decisive experiment: **delta-rs over ADLS reads Delta versions directly**
— the transaction log is fetched over the storage endpoint, and the change
between two table versions is reconstructed by diffing (the "version-diff"
path, handling schema-change commits). No Spark, no warehouse, no statement
execution, no CDF enablement. That made the read-path cost **zero DBU**, and
it became the acceptance bar, not a nice-to-have.

##### 2.3 The release design

The PoC family was split for release: one sync component + slim target
components, a minted-name policy (`reverse_etl_<label>[_<role>]`, derived by
arithmetic so both sides of a seam agree), the sync/target seam rule (targets
see the topic, never the source table), and the env contract (no Dagster
resources; connections resolve from the environment at call time).

##### 2.4 The port to dagster-workspace (APR-302)

The released family moved into a capability library
(`libraries/kaizen-dagster-reverse-etl/`) in the dagster-workspace monorepo —
same pattern as the Jobotron port (APR-293): uv src-layout library, a
component instance in an existing code location (`projects/inverness`),
CI/CD wiring, pre-commit component-schema generation, and the import-hygiene
test that keeps demo code out of the released surface.

##### 2.5 Review-phase simplification — the pure producer

Iteration after review progressively stripped the component down:

1. The instance was repointed at the real table
   (`de_dev.sr_poc_external.reverse_etl_delta_source`, key `rid`).
2. `asset_key_prefix` was added (jobotron parity) so a location's assets nest
   under it in the multi-location catalog.
3. The topic→sync dependency and then the entire topic asset/bootstrap job
   were removed: **the component creates no infrastructure** — the topic
   (compacted) and the state table are external, and a missing one fails the
   run loudly with what to create.
4. The target components were deleted entirely: **the library's only target
   is Kafka**. A target is the consuming project's own code.
5. A final sweep removed every trace of the deleted side (the RisingWave
   connection, the Kafka Connect HTTP client, the offset-reading consumer,
   all target prose) — the library now knows nothing downstream of the topic.

Each strip made the contract sharper, not weaker: the deleted functionality
lives on as the consumer project's own code, and the component's blast radius
shrunk to one topic and one watermark.

---

#### 3. The architectural decisions and why

| Decision | Why |
| --- | --- |
| **delta-rs version-diff, not CDF, not Spark** | Zero DBU is the point. CDF needs source-table enablement (often blocked); Spark/warehouse compute costs money on every run. Works on plain Delta tables — no prerequisites on the source at all. |
| **Debezium-style envelopes on Kafka** | The industry-neutral change-event format: any CDC consumer (Debezium JDBC sink, a stream engine, a custom consumer) can drain the topic. Kafka is the seam, not any particular target. |
| **JSON encoding first** (Connect JSON, schema embedded in every message) | Zero external dependencies — no schema registry to run or grant. Avro + registry stays available for teams that want it. |
| **Append-only watermark, freshest-row-wins** | Replay safety: the watermark is appended only AFTER the final Kafka flush succeeded, so a failed run moves nothing and the next run replays the same versions. Duplicate events are harmless — consumers upsert by the key column. |
| **The component creates no infrastructure** | A library that creates topics/tables needs broad permissions and hides operational ownership. The topic (compacted — a change topic's documented default) and the state table belong to the deployment; a missing one fails with the DDL to run. |
| **No Dagster resources — the env contract** | One defs.yaml deploys to staging and production unchanged; connections read the environment at call time. Names and decisions in files, values in the environment. |
| **`asset_key_prefix` (jobotron parity)** | A location's assets nest under it in the multi-location catalog. Dagster keys only — external names (topic, watermark key) are never prefixed. |
| **Targets are the consuming project's code** | The library stays small and permission-free; consumers keep full ownership of their own sink/connector. The consumer job (topic setup → table → JSON connector → report) demonstrates the seam from the other side. |
| **Minted-name arithmetic** | `reverse_etl_<label>[_<role>]` is derived in one module, so every consumer of the names derives byte-identical values — the wire contract is correct by construction, not by discipline. |
| **History ages out to baselines, never backfills** | If log retention has eaten the commits between the watermark and the oldest available version, the sync baselines at the current version. It never pretends to backfill what it can no longer read — the trade-off is documented, and keeping retention ahead of the schedule avoids it. |

---

#### 4. The end solution

```
Databricks Delta (de_dev.sr_poc_external.reverse_etl_delta_source)
  │  delta-rs version-diff over ADLS — zero DBU
  ▼
inverness sync asset (libraries/kaizen-dagster-reverse-etl)          dagster-workspace
  │  Debezium-style JSON envelopes, key = rid
  │  watermark: append-only rows in its own UC Delta state table
  │  (reverse_etl_delta_state; the Postgres and DuckDB backends remain for
  │  other deployments; the risingwave-test demo separately selects Iceberg)
  ▼
STG Kafka topic (reverse_etl_delta_topic, compacted)                 external infrastructure
  │
  ▼
reverse_etl_consumer_job (risingwave-test)                           the consumer side
  │  topic setup → target table → Debezium JDBC sink connector (JSON)
  ▼
PostgreSQL target table — upserts by rid, tombstone deletes
```

- **dagster-workspace** (`feature/APR-302-reverse-etl`): the library — one
  component, one sync asset, no infrastructure, no targets — plus the
  inverness instance (one YAML).
- **risingwave-test** (`feature/component-decoupling`): the consumer job,
  built from this repo's own demo-derived builders, owning everything
  downstream of the topic.

Verified live end to end: a change in the Delta table reached the Postgres
target as an upsert, a deletion reached it as a tombstone, and re-running the
sync replayed safely.

---

#### 5. Pros and cons

##### Pros

- **Zero Databricks compute in the read path** — the whole point. No cluster,
  no warehouse, no statement execution; delta-rs reads the transaction log
  over storage.
- **No source-table prerequisites** — works on plain Delta; no CDF flag, no
  table changes, no governance negotiation.
- **Replay-safe by construction** — failed runs move nothing; duplicates are
  harmless upserts; renaming the watermark key fails loudly instead of
  silently restarting the sync.
- **Adoption is one YAML** — no Python, no Dagster resources, no
  environment-specific values in the file; one defs.yaml serves staging and
  production.
- **Small blast radius** — the sync touches one topic and one watermark row
  family; consumers are decoupled and independently deployed.
- **Industry-neutral output** — Debezium-style events on Kafka; any CDC
  consumer can drain it, and the format is pinned by golden-file tests.
- **Correct by construction** — minted-name arithmetic, the import-hygiene
  scan, and the config-surface pin keep drift and demo code out.

##### Cons

- **Batch, not streaming** — latency is the schedule cadence plus the diff
  run; there is no continuous CDC. Big backfills re-read versions in chunks
  (bounded, but not free).
- **Infrastructure prerequisites stay with the deployment** — the compacted
  topic and the watermark state table (one DDL per deployment; the library's delta
  backend creates one UC Delta table per sync, while the risingwave-test demo selects
  UC Iceberg,
  `reverse_etl_<label>_state`) must exist before the first run. Deliberate,
  but it is setup someone must do.
- **JSON payloads carry their schema in every message** — larger than
  registry-based Avro for high-volume topics (Avro encoding remains available
  when that matters).
- **Log retention can age out baselines** — if commits between the watermark
  and the oldest available version expire, the sync silently baselines at the
  current version: no backfill, so a long-downstream-outage sync is silently
  incomplete.
- **Consumers build their own target side** — the seam is deliberate, but
  "targets are your code" means each consuming project owns its table, its
  connector and its monitoring.
- **The wire contract is discipline at the boundary** — never mix encodings
  across the assets pointing at one topic, and the connector must match the
  sync's encoding; the library cannot enforce what happens on the consumer's
  side of the topic.
- **One SRE prerequisite gates a first live instance** — UC storage-credential
  grants for the sync's service principal (the same blocker the Jobotron
  investigation hit).

---

## Document 4: `docs/poc/REVERSE_ETL_LIVE_DEMO.md`

**Original source:** `docs/poc/REVERSE_ETL_LIVE_DEMO.md`

### Reverse-ETL live demo: Databricks -> Kafka -> Postgres and RisingWave

Date: 2026-10-05. Branch: `feature-sr`.

A script for demonstrating the reverse-ETL pipeline live, in about 10 minutes, driven from the Dagster UI.
Changes made to a table in Databricks (inserts, updates, deletes, a new column) arrive in a Postgres table
(through the Debezium JDBC sink) and in a RisingWave table, with the messages in Kafka in between.

The steps use the **`avro` sync**, which sends Avro messages with the schemas in a registry. To demo the **JSON**
version instead, use the `cdf` label everywhere `avro` appears (asset `reverse_etl_cdf_to_kafka`, tables
`reverse_etl_cdf_target`, jobs `reverse_etl_cdf_*`) and skip the registry steps. Background and test results:
[`REVERSE_ETL_DEBEZIUM_JDBC_SINK.md`](REVERSE_ETL_DEBEZIUM_JDBC_SINK.md) (sections 10, 14.1, 14.1.1).

Each step was run separately while building the sync; this script was not rehearsed as one continuous pass, so do
a dry run first.

#### What the audience sees

```
Databricks table (Change Data Feed)
   -> Dagster asset or Databricks notebook: reads the changes since the last watermark
   -> Kafka topic reverse_etl_avro_topic (Debezium-style before/after/op messages, Avro)
        -> Debezium JDBC sink (Kafka Connect) -> Postgres table reverse_etl_avro_target
        -> RisingWave table reverse_etl_avro_target (FORMAT DEBEZIUM ENCODE AVRO)
   schemas: shared staging Apicurio registry (reverse_etl_avro_topic-key / -value)
```

#### The components

Names are for the `avro` sync. Every name is `reverse_etl_<label>_<role>`, so for `cdf` or `orders` replace `avro`.
The demo also has a `delta` sync whose source table is created as **plain Delta** (`uniform: false` in its
`defs.yaml` — Change Data Feed + column mapping, **no UniForm/Iceberg face**): the vended delta-rs engine's
requirement. The sync reads it with `read_engine: delta_rss` + `storage_credential: vended` (library 0.2.15+) —
UC vends a short-lived, table-scoped SAS per run and delta-rs reads the log and data directly, so the sync
costs **zero DBUs** and presents no storage identity anywhere; the setup asset drops UC's automatic
`catalogManaged` upgrade at CREATE (delta-io/delta-rs#4549 blocks delta-rs on such tables) and polls the log
until the removal is published. The trade-off is visible in StarRocks, whose `databricks_uc` catalog reads tables
through UniForm's Iceberg metadata — `reverse_etl_delta_source` does not appear there; StarRocks serves the
delta *target* instead. The `delta` and `company` syncs also select a **third target**: a StarRocks Primary Key
table fed by a Routine Load (Debezium Avro for Delta, Connect JSON with an embedded schema for company), rebuilt
by the setup job and kept in step with the source's schema changes by the same sync hooks that care for RisingWave
and Postgres — adds before the messages, renames/drops after delivery. JSON uses the envelope under `payload`,
needs no schema registry, parses ISO timestamps with microseconds, and converts Connect's epoch-day `DATE` values;
see [STARROCKS_SERVING_LAYER.md](STARROCKS_SERVING_LAYER.md) §12 for both ingestion mappings and the schema-change
semantics. The `avro`/`cdf`/`orders` syncs remain two-target (RisingWave + Postgres), so the schema-change sections
below describe those two; on `delta` and `company` every statement about the targets holds for StarRocks as well.
The optional MV-rewrite demonstration remains Delta-only because its rollup uses Delta's `description` and
`updated_at` columns; company has a serving target but no company-specific MV.

##### Validated runtime images (2026-12-14)

The current deployment uses StarRocks FE/CN **4.2.0**, Redpanda **26.3.2**,
Lakekeeper **0.15.3**, Grafana **13.4.0**, Hive HMS **4.2.1**, and Alpine
**3.25.0** for the StarRocks/Lakekeeper init images. RisingWave remains **3.1.2**.
Dagster remains on **Python 3.14.11**: the Python 3.15 probe could not build the
locked `pyarrow==25.0.1` because its Arrow C++ CMake package was unavailable.

The upgraded lean startup completed in **118s**. All five rebuild jobs passed with
exact target counts (two rows for Avro/CDF/orders/Delta, 33 for company), zero JDBC
lag, and a caught-up StarRocks Routine Load. Full-stack checks also passed for UC
credential-vended reads, Arrow Flight, Lakekeeper writes, Redpanda/Kafka Connect,
Grafana provisioning, and HMS Thrift/ABFS-shim compatibility. Hive 4.2's entrypoint
renders `hms/core-site.xml` from `/opt/hive/conf/core-site.xml.template`; installing
only at the old Hadoop config path bypasses the shim. (The HMS stack was removed
entirely on 2026-12-20 — see the note above.)

Routine Load now uses the supported `max_batch_interval = "5"` floor. SR 4.2's
default 10s idle reschedule delayed a fresh pre-snapshot load; the change reduced
Delta readiness from 11.7s to 2.3s in a controlled rebuild. CDF's large
pre-snapshot variance was traced to external Kafka/UC/warehouse latency; total
rebuild times remain dependent on the individual setup steps.

The seeded rebuilds now start their Databricks seed script during table setup, overlapping it
with JDBC/RisingWave setup; the seed asset still waits for completion and propagates any error
before the forced snapshot can run. Library 0.2.21 also keeps a forced snapshot's mandatory
version read on one Delta session instead of abandoning it at the incremental pre-check's 5s
watchdog, and reuses the Iceberg state table loaded by `require()` for the immediately following
read. The final warm Delta rebuild took **35s (39s including the wrapper)**. All five
rebuilds then passed again on 0.2.21: two rows per configured Avro/CDF/orders/Delta target,
33 for company, zero JDBC lag and caught-up StarRocks offsets. Empty pre-snapshot
Routine Load tasks can increment `abortedTaskNum`: SR 4.2 deliberately cancels a batch with no
rows and no offset movement because an empty stream-load pipe cannot finish. That counter alone
is not a data error; final counts, committed rows and caught-up offsets remain the readiness gate.
For cold remote-Kafka consumers, however, the demo's 1s FE override was too short: three
consecutive tasks timed out before EOF. The Delta Routine Load now sets the per-job
`task_consume_second = "3"` (the recovery DDL matches). In a full cold-start A/B, Delta fell
from **72.6s to 48.3s**, readiness fell from **20.8s to 3.0s**, and aborted tasks fell from
**three to zero**. All five rebuilds passed. A later 10s Delta-head-start experiment did
not help: two cold starts under heavier external load took 201s and 180s overall, with Delta
at 78.6s and 87.8s, so the stagger was reverted and partition reduction was not pursued.
Library 0.2.22 starts a forced snapshot's Kafka producer immediately after the topic check,
so its TLS/SASL handshake overlaps state/source setup and the mandatory version read; incremental
no-ops still create no producer. A same-session Delta A/B measured 42s/49s and 41s/50s on
0.2.21 versus 40s/48s, 39s/43s and 38s/41s on 0.2.22 (Dagster/wrapper). All four parallel
rebuilds then passed their exact-count, zero-lag and Routine Load gates in 61s overall.

**Company JSON StarRocks validation (2026-12-18):** an isolated temporary Routine Load
passed real-envelope insert/update/delete, scalar/null handling, epoch-day `DATE` and
six-digit timestamp checks, then cleaned up its temporary Kafka/StarRocks objects. The
company-only rebuild completed in **35s**. Postgres, RisingWave and StarRocks each reported
`delivered` with **33 rows**; StarRocks was RUNNING and caught up with zero error rows,
33 distinct `Company_ID` keys and correctly populated `Company_ReleaseDate` values. The
external company source remained at **version 1, 33 rows**, and no company MV was created.
The UI count API reports all three configured targets; only the optional MV-rewrite card
remains Delta-specific.

##### Diagram

![Reverse-ETL components](img/reverse_etl_components.png)

The two readers of the topic are independent: each keeps its own place in it, so one can fall behind or stop
without the other noticing (the demo in section 7 uses this).

(The drawing is `img/reverse_etl_components.svg`, a plain-text SVG you can edit; the PNG is the same drawing
exported at 2x with headless Chrome: `chrome --headless=new --force-device-scale-factor=2 --window-size=1500,1260
--screenshot=img/reverse_etl_components.png file://…/reverse_etl_components.svg`. It is drawn by hand, not
generated, because Mermaid laid the arrows out poorly. Updated 2026-10-16: Option A notes the sync's OSS Delta
extraction (zero Databricks compute) and the Dagster panel notes the per-run compute meter.)

An animated walkthrough of one change, step by step with a description of each step, is in
[`reverse_etl_data_flow.html`](reverse_etl_data_flow.html) (open it in a browser). It also describes what the
Databricks source table needs and how to define it. For the code behind it — config, assets, both sync
backends, Kafka production, targets — see [`REVERSE_ETL_CODE_WALKTHROUGH.md`](REVERSE_ETL_CODE_WALKTHROUGH.md).
The same walkthrough exists as a 3D scene, [`reverse_etl_3d.html`](reverse_etl_3d.html) (served at `/3d`):
the pipeline as physical nodes, finite particles for observed batches, exact batch/target evidence, and the same
ops panel (Running / Session cost / History). A hard refresh mid-run is safe there: the demo server tracks
every launched run, and the page re-attaches to the in-flight one on load — including a mid-flight Reset-and-set-up,
which it re-chains so the reset's setup still finishes (card, cost and history all live server-side, so they
survive any reload; a reset clears them with the cost total). Adoption starts at the current event cursor rather
than replaying historical batch motion. Automatic run cards use the bottom panel between the rails; clicking scene
components does not open descriptive text. Double-clicking a component focuses the camera instead.

To run the steps from the page, start `./bin/3_run_reverse_etl_demo.sh` and open `http://localhost:4002/?sync=avro`.
The script starts exactly the containers the demo touches — the Dagster stack, the local Redpanda (only the
Kafka-connect worker's internal topics; the connector's consumer reads the staging cluster), and the StarRocks
serving stack (FE + CN, a reverse-ETL-only catalog init that skips Lakekeeper, CloudBeaver) — and waits for Dagster
and StarRocks **in parallel** before serving, so every button works from the first click. The unused dedicated
Iceberg compactor is skipped too. The script ends with a green **Total startup time** line.
By default Dagster loads the lean `orchestration.reverse_etl_definitions` location, keeping dbt,
Jobotron, casino, and dashboard imports out of every run worker. The Dagster entrypoint also skips `dbt parse`
in this mode. **Start Jobotron too** instead loads
the full `orchestration.definitions` location and runs the Jobotron warm-up; Jobotron jobs are not
available in lean mode until the demo is restarted with that option.
If buttons fail with "Dagster's code server is unreachable" (typical after the Mac slept with the stack up —
the code server kills itself when heartbeats stop), run `docker compose restart dagster-webserver dagster-daemon`
and click again.
The demo server itself is supervised by the same script (it respawns within 2s whenever it exits): to pick up
edits in `scripts/reverse_etl_demo_server.py`, kill the process and start nothing — hand-starting a second
instance silently splits the port into an IPv6 and an IPv4 server, each with its own in-memory history.
(`cdf`, `orders` and `delta` work too — the page's top-bar table selector switches sync live and updates the
URL, so `?sync=` is only needed for the first load). Step 1 makes an insert, update, delete, column add or
column drop in Databricks, steps 2–5 run the sync — one Dagster run, so they cannot be launched
separately, on the named `reverse_etl_<sync>_sync_job` (in-process: no per-step subprocess re-imports, roughly
4× faster than the old default; it runs the topic asset first, so a topic deleted on the staging cluster
self-heals on the next sync — missing source/state tables still need a reset-and-set-up). Combined step 4 also follows the
independent target deliveries, while the other Inspect buttons perform their named read-only checks. **Show YAML**
displays the exact raw contents and repository-relative path of `orchestration/defs/reverse_etl_<sync>/defs.yaml`
for the selected sync, preserving comments and indentation. Both viewers use locally vendored highlight.js for YAML
syntax colors; 3D opens a nearly viewport-height panel, while 2D keeps the code full-length with horizontal overflow.
It launches no run, resets no telemetry, and adds no operation-history or session-cost entry; changing the sync clears
the 3D inspection panel so old YAML cannot remain visible.
The Reset and set up button at the top launches **one** run,
the `reverse_etl_<sync>_rebuild_job` (in-process): teardown → validate/reuse the Databricks tables → topic →
target setup and `TRUNCATE` + final seed rows where the sync owns seed data → a forced current-version snapshot →
a readiness gate that waits for consumer lag zero and the snapshot row count in every target. The seed reset uses one
non-atomic SQL script, retaining separate `TRUNCATE` and `INSERT` commits without a second warehouse request. Old topic history and
old CDF commits are never replayed, so rebuilding after a million-row demo still delivers only the two seed rows.
The JDBC connector, RisingWave table and Delta's offset-0 StarRocks load all start before the snapshot, so their
background Kafka ingestion overlaps snapshot production. After it, you are at a fully synced steady state — no
separate first-sync launch anymore. A full cold start on 2026-12-14 took **103s**: 43s for containers/readiness,
59s for recovery (including the five parallel rebuilds in 56s), and 1s for CloudBeaver setup.
The Postgres check needs a devbox
shell (`POSTGRES_PASSWORD`). Opened as a plain file, the page is the animation only.

##### Batch-accurate live animation

Both pages distinguish evidence from motion. The demo server follows Dagster's cursor-paginated event log and
returns structured batch events rather than a lossy ten-line tail. Each event carries its exact source-version range,
raw row count, output event count, Dagster timestamp, and browser observation time. A bounded group of eight
bright, staggered travelers represents an observed batch; dots are visual samples, not a unit of measurement.
Zero-event runs produce no source, Kafka, or target data motion (the real state lookup still animates), and
reduced-motion mode keeps the same compact textual evidence without travelers. While the source and Kafka nodes show
`working`, those edges also emit continuously to show ongoing activity; that emission stops at Kafka delivery
confirmation or run completion. Seeded reset/setup runs mark the Databricks source working immediately; seed completion
refreshes its count before `source_read`. Company also shows its source working during setup validation and snapshot
production, while the reset copy makes clear that the external table is preserved. All selected target edges start flowing
together when the first non-empty batch starts their independent checks, so a slower health/lag response does not stagger Kafka
Connect behind another reader. They continue while readers are checking or working, including when intermediate counts change,
and continuous emission stops independently when their verified done count arrives; other readers continue until their own
completion. Checking motion is not delivery evidence: badges still wait for each target's own observation. Every newly delivered
target also emits one finite burst, even when its first
observation is already delivered (the usual fast Postgres case), and that burst finishes naturally instead of being deleted.
If a fresher mismatch returns a target to working, its dots resume. Continuous activity is distinct from the exact observed-batch counts in the text.

State → sync animates with finite travelers from the accepted sync launch through Dagster startup/active polling;
the hook's watermark-read event marks the completed startup lookup. Source → sync follows on the separate source-read
event, which clears the state travelers first. Ordinary CDF reads, first-run snapshots, and reset/setup's forced
fresh-start snapshot all emit that boundary, so setup shows step 3 before its Kafka batch.
Step 4 combines Kafka production and independent reader delivery because those activities overlap; it remains visible while
targets check and deliver. Sync → state animates only after a successful delivered run with Kafka-flush evidence saves its
watermark. In 3D, step 5 then remains visible for 2.4 seconds before the box closes; 2D leaves the final card selected. An
initialization-only, same-version company rebuild skips step 5 and its travelers, finishing on combined step 4 instead.
Avro batches also animate sync → registry for their schema preparation, and the registry is marked done at the
post-flush Kafka boundary. Registry → reader paths follow the same checking/activity timing and finite delivery burst as the
other target paths. JSON syncs never show registry traffic.

The labels are deliberate:

- **Read/enqueued** comes from the library's chunk heartbeat. On ordinary incremental runs it precedes the final
  producer flush, so it is not a per-chunk broker acknowledgment.
- **Kafka delivery confirmed** comes from `DemoSyncHooks.after_delivery()`, after the successful final flush and
  before the watermark write. It does not imply target delivery. A later hook/run failure can therefore coexist
  with a truthful Kafka acknowledgment.
- **Every target's done badge requires row-count equality with the current Databricks source table.** Postgres
  additionally requires healthy Kafka Connect connector/tasks and zero committed consumer-group lag; StarRocks
  additionally requires a viable Routine Load caught up to its observed source position. They are polled independently
  from the first non-empty batch, so target checks can overlap continued production. The final Kafka flush refreshes
  their observation window for long runs, and a fresh count mismatch can return an ordinary `done` badge to `working`.
  Target row counts are never compared with event counts.
- **Count equality is a necessary delivery check, not proof of every changed key or a consumer offset.** Source and
  data-target labels always display green row counts. Initial loads and sync selection show `Loading row count…` while fetching
  `/api/counts/<sync>`; change observations and delivery observations with numeric counts refresh them; incomplete observations preserve the
  last known values. A failed count refresh shows `rows unavailable`; an unconfigured target shows `not configured`. These
  labels persist through badge cleanup and working states. Done badges stay count-free; source counts refresh after successful, non-skipped Databricks changes. RisingWave uses
  the same source/target count comparison. Setup/rebuild retains the stronger initialization gate: it checks the
  expected fresh snapshot, JDBC lag, and Routine Load progress, so its `Initialization verified` event remains final
  for that run and can confirm every selected target. A preserved-watermark company rebuild can produce a forced snapshot
  without changing the source version, so `after_delivery` does not run and no Kafka-flush event is emitted. Initialization
  then supplies the terminal delivery evidence: Source and Kafka settle to done instead of staying `working`, and the history
  says `Initialization verified` rather than claiming a Kafka confirmation that did not occur.

Refreshing adopts the current cursor without replaying old motion and labels the skipped earlier history in the
operation card. A new run or reset/rebuild cancels the previous
run's target polls and invalidates its callbacks. The compact evidence line inside the existing operation/history
card is the non-animated equivalent—there is no separate telemetry panel. In 3D, failed and no-delivery runs close
the step-description box at completion; after a successful delivered run, including the separate Reset-and-set-up chain,
the selected terminal card—watermark step 5 when it advanced, otherwise combined step 4—remains for 2.4 seconds before
the box closes automatically. Status is never conveyed by color or motion alone.

##### Interactive launch latency and restart behavior

Lean-mode browser launches use a **persistent warm Dagster run worker**. The demo server adds
`reverse_etl/interactive=true` to every interactive launch; the custom launcher accepts only those tagged
runs in `orchestration.reverse_etl_definitions`. The worker preloads the lean definitions and executes the
existing Dagster run serially through `core_execute_run`, so run IDs, event history, materializations, cost
metadata, and page-refresh adoption are unchanged. Its terminal status is mirrored into `reverse_etl/warm/state`
as `succeeded`, `failed`, or `canceled`, so completed runs never retain an `active` bookkeeping tag. Startup
recovery, rebuild scripts, schedules, and the full
`--jobotron` location retain `DefaultRunLauncher`. A launch made before the worker is ready also falls back to
the default launcher; it never waits for warm-up.

A same-session, no-op Delta sync A/B (four alternating runs per mode after priming) measured:

| Median | Warm worker | Default launcher |
|---|---:|---:|
| `RUN_STARTING → RUN_START` | **0.183s** | **9.241s** |
| `RUN_STARTING → first STEP_START` | **0.355s** | **9.444s** |
| Client launch → terminal | **13.405s** | **25.156s** |

The real port-4002 launch path then measured **0.285s launch acknowledgment** and **0.089s
`RUN_STARTING → RUN_START`**. Queued and active cancellation both finished as `CANCELED` (the queued run had
zero steps), and a real worker SIGKILL caused conservative failure without replay or further steps; the next
rebuild succeeded. Four untagged parallel rebuilds retained their readiness gates in **71s** with the warm
worker present. The final offline suite passed **919 tests**, and all **12 warm-worker/startup mutations** were caught.
`NOT_STARTED`/`QUEUED`/`STARTING` cards and components are deliberately dimmed and static in both HTML pages;
run status alone emits no data motion. Live travelers start only when structured batch/target evidence arrives.

This survives a normal container or demo **stop/start**. `dagster.yaml` and the supervised entrypoint are baked
into `risingwave-test/dagster:local`; the launcher and worker Python modules are bind-mounted from the repo.
The lean webserver starts one worker automatically whenever `REVERSE_ETL_WARM_ENABLED=1` (the Compose default),
and daemon/full mode retain their normal entrypoint. `bin/1_up.sh` includes `uv.lock`, `Dockerfile.dagster`,
`dagster.yaml`, and `docker-entrypoint-dagster.sh` in its rebuild hash, so pulling a change to a baked file
triggers a normal image build. While Docker Hub is unreachable on VPN, use `./bin/1_up.sh --offline` to reuse
the already-built local image. The Dockerfile precompiles site-packages after `uv sync`, preventing each cold
run worker from recompiling the root-owned venv. Restart both Dagster containers after editing worker/launcher
Python because long-lived imports do not follow bind-mount edits automatically. Set `REVERSE_ETL_WARM_ENABLED=0`
and recreate the Dagster containers to disable warm routing.

Fresh Dagster storage is initialized once under a shared volume-backed lock before the webserver, code server,
warm worker, or daemon can run its own migration. This prevents concurrent constructors from stamping duplicate
Alembic heads on a new volume. Recovery failure also stops `3_run_reverse_etl_demo.sh` with an explicit
**startup is NOT ready** error instead of printing a green total-time message; an empty repository response now
reports a code-location error rather than `IndexError`. A fresh-volume restart verified the lock, loaded the
lean repository, kept both Dagster containers healthy, and completed all five rebuilds plus serving checks in
**58s recovery** (five parallel rebuild wrapper: **53s**).

A full cold-start A/B with the warm worker disabled/enabled then produced **87s/86s** rebuild wrappers
and **94s recovery in both modes**, so the idle worker did not explain the slower rebuilds. After a 157s
cold start with 61s readiness and ~17s default launches, dangling-image/build-cache cleanup plus an
OrbStack restart restored the same code to **105s total**: **43s** readiness, **57s** rebuild wrapper,
**61s** recovery, and **1s** final setup, with launches back to **4.5-4.7s**. Delta's **51.3s** body
was then above the previous 46s best body, leaving the total 2s above the then-record 103s. All readiness gates
passed; peak webserver memory was 2.49 GiB with no OOM, memory-limit, or CPU throttling. Cold-start
timings remain sensitive to host/Docker condition and remote latency.

The launch regression also had a concrete image cause: the root-owned venv contained zero Dagster `.pyc` files,
so every cold default worker recompiled its imports. `Dockerfile.dagster` now precompiles site-packages after
`uv sync` (18,071 caches). This cut the isolated five-launch probe from 14.65-15.15s to 8.07-8.30s. The real
image completed four standard rebuilds in 51s with 5.15-5.34s launches; a five-rebuild cold start produced
5.99-6.44s launches (previously 11.2-11.6s) and reduced the rebuild wrapper from 82s to 74s. Total startup still
rose from 134s to 141s because readiness rose from 45s to 58s and remote work stayed slow. Warm `SELECT 1`
measured 0.89-1.14s, with a 5.77s post-idle statement, so warehouse/API latency remains separate.

A one-time `OPTIMIZE` of the five Iceberg watermark tables preserved every row, reduced each table to one file,
and cut concurrent state reads from 4.990s to 2.766s. That maintenance took about 38s and should run only
occasionally outside startup, not on every cold start.

A subsequent normal cold start set the **91s best total**: **43s** readiness, **45s** rebuild wrapper, **48s**
recovery, and **1s** final setup, with all five rebuilds and readiness gates passing. Dagster launches were
**1.542-1.620s** and bodies ranged from **31.379s to 41.920s** (Delta **41.920s**). This is 12s below the
previous 103s record and 14s below the earlier 105s result.

While a sync runs (2026-10-19): the diagram walks the sync's steps and, on success, continues through the
downstream ones — the watermark move, the two readers, Postgres — before the green badges land; a failure
stops at the watermark step with red badges. The walk's timing is the page's own (Dagster reports only run
status), but the status chip and the run log show the run's **real** progress read back from the Dagster
event log: the sync's per-chunk heartbeat (`Chunk 2/6: table versions 2-3 of 4, 2 rows, 1 events (total 4)`;
a single-commit chunk says `table version 2 of 4` — the delta sync's chunked reads always do) replaces
the invented phase counter in the chip, and the heartbeat and schema-propagation lines (`Produced N event(s)
to …`, `Added column(s) to the RisingWave table …`) appear in the run log as they are logged.

Debezium appears three times: the messages on the topic are Debezium change events (`before`, `after`, `op`), the
Kafka Connect connector is the Debezium JDBC sink, and RisingWave reads the topic with `FORMAT DEBEZIUM ENCODE AVRO`.

Arrow colours show where an arrow starts: orange from Databricks, green from Dagster, blue from the other
components (Kafka, the registry, Kafka Connect). Solid arrows are data, dotted arrows are lookups and checks. The sync is the two yellow nodes, and you run
either one, never both for the same change, because they share the watermark. Option A is the Dagster asset
(you run it in Dagster). Option B is the Databricks job, which Dagster's `reverse_etl_notebook_sync_job` starts.
Both do the same steps (read the changes, register the schemas, produce the messages, move the watermark), so
each has its own arrows to the source, the watermark, the topic (the Avro messages, solid arrow) and the
registry (the schemas, dotted arrow).
The health check (`sink_healthy`) is in the Dagster box; its dotted arrows go to Kafka Connect (connector state) and to
the Kaizen STG box (consumer group lag).

##### Databricks (DEV workspace, `de_dev.sr_poc_vented_test2`)

| Object | What it is |
|---|---|
| `reverse_etl_avro_source` | The Databricks table you change in the demo. It is also a UniForm table, so Iceberg readers can query it (see section 6). Change Data Feed is on, and `id` is the key everywhere downstream (the demo retired its surrogate `rid` identity column on 2026-12-12). |
| `reverse_etl_avro_state` | The watermark table — one UC Iceberg table per sync (`state_backend: iceberg`, explicitly selected by every demo sync). Append-only watermark rows, freshest row wins, with the last table version already synced; the next run reads from the version after it. PyIceberg reads and writes it over short-lived vended credentials, so the sync presents no direct storage identity. Setup creates and unlocks the table with warehouse statements; the steady-state watermark path needs no warehouse. The reusable library's fallback remains `delta`, not the demo's selection. |
| Notebook `reverse_etl_cdf_to_kafka` | The sync as a PySpark notebook, one notebook for every label (the `label` and `encoding` widgets choose the sync and the format). |
| Databricks job `reverse_etl_notebook_sync` | Runs that notebook, with `label` and `encoding` as job parameters. It runs on the author's cluster and exists only in the DEV workspace. |

##### Dagster (http://localhost:3000)

| Object | Kind | What it does |
|---|---|---|
| `reverse_etl_avro_table_setup` | asset | Validates source/state table options, reuses compatible tables, and creates only missing or incompatible ones. |
| `reverse_etl_avro_topic_setup` | asset | Creates the Kafka topic if it does not exist. |
| `reverse_etl_avro_to_kafka` | asset | **The sync.** Reads the change feed since the watermark, makes the Debezium-style events, registers the schemas, produces Avro messages, moves the watermark, and adds new columns to the RisingWave table first. Setup/rebuild runs it with `force_snapshot: true`; ordinary sync jobs stay incremental. |
| `reverse_etl_avro_risingwave_target` | asset | Creates the RisingWave table that reads the topic. |
| `reverse_etl_avro_jdbc_sink` | asset | Registers the Kafka Connect connector and waits until it is RUNNING. |
| `reverse_etl_avro_seed` | asset | Truncates this demo-owned source and inserts its final two rows before the forced snapshot. |
| `reverse_etl_avro_initialized` | asset | Fails setup/rebuild until JDBC lag is zero and every selected target contains exactly the snapshot row count. |
| `sink_healthy` | asset check, on `reverse_etl_avro_jdbc_sink` | Reads the connector and task states from Connect and the sink's lag from Kafka (section 7). |
| `reverse_etl_avro_setup_job` | job | Runs the assets above in order. Section 2. |
| `reverse_etl_avro_rebuild_job` | job | **Reset and set up in one run** (the UI button): teardown, compatible-table reuse, seed reset, forced snapshot, targets and readiness verification. |
| `reverse_etl_avro_reset_all` | asset | The teardown alone: connector, both target tables, topic and consumer group, the two registry subjects, and this sync's watermark. Databricks source/state tables are preserved for setup to validate. Chained ahead of the setup selection in the rebuild job; materialize it alone for teardown without setup. Sections 1 and 8. |
| `reverse_etl_avro_sink_health_job` | job | Runs only the `sink_healthy` check. |
| `reverse_etl_avro_sink_health_schedule` | schedule | Runs the health job every 5 minutes. |
| `reverse_etl_notebook_sync_job` | job (shared by all syncs) | Adds any missing RisingWave columns, then triggers the Databricks job for the label in its run config. Section 6. |

##### Kafka, registry and Connect

| Object | What it is |
|---|---|
| Topic `reverse_etl_avro_topic` | On Kaizen's staging Kafka cluster. Each message is one change: the key is `{id}`, the value has `before`, `after`, `op` (`c`, `u` or `d`) and `source`, in Avro. |
| Apicurio registry | The shared staging registry (anonymous read and write, used by other teams). Holds the schemas `reverse_etl_avro_topic-key` and `reverse_etl_avro_topic-value`, through its Confluent-compatible API (`/apis/ccompat/v7`), in the default group. Messages carry only a schema id; readers look the schema up. Every sync run registers both schemas again; an identical schema returns the existing version, so a version is added only when the schema changes. One wrinkle the sync handles for you: re-registering a schema that matches an OLDER version (the demo's second add → rename → drop → add cycle) does not make it the latest — the registry returns the old version's id and RisingWave then rejects the new column. The sync verifies the built schema IS the latest (deciding from the register's returned id — the registry's latest-version read lags its writes for a few seconds) and, when it deduped to an older version, soft-deletes the versions after it and registers again, so the version list can shrink by those retired numbers. |
| Container `kafka-connect` | Kafka Connect with the Debezium JDBC sink plugin and the Confluent Avro converter, running locally. Its own bookkeeping topics are on the local Redpanda. |
| Connector `reverse_etl_avro_sink` | Reads the topic (consumer group `connect-reverse_etl_avro_sink`) and upserts or deletes rows in Postgres, one task. Created by the `reverse_etl_avro_jdbc_sink` asset. |

##### Targets (local)

| Object | What it is |
|---|---|
| Postgres, table `reverse_etl_avro_target` | On the host Postgres (database `postgres`). Created by the sink on the first message; the sink also adds new columns. |
| RisingWave, table `reverse_etl_avro_target` | Reads the topic itself, with `FORMAT DEBEZIUM ENCODE AVRO`. The timestamp arrives as text in `updated_at`, and a generated `updated_at_ts` column is the real `timestamptz`. New columns are added by the sync asset before the messages that carry them. |

##### Where the code is

| Piece | File |
|---|---|
| The sync's definition (name, columns, seed, `encoding: avro`) | `orchestration/defs/reverse_etl_avro/defs.yaml` |
| The sync asset, schema building, producer | the vendored library `kaizen-dagster-reverse-etl` (`components.cdf_sync.sync.build_sync_asset`, wheel in `vendor/`); demo-only metering helpers stay in `orchestration/assets/reverse_etl_cdf_setup.py` (the fork retired 2026-11-09) |
| Connector registration | `orchestration/assets/reverse_etl_debezium_sink.py` |
| RisingWave table and column handling | `orchestration/assets/reverse_etl_risingwave_setup.py` |
| Reset job | `orchestration/assets/reverse_etl_reset.py` |
| Health check, job and schedule | `orchestration/assets/reverse_etl_health.py` |
| Notebook trigger job | `orchestration/assets/reverse_etl_notebook_job.py` |
| The notebook | `notebooks/reverse_etl_cdf_to_kafka.py` |
| Connect image (Debezium plugin, Avro converter) | `Dockerfile.debezium-connect` |

##### Which run does what

| You want to | Run |
|---|---|
| Sync a change from Databricks | `reverse_etl_avro_to_kafka` (or the notebook through `reverse_etl_notebook_sync_job`; use one trigger per change, they share a watermark) |
| Build everything from scratch | `reverse_etl_avro_setup_job` |
| Throw everything away | `reverse_etl_avro_rebuild_job` — one run: teardown, rebuild, seeds delivered |
| Tear down without rebuilding | the `reverse_etl_avro_reset_all` asset |
| Check the sink is alive | `reverse_etl_avro_sink_health_job` (or wait for the schedule) |

#### Before you start

- The local stack is up (`./bin/1_up.sh`) and `kafka-connect` was built with the Avro converter
  (`docker compose build kafka-connect`; this needs the VPN off, then `docker compose up -d kafka-connect`).
- Credentials for Databricks and the Kafka cluster are in `.env`, as for the other syncs.
- Dagster is open at http://localhost:3000.
- Two shell shortcuts:
  ```
  alias pg='psql -h localhost -U postgres -d postgres'
  alias rw='psql -h localhost -p 4566 -U root -d dev'
  ```
- A Databricks SQL editor open on the DEV workspace, for the table changes.
- Optional: a DB client (for example DBeaver) on both databases. If it shows `updated_at_ts` with only three
  fractional digits, that is its display format; see "Showing microseconds" below.

#### 1. Start clean (skip the first time)

Run the **`reverse_etl_avro_rebuild_job`** — one Dagster run that tears down the connector, both target tables,
topic and consumer group, and the two registry subjects, then rebuilds with the final seed snapshot delivered.
Compatible Databricks source/state tables are reused; only missing or incompatible ones are recreated. Rebuild
preserves a compatible source's watermark until successful delivery instead of paying for an Iceberg delete.
If setup recreates the source, it clears the old state because the new Delta version can restart at zero.
For teardown WITHOUT rebuilding, materialize the `reverse_etl_avro_reset_all` asset; that path still clears the
watermark best-effort after downstream cleanup succeeds.

Reset removes downstream history; setup validates the Databricks tables. An incompatible
demo-owned table is dropped and recreated by setup, while an incompatible external source is left untouched and
fails validation. Seeded sources are reset with `TRUNCATE` plus one final-row `INSERT`; the company source has no
seed asset and is never truncated. The job succeeds only after all targets have caught up.

To reset and set up all four syncs (`avro`, `cdf`, `orders`, `delta`) at once, run `./bin/3_rebuild_reverse_etl.sh`. The
syncs run in parallel, about 70 seconds in total instead of about 4 minutes one after another. It needs the VPN
(staging Kafka and registry). Pass a sync name (for example `avro`) to rebuild only that one.

#### 2. Setup

Run **`reverse_etl_avro_setup_job`**. It validates or creates the Databricks source and watermark tables (Change
Data Feed on, UniForm Iceberg reads on, keyed on `id`), the topic, the RisingWave table and the Debezium sink,
resets the source to two final rows, force-snapshots them, and waits until both targets contain them. Run rebuild
instead when downstream history or old topic contents must be discarded.

Show:
- The registry has the schema: `curl -s http://staging-schema-registry.kaizengaming.net/apis/ccompat/v7/subjects/reverse_etl_avro_topic-value/versions`
  returns `[1]`.
- Both targets contain the two final rows: `select * from reverse_etl_avro_target;` in `pg` and in `rw`.

#### 3. Sync behavior

Setup/rebuild has already delivered the first snapshot. After a later Databricks change, run
**`reverse_etl_avro_sync_job`** (or materialize **`reverse_etl_avro_to_kafka`**) for an incremental sync.

How it reads the changes depends on the sync's configured engine. The avro, cdf, orders and company
syncs use `read_engine: databricks_sql`: Statement Execution serves `table_changes()` from the
warehouse. The delta sync uses `read_engine: delta_rss` with `storage_credential: vended`:
`kaizen_dagster_reverse_etl.core.delta_reader` reconstructs each commit's changes directly from
storage under a short-lived, table-scoped credential — no Spark, warehouse, or direct storage identity.
Before any data read, a no-op check compares the source's current version with the watermark and ends
when they are equal. Every demo sync stores that watermark in its own UC Iceberg state table, read and
written by PyIceberg over vended credentials. The reusable library also supports Delta, Postgres and
DuckDB state; its fallback is Delta, but the demo explicitly selects Iceberg everywhere. The change
feed is read from the version after the watermark — one chunk at a time (10
commits by default, tunable via `REVERSE_ETL_CDF_CHUNK_VERSIONS` in `.env`), so a
backlog streams read → produce through the driver and memory stays bounded by
what a chunk can hold — `chunk_versions × rows_per_commit` must stay ≤ ~100k (a
1M-row *single commit* OOMs the
run worker; spread over commits, 1M syncs fine — measured at 120s with the
append fast-path) — and the watermark row is appended
back to the append-only state table (the
freshest row wins on the next read; one auditable row per sync). Each changed row comes back with its change
type (`insert`, `delete`, `update_preimage`, `update_postimage`) and its
commit version. The sync joins an update's old and new rows into one event with `before`, `after` and `op`
(`c`, `u`, `d`). On a first run the SQL engine reads the current snapshot as inserts; the delta-rs
engine backfills intact history from version 0, or baselines at the first readable version when older
commits have aged out. Setup/rebuild overrides that incremental decision with `force_snapshot`: it reads the
current table directly as inserts after seeding, never its earlier CDF history, and the readiness asset checks
that the emitted row count has arrived everywhere.

Show:
- `select * from reverse_etl_avro_target order by id;` in `pg` and in `rw`: two rows, the updated one and the
  inserted one. The deleted row never appears.
- In RisingWave, `updated_at_ts` is a real `timestamptz` with microseconds (generated from the Avro string).
- In the asset's run metadata, `kafka_messages_raw` shows the messages as hex: a zero byte, the 4-byte schema id,
  then the Avro payload. `kafka_messages` shows the same events as readable payloads.

#### 4. Change data

Two ways to change a source: the page's change dropdown (the demo op) or raw SQL in the Databricks SQL editor.
The demo op executes its statements through the Statement Execution API on the warehouse in
`DATABRICKS_WAREHOUSE_ID` (env-driven since 2026-11-09 — a stopped classic warehouse paid a multi-minute
cold boot; serverless-only since 2026-11-15, the env points at the Serverless Starter Warehouse),
which is why a clicked change lands in seconds.

In the Databricks SQL editor:

```sql
UPDATE de_dev.sr_poc_vented_test2.reverse_etl_avro_source
SET value = 'changed', updated_at = current_timestamp() WHERE id = 1;
```

Run the sync asset again and query both targets: the update is applied in both. A delete works the same way
(`DELETE FROM ... WHERE id = 1`): the row disappears from both. (The demo sources keep **deletion vectors off** at
creation — a choice, not a requirement since 2026-10-20: the delta-rs reader now applies DV keep-masks per version,
so a DV-enabled unpartitioned source syncs correctly. The old hazard was Spark's Change Data Feed, which made a
1-row DELETE emit the whole touched file — 100,000 spurious delete events per delete on a bulk-loaded table — and
the sync relayed that verbatim; see the deletion-vectors gotcha in
[`REVERSE_ETL_CODE_WALKTHROUGH.md`](REVERSE_ETL_CODE_WALKTHROUGH.md) §11.)

#### 5. Add a column

```sql
ALTER TABLE de_dev.sr_poc_vented_test2.reverse_etl_avro_source ADD COLUMN country STRING;
UPDATE de_dev.sr_poc_vented_test2.reverse_etl_avro_source
SET country = 'GR', updated_at = current_timestamp() WHERE id = 2;
```

Run the sync asset. The registry versions become `[1,2]`, and `country` appears in Postgres and in RisingWave
with its value. Worth saying: the sink adds the column by itself; RisingWave only accepts a new column once the
registry schema has it, so the order is registry, then RisingWave, then messages, and the asset does that for you.
Dropping a column is propagated too on `avro`/`cdf`/`orders` (`propagate_drops: true`) — see section 5b. A *type
change* is still not propagated.

#### 5b. Drop a column (propagated)

The demo op for this is in the page's change dropdown ("drop a column"); by hand it is:

```sql
ALTER TABLE de_dev.sr_poc_vented_test2.reverse_etl_avro_source DROP COLUMN country;
```

Run the sync asset. The drop commit emits **no Change Data Feed rows**, so nothing is produced — but the sync
diffs the source schema against the `last_schema` the state table recorded at the previous sync, sees the
column vanished, and drops it from RisingWave (with its `<col>_ts` generated companion) and Postgres. The run
metadata shows `columns_dropped`. Guards worth saying out loud: propagation only fires on a version change and
only on evidence from the recorded schema (a partial schema read can never cascade into drops); it is on for
every sync, and every source table is created with `delta.columnMapping.mode = 'name'` — column mapping is not
a UniForm feature, it is simply what lets Delta accept `DROP COLUMN` (the plain-Delta `delta` source included).
One caveat for hand-testing: the Postgres sink caches the table schema in
memory, so if you drop a column in Postgres *manually* while the source still sends it, the task fails
unrecoverably and needs `POST /connectors/<sink>/tasks/0/restart` — the automated path avoids this because
events stop carrying the field before the sync drops the column. Add and drop in the *same* unsynced window is
fine on the page's syncs too — the zero-DBU reconstruction diffs each commit version's snapshots, so schema
changes inside the window never break the read (the chunking is by version count, not by schema change; the
optional Databricks notebook path does differ there — sync between changes on it).

#### 5c. Rename a column (propagated, data-preserving)

The demo op for this is in the page's change dropdown ("rename a column"). Demo columns only — the op flips the
highest `new_col_<n>` to `renamed_col_<n>`, and clicking it again renames that back — so the natural cycle is
*add a column* → sync → *rename a column* → sync → (optionally *rename a column* again) → *drop a column* →
sync; the drop takes either form. The cycle repeats: a second add → rename after a drop works too (2026-10-19:
the registry dedups the re-added column's schema against the first cycle's version and the sync now handles
that — see the registry row above), even with the drop, re-add and rename in ONE unsynced window. Sync *between*
the add and the rename — or add, populate and rename all in one unsynced window — works: with the demo's
single-version chunks (`REVERSE_ETL_CDF_CHUNK_VERSIONS=1` in `.env`;
the code default is 10) the sync pins each chunk's envelope to that chunk's schema (the populate's message
carries the column under its old name, with the value), the watermark reaches every commit including the
schema-only ones, and the sync diffs the schema the events were enveloped with against the final one — so the
in-window rename propagates to the targets data-preserving in the SAME sync. (2026-10-19 fixed two defects that
broke this window: empty chunks skipped the watermark update, and the envelope schema was resolved once for the
whole run.) Clicking *rename* or *drop* with no demo column on the table is a green no-op — the run result says
"Skipped — …" with the reason, not a failure. By hand, a configured column can be renamed too:

```sql
ALTER TABLE de_dev.sr_poc_vented_test2.reverse_etl_avro_source RENAME COLUMN country TO destination;
```

**Renames propagate as renames,** with the target data preserved. Delta's `delta.columnMapping.id` survives a
rename while the name changes, so the sync can tell the two apart: the state table's `last_schema` now records
each column's id alongside its name, and the zero-DBU reader pulls the current ids with delta-rs
(`get_column_ids`, pinned to the synced version — delta-rs preserves the schema's field metadata, so this is a
~0.2s local read, not a log-JSON parse; the ids are pinned to the same commit as the data for the same race
reason as the schema pinning). A
recorded column whose id reappears under a new name is a rename: RisingWave gets an `ADD COLUMN` + `UPDATE` copy
+ drop of the old name — v3.1 has no `RENAME COLUMN`, so this is how the data survives; the column moves to the
end of the table. Postgres gets a native `RENAME COLUMN` — or, if the sink's schema evolution already created
the new column (empty) while the rename was pending, a copy of the data across and a drop of the old column,
which leaves the new column where the evolution put it (last) — and the sync restarts the sink connector's task
right after either path: the JDBC sink caches the table schema
in memory, and a rename performed behind its back would fail the next message exactly like a manual column
drop. Both registrations keep every column the targets still have (a pending rename's old name included),
because RisingWave rebinds the whole table against the registry's latest schema on every `ADD COLUMN` and
rejects the statement while a table column is missing from it. The run metadata shows `columns_renamed`.
Two caveats worth saying out loud: the warehouse/notebook path cannot read the ids (Databricks'
`information_schema.columns` exposes no column metadata), so renames still propagate as drop + add there; and
state rows written before this feature recorded names only, so the *first* rename after the upgrade can still
land as drop + add — run one sync first so the state picks up the ids. Renaming a *configured* column (e.g.
`RENAME COLUMN value TO description`) also needs the sync's `source_columns`/seed in its `defs.yaml` renamed
with it, since the change ops build their SQL from it.

#### 5d. Bulk-load rows (every sync with source_columns)

The page's change dropdown has "bulk insert rows" — selecting it reveals a **row-count input**
(default 1,000,000), with the 3D rail's standard 5px spacing before **Make change in Databricks**. The
generator derives its key and value shapes from the selected sync's own `source_columns`, so avro/cdf/orders/delta
all take it (company has no make-change jobs — its external source is changed with SQL). A column family the
generator cannot write (integer, boolean, date) is named in the error instead of emitted as broken SQL. One
click runs the make_change job, which executes **one INSERT statement per commit of at
most 100,000 rows** (so 1,000,000 rows = ten statements; each commit chains off the previous one's `max(id)` via
a scalar subquery, so repeated loads append after the last bulk row and the op works on a fresh table too). The
per-commit ceiling is the point: with `REVERSE_ETL_CDF_CHUNK_VERSIONS=1` the sync reads one commit per chunk, and
~100k rows is the proven driver ceiling — a 1M-row *single commit* OOMs the run worker. The total is only bounded
by the input cap (10,000,000). This is the load behind the stress numbers: a sync afterwards processes 1,000,000
events in ~2 minutes (10 read chunks of 100k rows, single Kafka flush, both targets converging). The rebuild's
forced snapshot reads only the two post-seed rows, so a later rebuild does not replay the bulk load or turn its
removal into a million CDC deletes.

Two requirements are already wired: the commits need `REVERSE_ETL_CDF_CHUNK_VERSIONS=1` (set in `.env` — the
default 10 would collect up to 1M rows in one read chunk and the sync would be OOM-killed; the op logs a warning
if the setting is not 1), and the op is **delta-only** — the helper rejects it for the other syncs, whose schemas
differ. Repeated loads grow the dataset; the reset flow clears everything when the demo is done.

#### 6. Run the sync from Databricks (optional)

The same sync as a Databricks notebook, triggered from Dagster. Make one more change in the source table, then run
the Dagster job **`reverse_etl_notebook_sync_job`** with this config:

```yaml
ops:
  reverse_etl_trigger_notebook_sync:
    config:
      label: avro
```

It triggers the DEV job `reverse_etl_notebook_sync` with `label=avro` and `encoding=avro`. The change lands in both
targets. The registry stays at its current version, because the notebook builds the identical schema.
(The job only exists in the DEV workspace; STG has the notebook but no job yet.)

##### Read the same table from outside Databricks (optional)

The avro, cdf, orders and company sources are UniForm tables: Delta with Iceberg metadata generated
next to it, so StarRocks reads them through Unity Catalog's Iceberg REST — no copy and no pipeline.
StarRocks already has that catalog (`databricks_uc`), so in a SQL client on StarRocks:

```sql
SELECT * FROM databricks_uc.sr_poc_vented_test2.reverse_etl_avro_source;
```

The delta source is deliberately **plain Delta**, not UniForm: its vended delta-rs reader requires a
non-`catalogManaged` protocol. It therefore does not appear in `databricks_uc`; StarRocks instead
serves the delta *target* through Routine Load. The separate watermark tables are UC Iceberg for all
five syncs, accessed by PyIceberg with vended credentials. Before the current catalog arrangement, an
HMS-shim `delta_federation` catalog served federation; it was retired on 2026-12-12. See
[STARROCKS_SERVING_LAYER.md](STARROCKS_SERVING_LAYER.md).

Change a row in Databricks, wait a few seconds, and run it again. Rules to know:
- The Iceberg side is read-only, and its metadata is written asynchronously, so a new change can take seconds to a
  minute to appear.
- The table needs the UniForm properties from creation (column mapping `name`, deletion vectors off,
  `delta.enableIcebergCompatV2`, `delta.universalFormat.enabledFormats = iceberg`). The setup job sets them; a table
  created before this change has to go through reset and setup again, or Unity Catalog answers "not an Iceberg
  compatible table".
- The reader needs `EXTERNAL USE SCHEMA` on `sr_poc_vented_test2` (the `databricks_uc` catalog already has it).
  The four UniForm sources need the creation-time UniForm properties; the plain-Delta delta source is
  intentionally excluded from this read path.
- Not tested yet: a long run of syncs on a UniForm table. A short run (inserts, an update, a delete) was verified.

#### 7. Show the sink health check (optional, about 5 minutes)

Kafka Connect reports a connector as RUNNING even when its task has failed, and does not restart it, so a dead
sink does not fail any Dagster run. Each sync has an asset check, `sink_healthy`, on its sink asset
(`reverse_etl_avro_jdbc_sink`) that reads the connector and task states from Connect and the sink's lag from
Kafka. A schedule runs it every 5 minutes through `reverse_etl_avro_sink_health_job`.

**Where to see it in the Dagster UI** (http://localhost:3000):
- **Asset page, Checks tab.** Left sidebar: **Catalog** (called **Assets** in some versions), search for
  `jdbc_sink` and click `reverse_etl_avro_jdbc_sink`, then the **Checks** tab. It lists `sink_healthy` with the latest
  result, severity and description; click it for the history.
- **Lineage.** Left sidebar: **Lineage**, search `key:"reverse_etl_avro_jdbc_sink"`. The check is not a node of its
  own: it shows as the **Asset checks** row on the sink asset's node (a status once the check has run, a dash if it
  has not or the page is stale). Click the node for the side panel; **View in Asset Catalog** opens the asset page
  with the Checks tab.
- **Run page.** Open any run of `reverse_etl_avro_sink_health_job`: the result is an "asset check evaluation" entry
  in the event log.
- **A stale page shows a dash.** The page may have been loaded before the check existed: hard-refresh the browser tab,
  or click **Reload definitions** (top right) and refresh.

**Steps**
1. **Show it healthy.** Launch `reverse_etl_avro_sink_health_job` (Jobs), or wait for the schedule, then open the Checks
   tab: `sink_healthy` passed, "reverse_etl_avro_sink is healthy, lag 0".
2. **Break the sink.** Pause the connector (a safe stand-in for a failed task):
   ```
   docker exec kafka-connect curl -s -X PUT localhost:8083/connectors/reverse_etl_avro_sink/pause
   ```
3. **Change data and sync, the key part of the demo.** Update a row of `reverse_etl_avro_source` in Databricks (as in
   section 4) and run the sync asset `reverse_etl_avro_to_kafka`. **The run is green.** Compare the targets:
   RisingWave has the change (it has its own consumer) and Postgres does not. The two disagree and nothing in the
   sync run says so.
4. **Let the check catch it.** Launch `reverse_etl_avro_sink_health_job` again, or wait up to 5 minutes. The check is
   now red with an ERROR, "connector is PAUSED; task 0 is PAUSED". The job run itself still succeeds: a failed check
   shows on the asset, it does not fail runs.
5. **Make it healthy again.** Resume the connector:
   ```
   docker exec kafka-connect curl -s -X PUT localhost:8083/connectors/reverse_etl_avro_sink/resume
   ```
   Confirm both states are `RUNNING`:
   ```
   docker exec kafka-connect curl -s localhost:8083/connectors/reverse_etl_avro_sink/status
   ```
   The sink resumes from where it stopped, so Postgres applies what was produced while it was paused within a few
   seconds (`select * from reverse_etl_avro_target order by id`, compare with RisingWave). Then launch
   `reverse_etl_avro_sink_health_job` again (or wait for the schedule): the check is green again.

**If the task is `FAILED` rather than paused** (for example the one-off DNS error `No resolvable bootstrap urls`),
restart the task instead of resuming the connector:
```
docker exec kafka-connect curl -s -X POST localhost:8083/connectors/reverse_etl_avro_sink/tasks/0/restart
```
Do not try to cause a real failure on the demo machine; pausing shows the same thing.

**What to say**
- This happened for real on 2026-10-07: a one-off DNS error left the `cdf` and `orders` sink tasks FAILED while
  Connect still reported the connectors as RUNNING, and nobody noticed. The check found it on its first run.
- The asset's own metadata is a snapshot of its last materialization: the setup run's `connector_state: RUNNING`
  stays on the asset page even while the connector is paused. The check reads live from Connect, which is why it is needed.
- The check only shows in the Dagster UI. Nobody is notified until an alert destination (Slack, email or incident.io)
  is added, which is not built.
- It also warns when the sink's lag is above 10,000 messages. That needs a large backlog, so it is not part of the
  demo.

#### 8. Clean up

Materialize the **`reverse_etl_avro_reset_all`** asset. It also removes the two registry subjects, so nothing is
left in the shared staging registry. (The `reverse_etl_avro_rebuild_job` does the same teardown and then
rebuilds, if you want the demo back immediately.)

#### Talking points

- **Why Kafka in the middle:** one stream feeds several consumers (here Postgres and RisingWave), and each keeps
  its own place in the topic.
- **Deletes and updates are real:** the messages carry `op` (`c`, `u`, `d`) with `before` and `after`, so both
  targets apply upserts and deletes rather than appending history.
- **One table, three readers:** the source is Delta for the sync (Change Data Feed), and Iceberg for any other
  engine (StarRocks here), without a second copy.
- **Size (Avro vs JSON):** for one four-column update event, JSON is 1,726 bytes and Avro is 137, about 12.6 times
  smaller. This is computed offline from one event, not measured on the topic; say so if asked.
- **What Avro costs:** a registry dependency (the shared, anonymous staging Apicurio), harder debugging, and a
  timestamp workaround in RisingWave (a `VARCHAR` column plus a generated `timestamptz` one). The recommendation
  in the docs is still that `cdf` and `orders` stay on JSON; `avro` is a trial.
- **Not shown or tested:** throughput at volume, a backfill, billions of rows, column drops with Avro, and the STG
  workspace.

#### Showing microseconds

A DB client may display `updated_at_ts` as `2026-10-05 10:09:16.675 +0300`. The stored value has microseconds (the
`updated_at` string next to it shows `...16.675967Z`); the client is formatting to milliseconds.
- Quick check: `select updated_at_ts::text from reverse_etl_avro_target;`.
- DBeaver: Settings (`⌘,` on a Mac) -> Editors -> Data Editor -> Data Formats, then tick "Use native date/time
  format" or set the Timestamp pattern to `yyyy-MM-dd HH:mm:ss.ffffff`; re-run the query.
- `psql` shows the full value. The `+0300` is just the session time zone.

#### Editing the Databricks source in CloudBeaver

Demo-created source tables declare an **informational primary key at creation**: the generated
`CREATE TABLE` includes `CONSTRAINT <source_table>_pk PRIMARY KEY (<key_column>) NOT ENFORCED`.
This exposes the demo's logical key to JDBC data editors. It does **not** enforce or validate
uniqueness, and it deliberately does not use `RELY`; the write path must still prevent duplicate
keys because duplicates also break the sync's per-key event semantics.

This is a **creation-time** change. Setup does not backfill a constraint onto an existing table,
and the externally managed company source (`source_columns` unset) is never altered. For an older
demo-owned Delta source, apply the equivalent one-time statement through the **Databricks
(warehouse)** SQL editor:

```sql
ALTER TABLE de_dev.sr_poc_vented_test2.reverse_etl_delta_source
ADD CONSTRAINT reverse_etl_delta_source_pk
PRIMARY KEY (id) NOT ENFORCED;
```

The current Delta source already has this constraint. Before using grid updates, check for
existing duplicates and discard any pending duplicate-row insert:

```sql
SELECT id, COUNT(*) AS row_count
FROM de_dev.sr_poc_vented_test2.reverse_etl_delta_source
GROUP BY id
HAVING COUNT(*) > 1;
```

CloudBeaver 26.3 refuses existing-row grid edits when it sees no unique key ("No unique key was
found. Data modification is not possible."), although it may still attempt an INSERT. After adding
a key, reconnect or refresh the Databricks connection's metadata before testing the grid. If the
driver still does not expose the key, the SQL editor remains the reliable editing path:

```sql
UPDATE de_dev.sr_poc_vented_test2.reverse_etl_delta_source
SET description = 'third (demo) updated',
    updated_at = current_timestamp()
WHERE id = 3;
```

Use ISO timestamps (`YYYY-MM-DD HH:MM:SS`) or `current_timestamp()`, not a malformed value such as
`2026-23-15`. Refresh the table after the statement and run the normal Delta sync; no rebuild is
needed. Column renames and drops likewise use `ALTER TABLE ... RENAME COLUMN` or `DROP COLUMN`
through the Databricks SQL editor, followed by the normal sync's schema-propagation path.

#### If something goes wrong

- **Is the sink alive?** Each sink asset has a `sink_healthy` check (Checks tab of `reverse_etl_avro_jdbc_sink`),
  run every 5 minutes; it fails if the connector or a task is not RUNNING (section 7 shows it and how to recover).
- **Sink connector FAILED:** `docker exec kafka-connect curl -s localhost:8083/connectors/reverse_etl_avro_sink/status`
  shows the cause. Two failures were seen: a schema registered in the wrong string form (`The given schema does
  not match any schema under the subject ...`), fixed in the code, where a reset plus setup recovers; and a
  transient DNS error (`No resolvable bootstrap urls`), fixed by `POST /connectors/<name>/tasks/0/restart` on Connect.
- **A Dagster run fails at the Databricks step:** check the VPN and the credentials in `.env`.
- **A column did not arrive in RisingWave:** it only fills a column from messages read after the column exists;
  run the sync asset again after the column is added, and see section 10.1 of the sink doc.

## Document 5: `docs/poc/REVERSE_ETL_CODE_WALKTHROUGH.md`

**Original source:** `docs/poc/REVERSE_ETL_CODE_WALKTHROUGH.md`

### Reverse-ETL sync: a code walkthrough (Dagster side)

*Written 2026-10-16, against the code as of that date (OSS Delta extraction, Avro encoding, cost meter all in). Updated 2026-10-19 for the delta-rs reconstruction backend — the OSS-Spark and SQL-warehouse branches described in the original are gone ([`REVERSE_ETL_SPARK_FREE_FINDINGS.md`](REVERSE_ETL_SPARK_FREE_FINDINGS.md) has the why and the measurements). Updated 2026-11-05 for the then-new delta state backend, and again on 2026-12-14: all five demo syncs now explicitly select UC Iceberg state through PyIceberg with vended credentials; `delta` remains the reusable library's fallback. The vendored library is 0.2.22.*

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

#### The 60-second map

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

##### The engine is a vendored wheel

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

#### 1. One config object generates everything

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

##### The YAML and the components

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
    read_engine: databricks_sql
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

#### 2. From YAML to Dagster definitions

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

#### 3. The sync asset — the heart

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

#### 4. Building Debezium events — `_to_debezium_events`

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

#### 5. Producing to Kafka — `_produce_to_kafka`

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

#### 6. The delta-rs backend — `reverse_etl_delta_reader.py`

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

#### 7. The SQL-warehouse plumbing — `databricks_optimize.py` + `_run_sql`

`databricks_optimize.py` holds the shared plumbing: `_get_token()` (client-credentials
against the tenant), and the Statement Execution API calls `_submit` / `_poll`
(with `_with_retry` — one retry on `ConnectionError`/`Timeout` for VPN blips; the
comment documents that a retried statement may execute twice, which every demo
statement tolerates). `_run_sql` in `reverse_etl_cdf_setup.py` wraps those in a
timed envelope that feeds the cost meter (§9) and `_with_all_chunks` pages the
result. `_rows_as_dicts` flattens a response into plain dicts.

#### 8. The supporting assets and jobs

All factories take the config and return Dagster objects; all names come from it.

- **`build_table_setup_asset`** (`reverse_etl_demo_assets.py`) — validates existing source/state metadata and
  reuses compatible tables without warehouse DDL. It creates missing tables and recreates incompatible
  demo-owned ones; an incompatible external source fails without being dropped. Created sources have the
  properties the whole design rests on: `delta.enableChangeDataFeed`, column
  mapping, deletion vectors off — plus the identity key — and the watermark state
  table. Since 2026-12-13 the source shape is **per sync**: the four UniForm
  sources add UniForm/iceberg compat (StarRocks reads them through
  `databricks_uc`); the delta sync's source stays **plain Delta** (no UniForm) for
  the vended delta-rs engine — and because UC auto-upgrades managed tables on its
  own storage to `catalogManaged` at CREATE (which blocks delta-rs,
  delta-io/delta-rs#4549), the asset drops the feature right after the CREATE and
  polls the Delta log until delta-rs can load the head (the removal publishes
  asynchronously, ~2s measured). For the delta backend the state table is the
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

#### 9. The cost meter — `databricks_cost_meter.py`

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

#### 10. One change, end to end

| Step | Where |
|---|---|
| Demo change (e.g. `UPDATE`) commits → new source version | `reverse_etl_change.py` `make_change` |
| Sync materializes: watermark + `last_schema` read | `precheck_versions` through the configured state backend (PyIceberg + vended credentials in the demo), reused; `_read_state` only as the fail-open fallback |
| CDF rows read since `last_version + 1` | `databricks_sql_reader.table_changes()` for the four SQL-engine syncs; `delta_reader.read_changes()` for the vended delta-rs sync |
| Rows → Debezium envelopes | `_to_debezium_events` |
| Source schema read (pinned to the chunk's top commit); RisingWave columns added | `get_schema(location, version=chunk_to)` (delta-rs, cached per run) or one SQL `information_schema` read per chunk → `reverse_etl_risingwave_setup.add_missing_columns` (once per unchanged schema per run) |
| Avro schemas registered; events produced, delivery verified | `_register_avro_schemas` → `_produce_to_kafka` |
| Watermark + `last_schema` written to the state table | `_write_state` (a PyIceberg append into the sync's UC Iceberg state table with vended credentials — every demo sync; the Delta backend uses delta-rs and Postgres a plain INSERT) |
| RisingWave applies the change (native Debezium + Avro) | RisingWave `reverse_etl_avro_target` |
| Postgres upserts/deletes via the JDBC sink | `reverse_etl_debezium_sink` (created) → connector |
| Health checked every 5 min | `reverse_etl_health.sink_healthy` |

#### 11. Gotchas worth knowing before editing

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
- **UniForm split** (updated 2026-12-13): the four SQL-engine sources stay
  UniForm (Iceberg readers); the delta source is deliberately **plain Delta** —
  its reader is the vended delta-rs engine (0.2.15's `storage_credential: vended`),
  which requires a non-catalogManaged protocol (delta-io/delta-rs#4549), and the
  trade is StarRocks cannot see the source (no Iceberg face) — SR serves the delta
  *target* instead. A Delta-backend state table must keep a delta-rs-compatible protocol
  (deletion vectors and row tracking disabled). The demo instead uses UC Iceberg state:
  setup runs `iceberg_state_ddl()` and drops `catalogManaged`, then PyIceberg reads and
  writes with vended credentials. Before those backends, the constraint was dual-writer
  access, and `scripts/archive/convert_state_tables_plain_delta.py` migrated the first
  tables.

---

## Document 6: `docs/poc/REVERSE_ETL_COMPONENT_GUIDE.md`

**Original source:** `docs/poc/REVERSE_ETL_COMPONENT_GUIDE.md`

### The reverse-ETL component: put your table's changes on Kafka

*Written 2026-10-25, updated 2026-10-26 for the release design
(docs/poc/REVERSE_ETL_RELEASE_DESIGN.md — the naming policy, the env contract and the
component split). Part of the component decoupling
(docs/poc/REVERSE_ETL_COMPONENT_DECOUPLING_PLAN.md); the internals are in
docs/poc/REVERSE_ETL_CODE_WALKTHROUGH.md.*

`ReverseEtlCdfSync` (`orchestration/components/reverse_etl_cdf_sync.py`) is a Dagster component for
one job: read an existing Databricks Delta table's changes and write them to an existing Kafka topic
as Debezium-style events. It builds exactly **one** Dagster asset. It creates nothing — not the
table, not the topic, not the watermark state table, not any target.

This guide is for a team that wants reverse ETL for its own table. The demo's variant
(`ReverseEtlCdfDemo`, orchestration/components/reverse_etl_cdf_demo.py) additionally creates the
source table, the topic, the targets you select (see Targets below), and the reset/make-change
jobs; that is the PoC's business, not the component's.

#### What it does

- **Reads** new, changed and deleted rows since the last run by diffing Delta table versions with
  delta-rs — no Spark, no Databricks compute, no warehouse scans, and the table does not need
  Change Data Feed enabled (docs/poc/REVERSE_ETL_DBU_COST_NOTES.md, sections 4-5). A backlog is
  read in version chunks, so it streams through the driver instead of collecting in memory.
- **Produces** Debezium-style events to the topic — one per row change, keyed by the key column —
  in Kafka Connect JSON (schema embedded in every message) or Confluent Avro (key and value schemas
  registered under `<topic>-key` and `<topic>-value`).
- **Keeps the watermark** and the last-seen schema in the sync's state — one append-only row per
  run that moved. A failed run moves nothing, so the next run replays the same versions — upsert
  your targets by the key column and a replay is safe. The state lives behind a small backend
  interface (`orchestration/assets/reverse_etl_state.py`): Delta is the library fallback,
  while the risingwave-test demo explicitly selects UC Iceberg over vended credentials.
  Postgres and a local DuckDB file are also supported (see The watermark state below).

#### What you provide

| Thing | Notes |
|---|---|
| A Delta table in Unity Catalog | must exist. The component never creates or alters it |
| A key column | identifies a row downstream. One column — see Limits |
| A Kafka topic | must exist before the first sync. The sync checks and fails fast otherwise; it never creates one |
| The watermark state | with the library's fallback `state_backend: delta`: the sync's own UC Delta table `{catalog}.{schema}.reverse_etl_<name>_state` — created once by one Databricks warehouse statement (DDL below), then read and written by delta-rs over ADLS with zero warehouse compute; a registered-but-empty table fails the first sync with the fix in the error. `iceberg` instead uses a UC Iceberg table through PyIceberg with vended credentials (the risingwave-test demo's choice); `postgres` and `duckdb` use the shared Postgres table or a local file |
| A schema registry | only for `encoding: avro` |
| The environment | no Dagster resources — the components declare none. Connections come from env-fed functions (`reverse_etl_connections.py`), read at call time; see **The env contract** below and the full table in that module's docstring |

The delta backend's table — the library fallback. The setup asset runs this as one Databricks warehouse
statement (managed UC tables cannot be created from outside); both TBLPROPERTIES switch off Databricks
defaults that delta-rs can neither read nor write:

```sql
CREATE TABLE IF NOT EXISTS {catalog}.{schema}.reverse_etl_<name>_state (
    sync_name STRING NOT NULL,
    last_commit_version BIGINT NOT NULL,
    last_schema STRING,
    source_fqn STRING,
    label STRING,
    updated_at TIMESTAMP
)
TBLPROPERTIES (
    'delta.enableDeletionVectors' = false,
    'delta.enableRowTracking' = false
)
```

For other deployments, the Postgres backend's shared table:

```sql
CREATE TABLE IF NOT EXISTS reverse_etl_sync_state (
    sync_name TEXT NOT NULL,
    last_commit_version BIGINT NOT NULL,
    last_schema TEXT,
    source_fqn TEXT,
    label TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
)
```

The `source_fqn`/`label` columns are the watermark guard's anchor (release design
step 3): on an empty read the sync checks whether the same source table already has a
watermark under another key — a renamed label must fail loudly, never silently restart.
A pre-guard table is migrated by the next setup run; a standalone sync's precondition
error carries the `ALTER TABLE … ADD COLUMN IF NOT EXISTS` statements.

#### The attributes

Required: `name`, `catalog`, `schema_name`, `source_table`, `key_column`, `state_backend`.

Optional (each has a derivation — see the naming policy in **Releasing to a team**):

| Attribute | Default | Meaning |
|---|---|---|
| `sync_name` | `reverse_etl_<name>` | the watermark key and Debezium envelope prefix — derived; override only to keep a watermark across a rename or fit an existing estate |
| `kafka_topic` | `reverse_etl_<name>_topic` | the topic the sync produces to — derived; override when your platform provisioned a differently named topic (then set `create_topic: false`) |
| `create_topic` | `true` | build the topic asset and the bootstrap job (topic → sync). `false`: the topic is your platform's, and the component builds only the sync |
| `encoding` | `json` | `json` or `avro` |
| `schema_registry_url` | the project's staging registry | where the Avro subjects live |
| `group_name` | `reverse_etl_<name>` | the asset's Dagster group |
| `sync_asset` | `reverse_etl_<name>_to_kafka` | the asset's name |
| `deps` | none | upstream asset keys, so the sync can be ordered after your own pipeline's assets |
| `state_table` | `reverse_etl_<name>_state` (delta/iceberg) / `reverse_etl_sync_state` (postgres) | the state table's name. delta: the sync's own UC Delta table; iceberg: its UC Iceberg table — `state_catalog`/`state_schema` inherit the source's when unset. postgres: the shared table; one per sync is possible, each must exist |
| `state_path` | — | DuckDB backend only: the state file's path, required |

#### The watermark state

All four backends keep the same thing — one append-only row per run that moved the
watermark, freshest row wins, a failed run writes nothing — so replay semantics
are identical; only the storage differs.

- **`delta`** (library fallback): the sync's own UC
  Delta table `{catalog}.{schema}.reverse_etl_<name>_state` (override `state_table`,
  `state_catalog`, `state_schema`). Setup creates it with one Databricks warehouse
  statement — the sync's own path never touches compute: delta-rs resolves the UC
  name to ADLS and reads and writes the table directly, no Spark, no warehouse
  scans. The two default-on table features are disabled (DDL under What you
  provide) because delta-rs cannot read or write them; every run checks the table
  before it starts.
- **`iceberg`** (the risingwave-test demo's explicit selection for all five syncs): a UC
  Iceberg table at the same per-sync name. PyIceberg reads and writes it through the UC
  Iceberg REST catalog with short-lived vended credentials, so no direct storage identity
  is presented. Setup creates it with warehouse statements and drops `catalogManaged` to
  permit external writes.
- **`postgres`**: the shared table `reverse_etl_sync_state`, keyed by
  `sync_name`, DDL under What you provide. Set `state_table` to give a sync its
  own table.
- **`duckdb`**: a local DuckDB file at `state_path`, table `reverse_etl_sync_state`,
  created on first run. Needs no `postgres` resource — a sync that only produces
  to Kafka then runs without any Postgres at all.

Caveats: DuckDB allows **one writer** — never point two syncs at one file, and
keep external readers (DBeaver) read-only or short-lived. And `state_path` is a
container path: under the Dagster containers it must land on a writable,
persistent mount (the demo mounts `./sync_state` to `/workspace/sync_state`;
`./data` is read-only and `dagster_storage` is not host-visible).

`name` derives the default Dagster object names as `reverse_etl_<name>_<...>` (overridable
per name). `sync_name` is explicit and is the watermark key — the one name a replay silently
depends on; changing it for an existing sync restarts that sync from the beginning.

#### Example

`orchestration/defs/company_changes/defs.yaml`:

```yaml
type: orchestration.components.reverse_etl_cdf_sync.ReverseEtlCdfSync
attributes:
  name: company_changes
  catalog: de_dev
  schema_name: my_schema
  source_table: dim_company
  key_column: company_id
  state_backend: delta             # the library fallback; the risingwave-test demo selects iceberg
  kafka_topic: company_changes_cdc   # a topic your platform owns: override + create_topic: false
  create_topic: false
```

With the default `create_topic: true` the component builds three things: the sync asset
(`reverse_etl_company_changes_to_kafka`), the topic asset (`reverse_etl_<name>_topic_setup`,
creating the topic with `cleanup.policy=compact` — a Debezium-style change topic wants
compaction so retention cannot drop events a lagging consumer has not read), and a small
bootstrap job running topic → sync. The component adds no schedule and no sensor — attach
your own to the job (or select the assets in one of yours).

#### Targets (the demo's variant)

The demo sync's `targets` attribute selects which target assets get built — the targets are
**consumers of the sync's topic**; the sync itself writes nothing but the topic and its watermark.

| Target | What gets built |
|---|---|
| `risingwave` (default) | the RisingWave target table, kept ahead of the messages by the demo hooks |
| `postgres` (default) | the Debezium JDBC sink into Postgres, plus the sink health check, its job and schedule |
| `duckdb` | a mirror asset draining the topic into a local DuckDB file at `duckdb_target_path` (required with this target) |

The DuckDB mirror is the topic's latest event per key: `c`/`u`/`r` upsert the `after` payload, a
`d` tombstone removes the key. It is stateless — every run re-reads the whole topic (demo
volumes) and rebuilds the mirror, draining against the broker's watermarks. The table is named
after the topic, its columns are the union of the fields the events carried (a field no event has
seen yet is added when one arrives), all `VARCHAR` — a JSON event carries no types. Like the
DuckDB state backend it allows one writer: one mirror per file, external readers read-only.

#### The seam (how the two sides meet)

The demo YAML splits at the sync/targets seam (decoupling plan section 13, option C): the `sync:`
block is the sync's own configuration, the `targets:` block the downstream's, and the top level
keeps what spans both sides — the `name` label the Dagster object names derive from, their
overrides, and the reset.

```yaml
type: orchestration.components.reverse_etl_cdf_demo.ReverseEtlCdfDemo
attributes:
  name: company
  sync:                       # promotes verbatim into a team's ReverseEtlCdfSync YAML
    sync_name: reverse_etl_company
    source_table: reverse_etl_company_source
    state_table: reverse_etl_company_state
    state_schema: sr_poc_vented_test2
    state_backend: iceberg
    read_engine: databricks_sql
    kafka_topic: reverse_etl_company_topic
    catalog: de_dev
    schema_name: sr_poc_vented_test2
    key_column: Company_ID
    encoding: json
    propagate_drops: false
  targets:
    connector_name: reverse_etl_company_sink
    postgres_table: reverse_etl_company_target
    risingwave_table: reverse_etl_company_target
```

The seam is the message contract and nothing else: the targets see the topic, the encoding, the
key column and the envelope name — never the source table (a target cannot know where the events
came from; the RisingWave table's one schema read is an explicit composition argument, not a
config field). For your own pipeline the same rule applies: your `ReverseEtlCdfSync` YAML is the
`sync:` block verbatim, and your targets are your own assets consuming the topic — declare them
downstream of the sync asset by its name and decode per the contract above.

#### What it does not do

- Create or alter any table, topic, connector, or anything else in Databricks, Kafka or Postgres —
  with one exception: the optional topic asset creates the change topic itself (compacted), and
  only when you did not set `create_topic: false`.
- Write to any database other than its own state row.
- Add schedules, checks or sensors beyond the bootstrap job — bring your own automation.
- Care for targets. Adding a missing column to a target before its first message, or propagating
  drops and renames, is target-side work the demo does in hooks around the sync's two extension
  points (one per event-bearing chunk before producing, one after the final flush and before the
  watermark). If your targets need that, either manage the target schema upstream of the topic, or
  follow the hooks pattern: `orchestration/assets/reverse_etl_demo_hooks.py`, with the ordering
  contract pinned by `tests/sync_asset/test_sync_hooks.py`.

#### Releasing to a team

The release design (docs/poc/REVERSE_ETL_RELEASE_DESIGN.md) splits the component family so a
team adopts it with **zero Python files**: drop YAMLs into your `src/<team>/defs/` folders and
SRE provisions the environment. The components declare no Dagster resources — one defs.yaml
deploys to staging and production unchanged, and the environment is the only layer that
differs (Vault → External Secrets Operator → `container_context.<env>.yaml`).

**The naming policy: who mints the name.** Typed are the names of things that exist
independently of the component — the label `name`, `catalog`, `schema_name`, `source_table`,
`key_column`, `state_backend`, a topic your platform provisioned, the DuckDB mirror's file
path; we cannot know these, so typing them is the contract. Derived are the names the
component mints — everything `reverse_etl_<name>[_<role>]`: `sync_name`, `kafka_topic` (when
the component creates the topic), `connector_name`, `postgres_table`, `risingwave_table`,
the envelope schema name, and all Dagster object names. Every derived field keeps an
explicit override for migrations, but a hand-typed minted name is how typos mint accidental
identities — derivation makes the family consistent by construction. Two instances must not
share a `name`.

**The minimal YAMLs.** The sync types six facts and nothing else:

```yaml
type: orchestration.components.reverse_etl_cdf_sync.ReverseEtlCdfSync
attributes:
  name: company
  catalog: de_dev
  schema_name: their_schema
  source_table: dim_company        # must already exist; never created by the component
  key_column: Company_ID           # required, no default outside the demo
  state_backend: delta             # or iceberg, postgres or duckdb — the library fallback is delta
                                   # (the risingwave-test demo explicitly selects iceberg)
```

Each target is its own component, so a team takes only what it wants — the presence of a
YAML *is* the target selection:

```yaml
# RisingWave: the only target allowed source_fqn (its CREATE reads the source's schema once)
type: orchestration.components.reverse_etl_targets.ReverseEtlRisingwaveTarget
attributes:
  name: company
  source_fqn: de_dev.their_schema.dim_company
  key_column: Company_ID

# Postgres: the Debezium JDBC sink plus the sink health check, its job and its schedule
type: orchestration.components.reverse_etl_targets.ReverseEtlPostgresTarget
attributes:
  name: company
  key_column: Company_ID

# DuckDB: the stateless local mirror (dev volumes — see the ceiling below)
type: orchestration.components.reverse_etl_targets.ReverseEtlDuckdbTarget
attributes:
  name: company
  key_column: Company_ID
  duckdb_target_path: /workspace/company_mirror.duckdb
```

`deps: [...]` on any of them is optional ordering — a target YAML whose `deps` name the
sync's `reverse_etl_<name>_topic_setup` asset loads as-is (a dangling dep loads too; ordering
is your declaration, pinned by tests/components/compat/test_defs_folder_load.py).

**The wire contract.** Values that must agree across files, and how agreement is
guaranteed: matched by construction (both sides derive from the same `name`) are `sync_name`,
`kafka_topic` and the envelope schema name (the same formula over `sync_name` + the last two
components of `source_fqn` — the Avro registration byte-matches by arithmetic, not
discipline). `key_column` must agree and is typed on each side. `kafka_topic`, `encoding`
and `schema_registry_url` agree by derivation too — override on one side only if you
override on both. One-sided: `source_fqn` (RisingWave only); the postgres and duckdb targets
carry no source knowledge at all.

**The env contract.** No project binds resources, so nothing conflicts on merge and nothing
waits to be learned. Connections resolve through env-fed functions
(`orchestration/assets/reverse_etl_connections.py`), each reading `os.environ` **at call
time** — never import time. The essentials: the `postgres` state backend needs `POSTGRES_HOST`
(**required, no default** — `host.docker.internal` does not resolve on the macOS host, so one
value cannot serve both the containers and the host), `POSTGRES_PORT`/`_DB`/`_USER`/
`_PASSWORD` (the delta backend's state needs none of these — it is Delta on ADLS); the sync's
Databricks reads use the service principal trio
(`DATABRICKS_AZURE_TENANT_ID`/`_CLIENT_ID`/`_CLIENT_SECRET` — service principal, never a SAS
token); the connector assembly needs `KAFKA_OUTPUT_BOOTSTRAP` (required) with optional
`KAFKA_OUTPUT_SASL_*`; the connector's JDBC coordinates come from `HOST_POSTGRES_URL` +
`POSTGRES_USER`, and the password stays the literal `${env:POSTGRES_PASSWORD}` — resolved by
the Connect worker, never passing through Dagster. The full table is the module docstring.

**No environment-specific value in a component YAML.** One defs.yaml deploys to staging and
production; a filled-in URL would make a branch deploy write to production's database. The
YAML's silence is the contract: names and decisions in files, values in the environment.
Everything env-adjacent that is *not* a credential stays in YAML or config — the registry
URL is a config field (default: this project's staging registry), the DuckDB path is typed,
topic names are derived.

**The `$schema` header.** dg generates a `$schema:` line per defs.yaml from the component
definitions (pre-commit regenerates it); commit it — it is what gives YAML autocomplete and
load-time validation of unknown fields. The `type:` strings above are this repo's; in the
destination library they read `kaizen_dagster_reverse_etl.components.…` (see
docs/poc/REVERSE_ETL_LIBRARY_README.md).

**The DuckDB mirror's ceiling.** It re-reads the whole topic every run — O(events ever), no
committed offsets, stateless by design (rename-safe, replay-safe). Point it at PoC-volume
topics, not a high-rate production topic; the postgres target is the production path.

#### Limits

- **One key column.** The sync code carries a list, but the component exposes one.
- **No schedule or sensor built in.** The bootstrap job and (optionally) the topic asset; bring
  your own automation beyond that.
- **The `reverse_etl_` prefix** rides along in every minted name, so in the watermark key and
  the Debezium envelope prefix.
- **Two instances must not share a `name`** — their derived names would collide.

---

## Document 7: `docs/poc/REVERSE_ETL_EXISTING_TABLE.md`

**Original source:** `docs/poc/REVERSE_ETL_EXISTING_TABLE.md`

### Reverse ETL from an existing Delta table in Databricks

The demo syncs all create their own source tables (the setup asset's `CREATE IF
NOT EXISTS`). Pointing the same pipeline at a table that already exists changes
only the definition and the first run — the sync machinery is identical. This
note records the steps and the traps. Written 2026-10-20.

#### 1. Verify the table meets the reader's requirements

- **Change Data Feed is NOT needed** — that is the whole design: the delta-rs
  reader reconstructs changes from version diffs (append fast path,
  rewritten-file-pair diff, full-snapshot fallback; see
  [REVERSE_ETL_CODE_WALKTHROUGH.md](REVERSE_ETL_CODE_WALKTHROUGH.md) §6 and
  [REVERSE_ETL_SPARK_FREE_FINDINGS.md](REVERSE_ETL_SPARK_FREE_FINDINGS.md) §6).
- **Deletion vectors are supported — one constraint.** The reader is DV-aware
  (2026-10-20): it reads each commit's real actions from the JSON log, filters
  every touched file's rows through its deletion-vector keep-mask (delta-rs
  decodes the payloads), tracks the masks per version so pre-images stay
  correct, and injects partition columns from the add actions' typed partition
  values — so **partitioned DV tables read fine too**. The one constraint: the
  sync needs the **Azure filesystem** for raw reads (delta-rs's own scan
  refuses DV tables outright, so there is no fallback); a no-Azure DV source
  is refused with a clear message. A DV-only commit re-adds the SAME data
  file, which path comparison cannot see — hence the commit-JSON reading.
- **UniForm is irrelevant** — the sync is UniForm-agnostic end to end (the
  `delta` sync exists to prove exactly that).
- **Column mapping** — only needed if you want drop/rename propagation. Without
  it, keep `propagate_drops: false`; column adds still flow.
- **Pick the key.** The reader diffs keyed on one column; choose the table's
  real primary key (unique, non-null) — the component's `id` default is the
  demo's natural key, and the retired `rid` never existed on real tables.
- **Storage access.** The service principal needs direct read on the table's
  ADLS location (the same mechanism the demo syncs already use — no warehouse,
  no DBUs).

##### The checks, as SQL (run in a Databricks SQL editor)

```sql
-- Table properties: what to look for —
--   * deletion vectors: 'delta.deletionVectors.deletionVectorsEnabled' or
--     'delta.enableDeletionVectors' — the sync reads DV tables (unpartitioned
--     + Azure filesystem), so DVs are fine to keep; what matters is knowing
--     whether they are on
--   * 'delta.columnMapping.mode' = 'name' present only if you want drop/rename
--     propagation
--   * Change Data Feed is irrelevant: the reader does not use it
SHOW TBLPROPERTIES de_dev.my_schema.customers_raw;

-- Protocol versions, layout and partition columns at a glance
DESCRIBE DETAIL de_dev.my_schema.customers_raw;
```

The reader detects DVs from the table's Delta *protocol* features and fails
loudly when a DV source falls outside what it can read (no Azure filesystem
for raw reads) — the SQL checks above just predict that.

```sql
-- The key must be unique and non-null: the reader diffs rows keyed on it
SELECT COUNT(*)                          AS total_rows,
       COUNT(DISTINCT customer_id)       AS distinct_keys,
       COUNT(*) - COUNT(customer_id)     AS null_keys
FROM de_dev.my_schema.customers_raw;
```

```sql
-- Find the table's storage location, then make sure the service principal
-- can read it (this is what the sync's delta-rs reads go through)
DESCRIBE EXTENDED de_dev.my_schema.customers_raw;
GRANT READ FILES ON EXTERNAL LOCATION `<location-url>` TO `<service-principal>`;
```

##### Remediation SQL (only if a check fails)

```sql
-- Want drop/rename propagation on a table without column mapping?
-- Metadata-only, but it bumps the protocol: pre-DBR-12 readers stop working.
ALTER TABLE de_dev.my_schema.customers_raw SET TBLPROPERTIES (
  'delta.columnMapping.mode' = 'name',
  'delta.minReaderVersion'   = '2',
  'delta.minWriterVersion'   = '5'
);

-- Optional, only if another engine (e.g. StarRocks) must read the table
-- through UniForm's Iceberg metadata — the sync itself does not care:
ALTER TABLE de_dev.my_schema.customers_raw
  SET TBLPROPERTIES ('delta.universalFormat.enabledFormats' = 'iceberg');
```

##### The deletion-vectors trade-off

DVs are Databricks' default row-level delete mechanism: DELETE/UPDATE/MERGE
record compact per-file bitmaps of dead rows instead of rewriting the affected
Parquet files, and reads filter them out. Since 2026-10-20 the sync reads DV
tables wherever it can read at all (the Azure filesystem is available), so
**you can keep DVs** — the decision is about the table's own DML workload, not
about the sync anymore.

- **Keep DVs** when the table sees real point-DML (frequent DELETE/UPDATE/
  MERGE): that is what they are for, and the sync no longer stands in the way
  — partitioned and unpartitioned alike.
- **Disable DVs** (`'delta.enableDeletionVectors' = 'false'`) when the table is
  append-mostly and you value the simplest protocol: without DVs, updates
  already rewrite whole files anyway, so nothing of value is lost. What
  disabling costs on a DML-heavy table: every DELETE/UPDATE/MERGE reverts to
  rewriting each affected file in full (slower DML, more write I/O, more
  OPTIMIZE work afterward), plus a one-time `REORG TABLE … APPLY (PURGE)` burst
  that rewrites files still carrying DVs (proportional to DV-carrying files,
  not table size).
- **The protocol note, for completeness**: a table that has ever had DVs
  enabled carries the feature in its Delta protocol permanently (verified live
  2026-10-20 — disabling + PURGE does not remove it). That no longer blocks
  the sync, but it does keep pre-feature readers locked out; disabling cannot
  undo it, and re-enabling later is just the property again.

Historical note: before 2026-10-20 the reader refused DV tables outright, and
a once-enabled table could only serve the sync after a one-time rewrite into a
fresh DV-free table. The DV-aware reader removed that wall entirely — first
for unpartitioned sources, then (same day) for partitioned ones, once the raw
reads learned to inject partition columns from the add actions.

#### 2. Define the sync (one YAML)

```yaml
# orchestration/defs/reverse_etl_customers/defs.yaml
type: orchestration.components.reverse_etl_cdf_sync.ReverseEtlCdfSync

attributes:
  name: customers            # label — all object names derive from it
  catalog: de_dev
  schema_name: my_schema     # the existing table's schema
  source_table: customers_raw   # OVERRIDE: point at the existing table (bare name)
  key_column: customer_id       # the table's real PK
  encoding: avro                # or json
  propagate_drops: false        # true only if the source has column mapping
  sink_tasks_max: 4             # raise for the initial backfill
  # NO seed_statements — leave unset for a real table (component docstring)
  # NO source_columns — optional; unset means "existing table": the setup asset
  # only checks it exists (and fails if it does not) instead of creating it, and the
  # sync gets no make_change asset or job (that helper needs source_columns and an `id` key)
```

`source_table` is a bare table name within `catalog.schema` (the config builds
`catalog.schema.source_table`). Optional overrides if the derived names clash:
`kafka_topic`, `postgres_table`, `risingwave_table`, `connector_name`,
`group_name`.

#### 3. Restart Dagster and run the setup job

`docker compose restart dagster-webserver dagster-daemon` (the code server must
reload definitions), then run `reverse_etl_customers_setup_job`. It creates
everything *around* the table:

- the watermark state table (`reverse_etl_customers_state`, deliberately plain
  Delta — no column mapping, DVs off, RowTracking off, so delta-rs can read and
  write it directly with no warehouse compute) — note it lands in the same
  `catalog.schema` as the source, clearly namespaced;
- the Kafka topic, the RisingWave target, and the Debezium JDBC sink connector;
- the registry subjects, when `encoding: avro`.

The source creation is `IF NOT EXISTS` — the existing table is untouched and
its properties are not altered.

The state table the job creates (exactly what to expect in your schema):

```sql
CREATE TABLE IF NOT EXISTS de_dev.my_schema.reverse_etl_customers_state (
    sync_name STRING NOT NULL,
    last_commit_version BIGINT NOT NULL,
    last_schema STRING,
    source_fqn STRING,
    label STRING,
    updated_at TIMESTAMP
)
TBLPROPERTIES (
    'delta.enableDeletionVectors' = false,
    'delta.enableRowTracking' = false
)
```

It is deliberately plain Delta, with both Databricks default-on table features
disabled: delta-rs (the sync's reader and writer) can neither read a table whose
protocol carries the deletionVectors reader feature nor write one carrying
RowTracking — and an empty state table needs neither. The setup runs the DDL as
one warehouse statement (managed UC tables cannot be created through the UC REST
API from outside Databricks); after that delta-rs reads and writes the table
directly over ADLS — zero Databricks compute, no Spark, no warehouse scans.
Verify after the job:

```sql
SHOW TABLES IN de_dev.my_schema LIKE 'reverse_etl_customers*';
```

#### 4. First sync = initial backfill

The watermark starts at 0, so the first sync walks the table's history and
emits its current state as a stream of `c` events — Postgres and RisingWave
fill up through Kafka. This is the documented O(history) first sync, a one-off;
`REVERSE_ETL_CDF_CHUNK_VERSIONS` chunks it and the per-chunk heartbeats show
progress in the run metadata. With `sink_tasks_max` raised, the JDBC sink keeps
up with the load.

Watching it from Databricks — the watermark, and the source's current version.
After a completed sync, `last_commit_version` equals the source's max version:

```sql
-- The watermark (append-only table; take the freshest row for the sync)
SELECT sync_name, last_commit_version
FROM de_dev.my_schema.reverse_etl_customers_state
WHERE sync_name = 'customers'
ORDER BY last_commit_version DESC
LIMIT 1;

-- The source's current version (top of the commit history)
DESCRIBE HISTORY de_dev.my_schema.customers_raw LIMIT 5;
```

For reference, the append the sync itself makes at the end of every run — a
delta-rs write over ADLS, no warehouse statement involved (append-only; readers
take the freshest row per `sync_name`); the SQL equivalent, should you want to
inspect or hand-write a row:

```sql
INSERT INTO de_dev.my_schema.reverse_etl_customers_state
VALUES ('customers', <new_version>, '<last_schema-json>', '<source_fqn>', 'customers', current_timestamp());
```

#### 5. Schedule it

The same pattern as the demo's recurring job
([REVERSE_ETL_DBU_COST_NOTES.md](REVERSE_ETL_DBU_COST_NOTES.md) §6): a
scheduled Dagster run of the sync job. Every subsequent sync reads only the
commits since the watermark — change-proportional, warehouse-free, zero DBUs.

The periodic health check is the same pair of queries from §4: the state
table's `last_commit_version` tracks the source's top `DESCRIBE HISTORY`
version, and `last_schema` reflects the source's current columns (that is the
drop-propagation evidence). If the watermark stalls while `DESCRIBE HISTORY`
grows, the sync runs are failing — check Dagster before Databricks.

#### 6. The catalogManaged case (2026-12-13)

An existing table can carry Delta's `catalogManaged` protocol feature — UC
auto-stamps it on managed tables at CREATE, and it is what makes delta-rs
refuse the table outright: the kernel demands the catalog's max version, which
the deltalake binding does not expose (delta-io/delta-rs#4549). The refusal
applies to **every version whose metadata carries the feature**, so it is not
just a head-of-log problem. Three ways in, by how much you may touch the
table:

**You cannot alter the table** — run the sync with `read_engine:
databricks_sql`. The warehouse reads `table_changes()` happily on
catalogManaged tables; the cost is ~2–8s of warehouse per sync and everything
else in this note is unchanged.

**You may alter it once** — the zero-DBU route, in four steps. The trick is
the watermark is engine-agnostic: both engines version off the same Delta
commits and resume at `last_version + 1` either way, so the SQL engine can
seed the watermark past the history delta-rs cannot read.

1. Drop the feature once (needs table ownership/MANAGE):
   `ALTER TABLE <fqn> DROP FEATURE catalogManaged;` — verified live; the
   removal reaches the Delta log asynchronously (~2s), and every version below
   the drop commit becomes **permanently unreadable** to delta-rs.
2. Define the sync with `read_engine: databricks_sql` (leave
   `storage_credential` unset — it pairs with `delta_rss` only) and run the
   setup job. The first sync reads the **current snapshot as inserts**: every
   row lands on the targets and the watermark is written at the head version.
   For event-level history instead of current state, set
   `REVERSE_ETL_BACKFILL_FROM_VERSION=<first version>` for that one run —
   subject to `table_changes()`'s 7-day retention.
3. Flip the engine: `read_engine: delta_rss` +
   `storage_credential: vended`, reload the definitions, run the sync again.
   It resumes at `watermark + 1` — zero DBUs from here on, no storage
   identity anywhere.
4. Keep `sync_name` and the state backend identical across the flip; the
   watermark is the only thing that carries over, and it is enough.

The order matters: the SQL backfill must precede the first vended sync. A
vended first run on a freshly-dropped table would baseline at the drop
version with an empty mirror — correct but lossier. With the watermark seeded
past the floor, the kernel never touches a version it would refuse.

Two watch-items: UC could re-stamp the feature on a future platform upgrade
(the fix is the same one ALTER), and if other engines read the table through
UniForm's Iceberg REST face, verify that face still serves reads after the
drop — reads were never the gated side, but a live consumer deserves a test.

**You may recreate the table** — the demo's own lifecycle: create it plain
(CDF + column mapping, no UniForm), let UC auto-upgrade it to catalogManaged,
drop the feature right after the CREATE, and poll the log until delta-rs
loads the head (~2s publication). Version 0 is clean, so the first sync
backfills the **full history** from the beginning — the strongest variant,
and what the delta sync's setup asset does since 2026-12-13.

#### A worked example, from zero (defaults only)

A complete runbook: create a realistic table with pure Databricks defaults —
no special properties — define the sync, and walk every Dagster action end to
end. Every command is copy-pasteable; the only file edit is the YAML in Step 2.

##### Step 1 — Create and seed the table (Databricks SQL editor)

```sql
CREATE TABLE de_dev.sr_poc_external.reverse_etl_demo_source (
    id BIGINT NOT NULL,
    description STRING,
    total DOUBLE,
    updated_at TIMESTAMP
)
USING DELTA;

INSERT INTO de_dev.sr_poc_external.reverse_etl_demo_source VALUES
(1, 'first',  9.5,  current_timestamp()),
(2, 'second', 20.0, current_timestamp()),
(3, 'third',  7.25, current_timestamp());
```

No `TBLPROPERTIES`, no opt-outs. The runtime defaults give this table deletion
vectors (enabled), a writer-v7 protocol (`deletionVectors`, `rowTracking`,
`domainMetadata`) and no Change Data Feed — and the sync reads it exactly as
is: the DV-aware reader applies the keep-masks, and CDF is never used. Naming
the table `reverse_etl_demo_source` means everything derives from the sync's
`name` — no `source_table` override — and the reset job's allowlist covers it.
Seeding before the setup job means the setup's own sync backfills these rows,
and both targets populate in that one run.

##### Step 2 — Define the sync (the full YAML file)

Create `orchestration/defs/reverse_etl_demo/defs.yaml` with exactly this
content:

```yaml
# The from-zero demo sync (docs/poc/REVERSE_ETL_EXISTING_TABLE.md): one
# Databricks Delta table synced to Kafka, then to Postgres and RisingWave.
# The source table is created and seeded by hand with default table
# properties (Step 1); the setup job creates everything else.
type: orchestration.components.reverse_etl_cdf_sync.ReverseEtlCdfSync

attributes:
  name: demo
  catalog: de_dev
  schema_name: sr_poc_external
  source_columns:
    - "id BIGINT NOT NULL"
    - "description STRING"
    - "total DOUBLE"
    - "updated_at TIMESTAMP"
  encoding: avro
  propagate_drops: false
```

That is the whole file: every other name (`reverse_etl_demo_source` / `_state`
/ `_topic` / `_target` / `_sink`, the setup/reset/make-change jobs) derives
from `name`, and `source_columns` is ignored while the table already exists.
`encoding: avro` puts the messages in the Confluent wire format with the
schemas in the staging registry (`reverse_etl_demo_topic-key` / `-value`
subjects); `json` embeds the schema in every message instead.

##### Step 3 — Load the definitions (restart Dagster)

```bash
docker compose restart dagster-webserver dagster-daemon
```

Wait until `localhost:3000` responds again (~30s), then confirm the new
definitions are there: Assets shows the `reverse_etl_demo_*` assets and Jobs
shows `reverse_etl_demo_setup_job` / `_reset_job`. A restart is needed
whenever definitions change; the code server picks the files up on reload.

##### Step 4 — Run the setup job (Dagster UI)

Jobs → `reverse_etl_demo_setup_job` → **Launch run**. In order, it:

1. creates the watermark state table `reverse_etl_demo_state` (plain Delta —
   DDL in "The state table" section below);
2. creates the Kafka topic `reverse_etl_demo_topic` and registers the
   `reverse_etl_demo_topic-key` / `-value` Avro subjects in the staging
   registry;
3. runs the **first sync** — a backfill emitting the three seeded rows as
   insert events to the topic;
4. creates the RisingWave target `reverse_etl_demo_target` and the Debezium
   JDBC sink connector, which consume the topic from the beginning — so the
   backfilled events land in both targets automatically.

##### Step 5 — Verify the first sync

```bash
psql -h localhost -U postgres -d postgres -c \
  "SELECT * FROM reverse_etl_demo_target ORDER BY id;"
psql -h localhost -p 4566 -U root -d dev -c \
  "SELECT * FROM reverse_etl_demo_target ORDER BY id;"
curl -s localhost:4002/api/check/demo/postgres
```

Three rows each. The setup run's metadata shows the backfill (3 insert
events) and ~0 warehouse seconds — delta-rs reads storage directly, and the
watermark move is a delta-rs append too: a sync touches no warehouse compute at
all (beyond the setup's one-time state-table DDL statement).

##### Step 6 — Make changes and sync incrementally

In Databricks, change some rows:

```sql
UPDATE de_dev.sr_poc_external.reverse_etl_demo_source
SET description = 'second (updated)', updated_at = current_timestamp() WHERE id = 2;
DELETE FROM de_dev.sr_poc_external.reverse_etl_demo_source WHERE id = 3;
INSERT INTO de_dev.sr_poc_external.reverse_etl_demo_source
VALUES (4, 'fourth', 12.0, current_timestamp());
```

Then sync: Assets → search `reverse_etl_demo_to_kafka` → select it →
**Materialize selected** → Launch run. Expect one run to emit: one
`update_preimage` + one `update_postimage` (paired into a single Debezium
update), one `delete` carrying the full preimage, one `insert`. With DVs
enabled, the UPDATE and DELETE create real deletion vectors and the sync's
DV-aware path applies the masks — exactly as on a production table. (The
repo's `reverse_etl_demo_make_change` asset drives the same demo changes with
run config; the SQL above is the by-hand equivalent.)

##### Step 7 — Schedule recurring syncs

Quickest: Dagster UI → Automation → the `reverse_etl_demo_to_kafka` asset →
add a cron automation condition (e.g. daily). In code: add a schedule next to
the other definitions (the demo's sink-health schedule in
`reverse_etl_defs.py` shows the pattern).

##### Step 8 — Watch the watermark (Databricks SQL)

```sql
SELECT sync_name, last_commit_version
FROM de_dev.sr_poc_external.reverse_etl_demo_state
WHERE sync_name = 'demo'
ORDER BY last_commit_version DESC
LIMIT 1;
```

After every completed sync, `last_commit_version` equals the source's top
`DESCRIBE HISTORY` version, and `last_schema` carries the source's current
columns (the drop-propagation evidence). If the watermark stalls while
`DESCRIBE HISTORY` grows, the sync runs are failing — check Dagster before
Databricks.

##### Step 9 — Reset (start over)

Run `reverse_etl_demo_rebuild_job` (or materialize `reverse_etl_demo_reset_all`
for teardown only). Reset clears this sync's watermark, the Kafka topic and
registry subjects, the connector and both target tables — allowed because every
name matches the `reverse_etl_` prefix allowlist. The source and state tables
**stay** for setup's compatibility validation. This existing-table sync has no
`source_columns` and no seed asset, so its external source is never dropped or
truncated; setup/rebuild force-snapshots its current rows after the reset.

#### Safety notes

- **The reset guard refuses to run for this sync.** `_assert_reset_allowed`
  requires every name it checks (including `source_table`) to start with the
  config's `reset_name_prefixes` (default `reverse_etl_`) and to live in
  `reset_schema`. A real table's name fails that check → `RuntimeError`, by
  design. Never widen the allowlist to include a real table.
- **Backfill volume** — every existing row flows through Kafka once; size topic
  retention, message size limits, and sink batching accordingly.
- **Schema changes** — column adds propagate automatically (the targets alter,
  and with Avro the registry gets a new schema version *before* the alter).
  Drops/renames propagate only if the source has column mapping on and
  `propagate_drops: true`.
- **Do not run two syncs against the same source table** — each sync owns its
  watermark; two syncs on one table would both emit the same changes to their
  own topics (which may be what you want for two independent targets, but it
  doubles the reads).

#### The state table

`reverse_etl_<name>_state` is the sync's only Databricks-side bookkeeping:
`sync_name`, `last_commit_version` (the watermark), and `last_schema` (JSON of
the source's columns with their `delta.columnMapping.id`s — the evidence the
drop-propagation pass diffs against), plus `source_fqn` and `label` (the rename
guard's stable anchor: both `sync_name` and `label` move on a rename, the source
does not) and `updated_at`.

- **Write pattern: append-only.** One delta-rs append per sync run, written
  straight to the table's ADLS location — no Databricks compute, no Spark, no
  warehouse scans; readers take the freshest row per `sync_name`
  (`max(last_commit_version)` wins). History accumulates harmlessly — one row
  per run, a few hundred rows a year on a daily schedule.
- **Why the table must stay plain Delta.** delta-rs cannot read a table whose
  protocol carries the deletionVectors reader feature or write one carrying
  RowTracking — so the DDL disables both Databricks defaults (an empty state
  table needs neither). The setup's one DDL statement is the table's only
  warehouse touch, and the table must never be `CREATE OR REPLACE`d (that would
  inherit the source's bumped protocol).
- **The watermark key is `sync_name`.** Change a sync's `name`/`sync_name` and
  its state rows stop matching: the next sync finds no watermark and starts
  from 0 — a full backfill.

##### The drop+recreate trap

If the **source** table is dropped and recreated while the state table
survives, the recreated table's version numbering restarts at 0 — below the
watermark. Every sync then reads 0 changes, and because the freshest state row
wins, the low fallback watermark the empty run writes never beats the stale
high row. **The sync stalls silently until the new source accumulates more
versions than the old watermark ever reached, and versions below it are never
synced.**

Reset clears the watermark but never drops Databricks source/state tables. Setup reuses
compatible tables and recreates only an incompatible **demo-owned** table; an external
source fails validation untouched. Recreating a demo-owned table requires `MANAGE`
([REVERSE_ETL_VIEW_COPY.md](REVERSE_ETL_VIEW_COPY.md)). This example's state lives in its
own UC Delta table, written by delta-rs. The five main risingwave-test demo syncs instead
select `state_backend: iceberg`: one `reverse_etl_<label>_state` UC Iceberg table per sync,
read and written by pyiceberg over vended credentials. The `DELETE` below is the current
manual-clear form. The library's Postgres backend (`reverse_etl_sync_state`) remains for
other deployments — there the equivalent is
`DELETE FROM reverse_etl_sync_state WHERE sync_name = '<sync_name>'`.

Re-baseline manually by clearing the state (the next ordinary sync then backfills from v0 —
safe, the targets upsert by key). Setup/rebuild instead forces a current-version snapshot:

```sql
DELETE FROM de_dev.my_schema.reverse_etl_customers_state
WHERE sync_name = 'customers';
-- a warehouse DELETE in a Databricks SQL editor (delta-rs clears it too);
-- or drop the table entirely — the setup job recreates it
```

Related: a manual drop+recreate also moves a managed table to fresh storage,
while the sync caches storage locations for 10 minutes — a stale entry points
at the *old* table's files. The reset job clears the cache deliberately; after
a *manual* drop+recreate, either wait out the TTL or delete
`$DAGSTER_HOME/dagster_storage/reverse_etl_control_plane_cache.json` before
syncing.

#### See also

- [REVERSE_ETL_CODE_WALKTHROUGH.md](REVERSE_ETL_CODE_WALKTHROUGH.md) — the
  sync's read paths, schema flow, and setup/reset assets.
- [REVERSE_ETL_SPARK_FREE_FINDINGS.md](REVERSE_ETL_SPARK_FREE_FINDINGS.md) —
  why no CDF/Spark, the reader's scaling behavior (§6).
- [REVERSE_ETL_DBU_COST_NOTES.md](REVERSE_ETL_DBU_COST_NOTES.md) — measured
  costs, the recurring-job audit (§6).
- [REVERSE_ETL_LIVE_DEMO.md](REVERSE_ETL_LIVE_DEMO.md) — operating the demo
  chain these steps reuse.

---

## Document 8: `docs/poc/REVERSE_ETL_SQL_READER_DESIGN.md`

**Original source:** `docs/poc/REVERSE_ETL_SQL_READER_DESIGN.md`

---
title: Reverse-ETL SQL reader — design for the post-RBAC world (option b)
description: Replacing the delta-rs CDF reader with Statement Execution (`table_changes`) so the syncs need no direct storage access — verified primitives, reader design, cost, testability, rollout
ms.date: 2026-12-11
ms.topic: how-to
status: implemented (library 0.2.3, demo flipped, verified end to end)
---

### Reverse-ETL SQL reader — design for the post-RBAC world (option b)

Infra's position (APR-351, comment 22436461): the SP's direct RBAC on `sr-poc-cont1` will be
removed after the PoC and will never exist in production. Everything the sync does must go
through UC permissions + vended credentials or Databricks compute. The watermark state already
moved ([library 0.1.6](../) — Iceberg + pyiceberg over vended credentials). The **one remaining
direct-access dependency** is the sync's read path: delta-rs reading CDF from the source Delta
tables over ADLS with the SP's storage identity.

This design replaces that read with **Statement Execution** — the same CDF data, served by the
warehouse. Every primitive below was verified live against the demo's real sources on the
`risingwave-poc` warehouse (2026-12-11).

#### 1. Verified primitives

| Primitive | Verified behavior |
|---|---|
| `table_changes('catalog.schema.table', :from)` | Works via the warehouse; returns exactly the rows delta-rs reads: data columns + `_change_type` (insert / update_preimage / update_postimage / delete), `_commit_version`, `_commit_timestamp` |
| Version space | **Identical** to delta-rs's — the state table's `last_commit_version` carries over unchanged; start is inclusive, so the query is `table_changes(fqn, :last_version + 1)` |
| Cost | **~1.1s per statement warm**, ~2–3 statements per sync; ~16s once when the warehouse cold-starts (`risingwave-poc`: PRO, 2X-Small, auto-stop None — stays warm) |
| Volume | A 50k-row single-commit CDF read delivered as **one 4.5MB presigned external link** (2.1s download). Chunking is size-based; the client iterates `manifest.chunks` and downloads each link |
| First run | ⚠️ Reading from version 0 **fails on tables older than the 7-day retention** (`DELTA_UNSUPPORTED_TIME_TRAVEL_BEYOND_DELETED_FILE_RETENTION_DURATION`, verified on the company source) → the first-run path is a **snapshot read** (`SELECT * FROM source` recorded at the latest version) — no time travel, strictly better than the delta-rs path's behavior on the same scenario |
| Idle syncs | ⚠️ `table_changes` past the latest version **raises** `DELTA_CDC_START_VERSION_AFTER_LATEST` rather than returning empty → a pre-check is required (below) |
| Schema source | `information_schema.columns` (or the UC REST `columns` list) gives names/order/types in ~2s — but **Delta columnMapping ids are invisible on every SQL surface** (see §3) |

Two banked gotchas: pyiceberg-style dash property keys don't apply here, but the **presigned
links must be downloaded without an `Authorization` header** (the header breaks the signature);
and Databricks has `range()`, not `generate_series`.

#### 2. Reader design

A new read engine in `core/` — `databricks_sql` — selected per sync via config, alongside (not
replacing) the delta-rs engine. The sync component, wire (Debezium envelopes), watermark guard,
state backends and targets are untouched.

```
CdfSyncConfig
  read_engine: "delta_rss" (default today) | "databricks_sql" (option b)
  # databricks_sql uses the existing env contract: DATABRICKS_HOST/DBT_DATABRICKS_HOST,
  # DATABRICKS_AZURE_* (the SP — catalog plane only), DATABRICKS_WAREHOUSE_ID
```

**The three flows, all verified:**

1. **Idle** — pre-check the source's latest version. **Superseded 2026-12-12 (library 0.2.4):** the
   UC tables API's `properties.delta.lastUpdateVersion` LAGS commits by minutes on catalogManaged
   tables (live: property said 1, `DESCRIBE HISTORY` said 4), silently idling syncs on fresh
   commits — so the version now comes from the warehouse itself:
   `SELECT max(version) FROM (DESCRIBE HISTORY fqn)` (~1s statement; the idle check costs one
   statement, inside the sync's existing 1–2 budget). If `latest <= watermark`: no-op.
2. **Incremental** — `table_changes(fqn, watermark + 1)` → same CDF rows delta-rs produces → the
   existing `to_debezium_events` grouping → same wire. On success: append the new watermark.
3. **First run (empty watermark)** — snapshot read `SELECT * FROM fqn` as inserts at
   `delta.lastUpdateVersion`. Avoids the retention wall entirely; also the correct fallback when
   an incremental read hits the retention error (stalled sync > 7 days).

**Statement client** — a thin seam class resurrected from the pre-port Jobotron
(`_submit_statement` / `_run_statement` / `_with_all_chunks`, commit `f479238~1`): POST with
`wait_timeout=50s` inline, poll past that (deadline ~600s), disposition `EXTERNAL_LINKS`,
download every manifest chunk (no `Authorization` header on the links), verify chunk
completeness, parse `JSON_ARRAY` in the manifest's column order.

**Error classification** (the one new behavior): `DELTA_CDC_START_VERSION_AFTER_LATEST` → idle
(defensive; the pre-check should prevent it); `DELTA_UNSUPPORTED_TIME_TRAVEL_*` → snapshot
fallback; anything else → run fails, watermark unmoved, next run replays (unchanged safety).

#### 3. The schema trade-off (rename → drop+add)

The guard's `last_schema` records `[{name, id}]` where `id` is the Delta columnMapping id —
**invisible on every SQL surface** (information_schema, UC REST columns, table_changes: all
verified). The SQL reader records `id: null`, which the library already treats as "renames
appear as drop + add" (that is exactly how unmapped tables behave today). Consequence for
column-mapped sources (ours are): a renamed column no longer carries existing values in the
mirror — the old column drops, the new one starts empty. The rename-vs-drop *detection* the
watermark guard needs (sync identity, not column ids) is unaffected.

#### 4. Cost

Per sync: 1 cached REST pre-check + a handful of warehouse statements — the version probe, a schema read and one `table_changes` per ≤10-version chunk — ≈ **2–8s of 2X-Small PRO time** (change-proportional; the demo's 1–3-commit windows are 2–3 statements).
At the demo's cadence that is cents per day. Versus delta-rs: zero DBUs — the deliberate trade
for credential-freedom, and the reversible direction is `read_engine: delta_rss` per sync.

#### 5. Testability

The statement client is a seam, faked like everything else: `FakeStatementExecution` returns
canned result manifests + chunk payloads, so the reader's full surface (idle pre-check,
incremental read, chunk iteration, error classification, snapshot fallback, watermark writes)
is testable offline — the same four-backend pattern the state suite uses. The live-gated tests
add one real `table_changes` round-trip against `sr_poc_vented_test2`.

#### 6. Cliff inventory (what else dies when sr-poc-cont1 RBAC is removed)

| Dependency | Credential | Fate |
|---|---|---|
| Sync CDF reads | SP RBAC via delta-rs | **This design replaces it** |
| *Future:* `delta_rss` + vending (would restore the zero-DBU engine credential-free) | IRC-vended SAS | **Storage access PROVEN** (2026-12-12: the vended SAS fed to delta-rs's `sas_token` option reads the unity-storage `_delta_log` — no 403) but blocked by the `catalogManaged` protocol feature: delta-rs demands the max catalog version and the deltalake Python binding (1.7.0, latest; `main` checked) exposes no `with_max_catalog_version` — tracked upstream as delta-io/delta-rs#4549, maintainer stance "not sure when". Revisit on a release that wraps it; until then `databricks_sql` is the only credential-free engine (the ~2–5s warehouse cost per sync is the price) |
| Casino demo tables (5 UC tables) | `adlsgen2.account_key` in RW DDLs | **MIGRATED 2026-12-11** to `sr_poc_vented_test2` + `vended_credentials='true'` — round trip verified (prd2 Kafka → MV → sink → UC rows → source read-back, zero static creds) |
| `funnel_summary_historical` + `iceberg_countries` | FE env SP / Trino identity | **MIGRATED 2026-12-11** (data copied via warehouse, SR reads verified 2297 + 20 rows through `databricks_uc`); the SR watermark task's target repointed in the macro — recreated at the new fqn on the next demo setup run |
| Casino prd Kafka sources' proto descriptor | ~~`ADLS_PROTO_SAS_TOKEN` → blob fetch~~ → **Apicurio (SOLVED 2026-12-11)** | The compiled descriptors now live in the staging Apicurio registry (group `bigdata`, artifacts `casinoroundinfodto-desc` / `betinfo-desc`), served over plain HTTP. **Verified end to end**: RW fetched the descriptor from the RW container (HTTP 200, byte-exact), created `src_casino_prd` against prd2 via SASL_SSL, and decoded real messages with the full typed schema. `bin/3_run_casino_prd_demo.sh` prefers `PROTO_CASINO_URL`/`PROTO_BETS_URL` (set in .env) over the legacy ADLS+SAS construction — the last direct-storage read in the demo is gone |
| Trino `iceberg_countries` writer | Trino's configured identity | Trino cannot vend (#23238) — but the table is one-time loaded via warehouse SQL (the Dagster asset only validates); Trino is out of the live path |

#### 7. Rollout — DONE (2026-12-11)

1. Library 0.2.3 (dagster-workspace `feature/APR-302-reverse-etl`): `core/databricks_sql_reader.py`
   (the `StatementExecution` client — 50s inline wait, poll to 600s with cancel, chunk-follow +
   external-links, completeness-verified), the five seam functions, `table_version()`/`table_version_cached()`
   on `DatabricksApi` (the idle pre-check, deliberately uncached so fresh commits are visible
   immediately), `read_engine` on `CdfSyncConfig`, and the sync's engine branches (first-run
   snapshot at the latest version; one `table_changes` statement per range; null columnMapping
   ids). 454 tests green (21 new), ruff + basedpyright clean.
2. Demo: the component (`SyncAttributes` + `to_config`) forwards `read_engine`; all five
   defs.yaml flipped to `databricks_sql`; the demo hook's `after_delivery` skips the delta-rs
   id read on this engine.
3. Verified live: idle no-op with zero warehouse reads (REST pre-check only, all four quiet
   syncs); a real change (version 7) read via `table_changes('fqn', 7, 7)`, produced to Kafka
   (`{'c': 1}`), watermark advanced to 7 in the Iceberg state table — replay semantics intact
   (a hook failure left the watermark unmoved and the next run re-read the same version).
4. **Live lessons baked into 0.2.x**: `table_changes()` takes the fqn as a single-quoted
   STRING (backticks resolve as a column → UNRESOLVED_COLUMN); information_schema is
   per-catalog (query `<catalog>.information_schema.columns`, the statement has no catalog
   context); the column is `is_nullable` ('YES'/'NO'), not `nullable`; same-version wheel
   rebuilds are defeated by the image's uv cache mount — bump the version. **0.2.4**: the UC
   `delta.lastUpdateVersion` property lags warehouse commits by minutes on catalogManaged
   tables → the version probe moved to `DESCRIBE HISTORY` (see §2/flow 1); also fixed the
   idle log line that said "delta-rs pre-check" on the SQL branch.

**The remaining SR-oauth unlock — EXECUTED 2026-12-11 (see §8):**

#### 8. The UniForm migration — DONE (2026-12-11, the credential end state)

The five source tables were CTAS-copied to `de_dev.sr_poc_vented_test2` as Delta+CDF+UniForm
tables (`columnMapping.mode='name'`, DVs off, `enableIcebergCompatV2=true`,
`universalFormat.enabledFormats='iceberg'`, CDF on; the copy strips the avro/cdf/delta/orders
`rid` identity columns to plain nullable bigints — the change droplet keys on `id`, so the
demo flows are unaffected; new rows simply carried `rid = NULL` — until the rid retirement
(2026-12-12) dropped the column from the demo's tables entirely). All five syncs ran green on
the moved sources (first-run snapshots baselined at version 1, new `source_fqn` in the state
rows — the guard behaved exactly as designed), and SR reads all five through `databricks_uc`
with vending. The HMS-shim federation was retired entirely (2026-12-12): the
`delta_federation` catalog, `setup_delta_federation.py` and its runner are gone — the demo
server's federation check reads `databricks_uc.sr_poc_vented_test2` alone (UC metadata is
always fresh — nothing to self-heal). The FE/CN entrypoints gained a `STARROCKS_ADLS_AUTH_MODE=none` mode
(empty core-site.xml), and `.env`'s `ADLS_CLIENT_ID/SECRET/TENANT` are commented out with the
mode set to none — **StarRocks restarted with zero storage credentials and reads every
migrated table through vending (verified live)**. The old `sr_poc_external` tables remain in
place (infra removes that access post-PoC; nothing reads them any more). One operational
note: the FE refuses to start when the Docker VM's disk has <5GB free for its meta dir
(`InvalidMetaDirException`) — `docker builder prune` freed 25GB after today's image rebuilds.

**The remaining SR-oauth unlock — VERIFIED 2026-12-11:** SR's `databricks_uc` REST catalog
refuses Delta tables outright ("not an Iceberg compatible table") regardless of location, so
moving the source tables alone does not free the federation's oauth trio. **The full chain
now verified live on `sr_poc_vented_test2`:** a Delta table created with
`delta.columnMapping.mode='name'` + `delta.enableDeletionVectors=false` +
`delta.enableIcebergCompatV2=true` + `delta.universalFormat.enabledFormats='iceberg'` +
CDF enabled — (a) SR reads it through `databricks_uc` with **vending, zero static
credentials** (2 rows), (b) `table_changes()` still returns the full CDF history (the syncs'
read keeps working — UniForm and CDF coexist by design). The migration recipe: CTAS the five
sources to `sr_poc_vented_test2` with those properties (the copy also strips the avro
source's GENERATED ALWAYS AS IDENTITY `rid` — the one UniForm blocker — which means the
demo's rid-less inserts must start supplying rid explicitly; superseded 2026-12-12 when the
rid retirement removed the column altogether), watermarks reset (the SQL
engine's first-run snapshot path absorbs it), repoint the federation + REFRESH EXTERNAL
TABLE, verify, then `ADLS_CLIENT_ID/SECRET/TENANT` are commentable.

---

## Document 9: `docs/poc/REVERSE_ETL_DBU_COST_NOTES.md`

**Original source:** `docs/poc/REVERSE_ETL_DBU_COST_NOTES.md`

### Reverse-ETL POC: Databricks DBU cost of the read paths

Date: 2026-10-14. Answers two cost questions about this POC's architecture, from the
Databricks documentation plus one live experiment (section 5); the billing-system
check still has not been run (see "Not verified").

Related: [`REVERSE_ETL_DEBEZIUM_JDBC_SINK.md`](REVERSE_ETL_DEBEZIUM_JDBC_SINK.md) (the
pipeline), [`REVERSE_ETL_LIVE_DEMO.md`](REVERSE_ETL_LIVE_DEMO.md) section 6 (StarRocks
reading the source tables through the `databricks_uc` catalog),
[`REVERSE_ETL_CDF_POC_PLAN.md`](REVERSE_ETL_CDF_POC_PLAN.md).

The questions:

1. Does a StarRocks query against the `databricks_uc` catalog consume Databricks DBUs?
2. Can `table_changes()` run without consuming DBUs?

---

#### 1. StarRocks reads through `databricks_uc`: zero DBUs, with one exception

##### The normal path is not billed

The `databricks_uc` external catalog is Unity Catalog's **Iceberg REST API +
credential vending** (see the UniForm setup in section 6 of the live-demo doc). When
StarRocks queries `databricks_uc.sr_poc_external.reverse_etl_avro_source`:

1. **Metadata** comes from Unity Catalog's Iceberg REST endpoint — a control-plane
   service, not billed compute.
2. **Credentials** are vended: short-lived, downscoped storage credentials (default
   expiry one hour) that let StarRocks reach the storage account directly.
3. **All query processing happens in StarRocks**, reading the table's Parquet files
   straight from storage.

No SQL warehouse, no cluster, and no serverless compute participates in the read, so
no DBU-metered component is involved. This matches the requirements the demo doc
lists for the integration (`EXTERNAL USE SCHEMA`, the UniForm table properties) —
nothing about compute, because none is needed.

##### The exception: fine-grained access controls are billed

Databricks' docs (Cross-engine ABAC) are explicit: if a table has **row filters,
column masks, or ABAC policies** attached, Databricks enforces them server-side with a
specialized **serverless** compute layer, and customers are **charged DBUs** for it.
The charge appears in `system.billing.usage` with
`billing_origin_product = 'EXTERNAL_COMPATIBILITY'`.

None of the reverse-ETL POC tables have row filters or masks. If this pattern moves
to governed production tables, this is the cost to watch.

##### Writes still cost DBUs (but not because of StarRocks)

UniForm's Iceberg metadata is generated inside the Databricks transaction that writes
the Delta table, and every sync run's `table_changes()` read runs on a SQL warehouse
(see section 2). A StarRocks read adds nothing on top of that.

##### Only if the catalog were reconfigured

If `databricks_uc` were replaced by a JDBC-type catalog pointed at a Databricks SQL
warehouse, every query would burn warehouse DBUs. That is not how the catalog is set
up here.

---

#### 2. `table_changes()`: always on Databricks compute, so always DBUs

`table_changes()` is a Delta Lake SQL function executed by Databricks SQL against the
transaction log and the change files. It runs on a SQL warehouse or a cluster, and
every Databricks compute SKU meters DBUs — there is no free execution path inside
Databricks.

What the sync actually consumes today: the Dagster asset reads the change feed
through the Statement Execution API against the sync's SQL warehouse (the one that
needed the `CAN_USE` grant in the CDF POC plan). The reads themselves are seconds and
a handful of rows; for a batch sync the dominant cost driver is warehouse startup and
idle time, not the query.

##### Pay less: serverless SQL warehouse

A serverless SQL warehouse bills **per second**, starts near-instantly (no
minutes-long classic warm-up before each Statement Execution call), and with
aggressive auto-stop is only alive while the sync runs. Same `table_changes()` code,
no repo change. For this POC's batch syncs that collapses the bill to almost nothing.

##### Zero DBUs: read the change feed without Databricks compute

The change data feed is just files in the storage account: change files plus entries
in the table's `_delta_log`, so in principle an OSS reader can consume it client-side
with no Databricks involvement at all. This was tried with delta-rs on 2026-10-14 and
does **not** work for these tables — section 3 has the experiment and the root cause.
The remaining zero-DBU option is self-managed OSS Delta on Spark.

What a zero-DBU reader takes on:

- **Governance/access.** Either direct storage credentials (simpler, but bypasses
  Unity Catalog governance — the experiment used the `ADLS_*` service principal from
  `.env`, which works) or the Unity REST API with vended credentials (keeps
  governance; not tested).
- **Correctness.** The CDF read and its ordering would be reimplemented against the
  OSS reader; the watermark logic, the Debezium grouping, and everything downstream
  stay as they are — `reverse_etl_cdf_setup.py` already isolates `_read_changes()`
  from the rest, so this is a backend swap, not a redesign.

The self-managed OSS Delta on Spark option was tried the same day and **works end to
end** — section 4 has that experiment.

---

#### 3. Experiment: delta-rs reading the change feed directly (2026-10-14)

Ran the zero-DBU idea end to end against `reverse_etl_cdf_source` with the Python
`deltalake` package (delta-rs 1.6.6), reading straight from the table's
`abfss://sr-poc-cont1@stkznneusrpoccdddevstd.dfs.core.windows.net/...` location with
the `ADLS_*` service principal from `.env`. Script:
`scripts/delta_rs_cdf_experiment.py`, run as
`uv run --with deltalake --with pyarrow python scripts/delta_rs_cdf_experiment.py`.

What worked, with no Databricks involvement at any point:

- **Direct storage access.** The ADLS service principal opened the Unity Catalog
  managed table directly from its abfss location. (The location came from one
  `DESCRIBE DETAIL` on the SQL warehouse — a few DBUs, once; a production version
  would record the location per table or resolve it through the Unity REST API.)
- **Table metadata.** delta-rs read the table at version 3, exactly matching the
  watermark in `reverse_etl_cdf_state` (3).

What failed, both from the same root cause:

- **Current-state scan returned NULLs.** Right row count and column names, but every
  value NULL. The table is UniForm, which requires `delta.columnMapping.mode = name`:
  the Parquet files store columns under physical names (`col-6560f525-...`), and
  delta-rs projected the logical names without applying the per-field
  `delta.columnMapping.physicalName` metadata. Reading the Parquet files directly
  with pyarrow shows the real values under the physical names, including the
  `_change_type` / `__is_cdc` columns Databricks writes alongside them.
- **Change-feed scan is rejected outright.**
  `DeltaError: Column mapping is not supported for read operation 'CHANGE DATA FEED
  scans' yet` — deliberately, not an accident: delta-rs
  [PR 4498](https://github.com/delta-io/delta-rs/pull/4498) (fixing
  [issue 4474](https://github.com/delta-io/delta-rs/issues/4474)) added the early
  error because the CDF scan path does not handle column mapping. Kernel-based CDF is
  an open draft ([delta-rs #3467](https://github.com/delta-io/delta-rs/pull/3467),
  tracked by [#3689](https://github.com/delta-io/delta-rs/issues/3689)).

Conclusion for this pipeline: the delta-rs route **cannot** replace `table_changes()`
for these tables, and column mapping cannot be dropped to work around it —
`delta.enableIcebergCompatV2` (what makes the UniForm Iceberg side work for
StarRocks) requires it. The remaining zero-DBU option is self-managed OSS Delta on
Spark: OSS Delta supports change-feed reads on column-mapped tables as long as the
read range spans no rename/drop (delta PR 1358; this pipeline only ever adds
columns), so a local Spark session reading the same abfss location works — verified
the same day, section 4. The trade is runtime weight: a JVM, the hadoop-azure jars,
and tens of seconds of startup per sync run.

---

#### 4. Experiment: OSS Delta on Spark reading the change feed (2026-10-14)

The zero-DBU option that delta-rs could not deliver, tried immediately after with a
matched Spark/Delta pair. Same table, same abfss location, same ADLS service
principal; reader is OSS Delta 4.0.0 on self-managed Spark (pyspark 4.0.4, local
mode). Script: `scripts/archive/spark_cdf_zero_dbu_prototype.py`, run as

    uv run --python 3.13 --with delta-spark==4.0.0 --with "pyspark<4.1" \
      python scripts/archive/spark_cdf_zero_dbu_prototype.py

It works, end to end, with no Databricks involvement at any point:

- **Current state** reads correctly — rid 1 `first`, rid 2 `second-updated`
  (delta-rs returned NULLs for the same scan; OSS Delta applies the column-mapping
  physical names properly).
- **The whole change feed** (`readChangeFeed` from version 0) returns the table's
  complete history: 6 rows — inserts at version 1, the update's
  preimage/postimage pair at version 2, the delete at version 3 — exactly the seed
  changes and exactly what `table_changes()` produced per the CDF POC plan.
- **Replaying the feed** (upsert on insert/update_postimage, delete on delete)
  reconstructs the current state exactly (`match: True`), and the highest
  `_commit_version` is 3, matching the watermark in `reverse_etl_cdf_state`.
- **Timestamps come out pipeline-ready**: rendered in the projection with
  `date_format(..., "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'")`, `updated_at` arrives as
  `2026-10-11T11:19:11.821229Z` — byte-identical to what `_read_changes()` sends
  today. Collecting TimestampType into Python datetimes instead would have the
  3-hour local-zone shift (see below), which is why the projection formats.

Findings and caveats, in the order they were hit:

1. **Version alignment is the real constraint.** Delta 4.0.0 is built for Spark
   4.0; on Spark 4.1.x every Delta read fails with `ClassNotFoundException:
   org.apache.spark.sql.catalyst.expressions.TimeAdd`. Also note `delta-spark==4.0.0`
   does **not** pin pyspark below 4.1 — `--with "pyspark<4.1"` is required or the
   mismatch resurfaces silently. **Resolved in pyproject on 2026-10-14:**
   `pyspark>=4.0.0,<4.1.0` (was `>=4.1.0,<4.2.0`). The old pin was gated by the
   Iceberg Spark runtime jar; that needed no downgrade — Iceberg 1.11.0 also
   publishes the Spark-4.0 artifact, so `Dockerfile.dagster` and
   `scripts/user_activity_flow.py` now stage/load
   `iceberg-spark-runtime-4.0_2.13` instead of `-4.1_2.13`. The running container
   still has pyspark 4.1.3 until the image is rebuilt.
2. **pyspark does not bundle hadoop-azure.** Without
   `org.apache.hadoop:hadoop-azure:3.4.2` on the classpath (matching the Hadoop
   3.4.2 client Spark 4.0/4.1 bundle), the table load fails with
   `ClassNotFoundException: Class org.apache.hadoop.fs.azurebfs.SecureAzureBlobFileSystem
   not found`. The script wires it via `configure_spark_with_delta_pip`'s
   `extra_packages`, or `spark.jars.packages` where the delta pip package is absent.
3. **Spark's own memory floor is 512m** (`INVALID_DRIVER_MEMORY` below that) — fine
   inside the 1536M webserver container, which also hosts the webserver itself.
4. **Never collect TimestampType into Python datetimes.** The collect path converts
   to naive datetimes in the machine's local zone — the same 3-hour shift as the
   drt comparison's section 3.4 — regardless of
   `spark.sql.session.timeZone = UTC` being set (verified: the conf reads back UTC
   while the collect still shifts). `date_format` in the projection honors it and
   renders UTC with microseconds.

What a production wiring would still need (not built): the backend swap in
`_read_changes()` (or a parallel asset), a Spark session in the Dagster container
with the ADLS credentials and the pyspark/Delta alignment from (1), and the table
location recorded per sync or resolved without Databricks. The watermark, Debezium
grouping and everything downstream stay as they are. Section 5 checks each of these
against the component-built demo jobs.

---

#### 5. Feasibility for the component demo jobs (2026-10-14)

Whether the component-built demo sync (`ReverseEtlCdfSync` -> `build_sync_asset`,
asset `reverse_etl_<label>_to_kafka`) can run on the zero-cost path. Every Databricks
call in the sync asset was checked, and the two uncertain ones were tested live
(script: `scripts/archive/zero_cost_sync_feasibility.py`, same matched Spark/Delta pair as
section 4).

| Sync-asset step | Today (Databricks compute) | Zero-cost replacement | Verified |
|---|---|---|---|
| read the change feed | `table_changes()` on the warehouse | Spark `readChangeFeed` | yes (section 4) |
| read live columns for the schema | `information_schema` SQL | the Delta schema Spark already read | yes (section 4) |
| resolve the table's storage location | `DESCRIBE DETAIL` (one-time) | UC REST `GET /tables/{fqn}` — control plane, free | yes, returns the same abfss location |
| read the watermark | SQL SELECT | spark-free: delta-rs pre-check reads it (+ `last_schema`), the sync reuses the values | yes (2026-10-17) |
| `DESCRIBE HISTORY` guards (first run, no-new-commits) | SQL | `DeltaTable.history()` | yes |
| **write the watermark** | SQL MERGE | Spark **append** (append-only state, freshest row wins) — needs the plain state table (see below) | yes (2026-10-17) |
| seed asset / make-change job | SQL INSERT/UPDATE/DELETE | stays on Databricks SQL (it is the demo's "change data in Databricks" step) | — |
| topic / RisingWave / sink / health assets | already Databricks-free | unchanged | — |

##### 2026-10-22 addendum: the watermark state left Databricks entirely

(2026-11-05: the demo default flipped to delta — every demo sync now keeps its
watermark in its **own UC Delta state table** (`reverse_etl_<label>_state`),
created at setup with one `CREATE TABLE IF NOT EXISTS` warehouse statement and
then read and written by delta-rs directly over ADLS, with no Spark and no
warehouse scans. The sync's own path still meters **0.0 Databricks seconds** —
in fact the only warehouse use left in the demo loop is that one setup
statement. What follows records the 2026-10-22 move to Postgres.)

The two rows above that still touched Databricks — **read the watermark** and
**write the watermark** — are gone. The state moved to a Postgres table
(`reverse_etl_sync_state`, keyed by `sync_name`, append-only with the same
freshest-row-wins read): private bookkeeping nothing in Databricks reads, so it
no longer justifies a warehouse round-trip. Every sync run now meters
**0.0 Databricks seconds**, including runs that move data; the plain-Delta
state table, its UniForm blocker, and the writer-protocol constraints below are
all historical. The change-feed reads were already free (delta-rs); the seed /
make-change statements remain Databricks SQL by design — that step *is* the
demo's "change data in Databricks".

##### The watermark-write blocker

OSS Delta **cannot commit to tables with
`delta.universalFormat.enabledFormats = 'iceberg'`**: the commit hook runs UniForm's
Iceberg conversion and fails with `[DELTA_UNIVERSAL_FORMAT_CONVERSION_FAILED]` /
`[DELTA_MISSING_ICEBERG_CLASS]` — the converter class
(`org.apache.spark.sql.delta.icebergShaded.IcebergConverter`) ships only in the
Databricks runtime, not in OSS delta-spark. Found live on the `cdf` state table
(test MERGE wrote the same watermark value back and the commit landed before the
conversion failed — value unchanged, no harm; the reset job drops the table anyway).

Fix (applied and verified 2026-10-14): the state table is internal bookkeeping —
nothing reads it through Iceberg — so it does not need UniForm at all.
`build_table_setup_asset()` now creates it as **plain Delta** (no TBLPROPERTIES;
the source table keeps them for StarRocks). Verified on the live `cdf` state
table, recreated with the new DDL (`scripts/archive/option_a_plain_state_verification.py`):

- OSS Delta MERGE wrote the watermark (Delta version 1, op MERGE) — the write that
  failed on the UniForm table.
- Databricks SQL read the OSS-written commit (watermark unchanged, 3).
- Databricks SQL MERGE wrote onto the OSS-touched table (`num_updated_rows: 1`) —
  the exact statement `_write_state()` builds, so the notebook's MERGE is
  the same shape.
- OSS Delta read the Databricks commit back (Delta version 2, op MERGE).

Both writers interoperate on the plain table, so the watermark stays shared
between the Dagster asset and the notebook while the sync's writes cost zero
DBUs. The `orders` and `avro` state tables were converted the same way on
2026-10-14 (`scripts/archive/convert_state_tables_plain_delta.py`: drop, recreate plain,
preserve the watermark rows; avro had the UniForm property, orders came back
empty — consistent with a pre-demo state, the next sync replays and upserts
converge). Alternative without touching the state table: keep only the one
watermark MERGE on the Statement Execution API — near-zero (about one second of
warehouse per sync run).

Addendum (2026-10-17): the watermark write is now an **append, not a MERGE** —
one auditable row per sync, the *freshest* row wins on read (append-only made
the write a cheap single-commit insert, ~2s cheaper per sync, and killed the
duplicate-row ambiguity for good). The read side also moved spark-free: the
no-op pre-check reads the watermark + `last_schema` with delta-rs and the sync
reuses those values instead of re-reading them through Spark. Two further
findings from that change, both verified live against this workspace:

- **A Spark-written table cannot be delta-rs-written on this runtime.** Every
  table Spark touches carries the v7 protocol with a writer-feature list
  (rowTracking, domainMetadata — even as `'supported'`), and delta-rs 1.6
  refuses to commit to it (`CommitFailedError: Unsupported table features
  required`). The state table therefore has a *single writer* (Spark) while
  delta-rs does all the reads. This also rules out delta-rs's native CDF reader
  (`DeltaTable.load_cdf`) for the source tables: it rejects column-mapped
  tables outright ("not supported for CHANGE DATA FEED scans yet") — and column
  mapping is what makes DROP/RENAME COLUMN work.
- **There is no Databricks-created table shape delta-rs can write** (verified
  live 2026-10-19, asked directly): creating a table with pinned legacy
  properties (`'delta.minReaderVersion' = 2, 'delta.minWriterVersion' = 5`)
  is overridden — the table is born (reader 3, writer 7) with the runtime's
  full default feature list — and opting the mandatory features out at creation
  is refused outright: `[DELTA_UNSUPPORTED_FEATURE_STATUS] Expecting the status
  for table feature domainmetadata to be "supported", but got "unsupported"`.
  The runtime mandates rowTracking/domainMetadata at birth, so every
  Databricks-created table requires features delta-rs cannot commit. The only
  dual-writer shape would be a delta-rs-born table that Databricks also writes
  (plain Spark writes conform to a table's existing protocol rather than
  upgrading it), but registering a delta-rs-born table in Unity Catalog needs
  `CREATE EXTERNAL TABLE` on the external location — a privilege the demo's
  service principal does not hold (nor `MANAGE`, so it cannot self-grant).
- **Never re-create a state table via `CREATE OR REPLACE`**: the RTAS inherits
  the source selection's bumped protocol and lands exactly on the unwritable
  shape. Drop + re-create with the plain DDL instead (the setup asset does).

##### Wiring plan

The component architecture makes the swap a config flip per sync: add an
`extraction` field (`databricks_sql` default | `oss_spark`) to
`ReverseEtlSyncConfig` and the `ReverseEtlCdfSync` component, branch in
`build_sync_asset()` (Spark-backed read path feeding the same row dicts — with
`date_format` timestamps, the downstream `_to_debezium_events`, Avro/JSON builders,
`add_missing_columns`, Kafka produce and run metadata are unchanged), then set
`extraction: oss_spark` in the syncs' `defs.yaml`.

Container prerequisites (after the pyspark pin rebuild): stage
`io.delta:delta-spark_2.13:4.0.0` + `hadoop-azure` jars in the image next to the
Iceberg jars, pass the `ADLS_*` credentials to the dagster services in compose, and
run the Spark session with the prototype's settings (512m driver, local[1], the
Spark-Connect env-var pops from `user_activity_flow.py`).

After the swap, the only Databricks compute left in the demo loop is the
make-change job's SQL (the insert/update/delete that creates the change) — seconds
per demo change. The notebook trigger path (section 6 of the live-demo doc) stays
as the Databricks-compute alternative and shares the watermark unchanged.

##### Why the make-change itself is not worth de-costing (2026-10-14)

> **2026-12-13 supersession:** the premise below that "the source must stay
> UniForm" no longer holds — the delta source went plain Delta and the *read*
> became zero-DBU via the vended delta-rs engine (see the 2026-12-13 addendum in
> section 5). The make-change **write** itself remains warehouse-billed for
> exactly the reasons recorded here: every API write path runs on Databricks
> compute.

Considered making the remaining make-change write free via APIs. Conclusion: it
is already at the floor. Every Databricks API that can write a UC-managed Delta
table runs on Databricks compute — Statement Execution (SQL warehouse, the
current ~1–2s per change), Databricks Connect (cluster/session overhead), Jobs
(1–3 min serverless spin-up per run, strictly worse), Genie (warehouse again),
UC Iceberg REST writes (billed server-side). The only zero-compute write path is
direct-to-storage, and it is blocked for the source table: it is UniForm (so
StarRocks can read it through UC federation for free, section 1), and OSS Delta
cannot commit to UniForm tables (proven live — section 5's state-table blocker).
Dropping UniForm from the source would trade a fractions-of-a-DBU write for
breaking the free-read premise. So: make-change stays on the warehouse.
Measured 2026-10-15: the source table's property overhead (UniForm Iceberg
conversion + CDF + column mapping) costs about 0.7s per warm tiny write (3.6s vs
2.9s on the plain-Delta state table) — thousandths of a DBU. And the source must
stay UniForm anyway: the `databricks_uc` StarRocks catalog is UC's Iceberg REST
endpoint, which only serves UniForm tables; a plain Delta source would vanish
from the free read path. StarRocks does have a native `deltalake` external
catalog (reads the Delta log from ADLS2 with service-principal auth — supported
in the stack's 4.1.4, zero Databricks compute), but it requires a Hive metastore
or AWS Glue to map table names to locations — UC is neither — so for UC-managed
tables it would mean operating an HMS mirror. UniForm + Iceberg REST is exactly
the metastore-free alternative, which is why the demo pays the 0.7s.

Recurring-job audit (2026-10-14): the sink-health schedules (every 5 min per
sync) were checked for hidden Databricks usage — they read only Kafka Connect's
status endpoint and the sink's consumer-group lag from Kafka. Every recurring
touchpoint of the demo is therefore either Databricks-free (sync, health
checks, StarRocks reads) or at the write floor (make-change, setup/seed DDL).

The demo page shows these costs live (2026-10-15): every instrumented
asset/op emits its metered usage as run metadata
(`orchestration/assets/databricks_cost_meter.py` — `_run_sql` records each
warehouse statement's wall time; the oss_spark sync emits 0.0 structurally),
and the demo helper reads it back through the GraphQL API, rendering cost
chips per run plus a session total. Verified live: make-change reported
4.1s of SQL warehouse, the sync reported 0.0 with "no Databricks compute".
The meter is self-updating: flipping a sync back to `extraction:
databricks_sql` would change its chip from 0 to measured serverless SQL
warehouse seconds automatically (the warehouse bills on the serverless SKU —
see section 6).

##### Status: wiring built (2026-10-14, later the same day)

The swap described above is built and enabled for **all four syncs** (`avro`, `cdf`, `orders`, `delta`):
`ReverseEtlSyncConfig.extraction` (`databricks_sql` | `oss_spark`), the component
field, a `build_sync_asset()` dispatcher and
`orchestration/assets/reverse_etl_spark_reader.py` (UC REST location lookup,
Spark session with the prototype's settings, watermark read + MERGE, CDF read,
Delta-schema row fields). All three `defs.yaml` files run `extraction: oss_spark`
(cdf first, orders/avro on 2026-10-14). `delta-spark==4.0.0` is pinned in
pyproject next to `pyspark>=4.0.0,<4.1.0`. The dagster image was rebuilt the
same day and now runs pyspark 4.0.4 + delta-spark 4.0.0 with the pre-warmed Ivy
cache.

Laptop verification, data-carrying (2026-10-14):

- **cdf**: full loop green — CDF read, 1 update event to `reverse_etl_cdf_topic`,
  watermark → 4, `zero-cost-demo` landed in both the RisingWave and Postgres
  target tables (see "Full-loop result" below).
- **avro**: full loop green — the Avro path (schema registry + wire format)
  needed no changes; a replay from watermark 0 produced 6 events
  (3c/2u/1d), RisingWave's `reverse_etl_avro_target` converged (id=2
  `zero-cost-avro`, id=3 deleted) and the watermark MERGE advanced it 0 → 4.
- **orders**: sync green — 6 events replayed to `reverse_etl_orders_topic`,
  watermark → 4, STEP_SUCCESS in 32.5s. Its RisingWave table and Debezium
  connector are still missing from the local stack (lost in the earlier stack
  reset); the demo page's "Reset and set up" recreates them, and the topic
  replay converges the targets.

In-container verification (2026-10-14, after the image rebuild): the avro sync
was driven through the demo page's own launch API
(`POST /api/launch {"sync":"avro","action":"sync"}`) and completed SUCCESS on
the OSS Spark path — CDF replay from watermark 0 to 3, watermark MERGE inside
the container, and both targets converged (RisingWave and Postgres
`reverse_etl_avro_target`: id=1 `first`, id=2 `second-updated`, id=3 deleted).
The pre-warmed Ivy cache is confirmed indirectly: the VPN was on (staging
Kafka reachable, Maven blocked) and the session still got its jars. All three
demos now run the zero-DBU sync from the demo page.

##### Running the zero-DBU sync from the laptop (2026-10-14)

The first data-carrying laptop run hung ~7 minutes after "Reading CDF", at the
RisingWave connection, then failed fast once a connect timeout was added. Root
cause chain, all verified live:

- `dagster asset materialize` loads `.env` **from the current working directory**
  and overrides the process environment with it for the whole command
  (`_inject_local_env_file` + the `environ()` context manager in
  `dagster/_cli/utils.py`). Exported/inline env vars lose to `.env` values —
  including `RISINGWAVE_HOST=frontend-node-0`.
- On the laptop (VPN), `frontend-node-0` does not resolve to the local docker
  stack: the corporate DNS search domain returns 8 public GCP addresses that
  never answer on 4566. Spawned step children inherit the overridden value.
- The old code had no libpq `connect_timeout` (unlimited), so the first
  unreachable address hung the run forever. Adding `connect_timeout=10` in
  `_get_risingwave_connection()` (kept) turned the hang into a clean
  `OperationalError` listing all 8 addresses (8 × 10s ≈ the observed 84s).
- Inside the container this never bites: the CLI reads the same `.env`
  (CWD `/workspace`), and `frontend-node-0` is the correct docker-network alias.

Laptop workaround: run the CLI from a directory without `.env`, letting
`orchestration/definitions.py`'s own `.env` parser (which respects pre-set vars)
fill everything else:

```bash
mkdir -p /tmp/rwrun && cd /tmp/rwrun
PYTHONPATH=<repo> RISINGWAVE_HOST=127.0.0.1 KAFKA_CONNECT_URL=http://localhost:8083 \
  uv run --project <repo> dagster asset materialize \
  --select <asset> -m orchestration.definitions
```

(`KAFKA_CONNECT_URL` is needed for the Debezium sink asset — its default is the
container-internal `http://kafka-connect:8083`; the host port is published on
127.0.0.1:8083.)

One principal gotcha from the restore flow (2026-10-14): tables recreated
out-of-band with the personal CLI profile are owned by that user, and the
container's service principal then cannot drop them (`PERMISSION_DENIED: ...
MANAGE` in the reset's drop step). Drop the offending table with the owning
principal first, or recreate demo tables only through the setup assets (which
run as the SP).

##### Full-loop result (2026-10-14)

With the local stack's RW target table and Debezium connector re-created via the
same assets, the zero-DBU sync ran the whole loop from the laptop: Databricks
UPDATE (version 4, the only paid step) → OSS Delta Spark sync read the CDF,
produced **1 update event** to `reverse_etl_cdf_topic`, and MERGE'd the watermark
to 4 — STEP_SUCCESS in 36.7s including Spark startup. The event landed in both
targets: RisingWave `reverse_etl_cdf_target` and host Postgres
`reverse_etl_cdf_target` both show `id=2, value='zero-cost-demo'`.

One cosmetic artifact seen in the logs: a
`ClassNotFoundException: io.delta.sql.DeltaSparkSessionExtensions` line during
session startup that did not affect the run (Delta reads and the watermark MERGE
succeeded). Worth a look when the container is rebuilt.

---

##### 2026-10-19 — the Spark path itself is gone (delta-rs version-range reconstruction)

Full live proof (all four syncs), the measured Spark-era comparison, and the
assessment: **[`REVERSE_ETL_SPARK_FREE_FINDINGS.md`](REVERSE_ETL_SPARK_FREE_FINDINGS.md)**.

The experiment graduated past Spark: both extraction backends are deleted
(`reverse_etl_spark_reader.py` with its local JVM, and the `table_changes()`
SQL path) and the `extraction` config field with them. The sync asset now reads
exclusively through `orchestration/assets/reverse_etl_delta_reader.py`: for
each commit version in the requested range it diffs the snapshot at v-1 against
the snapshot at v (two column-pruned scans) and emits CDF-shaped rows —
insert, update_preimage + update_postimage pairs, delete — ordered by
`_commit_version`, pinned to the version the watermark will advance to. That is
what `readChangeFeed`/`table_changes()` do internally for tables without the
CDF feature; per-version diffing is required so a key deleted in one commit and
reinserted in the next emits both events. The watermark write stays the one
small SQL statement (delta-rs cannot commit to the warehouse's v7 protocol
state table): a full sync now meters ~1.5-2 warehouse seconds and nothing else.
(2026-11-05: the watermark write went delta-rs too — the demo syncs now append
it to their own UC Delta state table, created with the Databricks defaults
delta-rs cannot commit to switched off — so a full sync meters **0.0**
warehouse seconds, not ~1.5-2.)

Two verified findings worth keeping:

- **delta-rs 1.6.6 reads warehouse-written column-mapped sources wrong**
  (columnMapping as a writer feature, no reader features — UniForm v2 and the
  plain column-mapped flavor alike): the scan returns the logical schema with
  every value None (the physical->logical rename is not applied). The reader
  detects the all-None scan and re-reads the snapshot's parquet files directly,
  renaming via `delta.columnMapping.physicalName` (pyarrow's AzureFileSystem,
  same service principal); on DV tables the raw re-read also applies each
  file's deletion-vector keep-mask (2026-10-20).
- The reconstruction reproduces `table_changes()`'s output exactly on the demo
  loop: backfill of the 3-row seed as inserts, then insert/update/delete change
  ops each produced the same single event the CDF read produced.

##### 2026-12-13 — the zero-DBU source read shipped without Spark: vended delta-rs

The delta sync's read is now `read_engine: delta_rss` +
`storage_credential: vended` (library 0.2.15/0.2.16): UC vends a short-lived,
table-scoped SAS per run (the temporary-table-credentials API, keyed by table_id),
and delta-rs reads the Delta log and data over HTTPS with it — no storage identity
presented anywhere, no warehouse statements, **0.0 warehouse seconds per sync**
(live: a 59s run moving 120k events). The blocker that parked this among the
rejected alternatives — `catalogManaged` — was cleared by making the source plain
Delta: UC auto-upgrades managed tables to catalogManaged at CREATE (declaring it
`unsupported` is rejected outright), so the setup asset drops the feature right
after the CREATE and polls the log until delta-rs loads the head (~2s publication,
measured). Versions below the drop commit stay permanently unloadable to the
kernel, so a first run baselines at the first readable version (0.2.16) — honest,
since those commits are protocol-only with zero data rows. The trade: the delta
source left the `databricks_uc` catalog (no UniForm face), so StarRocks serves the
delta *target* instead of the source — the free-read premise moves from "SR reads
the source" to "the sync itself reads for free; SR reads what it serves". The
other four sources keep their UniForm + SQL-engine reads (~2–8s per sync,
unchanged). What still costs DBUs in the demo loop: the make-change write
(~1–2s), the four SQL-engine syncs, and the setup statements.

**The write side is closed by UC itself (proven live 2026-12-13):** the
temporary-table-credentials API refuses `READ_WRITE` for the plain-Delta source —
`Table … cannot be written from outside of Databricks Compute Environment due to its
kind being TABLE_DELTA. Only TABLE_EXTERNAL… can be written externally.` The gate is
the table KIND (not catalogManaged — the dropped feature changed nothing here): UC
vends read credentials for managed tables but never write ones. The only externally
writable kind is TABLE_EXTERNAL, which needs customer-owned storage the SP cannot
register (no CREATE EXTERNAL TABLE) — and direct-to-storage commits are impossible on
UC's system-managed `__unitystorage` paths, which no customer identity can reach
(verified: the vended account is not in the customer's subscription; a delta-rs
write would also lack any access channel). So the zero-DBU boundary is: reads free,
writes always Databricks compute — the make-change's ~1–2s of warehouse is the floor
for this architecture.

##### 2026-12-18 addendum: CDF over Delta Sharing — the third read engine, zero DBU end to end

Infra's open share (`open_sharing_test`) turned the read side from "zero-DBU
delta-rs over vended credentials" into "zero-DBU over a governed share" — no
storage identity, no vended tokens, no warehouse, and **no dependency on the
source's table shape**: the sharing engine reads catalogManaged Delta natively
(UC tracks versions server-side), so the demo's delta source returned to
catalogManaged-without-UniForm — the real tables' shape — and the plain-Delta
experiment retired.

Usage (library 0.2.26):

```yaml
read_engine: delta_sharing
sharing_profile: /secrets/sharing/open_sharing_test.share   # recipient profile JSON, mounted read-only
sharing_share: open_sharing_test
```

`core/sharing_reader.py` mirrors the SQL reader's surface (`get_current_version`,
`get_row_fields`, `read_changes`, `iter_snapshot_rows`, `rows_match_fields`) and
`sync.py` dispatches it as the light engine (`sql_engine or sharing_engine`) across
all branch sites — vended credentials still pair with delta_rss only, and the
engine requires both sharing fields (validated at config time). Rejected
credentials (401/403) surface as `SharingCredentialError` with the
download-a-fresh-profile hint. Three contract facts the tests encode:

- CDF **must** pass `use_delta_format=True` — columnMapping sources reject the
  default arrow format.
- Timestamps render in the same microsecond `Z` format as the delta-rs path, so
  target schemas and the wire contract are unchanged.
- First runs read the **current snapshot** as inserts (sharing has no
  earliest-available-version primitive to backfill from 0), matching the SQL
  engine's baseline.

Live verification 2026-12-18: row-for-row parity with `table_changes()` across a
1.1M-row range (~4.8x faster on big diffs), all five demo syncs rebuilt and
delivered through the share. The prototype also caught two library bugs — a
watermark ahead of the source now **fails loudly** (drop-and-recreate used to
silently skip changes), and state reads order by append time, not version
("freshest APPEND wins") in all four backends.

**Sharing does not reopen the write side.** It is read-only by protocol; delta-rs
writes would still need storage RBAC the SP must not have. Zero-DBU writes remain
closed — the reverse-ETL targets (RisingWave, Postgres, StarRocks) still receive
rows through the demo's own Kafka topics, and the StarRocks *read* path gained the
share's Iceberg face (`databricks_share` external catalog, 18 of 20 tables,
zero-DBU queries) alongside the existing `databricks_uc` IRC catalog.

---

#### 6. How to verify against the billing system

`system.billing.usage` has SKU-level detail — **verified runnable on
2026-10-14** (the POC's SP has billing access). The demo warehouse
(`risingwave-poc`, 2X-Small) bills on `PREMIUM_SERVERLESS_SQL_COMPUTE_EU_NORTH`
(per-second serverless, no idle burn despite `warehouse_type: PRO`):

```sql
-- warehouse-attributed DBUs per day
SELECT usage_date, sku_name, SUM(usage_quantity) AS dbus
FROM system.billing.usage
WHERE usage_date >= '2026-10-12'
  AND usage_metadata.warehouse_id = '4d06eca1e71a9ccc'
GROUP BY 1, 2 ORDER BY 1, 2;
```

Actuals while the sync still ran `table_changes()` on the warehouse: **4.97 DBUs
(Oct 12), 0.45 (Oct 13)** — all serverless SQL, no other SKUs. That includes any
dbt/other statements on the same warehouse (billing does not attribute
per-statement), but the sync was the repeated per-change offender; from
2026-10-14 the sync reads the change feed and writes the watermark on OSS Spark
(zero DBUs), leaving only the make-change SQL and the one-time setup/seed DDL.
Note billing rows lag roughly a day, so the first zero-DBU days are not visible
in this table yet.

---

#### 7. Not verified

- No `system.billing.usage` query had been run against the workspace when the
  cost statements were written; on 2026-10-14 the query in section 6 ran
  successfully (the SP has billing access) and confirmed the warehouse bills on
  serverless SQL only. Specific DBU **rates** are still deliberately not quoted
  here; they differ by SKU, region and the account's EUP, and the docs' pricing
  pages change.
- The zero-DBU sync backend is **built and verified end-to-end for all three
  syncs, on the laptop and inside the container** (section 5, status + full-loop
  result). The demo page drives the zero-DBU path in the rebuilt container
  (pyspark 4.0.4 + delta-spark 4.0.0, Ivy cache pre-warmed in the image).
- The Kafka-produce side now **verifies delivery**: `_produce_to_kafka` collects
  per-message `on_delivery` errors and bounds `flush()` at 120s, raising before
  the watermark MERGE if anything failed — previously a silent produce failure
  would still advance the watermark and lose those events. Verified both
  directions on 2026-10-14: against a dead bootstrap port the run fails
  (`Kafka delivery ... 1 undelivered after 120s`) with the watermark unchanged,
  and the immediate retry against the real broker delivers the same event and
  advances the watermark (self-healing replay).
- The Kafka-produce side of the sync does not inspect delivery results
  (`flush()` without callbacks), so a silent produce failure would still advance
  the watermark — a known gap, unchanged from the SQL-based backend.
- The state-table fix from section 5 is **applied and verified** (code change +
  live cross-writer test on the `cdf` state table). The `orders` and `avro` state
  tables still carry the old UniForm properties until their next reset + setup.
- Reading the change feed through Unity REST vended credentials instead of direct
  storage credentials: not tested.
- Specific DBU rates are deliberately not quoted here; they differ by SKU, region and
  the account's EUP, and the docs' pricing pages change.

#### Sources

- Databricks docs: Unity Catalog credential vending for external system access
  (<https://docs.databricks.com/aws/en/external-access/credential-vending>)
- Databricks docs: Access Databricks tables from Apache Iceberg clients
  (<https://docs.databricks.com/aws/en/external-access/iceberg>)
- Databricks docs: Cross-engine attribute-based access controls — the page that
  documents the serverless charge for ABAC enforcement
  (<https://docs.databricks.com/aws/en/external-access/cross-engine-abac>)
- Databricks blog: Secure External Access to Unity Catalog Assets via Open APIs
  (<https://www.databricks.com/blog/secure-external-access-unity-catalog-assets-open-apis>)
- delta-rs PR 4498 / issue 4474: CDF scans deliberately rejected on column-mapping
  tables (<https://github.com/delta-io/delta-rs/pull/4498>)
- delta-rs issue 3689 / PR 3467: kernel-based CDF reader, open
  (<https://github.com/delta-io/delta-rs/issues/3689>)
- delta PR 1358: change-feed reads on column-mapping tables without rename/drop
  (<https://github.com/delta-io/delta/pull/1358>)

---

## Document 10: `docs/poc/REVERSE_ETL_DEBEZIUM_JDBC_SINK.md`

**Original source:** `docs/poc/REVERSE_ETL_DEBEZIUM_JDBC_SINK.md`

### Reverse-ETL CDF POC: Debezium JDBC sink into Postgres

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

#### 1. Goal and outcome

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

#### 2. Architecture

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

#### 3. Decision log (how we got here)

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

#### 4. Message format

This section describes the default format, Kafka Connect JSON with the schema embedded in each message, which
`cdf` and `orders` use. A sync with `encoding: avro` sends the same envelope as Avro with the schemas in a
registry (section 14.1.1).

##### 4.1 What the Debezium JDBC sink requires

Verified in the Debezium source (`KafkaDebeziumSinkRecord` in the `debezium-sink` module):

- A record is treated as a Debezium message if its **value schema name** is a Debezium envelope name
  (following the `<server>.<schema>.<table>.Envelope` convention), **or** the schema has no name but has an
  `op` field.
- A record is a delete when `op` is `"d"`. For a delete the row is read from `before`; otherwise from `after`.
- The record **key** must be a primitive or a `Struct`. With `primary.key.mode=record_key` the key struct
  supplies the primary key columns.
- Deletes are applied only when `delete.enabled=true` **and** the primary key mode is `record_key`,
  `record_value` or `record_header`.

##### 4.2 Schema names used

Built from the sync's config (`ReverseEtlSyncConfig.envelope_schema_name` =
`<sync_name>.<schema>.<source_table>`), shown here for the POC:

```
reverse_etl_cdf.sr_poc_external.reverse_etl_cdf_source.Envelope   value (the envelope)
reverse_etl_cdf.sr_poc_external.reverse_etl_cdf_source.Value      before / after row struct
reverse_etl_cdf.sr_poc_external.reverse_etl_cdf_source.Key        key struct
```

##### 4.3 Row columns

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

##### 4.4 Example: an insert (`op = "c"`)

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

##### 4.5 Where the events come from

`_to_debezium_events()` (unchanged) turns Databricks CDF rows into one logical event per change: CDF's
`update_preimage` + `update_postimage` pair collapses into a single `u` event, and CDF's four `_change_type`
values map to Debezium's `c`/`u`/`d`. The key column is cast to an integer because the Databricks Statement Execution
API returns numerics as JSON strings (timestamps are formatted in the query, section 4.3). See [`REVERSE_ETL_CDF_POC_PLAN.md`](REVERSE_ETL_CDF_POC_PLAN.md) section "3c" for the full reasoning.

##### 4.6 Key: why `rid` and not `id`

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

#### 5. What was changed in the repo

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

#### 6. The `kafka-connect` compose service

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

#### 7. The connector and the Dagster asset

Asset: `reverse_etl_cdf_jdbc_sink` (group `reverse_etl_cdf`), dependencies
`reverse_etl_cdf_topic_setup` and `reverse_etl_cdf_to_kafka`.

Behaviour:

1. Waits for the Connect REST API (`KAFKA_CONNECT_URL`, default `http://kafka-connect:8083`) for up to 120 s.
2. `PUT /connectors/reverse_etl_cdf_sink/config` with the generated config. PUT is idempotent: it creates
   the connector or updates it. A non-2xx response raises with the response text (truncated).
3. Polls `/status` for up to 90 s until the connector **and** its task are `RUNNING`. If anything reports
   `FAILED`, the asset fails with the first 1500 characters of the trace.
4. Records connector name, topic, target table and states as run metadata.

##### Connector configuration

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

#### 8. Security and compliance notes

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

#### 9. How it was verified

##### 9.1 Build-time

- `python3 -m py_compile` on all changed Python files.
- `docker compose config -q` (compose file valid).
- `docker compose build kafka-connect`: the in-build checksum check printed `OK`.

##### 9.2 Worker smoke test (local Redpanda + `kafka-connect`)

- Container reached `healthy`.
- `GET /connector-plugins` listed `io.debezium.connector.jdbc.JdbcSinkConnector` (sink, 3.7.0.Final).
- Worker log showed the config-provider, allowlist and override-policy settings applied; no errors.
- `_connect_configs`, `_connect_offsets`, `_connect_statuses` created on local Redpanda.

##### 9.3 End-to-end connector test with no external systems

Used a throwaway `postgres:17-alpine` container (trust auth) on the compose network and a local Redpanda topic,
with the **exact config the asset generates** (only topic, table name and Kafka bootstrap changed for the test):

1. Generated three insert events with the real `_to_debezium_events()` + `_build_connect_json_message()`, produced
   them with `rpk`, registered the connector. Result: connector and task `RUNNING`; table auto-created as
   `id bigint not null` (primary key at that time; the key is now `rid`, section 4.6), `value text`,
   `updated_at text` (since changed to a timestamp, section 4.3); three rows present. This also proved that
   `${env:POSTGRES_PASSWORD}` resolves when the variable is empty.
2. Produced an update (id 2 -> `two-v2`) and a delete (id 3). Result: id 2 updated, id 3 removed.
3. Cleaned up afterwards: connector deleted, test topic deleted, scratch Postgres removed, containers stopped.

##### 9.4 Live run

The first live run (2026-10-02) ran the seed script and then the Dagster job; it exercised the external SASL_SSL
cluster, which the local tests could not. Later live verification is recorded where each feature is described:
the `rid` key (4.6), schema evolution (10.1), the notebook (10.3), column drops and type changes (10.4), and
the reset job (14.3).

---

#### 10. How to run the demo

##### One-time

1. Start the script runner from a **devbox shell** so the environment is loaded: `./bin/0_script_runner.sh`
   (port 4001). The shell must export `KAFKA_OUTPUT_SASL_USERNAME` and `KAFKA_OUTPUT_SASL_PASSWORD`, because
   compose passes them to the Connect container, and it starts host Postgres.
2. Script runner: **Start all services** (`1_up.sh`). Tick **Offline** if on VPN; this skips the rebuild and reuses
   the locally built images, including `risingwave-test-kafka-connect`. Wait about a minute for `kafka-connect`
   to be healthy (`docker compose ps kafka-connect`).
3. Dagster (http://localhost:3000), Jobs, `reverse_etl_cdf_setup_job`, Launch. This creates the Databricks
   source and watermark tables, creates the topic, runs a first sync (empty at this point, so it only records the
   table version as the watermark), creates the RisingWave table, registers and starts the connector, and last runs
   the seed asset `reverse_etl_cdf_seed` (insert, update, delete in Databricks; the rows are not synced yet).
4. Dagster: materialize `reverse_etl_cdf_to_kafka` (or run the notebook, section 10.3) to sync the seed rows.

##### Every time after

1. Change the Databricks table (insert / update / delete).
2. Materialize **only** `reverse_etl_cdf_to_kafka` in Dagster (or run the notebook, section 10.3, or the Dagster job
   that triggers it, section 10.6; use one trigger per change, since they share a watermark). The connector is already running and consumes the new
   messages continuously, so the whole job does not need to run again.

The Databricks -> Kafka step is manual. The only thing that runs on a schedule for this pipeline is the sink
health check (section 11); the other existing schedules and sensor are for dbt and ML.

##### Starting a new demo from a known state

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

##### Seeing the Kafka messages

In Dagster, open the latest materialization of `reverse_etl_cdf_to_kafka` (Assets, Events tab, or the run's
log). Its metadata has `kafka_messages` (payloads of up to 50 messages) and `kafka_messages_raw` (the first
three messages exactly as sent, with the embedded `schema` listing the table's columns and types, and the
`payload`). `kafka_messages_raw` is empty on a run with no changes. For an Avro sync `kafka_messages` shows the same payloads and
`kafka_messages_raw` shows each message as hex (`key_hex`, `value_hex`): the zero byte, the 4-byte schema id and the
Avro payload.

##### Checking results

```bash
# Connector and task state
curl -s localhost:8083/connectors/reverse_etl_cdf_sink/status

# Rows in the target
psql -h localhost -U postgres -d postgres -c "select * from reverse_etl_cdf_target order by rid"
```

##### Images needed (VPN note)

No new pulls are needed once the image is built. A rebuild (`docker compose build kafka-connect` or
`up --build`) pulls `quay.io/debezium/connect:3.7.0.Final` and `maven:3.9-eclipse-temurin-17` (the stage that
resolves the Avro converter from Confluent's Maven repository) and downloads the JDBC plugin from Maven Central,
so do it off VPN.

##### 10.1 Schema evolution demo (add a column in Databricks)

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

##### 10.2 Migrating an existing RisingWave table to the single topic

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

##### 10.3 Running the sync as a Databricks notebook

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

##### 10.4 Dropping a column or changing a type (tested)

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

##### 10.5 Adding another sync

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

##### 10.6 Triggering the notebook from Dagster, for any sync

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

#### 11. Operating notes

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

#### 12. Troubleshooting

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

#### 13. Known limitations and open items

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
- **Reset is destructive downstream.** It removes the topic, connector and target copies and clears the watermark;
  Databricks source/state tables are preserved and validated for reuse by setup. Seeded demo sources are then
  truncated and refilled, so it remains meant for the sandbox schema only.
- **Table created by the sink.** `schema.evolution=basic` auto-creates the table; there is no explicit DDL or
  migration for it.
- **Internal topics on local Redpanda.** The Connect worker depends on the local Redpanda; if its volume is
  wiped, the connector registration is lost and the asset must be re-run (the consumer group offsets on the
  external cluster remain, so a re-registered connector resumes where it left off).
- **Retired topic remains.** `rw_poc_reverse_etl_cdf_out` still exists on the staging cluster, unused.

---

#### 14. Investigations and designs not adopted

##### 14.1 Schema registry (Avro) instead of embedded JSON schema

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

###### 14.1.1 The `avro` trial (built 2026-10-05)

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

###### 14.1.2 Cost of a sync on Databricks (measured 2026-10-07, billing read 2026-10-08)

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

##### 14.2 Kafka delete permissions

Checked with throwaway objects only (a `..._permtest` topic and a `rw-poc-permtest-*` consumer group, never the
real ones). The principal can create and delete topics and delete consumer groups on the staging cluster. Deletes
are asynchronous: the topic stayed listed for about 6 seconds. The reset job (14.3) relies on this.

##### 14.3 Reset and rebuild (current)

`reverse_etl_cdf_reset_all` (`orchestration/assets/reverse_etl_reset.py`) is one asset that the
`reverse_etl_cdf_rebuild_job` chains ahead of setup; materialize it alone for teardown without rebuilding. It runs
these steps in order:

1. Delete the connector from Kafka Connect.
2. Drop the RisingWave table `reverse_etl_cdf_target`.
3. Drop the Postgres table `reverse_etl_cdf_target`.
4. Delete the consumer group `connect-reverse_etl_cdf_sink` (retried while the connector's consumer
   leaves it) and the topic `reverse_etl_cdf_topic`, then wait until the topic is gone from the
   metadata, since topic deletes are asynchronous.
5. For an Avro sync, delete its two registry subjects (soft, then permanent).
6. Clear this sync's watermark and the location cache, preserving both Databricks tables.

Setup validates their metadata and reuses compatible tables. Missing tables are created; an incompatible
demo-owned table is dropped and recreated, while an incompatible external source fails untouched. Seeded demo
sources then run `TRUNCATE` plus one final-row `INSERT`, and the sync emits a forced current-version snapshot
rather than replaying old CDF or topic history. Every step tolerates a missing object, so a half-finished reset
can be run again. A guard refuses names outside `reset_name_prefixes` and the configured reset schema.

The rebuild finishes with `<sync>_initialized`: JDBC lag must be zero and every selected target must contain the
snapshot row count (with StarRocks Routine Load caught up where selected). A materialization alone is therefore
no longer mistaken for a fully initialized demo.

##### 14.4 Discussed and not built, and the Dagster component (built)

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

##### 14.5 Protobuf instead of Avro (investigated 2026-11-09, not built)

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

#### 15. References

- Debezium JDBC sink connector documentation (`debezium.io`, JDBC connector reference).
- Debezium source: `debezium-sink` module, `KafkaDebeziumSinkRecord` (envelope detection, delete handling).
- Maven Central: `io.debezium:debezium-connector-jdbc` (plugin archive and published checksums).
- Redpanda docs: "Deploy Kafka Connect in Docker" / "Deploy Redpanda Connectors in Docker".
- Confluence, "Auto CDC API PoC" (space DnA, page 1088651694): the Delta + Change Data Feed + Auto CDC bridge for
  SCD2 history, compared in section 14.1.2.
- drt, a reverse-ETL tool tried against the same source table: [`docs/poc/REVERSE_ETL_DRT_COMPARISON.md`](REVERSE_ETL_DRT_COMPARISON.md).
- In this repo: [`docs/poc/REVERSE_ETL_CDF_POC_PLAN.md`](REVERSE_ETL_CDF_POC_PLAN.md), `dbt/models/sink_funnel_to_postgres.sql`,
  `orchestration/assets/postgres_sink_setup.py`.

---

## Part II — Design and release records

These are decision and migration records, not a replacement for the current component source. Proposed topic/bootstrap/target-component behavior in these documents must not be attributed to released library 0.2.22.

## Document 11: `docs/poc/REVERSE_ETL_RELEASE_DESIGN.md`

**Original source:** `docs/poc/REVERSE_ETL_RELEASE_DESIGN.md`

### Reverse-ETL release design: the sync outside the demo

Status: **proposed** (2026-10-26), not implemented. This is the design for releasing the
reverse-ETL sync to another team working in a different project. It builds on the completed
decoupling plan (`REVERSE_ETL_COMPONENT_DECOUPLING_PLAN.md`) and reuses its decisions: the
sync/targets seam (section 13), the state backends (section 12, D15), the health check's home
on the targets side (D19). It **revises** the plan's naming rule (section 11) for the release
components — see the derivation policy below; the demo keeps the explicit blocks.

*2026-11-05: the demo default `state_backend` flipped to `delta` after this was written — every demo
sync now keeps its watermark in its own UC Delta table (`reverse_etl_<label>_state`, read and written
by delta-rs over ADLS with no warehouse compute beyond the one-time DDL statement); the postgres and
duckdb backends remain for other deployments. The text below is unchanged.*

#### Goal

A team in another project wants one Databricks table's changes on a Kafka topic — and,
optionally, the prebuilt targets. They get it by dropping YAML files into their Dagster `defs/`
directory; the project's defs loader (`load_from_defs_folder`) merges them with no glue code.
Nothing they load may import demo code.

#### Naming policy: minted names are derived, owned names are typed

The plan's section-11 rule ("external names explicit") is replaced by a sharper line for the
release components — **who mints the name**:

- **Typed — names of things that exist independently of this component**: the label `name`,
  `catalog`, `schema_name`, `source_table`, `key_column`, `state_backend`, a topic the team's
  platform already provisioned, the DuckDB mirror's file path. We cannot know these; typing
  them is the contract. (`state_backend` is a decision rather than a name, but it is the
  author's to make — a closed enum, load-time validated, so explicitness costs nothing.)
- **Derived — names this component mints**, everything `reverse_etl_<name>[_<role>]`:
  `sync_name`, `kafka_topic` (when the component creates it), `connector_name`,
  `postgres_table`, `risingwave_table`, the envelope schema name, and all Dagster object names.
  A hand-typed minted name is how typos mint accidental identities; derivation makes the whole
  family consistent by construction. Evidence the defaults are right: every one of the demo's
  five YAMLs types exactly what `reverse_etl_<name>[_<role>]` produces.

Every derived field keeps an explicit override — not for daily use, but for migrations
("rename the label, keep the watermark") and for fitting an existing estate. Two instances
must not share a `name` (their derived names would collide) — the same constraint the demo's
five distinct labels already live under.

Labels are the only thing a rename touches, and renames are handled per field: Dagster-internal
names follow the label freely; minted external names are covered by the watermark guard below;
recreating a connector or target table under a new derived name is recoverable (the new object
backfills or is created fresh; the old one lingers until deleted).

#### The shape: one YAML per concern

Four components. The sync component builds exactly one thing: the sync. Each target is its own
component, so a team takes only what it wants, and the presence of a YAML is the target
selection.

##### The sync component

`ReverseEtlCdfSync`, evolved in place from today's flat component. The minimal YAML types six
facts and nothing else:

```yaml
type: orchestration.components.reverse_etl_cdf_sync.ReverseEtlCdfSync
attributes:
  name: company
  catalog: de_dev
  schema_name: their_schema
  source_table: dim_company        # must already exist; never created by the component
  key_column: Company_ID           # required, no default outside the demo
  state_backend: postgres          # or duckdb — required: the author's decision, not a default
```

*(2026-11-05: the backend enum grew a `delta` option and the demo default flipped to it — see the
note at the top of this doc; `state_table` is now the per-sync `reverse_etl_<label>_state` name,
resolved through state_catalog/state_schema.)*

The state's connection is deliberately absent from this file: the library's connection function
reads the Postgres variables from the environment (the env contract below), and the
deployment's Vault supplies their values. The YAML alone is the whole story — nothing to
create, no file to write. The chain: YAML names the backend → the connection function reads
env (`POSTGRES_HOST`/`PORT`/`USER`/`PASSWORD`/`DB`) → Vault supplies the values.

Everything else defaults or derives:

| Field | Default / derivation |
|---|---|
| `sync_name` | `reverse_etl_<name>` — watermark key + Debezium envelope prefix |
| `kafka_topic` | `reverse_etl_<name>_topic`; override + `create_topic: false` to produce to an existing topic |
| `create_topic` | `true` |
| `encoding` | `json` (avro registers schemas under `<topic>-key`/`-value`) |
| `schema_registry_url` | the staging registry URL |
| `state_table` | shared `reverse_etl_sync_state`, keyed by sync_name; override for a per-sync table |
| `state_path` | required when `state_backend: duckdb` (a local file needs no postgres connection) |
| `group_name`, `sync_asset`, job names | `reverse_etl_<name>[_<role>]` |

Builds the sync asset, the topic asset (when `create_topic`), and a small bootstrap job
(topic → sync). Deliberately absent — demo scaffolding, not sync concerns: `source_columns`,
`seed_statements`, `uniform`, `propagate_drops`, the table-setup/seed/make-change assets, the
reset job, `reset_name_prefixes`, `reset_schema`.

**The state.** The state configuration names *where* the watermark lives; the watermark itself
(`last_commit_version`, `last_schema`) is runtime data in that store, never config — the YAML
is read once at code-location load, and the watermark advances every run. The backend is the
sync author's explicit choice (consequence-bearing: restart semantics, a postgres dependency,
the DuckDB single-writer rule; SQLite was considered for that rule and deferred — see Deferred);
which Postgres *instance* is never the YAML's business — the
library's connection function reads the instance from the environment, and Vault supplies the
values (the env contract below). Each run:
`require()` (Postgres fails with the DDL if the table is absent; DuckDB creates its file),
`read(sync_name)` (empty = first run, which starts from the table's current version — no
history replay), emit only versions after it to Kafka, `write` the new one. A run that dies
before the write leaves the watermark unmoved, so the next run replays the same versions —
safe because targets upsert by key. The targets have no state at all; the watermark is
exclusively sync-side.

**The watermark guard (renames must fail loudly).** Deriving `sync_name` from `name` has one
dangerous case: a label rename (or an override typo) changes the watermark key, `read()`
returns empty, and the sync silently restarts from the table's current version — skipping
every change since. Hand-typing does not prevent this; a typo causes the same silent restart.

Guarding it needs an identity that does *not* move on rename — and `label` is not one: both
`sync_name` and `label` derive from `name`, so a rename changes both and no stored row matches
either new value. The stable anchor is the **source table**: the state store records
`source_fqn` (and `label`, for the message) alongside `sync_name`, and when `read()` comes back
empty the run looks up rows for the same `source_fqn`:

| this run's `sync_name` | rows found for the same source, under another key | result |
|---|---|---|
| derived | also derived-named | **error** — the rename message below |
| derived | explicitly named | **error** — "this derived name collides with a deliberate sync; set `sync_name` explicitly" |
| explicit (pinned) | anything | **warn and proceed** — a deliberate identity; covers a pinned rename and a legitimate second sync on one table |
| either | none | proceed — genuinely fresh |

> watermark exists for `de_dev.sr_poc_external.dim_company` under
> `sync_name='reverse_etl_company'` (label `company`), but this instance derives
> `reverse_etl_company_v2` — the label was renamed. Pin `sync_name` in the YAML to keep the
> watermark, or delete the old rows to start fresh.

Whether `sync_name` was derived or pinned is config knowledge: the component records
`sync_name_explicit` on the config. The schema change is additive — nullable `source_fqn` and
`label` columns; legacy rows (NULL) match nothing, so no false positives, and the next sync run
repopulates them. With the guard, derivation is strictly safer than typing.

##### The target components (one per target)

**RisingWave** — the only target that composes the envelope name, and the only one allowed
`source_fqn` (its CREATE reads the source's columns and types once — the seam's single
composition input):

```yaml
type: orchestration.components.reverse_etl_targets.ReverseEtlRisingwaveTarget
attributes:
  name: company
  source_fqn: de_dev.sr_poc_external.dim_company
  key_column: Company_ID
```

Derived/matched: `kafka_topic` (`reverse_etl_<name>_topic`, same derivation as the sync — they
match by construction), `sync_name` (derivation input for the envelope), `risingwave_table`
(`reverse_etl_<name>_target`), `envelope_schema_name` =
`f"{sync_name}.{schema}.{table}"` composed from `sync_name` + the last two components of
`source_fqn` — the same formula the sync side uses, so the Avro registration byte-matches by
arithmetic, not discipline. Overrides: `kafka_topic`, `sync_name`, `risingwave_table`,
`encoding`, `schema_registry_url` — override on one side only if you override on both.
`deps: [...]` is optional ordering. `scan.startup.mode='earliest'` covers message order — it
does not cover topic *existence*: materialize the sync's bootstrap once before a target's first
materialization, or add the topic asset to `deps`. Builds the RisingWave table asset.

**Postgres** — the Debezium JDBC sink plus the sink health check with its job and schedule
(D19: the check watches the connector and its lag, so it exists only when this YAML does):

```yaml
type: orchestration.components.reverse_etl_targets.ReverseEtlPostgresTarget
attributes:
  name: company
  key_column: Company_ID
```

Derived: `connector_name` (`reverse_etl_<name>_sink`), `postgres_table`
(`reverse_etl_<name>_target`), `kafka_topic` (same derivation as the sync), `sink_tasks_max`
(1). The health job/schedule names derive from `name`. The connector's coordinates come from
the environment only (`HOST_POSTGRES_URL`/`POSTGRES_USER`, password `${env:POSTGRES_PASSWORD}`
resolved by the Connect worker — see the Postgres section below; no JDBC fields in this YAML).
`deps` optional. The check's cadence
is optional `health_cron` (default: the library's 5-minute cron). One schema check rides with
implementation: the connector maps the table via `collection.name.format` with no schema, so
verify a schema-qualified `postgres_table` (`myschema.my_table`) flows through cleanly —
otherwise this YAML grows a `postgres_schema` field. *(Verified live 2026-10-26: a
schema-qualified `collection.name.format` creates the table in the named schema with rows
flowing — connector 3.7.0.Final on Connect 4.3.1 — so no `postgres_schema` field; pinned by
`test_a_schema_qualified_table_flows_through_collection_name_format_verbatim`.)*

**DuckDB** — the stateless local mirror (drains the topic, latest event per key, tombstones on
`op=="d"`, table named after the topic):

```yaml
type: orchestration.components.reverse_etl_targets.ReverseEtlDuckdbTarget
attributes:
  name: company
  key_column: Company_ID
  duckdb_target_path: /workspace/company_mirror.duckdb
```

The path is typed — it is a deployment decision, not a minted name (the default mount in this
repo is `/workspace`, but a team's project mounts its own). Consumer group:
`<name>-duckdb-target` — rename-safe, because the mirror reads from `earliest` and never
commits offsets. `deps` optional. It is a dev mirror with a stated ceiling: it re-reads the
whole topic every run (O(events ever), no committed offsets), so point it at PoC-volume topics
— not a high-rate production topic.

#### The wire contract

Values that must agree across files, and how agreement is guaranteed:

- **Matched by construction** (both sides derive from the same `name`): `sync_name`,
  `kafka_topic`, the envelope schema name (same formula over `sync_name` + `source_fqn`), and
  the defaults of `encoding` / `schema_registry_url`. A seam test pins envelope-formula
  equality across the two sides.
- **Must agree, typed on each side**: `key_column`. And `kafka_topic`, `encoding`,
  `schema_registry_url` when either side overrides them — override on one side, override on
  both; the repetition is the contract made visible.
- **One-sided**: `source_fqn` (RisingWave only). The postgres and duckdb targets carry no
  source knowledge at all.

What the per-target split deletes from today's merged shape: the `targets: [...]` selection
list and its validation (YAML presence *is* the selection); `sync_asset`/`topic_asset` from
the targets config (the builders' hardcoded `deps=[topic, sync]` lines become each YAML's
`deps` field, so a target no longer knows the sync exists); `sync_name` from the postgres and
duckdb targets — the builders touch it only for Dagster-internal naming, which moves to
`label`. The RisingWave target regains `sync_name` — as a
derivation input for the envelope, not an identity of its own.

#### Which Postgres does the postgres target write to?

No Dagster resource. The sink asset declares no resource keys — it POSTs a connector config to
Kafka Connect (its REST URL read from env); the connector itself opens the JDBC connection. The
coordinates come from
environment variables (`reverse_etl_debezium_sink.py`): `connection.url` from `HOST_POSTGRES_URL`,
`connection.username` from `POSTGRES_USER`, and `connection.password` stays the literal
`${env:POSTGRES_PASSWORD}`, resolved by the Connect worker — the password never passes through
Dagster. The state's Postgres is likewise env-fed — the design has no resource layer at all (see the env
contract).

Decision (reversed after checking the destination's conventions): the coordinates stay
env-only — no `jdbc_url`/`jdbc_user` in the YAML. One defs.yaml deploys to both staging and
production (the workspace copies the matching `container_context.<env>.yaml` per target), so an
environment-specific value must never live in a component YAML; a filled-in URL would make a
branch deploy write to production's database. The YAML's silence is the contract: the
database's identity is a deployment fact, and the workspace's home for those is env and Vault.
If a code location ever needs multiple postgres targets, the workspace-aligned pattern is a
logical name resolved against a root map (the `databricks-workspaces.yaml` pattern), not
literal URLs.

#### The env contract

The components declare **no Dagster resources at all** — matching the destination, where no
project binds any. Connections resolve through library-internal, env-fed functions
(`reverse_etl_connections.py`): the sync asset, the target builders, and the hooks take what
they need from functions that read `os.environ`, and the assets declare no
`required_resource_keys`. The environment is the only place coordinates live, because it is
the only layer that differs per deployment: the same defs.yaml deploys to staging and
production, and the workspace provisions env per environment (Vault → External Secrets
Operator → `container_context.<env>.yaml`).

| Consumer | Env the connection functions read (verified in code where noted) |
|---|---|
| Sink connector assembly | `KAFKA_OUTPUT_BOOTSTRAP` (**required** — the assembly raises without it), optional `KAFKA_OUTPUT_SASL_USERNAME`/`_MECHANISM`/`_PASSWORD` |
| Connector JDBC coordinates | `HOST_POSTGRES_URL`, `POSTGRES_USER`; the password stays `${env:POSTGRES_PASSWORD}`, resolved by the Connect worker |
| delta-rs ADLS reads | `DATABRICKS_AZURE_CLIENT_ID` / `DATABRICKS_AZURE_TENANT_ID` / `DATABRICKS_AZURE_CLIENT_SECRET` — bare key names; service principal, never a SAS token |
| State Postgres (the sync's watermark) | `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD` — the names in today's `get_postgres_connection` (`postgres_sink_setup.py:26-56`). The released function keeps these names but drops the `/.dockerenv` sniffing: `POSTGRES_HOST` becomes **required** (verified: `host.docker.internal` doesn't resolve on the macOS host, so no single default serves both sides) — the demo sets it per-context via compose on the dagster services, and the other four are explicit in the demo's `.env` (step 7) |
| RisingWave, Dagster-side Kafka clients, Databricks API, Kafka Connect REST | the remaining variables, enumerated per connection function as each is converted — the full table is the library README's env contract |

Everything env-adjacent that is *not* a credential stays in YAML or config: the registry URL
is a config field with an org-specific default, the DuckDB path is typed, topic names are
derived. The rule is the same one the YAMLs follow: names and decisions in files, values in
the environment.

**Why zero resources, given `Definitions.merge`.** The merge raises when two merged
`Definitions` carry different objects under the same resource key — component-shipped defaults
could neither be overridden by a team nor coexist across our own components. Env-direct
sidesteps the machinery entirely: nothing to merge, nothing to conflict, nothing for a team to
learn.

**A team's Python footprint: zero files.** Adoption is exactly the ingestion components'
story: drop the YAMLs, and SRE provisions the environment. Customization is env-shaped —
different instances mean different variable values, not different classes. The project layout:

```
their_project/
  definitions.py                  # @definitions + load_from_defs_folder — untouched, ~8 lines
  src/<team>/defs/
    reverse_etl_company_sync/defs.yaml
    reverse_etl_company_risingwave/defs.yaml
```

Note the asymmetry between the two Postgres writers — both env-fed, through different
processes: the state's Postgres is reached by the Dagster run's own process (the sync asset's
connection function), while the sink target's Postgres is reached by the Kafka Connect worker
via the connector's JDBC config. Two different writers, two different env scopes, neither
passing through YAML or a resource layer.

#### Home in the production workspace

The component's destination is a shared library in `dagster-workspace` — the same shape as its
existing `kaizen-dagster-databricks` and `kaizen-dagster-dbt`: `libraries/kaizen-dagster-reverse-etl/`
with the components under `src/kaizen_dagster_reverse_etl/components/`, consumed by team
locations as `type: kaizen_dagster_reverse_etl.components.…` YAMLs in
`src/<team>/defs/<name>/defs.yaml`. The workspace boundary rule ("official `dagster-*` packages
provide integration mechanics; internal libraries provide Kaizen-specific behavior") is the
import-hygiene guarantee stated as policy.

- **Wiring.** Workspace projects load with `@definitions` + `load_from_defs_folder`; this repo
  assembles `Definitions.merge` + `load_defs`. The components are wiring-agnostic —
  `build_defs()` runs identically under either — so the demo keeps its wiring and a
  compatibility test (below) pins the production load path.
- **Versions.** The demo develops on dagster 1.13.26; the workspace floor is 1.13.17 (its
  libraries pin `dagster>=1.13.17,<2`). The release library pins the same range; no version
  work is needed. Python: the demo venv is 3.13, workspace locations run 3.14 — the library
  supports both.
- **Validation.** The workspace runs `dg check defs` against the real systems; the components'
  load-time validation (unknown fields, unknown targets, missing required attributes) fits it,
  and a
  future custom check could verify topic existence at configure time.
- **Component YAML conventions.** One folder per component instance; dg generates a `$schema:`
  header per defs.yaml (pre-commit regenerates from the component definitions) which the team
  commits; and the `type:` strings in this doc's examples are this repo's — in the destination
  they read `kaizen_dagster_reverse_etl.components.…`. The governing rule for values: **no
  environment-specific value in a component YAML** — one defs.yaml deploys to stg and prd, and
  per-environment facts (hosts, credentials) live in `container_context.<env>.yaml` and Vault,
  with per-env hosts resolved through root maps keyed by logical names
  (`databricks-workspaces.yaml` + `workspace: newport`). The reverse-ETL components are
  env-only for Databricks (no `workspace:` field; the connection functions read env — the same
  pattern as this workspace's own libraries) — at extraction, consider adopting the
  `databricks-workspaces.yaml` root map so per-env hosts converge on one mechanism.
  Catalog/schema/source names must be stable across environments
  (`target_catalog: de_bronze` hardcoded in the ingestion YAMLs is the precedent); a team whose
  names differ per environment needs the root-map treatment.
- **Infrastructure prerequisites (the open gap).** The workspace's required-infrastructure list
  covers Dagster+, GitLab/Harbor, Vault and Databricks — no Kafka brokers, schema registry,
  Kafka Connect, RisingWave or Postgres. The sync needs Kafka and a registry; the postgres
  target additionally needs a Kafka Connect deployment with the Debezium JDBC plugin; the
  RisingWave target needs production RisingWave. These are platform prerequisites (SRE scope),
  not code; until they land, the sync-only shape is the first release and targets follow their
  infrastructure.

#### The port surface

The library is a specific, enumerated module set (verified against today's imports) — not
"everything under `orchestration/assets`":

`reverse_etl_config` (the base `CdfSyncConfig` and helpers), `reverse_etl_state`,
`reverse_etl_cdf_setup`, `reverse_etl_delta_reader`, `databricks_cost_meter`,
`reverse_etl_topic` (new, step 1), `reverse_etl_risingwave_setup`, `reverse_etl_debezium_sink`,
`reverse_etl_health`, `reverse_etl_duckdb_target`, `reverse_etl_connections` (the env-fed
connection functions that replace today's resource classes), plus the components
(`reverse_etl_cdf_sync`, the new `reverse_etl_targets`) and the slim target configs. Staying
behind: `reverse_etl_defs`, `reverse_etl_demo_assets`, `reverse_etl_demo_hooks`,
`reverse_etl_change`, `reverse_etl_reset`, `reverse_etl_notebook_job`, the drt modules.

Two structural notes. First, the config split is the port's axis: the sync asset's body reads
only base-config fields (verified attribute-by-attribute); the one demo-only access
(`cfg.propagate_drops`) lives in `_propagate_column_drops`, whose only callers are the demo
hooks — so the sync asset retypes to `CdfSyncConfig` (step 2) and the propagation helper moves
to the demo-hooks side. Second, the test kit (`tests/fakes.py`,
`tests/sync_asset/conftest.py`) is the executable proof of the connection seam — after the
env-direct conversion the fakes are injected by patching the connection functions — and ships
with the library as `kaizen_dagster_reverse_etl.testing`, so teams can reuse the fakes in their
own tests.

Optional step 0: group the surface into a subpackage (`orchestration/reverse_etl/`) so the
port is a directory move and the hygiene test is structural. Mechanical import churn across
`definitions.py`, the demo builder, drt and tests; if zero churn is preferred, the step-8 grep
test stands in — but the enumeration above is the checklist either way.

#### Implementation steps

Each step is its own commit on a branch cut from the one carrying this doc, and leaves the
suite, the lint on touched files, and the mutation check green — the decoupling plan's
discipline. Steps 1–2 split what the outline called "sync component"; the order respects the
dependencies (builders' configs before components, components before connections).

1. **Topic bootstrap on the sync component.** Move `_build_topic_asset` out of
   `reverse_etl_defs.py` into a demo-free home (`reverse_etl_topic.py`); `build_demo_defs`
   imports it from there, unchanged in behavior. `ReverseEtlCdfSync` gains
   `create_topic: bool = True`; its `build_defs` appends the topic asset and a bootstrap job
   (topic → sync, `in_process_executor`), named via `dagster_names` (which gains a
   `bootstrap_job` entry — check the anchors referencing the dict). The topic asset exposes
   `topic_partitions`/`topic_config` with `cleanup.policy=compact` as the documented default —
   a Debezium-style change topic wants compaction; the broker default (`delete`) risks
   retention dropping events a lagging consumer has not read. Tests: the component defs
   test asserts the topic asset and job appear, and that `create_topic: false` builds neither.
   Mutation anchors: "the component skips the topic", "create_topic is ignored", "the topic
   config is dropped". Live check:
   rerun a demo setup job through the GraphQL path — the demo now exercises the moved builder.

2. **Derivation policy and the config-class correction.** `sync_name` and
   `kafka_topic` become optional attributes (omitted → `reverse_etl_<name>` /
   `reverse_etl_<name>_topic`; given → verbatim); `key_column` stays required;
   `state_backend` becomes **required** (`postgres` | `duckdb`, validated at load).
   The new config fields — `label` and the guard's `sync_name_explicit` —
   go on **`CdfSyncConfig`**, the class the released component constructs, not
   `ReverseEtlSyncConfig`; and the sync asset retypes from `ReverseEtlSyncConfig` to
   `CdfSyncConfig` (its body is already base-clean — verified attribute-by-attribute; the one
   demo-only access, `cfg.propagate_drops`, lives in `_propagate_column_drops`, which moves to
   the demo-hooks side in this step). (The sync asset keeps its resource keys for now — the
   demo hooks still reach their connections through them; they drop with the env-direct
   conversion in step 7.) The base keeps its
   `state_backend` default for the demo path; the component does not. Tests: the derivation
   matrix (omitted → derived, given → verbatim, `state_backend` missing → load error,
   `state_backend: duckdb` without `state_path` → load error);
   a static pinning test that every `cfg.<attr>`
   accessed in `reverse_etl_cdf_setup.py` exists on `CdfSyncConfig`; and the ripple audit —
   every construction site supplies the new fields (the demo component's `to_config`,
   `tests/sync_asset/conftest.py`'s `make_config`, `tests/fakes.py`, the drt path, which
   inherits through the demo component). Mutation anchors: "sync_name is ignored",
   "state_backend requiredness sneaks back", "the asset reads a demo-only field".

3. **The watermark guard (source-anchored).** `state_table_ddl` gains nullable `source_fqn` and
   `label` columns; both backends' `write()` persist `cfg.source_fqn` and `cfg.label`; a
   `rows_for_source(source_fqn)` lookup lands on the state interface; the sync run's
   precondition implements the decision table above (derived/derived → the pinned rename
   error, derived/explicit → the collision error, explicit → warn and proceed), with the error
   wording pinned for the mutation check. Migration is check-only plus migrate: `require()`
   also validates the new columns and its failure carries the exact
   `ALTER TABLE … ADD COLUMN IF NOT EXISTS …` statements (D15-consistent — a standalone sync
   materialization on a pre-guard table fails with the fix in hand instead of
   `UndefinedColumn` at write time); `create()` performs the migration, so the demo's next
   setup run upgrades its tables. DuckDB files are created fresh with the new DDL — old demo
   state files are recreated, not migrated (disposable, single-writer). Legacy NULL rows match
   nothing and are repopulated by the next run. Tests: both backends × {fresh, legacy row,
   rename error, explicit-overlap warn, collision error}; the wording pinned.

4. **Per-target configs.** Three slim dataclasses — `RisingwaveTargetConfig`,
   `PostgresTargetConfig`, `DuckdbTargetConfig` — each carrying only its target's fields,
   names derived from `label` via `dagster_names`, `deps: tuple[str, ...]`, and (RW only) the
   envelope composed from `sync_name` + the last two components of `source_fqn`. The four
   builders (`reverse_etl_risingwave_setup`, `reverse_etl_debezium_sink`, `reverse_etl_health`,
   `reverse_etl_duckdb_target`) retype to the slim configs; the hardcoded
   `deps=[AssetKey(cfg.topic_asset), AssetKey(cfg.sync_asset)]` lines become `cfg.deps`;
   health job/schedule and duckdb asset/consumer-group naming moves to `label` with slim
   naming `reverse_etl_<label>_<role>`. **The demo bridge**: `build_target_defs` composes the
   slim configs from the merged one passing
   `label = sync_name.removeprefix("reverse_etl_")` (all five demo sync_names conform) and
   `deps=(cfg.topic_asset, cfg.sync_asset)` — so the demo's health job/schedule and duckdb
   asset names stay byte-identical and its target assets keep their deps. One accepted demo
   delta: the duckdb consumer group becomes `<label>-duckdb-target` (was
   `<sync_name>-duckdb-target`) — rename-safe, the mirror never commits offsets.
   `targets_config()` and the five demo YAMLs stay untouched, and `test_targets_defs`'s
   check-spec assertions are the no-rename gate. Tests: per-config field and
   derivation tests; envelope-formula equality (the sync-side property equals the RW-side
   composition given the same inputs); existing builder call sites updated. Mutation anchors
   move to the slim configs ("a derived name is ignored", "the envelope drops the schema
   component", "the bridge strips the wrong prefix").

5. **Target components.** `orchestration/components/reverse_etl_targets.py`: three components
   with minimal required attributes — RW: `name`, `source_fqn`, `key_column`; postgres:
   `name`, `key_column`; duckdb: `name`, `key_column`, `duckdb_target_path` — derived fields
   with overrides (`kafka_topic`, `encoding`, `schema_registry_url`, connector/table names,
   `sink_tasks_max`, `health_cron`), the `deps` field, and the health check + job + schedule
   travelling with the postgres component. Tests mirror the demo component's attribute/defs tests: required
   attributes parametrized, per-component asset sets, golden derived names. Mutation group per
   component ("a derived name is ignored", "the health check is dropped").

6. **Connector schema check (JDBC fields stay out).** The YAML carries no JDBC coordinates —
   reversed after the destination's per-environment rule (see the Postgres section); the
   assembly keeps its env reads (`HOST_POSTGRES_URL`/`POSTGRES_USER`, the password untouched as
   `${env:POSTGRES_PASSWORD}`). Verify a schema-qualified `postgres_table` flows through
   `collection.name.format`; if it does not, add `postgres_schema` (default: the connector's
   default schema) to the config and component. *(Outcome: verified live 2026-10-26 — it does;
   no `postgres_schema` field was added.)* Tests: coordinates assembled from env only;
   the password never interpolated from config. Mutation anchors: "the schema qualifier is
   dropped", "the password is interpolated".

7. **Env-direct connections.** Convert the resource layer into `reverse_etl_connections.py` —
   one env-fed function per connection (`os.environ` only, explicit variable names, no
   `/.dockerenv` sniffing). Verified during design: the sniffing **is load-bearing** —
   `host.docker.internal` does not resolve on the macOS host, so one explicit value cannot
   serve both sides. The resolution: the state-postgres function takes `POSTGRES_HOST` as
   **required** (no default); the demo satisfies it per-context — compose sets
   `host.docker.internal` for the dagster services, whose `extra_hosts` maps it — and `.env`
   gains the remaining four (`POSTGRES_USER`/`_PASSWORD`/`_DB`/`_PORT`, matching today's
   effective defaults) so the helpers stop guessing them; the entrypoint keeps owning
   `HOST_POSTGRES_URL` (it bakes the resolved host IP into the connector config). The sync
   asset, the target builders, and the demo hooks drop `required_resource_keys` /
   `context.resources` entirely and call the functions directly — and so do the
   staying-behind demo modules that inject today's resource classes as Dagster parameters
   (`reverse_etl_drt`, `reverse_etl_notebook_job`, `reverse_etl_change`, `reverse_etl_demo_assets`,
   the demo defs' Kafka asset): with the bindings gone, Dagster refuses to build an asset whose
   annotated resource parameter has no resource under that key, so they convert in the same
   step and `reverse_etl_resources.py` dissolves (the hygiene test asserts nothing imports it).
   The demo's six inline bindings (`orchestration/definitions.py:1042-1048`) are deleted. The cost meter becomes an
   optional capability: when its env is unset the sync degrades to unmetered (metadata
   omitted) instead of raising. The env contract lands as the module docstring — including
   the sync's own storage credentials (`DATABRICKS_AZURE_CLIENT_ID`/`TENANT_ID`/`CLIENT_SECRET`,
   which delta-rs needs and no resource carries today; service principal, never SAS) and the
   connector's (`KAFKA_OUTPUT_BOOTSTRAP` is required — the assembly raises without it — plus
   the optional SASL variables). Gate: the existing suite unchanged except the fakes (tests
   switch from resource-binding to patching the connection functions
   `reverse_etl_connections.<fn>`) and the connection-default tests
   (`test_postgres_setup.py`'s defaults assertions flip to the required-`POSTGRES_HOST`
   contract) — plus a definitions-build smoke.

8. **Hygiene and compatibility.** The import-hygiene test — a static source scan (import
   lines) over the port surface asserting the component-reachable modules import no
   `reverse_etl_demo_*`/`reverse_etl_change`/`reverse_etl_reset` — is the
   extractability guarantee, and a scan so the mutation check can mutate it. The compatibility
   test builds a minimal dg project in a tmp dir
   (pyproject with `[tool.dg]`, a sync component YAML and a target component YAML) and
   loads it through `load_from_defs_folder`, asserting the assets and the health check all
   resolve with no resources configured — the exact production load path; its fixtures include a target
   YAML whose `deps` reference the sync component's topic asset and a variant with a dangling
   dep, proving both load.

9. **Docs.** "Releasing to a team" in `REVERSE_ETL_COMPONENT_GUIDE.md` (the naming policy, the
   minimal YAMLs, the wire contract, the env contract, the
   no-environment-values-in-YAML rule and the generated `$schema` header); the DuckDB
   mirror's scale ceiling and the library's org-specific defaults (the staging registry URL)
   documented where teams will read them; walkthrough rows
   for the new modules; and the library README skeleton (env contract + boundary rule) so the
   eventual extraction is a move, not a rewrite.

#### Deferred

- **Demo migration to per-target YAMLs and derived names** — the demo keeps its merged
  `targets:` block, `build_target_defs` and explicit names (its setup job and reset span both
  sides). It can migrate later to prove the released shape. The demo also keeps its
  `Definitions.merge` wiring; production-style loading is pinned by the compatibility test,
  not by rewiring the demo.
- **Packaging** — this repo stays the source of truth; the destination shape is known (a
  `kaizen-dagster-reverse-etl` library in `dagster-workspace`, consumed per team as shown
  above), and extraction moves there once a real consumer exists. The import-hygiene test keeps
  that cheap.
- **Reset/teardown for teams** — demo scaffolding; add only if a team asks.
- **SQLite as a third state backend** — considered (2026-10-26) as a fix for the DuckDB
  backend's lock pain: DuckDB's file lock is process-wide, so one read-write connection bars
  every other process entirely (even readers — DBeaver blocks the sync and vice versa), while
  SQLite in WAL mode lets readers never block the writer and concurrent writers wait a few ms
  (`busy_timeout`) instead of failing; the sync's access pattern (one append-only row per run)
  is SQLite's OLTP shape, and `sqlite3` is stdlib. Deferred because the pain only bites where
  Postgres is already available — and postgres is the default backend, one config field away;
  DuckDB's niche ("no Postgres at all, one sync, one writer, disposable file") is safe with
  discipline. Revisit when a team without Postgres hits the lock wall: a contained addition
  (~80 lines plus tests) with WAL + `busy_timeout` as design requirements (WAL needs the
  `-wal`/`-shm` sidecars on a writable mount and does not work on NFS).

---

## Document 12: `docs/poc/REVERSE_ETL_PORT_PLAN.md`

**Original source:** `docs/poc/REVERSE_ETL_PORT_PLAN.md`

### Reverse-ETL port plan: risingwave-test → dagster-workspace

Plan for porting the **released reverse-ETL component family** (sync + targets,
core code + tests only) from this repo into a new capability library in
`~/Projects/dagster-workspace`, with `defs.yaml` instance(s) in an existing code
location. Ticket: **APR-302** (child of the reverse-ETL epic APR-233). The
Jobotron port (APR-293, `docs/poc/JOBOTRON_PORT_PLAN.md`) is the template —
same target conventions, same verification gates; this plan differs where the
reverse-ETL family is a *family* (one sync component + slim per-target
components) rather than a single component, and where its whole point is the
**zero-DBU read path**.

Decided so far:

- Scope: the **released** component family only — what the release design
  (`docs/poc/REVERSE_ETL_RELEASE_DESIGN.md`) already split out: `ReverseEtlCdfSync`
  + `ReverseEtlRisingwaveTarget` / `ReverseEtlPostgresTarget` /
  `ReverseEtlDuckdbTarget`. The demo variant (`ReverseEtlCdfDemo`), demo hooks,
  change/reset scaffolding, DRT/notebook assets and all demo plumbing stay in
  this repo (same rationale as Jobotron's publish-only trim).
- Home: new capability library `libraries/kaizen-dagster-reverse-etl/` — the
  README skeleton (`docs/poc/REVERSE_ETL_LIBRARY_README.md`) already carries the
  name, the env contract and the boundary rule; extraction is a move, not a
  rewrite.
- Ownership: **data-platform** (bristol CODEOWNERS group) owns the library;
  the host location owns only its instance — same split as Jobotron.
- Zero-DBU is the acceptance bar, not a nice-to-have: the sync reads Delta
  versions with delta-rs over ADLS — no Spark, no SQL warehouse, no statement
  execution, no CDF enablement. One SRE prerequisite (§5.4) gates the first
  live instance.
- The RisingWave target is ported as code but has **no instance** in the target
  workspace (it has no RisingWave); Kafka is the first live destination per
  APR-233. The Postgres target is the production path; DuckDB is dev-volume only.

---

#### 1. What is being ported (source inventory)

The released family, from `risingwave-test`:

| File | Lines | Role |
|---|---|---|
| `orchestration/components/reverse_etl_cdf_sync.py` | 121 | The dg component `ReverseEtlCdfSync` — YAML attrs, naming policy, `build_defs()`. |
| `orchestration/components/reverse_etl_targets.py` | 163 | The three slim target components (RisingWave / Postgres / DuckDB). |
| `orchestration/assets/reverse_etl_config.py` | 585 | `CdfSyncConfig` — typed/derived name resolution, the seam. |
| `orchestration/assets/reverse_etl_delta_reader.py` | 688 | The engine: delta-rs version diffing, chunked backlog reads, message building. |
| `orchestration/assets/reverse_etl_state.py` | 281 | Watermark state backends: Postgres (default) + DuckDB, append-only rows, the `source_fqn`/`label` guard. |
| `orchestration/assets/reverse_etl_connections.py` | 216 | The env contract — env-fed connection functions, read at call time. |
| `orchestration/assets/reverse_etl_topic.py` | 57 | The optional compacted-topic asset + bootstrap job. |
| `orchestration/assets/reverse_etl_debezium_sink.py` | 151 | The Postgres target's Debezium JDBC sink assembly. |
| `orchestration/assets/reverse_etl_health.py` | 127 | Sink health check (job + schedule on the Postgres target). |
| `orchestration/assets/reverse_etl_duckdb_target.py` | 131 | The stateless DuckDB mirror target. |
| `orchestration/assets/reverse_etl_risingwave_setup.py` | 351 | The RisingWave target (table create + schema read). Ported, no instance. |

Tests (fake-based, no live services):

| Path | Lines | Covers |
|---|---|---|
| `tests/sync_asset/` (9 files) | ~1,050 | Messages, schema changes, state backends, preconditions, Avro, history/chunks, config surface. |
| `tests/components/cdf_sync/` | ~250 | Sync component attribute/defs resolution. |
| `tests/components/targets/` | ~170 | Target component resolution. |
| `tests/components/hygiene/test_import_hygiene.py` | 104 | The boundary rule — released imports must not reach demo modules. |
| `tests/components/compat/test_defs_folder_load.py` | 85 | `load_from_defs_folder` compatibility (the workspace's loading path). |
| `tests/fakes.py` (the reverse-ETL fakes) | part | `FakeKafka`/`FakeState`/`bind_connections` bound by the suites above. |

Not ported (demo scaffolding, stays runnable in this repo): `reverse_etl_cdf_demo.py`,
`reverse_etl_demo_hooks.py`, `reverse_etl_demo_assets.py`, `reverse_etl_change.py`,
`reverse_etl_reset.py`, `reverse_etl_postgres_setup.py` (demo-schema helpers),
`reverse_etl_drt.py`, `reverse_etl_notebook_job.py`, `reverse_etl_defs.py`,
`reverse_etl_jobotron.py` (already ported as the Jobotron library),
`tests/mutation_check.py`, `tests/test_live.py`, docs/decks/demo server.

#### 2. Target conventions (verified during the Jobotron port)

Unchanged from `docs/poc/JOBOTRON_PORT_PLAN.md` §2 — the same rules apply
verbatim: `Component, Model, Resolvable` class shape with
`Annotated[T, Resolver.default(description=…)]`; module split by concern;
generated JSON schema `.schemas/components/reverse_etl.json` via pre-commit
(never hand-edited); instance rules (`asset_key_prefix: [<location>]`, `workspace:`
keyed against root `databricks-workspaces.yaml`, `dg check defs` as the deploy
gate); library dev loop via `uv run --project libraries/kaizen-dagster-reverse-etl …`;
Conventional Commits scoped `feat(kaizen-dagster-reverse-etl): …`; the five-file
adoption Quickstart for the host location.

One additional convention this family hits that Jobotron did not:
**multiple components in one library**. The sibling libraries expose one
component each; this one exposes four (sync + three targets). Precedent for
multi-component structure is the workspace's `components/` package layout
itself — each component gets its own subpackage with its schema file
(`.schemas/components/reverse_etl_cdf_sync.json`, `…_postgres_target.json`, …),
so dg autocomplete and validation stay per-type.

##### 2b. Style conventions observed in the shipped Jobotron library (the port follows these)

Read off the actual code on `feature/APR-293-jobotron` (2026-11-01), not from
any style guide:

1. **Narrative module docstrings that argue why.** Every module opens with a
   prose docstring carrying the decisions, the contract cross-references and
   the source line numbers — not a summary of what the code does. `tokens.py`
   explains why there are no Dagster resources and why a SAS token is never an
   option; the port's modules inherit the same voice from
   `REVERSE_ETL_COMPONENT_GUIDE.md` and the release design.
2. **Config flows one direction through one frozen dataclass.** `defs.yaml` →
   component → `to_config()` → one frozen dataclass that everything downstream
   takes and nothing else. Derivations live as `@property` on the frozen
   dataclass, which inherits the naming dataclass (Jobotron:
   `JobotronConfig(JobotronNaming)`; here: `CdfSyncConfig` over the same
   pattern — the release design already shaped the source this way).
3. **Component shape**: `dg.Component, dg.Model, dg.Resolvable`; every attr is
   `Annotated[T, Resolver.default(description=…)]` whose description carries
   the policy ("typed, never derived: it is the wire identity"); a
   `@model_validator(mode="after") validate_configuration` refuses at load time
   what would fail at run time; `@override` on `build_defs`.
4. **Env at call time, never import time**; a `require_*_env()` helper fails
   naming the missing variables. The workspace host is the one exception —
   resolved from `databricks-workspaces.yaml` via `resolve_workspace`.
5. **Sentence-length test names** stating the contract
   (`test_the_query_is_submitted_verbatim_in_the_yaml_context_on_the_instance_warehouse`),
   grouped in `Test*` classes by path; shared fake plumbing in
   `reverse_etl_fakes.py` with an `Env` helper object binding the fakes and
   seeded constants, and an **autouse `clear_ambient_environment` conftest
   fixture** deleting every ambient env var so each test states the environment
   it wants.
6. **Decision-laden pins**: a dependency pin gets a comment saying why it
   exists (Jobotron's `dagster>=1.13.17` carries a three-line rationale in
   pyproject); pytest runs importlib mode + strict + ruff `PT`;
   basedpyright `recommended`.
7. **Lazy imports for heavy deps behind an extra — with one deliberate
   exception here.** Jobotron ships `deltalake`/`duckdb` in an optional
   `engines` extra because `databricks_sql` is its default engine. The
   reverse-ETL port does the opposite: **the delta-rs engine is the point**
   (zero-DBU is the acceptance bar), so `deltalake` + `duckdb` are **base
   dependencies** of `kaizen-dagster-reverse-etl`, imported eagerly, and no
   extra exists.

#### 3. Target architecture

```
libraries/kaizen-dagster-reverse-etl/         # NEW capability library (uv project, src layout)
  pyproject.toml  uv.lock  README.md          # README: the skeleton moved + real paths
  src/kaizen_dagster_reverse_etl/
    __init__.py
    components/
      __init__.py
      cdf_sync/
        component.py       # ReverseEtlCdfSync ← components/reverse_etl_cdf_sync.py
        config.py          # CdfSyncConfig, typed/derived naming ← reverse_etl_config.py
        naming.py          # reverse_etl_<name>_<role> derivation + overrides
      targets/
        __init__.py
        risingwave.py      # ReverseEtlRisingwaveTarget (ported, no instance)
        postgres.py        # ReverseEtlPostgresTarget
        duckdb.py          # ReverseEtlDuckdbTarget
    core/                                  # shared, import-clean (hygiene test pins this)
      delta_reader.py    # the engine ← reverse_etl_delta_reader.py
      state.py           # watermark backends + guard ← reverse_etl_state.py
      connections.py     # env contract ← reverse_etl_connections.py
      wire.py            # Debezium envelope, Kafka Connect JSON / Avro subjects
      kafka_io.py        # producer, admin, topic create ← reverse_etl_topic.py helpers
      debezium_sink.py   # JDBC sink assembly ← reverse_etl_debezium_sink.py
      health.py          # sink health check ← reverse_etl_health.py
      duckdb_mirror.py   # ← reverse_etl_duckdb_target.py
  tests/
    conftest.py  reverse_etl_fakes.py
    test_sync_messages.py test_sync_schema_changes.py test_state_backends.py
    test_preconditions.py test_sync_avro.py test_sync_history_and_chunks.py
    test_config_surface.py test_target_components.py
    test_import_hygiene.py test_defs_folder_load.py

projects/<host>/                              # EXISTING location — five-file adoption
  src/<host>/defs/reverse_etl/<instance>/defs.yaml   # first sync instance (+ target YAMLs)
```

Workspace plumbing: `devops/pipelines/libraries/kaizen-dagster-reverse-etl.yml`,
path gates + `library_paths` in `devops/.gitlab-ci.yml`, CODEOWNERS
(**data-platform**), `dagster-python-projects.code-workspace`, basedpyright +
schema-regeneration hooks in `.pre-commit-config.yaml`,
`.schemas/components/*.json` generated, `check-workspace.sh` green.

#### 4. Source → target mapping

| Source (risingwave-test) | Target (dagster-workspace) | Note |
|---|---|---|
| `components/reverse_etl_cdf_sync.py` | `components/cdf_sync/component.py` | Re-skin to `Annotated[…, Resolver.default(…)]` attrs; naming policy verbatim. |
| `assets/reverse_etl_config.py` (`CdfSyncConfig`) | `components/cdf_sync/config.py` + `naming.py` | Typed vs derived split already done by the release design; carry the @model_validator checks over. |
| `assets/reverse_etl_delta_reader.py` | `core/delta_reader.py` | The zero-DBU engine — port token-verbatim where possible; this file is the reason the port exists. |
| `assets/reverse_etl_state.py` | `core/state.py` | Both backends + the `source_fqn`/`label` rename guard. |
| `assets/reverse_etl_connections.py` | `core/connections.py` | Env-fed functions, call-time reads; `POSTGRES_HOST` / `KAFKA_OUTPUT_BOOTSTRAP` stay hard-required. |
| `assets/reverse_etl_topic.py` | `core/kafka_io.py` | Topic asset + bootstrap job behind `create_topic`. |
| `assets/reverse_etl_debezium_sink.py` + `_health.py` | `core/debezium_sink.py` + `core/health.py` | Travel together (Postgres target ships both). |
| `assets/reverse_etl_duckdb_target.py` | `core/duckdb_mirror.py` | Stateless mirror, one-writer caveat documented. |
| `assets/reverse_etl_risingwave_setup.py` | `components/targets/risingwave.py` | Ported for completeness; no instance in the target workspace. |
| `tests/sync_asset/*` + component suites | `tests/` (renamed imports, fakes → `reverse_etl_fakes.py`) | Same coverage; hygiene + defs-folder compat suites keep their names. Fakes follow the Jobotron pattern: an `Env` helper binding the fakes, seeded constants, sentence-length test names, and the autouse `clear_ambient_environment` conftest fixture (§2b.5). |
| `.env` colon-syntax loader in `definitions.py` | Not ported — env from k8s Secrets (Vault → `container_context.<env>.yaml`) | Same as Jobotron §4. |
| Demo variant, hooks, change/reset, DRT, notebook job | Not ported (agreed) | Stay in this repo, still runnable. |

#### 5. Credential and config adaptation

1. **Databricks host** — no `DBT_DATABRICKS_HOST`; the sync's `workspace:`
   attribute resolves against root `databricks-workspaces.yaml` (sibling
   pattern). Note the delta-rs read path needs the **workspace URL only as the
   control plane** (table-location resolution via the SDK); the data plane is
   direct ADLS reads.
2. **Service principal** (`DATABRICKS_AZURE_*`) — same env names, from Vault
   via the host location's `container_context.<env>.yaml`. Service principal,
   never a SAS token (memory: an expiring SAS silently broke every MV refresh
   once). PATs are not allowed (org policy).
3. **State Postgres** — `POSTGRES_HOST` hard-required, no default
   (`host.docker.internal` does not resolve on the macOS host; one value cannot
   serve containers and host). k8s Secrets, same as Jobotron §5.4.
4. **SRE prerequisite (the one gate on the zero-DBU seam):** delta-rs reads the
   table's storage directly, so the sync's service principal needs UC
   **storage-credential access on the source's ADLS containers** — UC storage
   RBAC blocked exactly this path in the Jobotron investigation
   (`JOBOTRON_CONTRACT_PARITY.md`). File the grant request before the code
   port lands so it is not the long pole.
5. **Schema registry** — stays a config field with an org-specific default
   (no credential).
6. **No `.env` parsing in the library.**

#### 6. Behavior decisions to honor during the port

1. **Replay safety is the contract.** Append-only watermark rows, failed runs
   move nothing, targets upsert by the key column. `test_state_backends.py`
   pins it in the source; it must pin it in the target.
2. **The rename guard** (`source_fqn`/`label` anchor, release design step 3) —
   a renamed label must fail loudly, never silently restart. Port with its tests.
3. **Typed vs derived naming** — minted names are derived
   (`reverse_etl_<name>[_<role>]`), owned names are typed (`name`, `catalog`,
   `schema_name`, `source_table`, `key_column`, `state_backend`). The Avro
   subject byte-match is arithmetic, not discipline.
4. **The sync/target seam** — targets see the topic, encoding, key column and
   envelope name; never the source table (exception: RisingWave's `source_fqn`,
   its one explicit composition argument).
5. **The boundary rule** — the library imports nothing demo-shaped; the hygiene
   test travels and keeps passing inside the workspace.
6. **No CDF requirement** — version diffing works on plain Delta tables; do not
   "simplify" to a `readChangeFeed` call (that would re-introduce compute cost
   and a source-table prerequisite).
7. **DuckDB ceilings documented, not fixed** — one writer per file, demo
   volumes only; the Postgres target is the production path.

#### 7. Open questions

1. **Host location.** inverness (data-principals) hosted the Jobotron pilot and
   is the path of least resistance — but the reverse-ETL epic's first real
   consumer is E&A. Proposal: inverness for the bring-up instance (parity with
   the Jobotron pattern), E&A adopts via the Quickstart once `dg check defs`
   passes. Decide at step 5.
2. **Kafka output cluster coordinates.** `KAFKA_OUTPUT_BOOTSTRAP` + SASL env
   vars exist in the source demo; which real cluster the first instance
   produces to is a deployment decision for the host location's Vault.
3. **Avro vs JSON for the first instance** — JSON needs no registry; Avro needs
   a schema-registry URL default ratified for the org. Default proposal: JSON
   first, Avro behind the existing config field.

#### 8. Step-by-step plan

Each step = one conventional commit on `feature/APR-302-reverse-etl`
(dagster-workspace).

1. **Scaffold the library** `libraries/kaizen-dagster-reverse-etl/` (sibling
   plumbing: pyproject, ruff/coverage, pipeline yml, pre-commit hooks,
   code-workspace, CODEOWNERS). Empty suite passes. —
   `feat(kaizen-dagster-reverse-etl): scaffold the reverse-etl capability library`
2. **Port the pure core**: `naming.py`, `config.py`, `wire.py` +
   `test_config_surface.py`. Zero I/O; the naming policy and the seam are the
   contract. — `feat(kaizen-dagster-reverse-etl): port the naming and seam contract`
3. **Port the engine and state**: `delta_reader.py`, `state.py`,
   `connections.py` + `test_sync_messages.py`, `test_state_backends.py`,
   `test_preconditions.py`, `test_sync_schema_changes.py`,
   `test_sync_history_and_chunks.py`, `test_sync_avro.py` (fakes first). —
   `feat(kaizen-dagster-reverse-etl): port the delta-rs engine and watermark state`
4. **Port the IO clients**: `kafka_io.py`, `debezium_sink.py`, `health.py`,
   `duckdb_mirror.py`. — `feat(kaizen-dagster-reverse-etl): port the kafka, sink and mirror clients`
5. **Port the components** (sync + three targets) + `test_target_components.py`,
   `test_import_hygiene.py`, `test_defs_folder_load.py`; regenerate the
   per-component schemas. — `feat(kaizen-dagster-reverse-etl): port the sync and target components`
6. **Adopt in the host location**: five-file Quickstart + the first instance
   (`defs.yaml`: sync + postgres target, `create_topic: false` if the platform
   owns the topic). — `feat(<host>): instantiate the reverse-etl component`
7. **Wire CI/CD**: library pipelines, path gates, compatibility job, `dg check
   defs` against Vault; `check-workspace.sh` green. —
   `chore(devops): wire the reverse-etl library pipelines`
8. **Library README**: the skeleton from `REVERSE_ETL_LIBRARY_README.md` with
   real paths, the env-contract table, the boundary rule, targets and ceilings. —
   `docs(kaizen-dagster-reverse-etl): document the reverse-etl components`

Verification gate per step: `uv run --project libraries/kaizen-dagster-reverse-etl
pytest` (+ ruff/basedpyright), `uv run dg check defs` in the host location,
`devops/scripts/check-workspace.sh` at the end. The zero-DBU claim itself is
verified once on the first live run: no statement-execution / warehouse calls
in the run's telemetry (cost meter stays at zero).

#### 9. Explicitly out of scope (agreed)

- The demo variant, demo hooks, change/reset scaffolding, demo assets — this
  repo keeps them runnable.
- DRT/notebook assets and all comparison/evaluation docs.
- `tests/mutation_check.py`, `tests/test_live.py`.
- RisingWave/Redpanda/Superset from this repo's stack — the target workspace
  has none of it; the RisingWave target ships as code with no instance.
- Docs/decks — the library README (step 8) is the only documentation the port
  produces.

---

## Document 13: `docs/poc/REVERSE_ETL_COMPONENT_DECOUPLING_PLAN.md`

**Original source:** `docs/poc/REVERSE_ETL_COMPONENT_DECOUPLING_PLAN.md`

### Plan: decouple the reverse-ETL component from the demo

*Written 2026-10-25 against `main` after PR #1. **Status: steps 1-7 (config split, hooks seam, core signature,
demo assets moved, preconditions, two components, docs) are implemented and step 9's live verification (demo
reset+setup, rename-in-backlog live test, company no-op run with its watermark untouched) passed on
`feature/component-decoupling`; step 8 (module rename) is left optional. Sections 11-13 (explicit
infrastructure names, pluggable state and target backends, the sync/downstream split) are designed and
their decisions D11-D19 accepted as recommended on 2026-10-25: section 11 is implemented (commit bf223a6);
section 12 is implemented (steps 1-2, the state interface and DuckDB backend, live-verified on 2026-10-25 —
the company sync ran on a host-visible DuckDB state file, browsed from DBeaver, then moved back to
Postgres; step 3, the target selection with the DuckDB mirror, in commit 5cef099; step 4, docs);
section 13 is implemented (steps 1-2, the targets builder and the `sync:`/`targets:` blocks, with the
section 11 names landing on the split shape and docs; live-verified on 2026-10-25 with company and
delta setup runs on the split YAMLs — the delta run also caught the envelope-name seam leak, fixed
as a seam field, see 13.2).** Line
numbers refer to `orchestration/assets/reverse_etl_cdf_setup.py` as of the writing date.*

*2026-11-05: the demo default `state_backend` flipped to `delta` — every demo sync now keeps its
watermark in its own UC Delta table `reverse_etl_<label>_state` (delta-rs reads and writes it
directly over ADLS, no warehouse compute beyond the one-time DDL statement); the postgres and duckdb
backends remain for other deployments. Sections 3.5 and 12 below record the Postgres-default
reasoning as written.*

#### 1. Goal

Today one component, `ReverseEtlCdfSync`, builds the sync **and** everything the demo needs around it. A team that
wants reverse ETL for its own table should not get any of the demo: no table creation, no topic creation, no RisingWave
table, no Debezium JDBC sink, no reset job.

| | Reusable component (for teams) | Demo (this repo's PoC) |
|---|---|---|
| Does | Reads the changes of an **existing** Delta table and writes them to an **existing** Kafka topic | Everything else the PoC shows |
| Databricks | Read-only (Unity Catalog lookup of the table location, then delta-rs reads of storage) | Creates and changes demo tables (setup, seed, make-change, reset) |
| Kafka | Produces to a topic that already exists | Creates and deletes topics |
| Targets | None. Consumers of the topic are the team's own | RisingWave table, Debezium JDBC sink to Postgres, health check |

The test of success: a team's `defs.yaml` using the component needs **no** `risingwave`, `http` or write access to
Databricks, and the component's Dagster definitions contain exactly one asset.

#### 2. Where the two are tangled today

The sync asset (`cdf_to_kafka`, lines 1309 to 1662) is the core, but it reaches into the demo in five places:

| # | Coupling | Where | Why it is a problem |
|---|---|---|---|
| 1 | Takes `risingwave` and `http` resources | signature, lines 1323 to 1331 | A team would have to register RisingWave and Kafka Connect resources |
| 2 | Creates RisingWave columns before producing | `add_missing_columns`, lines 1476 and 1524 | Writes to RisingWave. Ordering matters: RisingWave only fills a column from messages read after the column exists |
| 3 | Propagates drops and renames to RisingWave and Postgres, then restarts the sink task | `_propagate_column_drops`, lines 1594 and 1628 | Writes to two target databases and Kafka Connect. Must run after delivery and before the watermark is saved |
| 4 | Declares upstream dependencies on demo assets | `deps=[table_setup_asset, topic_asset]`, line 1313 | The sync cannot exist without the demo's setup assets |
| 5 | Relies on the demo creating the watermark table | `table_setup` creates `reverse_etl_sync_state`, line 1278 | The sync reads and writes a table only the demo creates |

Further coupling is in the config and the component:

- `ReverseEtlSyncConfig` mixes sync fields (`kafka_topic`, `source_table`, `encoding`) with demo fields
  (`source_columns`, `seed_statements`, `connector_name`, `postgres_table`, `risingwave_table`, `sink_tasks_max`,
  `uniform`, `reset_*`, `create_topic_asset`, `propagate_drops`).
- `build_reverse_etl_defs` always builds the demo assets and jobs (`orchestration/assets/reverse_etl_defs.py`).
- `reverse_etl_cdf_setup.py` (1,694 lines) holds both the sync and the demo's `table_setup` and `seed` assets.

The good news from reading the code: the sync reads Databricks **read-only** already. The token is used for the
control-plane lookup only, and reads go through delta-rs, so the Databricks side needs no change.
The fields the sync actually uses from the config are few: `sync_name`, `kafka_topic`, `source_table` (and
catalog/schema through `source_fqn`), `key_column`, `encoding`, `schema_registry_url`, `envelope_schema_name`,
`key_subject`, `value_subject`, `group_name`, `sync_asset`.

#### 3. Target design

##### 3.1 Two components

- **`ReverseEtlCdfSync` (the reusable one).** Builds one asset: the sync. Attributes: only what the sync needs.
- **`ReverseEtlCdfDemo` (new).** Keeps today's full attribute set. Builds the sync asset **through the same builder**,
  with demo hooks attached, and adds all demo assets and jobs.

The five existing `defs.yaml` files that use today's `ReverseEtlCdfSync` change their `type:` line to
`ReverseEtlCdfDemo`. Their attributes stay as they are.

##### 3.2 The reusable component's attributes

| Attribute | Required | Notes |
|---|---|---|
| `name` | yes | Label. Derives the sync name (the watermark key and Debezium envelope prefix) and the asset name, as today |
| `catalog`, `schema_name`, `source_table` | yes | The existing table. Today `source_table` is derived from `name`; for teams it is given explicitly |
| `key_column` | yes | The table's real primary key (the demo keys on `id` since its surrogate `rid` was retired; the component's default is `id`) |
| `kafka_topic` | yes | Must already exist |
| `encoding` | no | `json` (default) or `avro` |
| `schema_registry_url` | no | Needed for `avro` |
| `group_name`, `sync_asset` | no | Overrides |
| `deps` | no | Optional upstream asset keys, so a team can order the sync after its own pipeline |

Not in it: `source_columns`, `seed_statements`, `connector_name`, `postgres_table`, `risingwave_table`,
`sink_tasks_max`, `uniform`, `propagate_drops`, `create_topic_asset`, `reset_*`, the job and asset name overrides for
demo assets.

##### 3.3 Config split

Introduce a small `CdfSyncConfig` holding exactly the fields listed in section 2. `ReverseEtlSyncConfig` becomes a
subclass that adds the demo fields (declared keyword-only so field order is not a problem). Effects:

- Core functions are typed to `CdfSyncConfig`. The demo keeps passing a `ReverseEtlSyncConfig`, so **no demo module
  changes** (`reset`, `change`, `jobotron`, `notebook_job`, `drt` and the targets setup keep working untouched).
- `for_name()` and every derived name stay on the demo config, so existing names (and therefore asset keys, topics,
  tables, connector names, the watermark key) do not change.

##### 3.4 Schema-change hooks (the one real design decision)

Couplings 2 and 3 are not removable, because the demo needs them, and they depend on **when** they run inside the sync.
Splitting them into separate downstream assets would break the ordering. So the core gets a narrow extension point
and the demo supplies the RisingWave and Postgres behaviour:

```
class SyncHooks(Protocol):
    def before_produce(self, context, cfg, row_fields) -> dict:
        """Called once per event-bearing chunk, after the chunk's schema is resolved and before its
        messages are produced. Demo: add_missing_columns on RisingWave. Returns metadata to add to the
        run (list values merge across chunks, others overwrite)."""
    def after_delivery(self, context, cfg, schema) -> dict:
        """Called once after the final flush succeeded and before the watermark is saved. `schema`
        carries the final fields and column ids, the previously recorded schema, and the schema the
        events were produced with (fields, ids, version), which is what the drop and rename diff needs.
        Demo: the drop/rename propagation and the sink restart. Returns metadata."""
    def idle_metadata(self) -> dict:
        """Metadata keys for a no-op run, so Dagster shows the same columns whether or not anything moved."""
```

*(Implemented as written in step 2 — see `SyncHooks` in `reverse_etl_cdf_setup.py` and
`reverse_etl_demo_hooks.py`; the ordering contract is pinned by `tests/sync_asset/test_sync_hooks.py`.)*

- With no hooks (the reusable component), nothing is called and none of the demo metadata keys
  (`risingwave_columns_added`, `columns_dropped`, `columns_renamed`) are emitted.
- The hooks reach resources through `context.resources`. The builder takes an `extra_resource_keys` argument so the
  demo declares `risingwave` and `http` on the asset; the reusable component declares neither.
- **Ordering contract, kept exactly as today and covered by tests:** `before_produce` runs before the chunk is
  produced; `after_delivery` runs after the flush succeeded and before the watermark is written. A failing hook
  therefore fails the run before the watermark moves, and the next run repeats it (every hook operation is already
  idempotent).

##### 3.5 Watermark state

*(2026-11-05: the demo default flipped to delta — every demo sync now keeps its watermark in its own
UC Delta table `reverse_etl_<label>_state`; the postgres backend remains for other deployments. The
text below records the reasoning as written.)*

The sync stores its watermark and last-seen schema in the Postgres table `reverse_etl_sync_state` and reads it with
the `postgres` resource. That table is created today by the demo's `table_setup` asset. Decision D1 below covers where
the state lives for teams. The recommendation is to keep it in Postgres but stop creating the table in the core: the
core checks that it exists and raises an error that contains the `CREATE TABLE` statement, and the demo's setup keeps
creating it. The table name, columns and meaning do not change, so existing syncs keep their watermark.

##### 3.6 Topic

Today the topic asset runs before the sync and creates the topic. The core stops depending on it: before producing it
checks that the topic exists and fails with a clear message if not. The demo's topic asset is passed to the core as a
`deps` entry, so the demo's graph looks the same as today.

#### 4. Where each piece goes

| Piece | Today | After |
|---|---|---|
| Sync asset (`cdf_to_kafka`) | demo + core mixed | **Core**, built by one builder used by both components |
| Delta reader, version chunks, Debezium events, Connect JSON and Avro messages, producer, state read and write | core code in `reverse_etl_cdf_setup.py` / `reverse_etl_delta_reader.py` | **Core** (unchanged) |
| `table_setup` (creates source and state tables) | `reverse_etl_cdf_setup.py` | **Demo** |
| `seed` | `reverse_etl_cdf_setup.py` | **Demo** |
| Topic asset | `reverse_etl_defs.py` | **Demo** |
| RisingWave table asset, Debezium JDBC sink asset, sink health check, job and schedule | assets modules | **Demo** (unchanged) |
| `make_change` asset and job | `reverse_etl_change.py` | **Demo** (unchanged) |
| Setup job, reset job | `reverse_etl_defs.py`, `reverse_etl_reset.py` | **Demo** (unchanged) |
| `add_missing_columns`, `_propagate_column_drops`, the sink restart | called from the sync asset | **Demo hooks** module |
| Notebook trigger job (`reverse_etl_notebook_job.py`) | demo | **Demo** (unchanged; it is the Spark-notebook alternative) |
| Jobotron and drt components | their own components | **Out of scope** |

Module layout: keep the names `reverse_etl_cdf_setup.py` (core) and the other module names as they are, and add
`reverse_etl_demo_assets.py` (table setup and seed) and `reverse_etl_demo_hooks.py` (the hooks). A rename of the
core module is optional and left to the end (D8), so the first steps do not churn imports across the tests and the
mutation script.

#### 5. The reusable component's contract (for the team guide)

**Prerequisites the team provides.** A Delta table in Unity Catalog; a key column that identifies a row; Kafka and a
topic that exists; the Postgres state table (or whatever D1 decides); for Avro, a schema registry.

**Resources it needs.** `databricks` (control-plane lookup and storage read, no SQL), `kafka` (producer and, for the
topic check, admin), `postgres` (state), `registry` (Avro only). Not `risingwave`, not `http`.

**What it does not do.** Create or alter tables, create topics, write to any database other than its own state row,
or change anything in Databricks.

**What it writes.** Debezium-style events to the topic (Connect JSON or Avro); one state row per run that moved.
For Avro it registers the key and value schemas under `<topic>-key` and `<topic>-value` (D6).

#### 6. Tests

| Area | Change |
|---|---|
| `tests/components/cdf_sync/` | Becomes the tests of the **reusable** component: its attributes (the smaller set), that it builds exactly one asset, and that it needs only the four resources |
| `tests/components/cdf_demo/` (new) | Moves today's attribute, definitions and YAML tests (they are about the demo's attribute set), plus the existing `reverse_etl_*` YAML files |
| `tests/sync_asset/` (91 tests) | Keep, running the sync **with the demo hooks attached** so every existing scenario (rename, drop, add, backlog, avro) still holds |
| New: core without hooks | The same sync scenarios with a resource set that raises on any access to `risingwave` or `http`, which proves the decoupling. Plus: the demo-only metadata keys are absent |
| New: hook contract | Call order (`before_produce` before produce, `after_delivery` after flush and before the watermark), once per chunk or per run as specified, a failing hook leaves the watermark unmoved, no hook call on an empty run |
| New: preconditions | Missing state table gives the DDL in the error; missing topic fails before any message is produced |
| `test_propagation.py`, `test_risingwave_setup.py`, `test_postgres_setup.py` | Unchanged (demo side) |
| `tests/mutation_check.py` | Paths for moved code are updated in the same step that moves it; new entries for the hook ordering and the two preconditions |
| Coverage | Report the reusable component's modules on their own, with a high bar |

#### 7. Steps

Each step is its own commit and leaves the whole suite, the lint and the mutation script green. None of them touches a
production system. Live checks use the DEV demo as before.

1. **Config split.** Add `CdfSyncConfig`; make `ReverseEtlSyncConfig` its subclass; type the core functions to the
   base. No behaviour change.
2. **Hooks seam.** Add `SyncHooks` and call it at the two points. Move `add_missing_columns` and
   `_propagate_column_drops` calls behind `reverse_etl_demo_hooks.py`; the demo passes them in. Existing tests stay
   green through the demo wiring. Add the hook contract tests.
3. **Core signature.** Drop `risingwave` and `http` from the sync asset's parameters; add `extra_resource_keys` and
   `deps` to the builder. Add the core-without-hooks tests.
4. **Move demo assets.** `table_setup` and `seed` go to `reverse_etl_demo_assets.py`. `build_reverse_etl_defs` is
   renamed to the demo's builder and keeps building everything it builds today.
5. **Preconditions.** Core checks the state table and the topic (D1, D5); the demo keeps creating both.
6. **Two components.** New core `ReverseEtlCdfSync` (section 3.2) and `ReverseEtlCdfDemo` (today's attributes). The
   five `defs.yaml` files change `type:` only. Component tests move as in section 6.
7. **Docs.** A team guide ("use the component on your table") with an example `defs.yaml`, the prerequisites and the
   resource list; update `REVERSE_ETL_CODE_WALKTHROUGH.md` and `tests/README.md`.
8. **Optional: rename** the core module and update the imports.
9. **Verify live on DEV:** the demo's setup job, a sync with a rename in a backlog (the live test), and a run of one
   real-table sync (`company`) before and after, comparing messages and the watermark.

#### 8. Risks and how they are contained

| Risk | Containment |
|---|---|
| The hook ordering is subtle (the RisingWave column must exist before its first message; propagation must run before the watermark is saved) | The ordering is a written contract with tests and mutations; all 91 sync-asset scenarios run against it unchanged |
| Asset keys and lineage change in Dagster | Names do not change. The core asset loses its upstream demo assets, and the demo restores them through `deps`, so the demo graph is identical |
| Existing syncs lose their place | The state table, its columns and the watermark key are unchanged; the first run after the change must read the old watermark (checked in step 9) |
| Two components drift apart | One builder for the sync asset; the demo only adds to it. The notebook-parity tests keep covering the notebook path |
| Teams hit the hook seam as a public API | It is only passed by the demo component. Not exposed as a YAML attribute |
| Wide diff | Nine small commits in the order above; steps 1 to 5 change no behaviour and no YAML |

#### 9. Decisions for you

| # | Question | Recommendation |
|---|---|---|
| D1 | Where does a team's watermark live? (A) Postgres table that the team creates and the core checks. (B) Core creates it if missing. (C) In Dagster, as asset metadata | **A.** It keeps "no infrastructure created", keeps existing watermarks, and avoids losing state when Dagster's storage is reset (C). B is a small flag if A is too much friction |
| D2 | Hooks (section 3.4) or separate downstream assets for the demo's RisingWave and Postgres work? | **Hooks.** Separate assets cannot keep the "column exists before its first message" ordering |
| D3 | Which component keeps the name `ReverseEtlCdfSync`? | **The reusable one**, so teams get the obvious name; the demo becomes `ReverseEtlCdfDemo` |
| D4 | Config split by subclassing, a structural type, or composition? | **Subclassing.** No change to any demo module |
| D5 | Should the core fail fast when the topic does not exist? | **Yes**, with a clear message; it never creates it |
| D6 | Does the core keep registering Avro schemas in the registry? | **Yes.** Registering is part of publishing with Avro; it does not create infrastructure beyond the subjects for its own topic |
| D7 | Should the component offer a schedule? | **No.** One asset; teams attach their own schedule or sensor, the guide shows how |
| D8 | Rename the core module `reverse_etl_cdf_setup.py` (it no longer sets anything up)? | **Later and optional**, in its own commit |
| D9 | Do composite keys matter for teams? The code passes a list of key columns but the config has one | **Out of scope here**; note it in the team guide as a limit |
| D10 | Where does the team guide live? | `docs/poc/REVERSE_ETL_COMPONENT_GUIDE.md`, linked from the walkthrough |

#### 10. Out of scope

- The Jobotron and drt components, and the Databricks notebook path (it stays part of the demo).
- Changing what the sync reads or writes (the Delta reader, the message formats, the Avro schemas).
- Any production system. Everything here is the local stack and the DEV Databricks workspace.

---

#### 11. Plan: explicit infrastructure names, label-derived Dagster names (proposal, 2026-10-25, rev. 2)

*Written after steps 1-9 shipped. Revision 2: the label `name` stays, but only for the Dagster
objects. **D11-D13 accepted as recommended; implemented 2026-10-25 (five YAMLs, golden-names test,
live reset+setup verified with identical names).***

##### 11.1 Goal

Today a `defs.yaml` gives a short label and the code *assumes* the rest — including the names that
land in **external systems**: `name: delta` becomes `reverse_etl_delta` in the watermark and the
Debezium envelope, `reverse_etl_delta_source` in Databricks, `reverse_etl_delta_topic` in Kafka,
`reverse_etl_delta_sink` in Kafka Connect, `reverse_etl_delta_target` in Postgres and RisingWave.
Reading the YAML does not tell you which tables, topics and connectors a sync touches, and
overriding one of them means knowing which others silently stayed derived.

The refactor, split by audience:

- **Infrastructure names — explicit and required in the YAML.** The watermark key, source and
  state tables, topic, connector and both target tables. These land in real systems, are painful
  to rename, and a typo in a derivation is only visible at run time.
- **Dagster object names — keep deriving from the label `name`** (`reverse_etl_<name>_to_kafka`,
  `_setup_job`, ...), overridable per name exactly as today. They exist only inside Dagster, are
  trivially renamable, and the label keeps five YAMLs short and uniform.

##### 11.2 Inventory

| Name | Kind | Today | After |
|---|---|---|---|
| `sync_name` (watermark key, Debezium envelope prefix) | external | `reverse_etl_<name>` | explicit, required |
| `source_table`, `state_table`, `kafka_topic`, `connector_name`, `postgres_table`, `risingwave_table` | external | derived from the label | explicit, required (already overridable today; becomes required) |
| `group_name`, `table_setup_asset`, `sync_asset`, `risingwave_asset`, `sink_asset`, `topic_asset`, `seed_asset`, `setup_job`, `reset_job` | Dagster | derived from the label | **unchanged** — still derived from `name`, still overridable per name |
| make-change asset/job, sink-health job/schedule (`<sync_name>_make_change`, ...) | Dagster | derived from `sync_name` | **unchanged** — Dagster-internal, no new config fields |
| reset op names (`<sync_name>_delete_connector`, ...) | Dagster op names | derived inside the reset job | **unchanged** — internal to one job, invisible outside Dagster |
| `reset_name_prefixes`, `reset_schema` | external (what reset may drop) | constant / copied from `schema` | explicit — the YAML states them (already fields today) |
| `name` (the label) | — | drives everything | **stays**, but now drives only the Dagster object names |

The reusable component mirrors the split with its smaller set: `sync_name` becomes explicit and
required (the watermark key is the team's); `source_table`, `key_column` and `kafka_topic` are
already explicit; `group_name` and `sync_asset` keep deriving from `name`, overridable as today.

##### 11.3 Steps

Each step is its own commit and leaves the suite, the lint and the mutation script green. No
effective name changes anywhere — the five YAMLs state exactly today's derived values, so topics,
connectors, tables and watermark keys do not move.

1. **Demo component.** `to_config()` stops calling `for_name()` for the infrastructure names: the
   seven external names (`sync_name`, `source_table`, `state_table`, `kafka_topic`,
   `connector_name`, `postgres_table`, `risingwave_table`) become required pydantic attributes and
   are mapped straight into the config; the Dagster names keep deriving from `name` exactly as
   today. A missing external name fails at load with the field named. `for_name()` stays as a
   **test helper only** — production paths stop deriving.
2. **The five YAMLs.** Each gains the seven external names written out with today's exact values.
   A golden-names test pins each file's expected external names, so a typo or an accidental rename
   fails the suite. The existing no-collision and reset-allowlist YAML tests stay as is.
3. **Reusable component.** `sync_name` becomes explicit and required alongside the already-explicit
   `source_table`/`key_column`/`kafka_topic`; `name` stays for the Dagster names. Component tests
   and the guide's example updated.
4. **Docs.** Guide, walkthrough and this plan's status line.

##### 11.4 Risks and containment

- **A typo in an explicit external name** collides or orphans an object — caught by the
  golden-names test, the no-collision test and the reset-allowlist check that already run per YAML
  file.
- **Two names that must agree** (`name` and `sync_name` may but need not coincide) — the guide
  states the rule: the label names the Dagster objects, `sync_name` is the watermark key; changing
  `sync_name` for an existing sync restarts it.
- **The notebook trigger** still matches instances by `name` — unchanged, since `name` stays.
- **The demo UI** launches jobs by name and reads nothing component-typed — unaffected; verified
  after step 2 with one reset+setup cycle (names identical before/after).

##### 11.5 Decisions for you

| # | Question | Recommendation |
|---|---|---|
| D11 | Split the name space as proposed — external names explicit, Dagster names label-derived? | **Yes** — it puts the YAML's verbosity where the risk is (external systems) and keeps it where the value is (Dagster conventions) |
| D12 | Should `sync_name` also keep deriving from the label (with an override)? | **No** — the watermark key is the one name a replay silently depends on; write it down |
| D13 | Keep `name` as a required label? | **Yes, required** — it is what the Dagster names derive from, and the notebook lookup matches on it |

*(Revision 1 of this section proposed full explicitness including the Dagster names, with `name`
removed; revision 2 keeps the label for the Dagster objects per review.)*

##### 11.6 Out of scope

- Renaming any existing object (topics, tables, connectors, watermark keys stay as they are).
- Composite key columns, the Jobotron and drt components, and anything the earlier plan already
  leaves out (section 10).

---

#### 12. Plan: pluggable state and target backends (proposal, 2026-10-25)

*Extends section 11 — the YAML already states every name; here it also states **where** state and
targets live. **D14-D16 accepted as recommended 2026-10-25; implemented same day
(live-verified, see the status header).***

##### 12.1 Goal

Two things are hardwired today that a team may want to choose:

- **The state database.** The watermark lives in Postgres `reverse_etl_sync_state` (D1). The sync's
  read, write, precondition and the delta-rs pre-check all speak psycopg2 directly. A team without
  Postgres — or wanting a zero-infra file — has no alternative.
- **The target.** The component's contract is "writes to Kafka and the state table, and nothing
  else" — targets are Kafka consumers built by the demo (RisingWave table, Debezium JDBC sink into
  Postgres). Which target stack to build is not a choice; it is the demo's shape.

##### 12.2 The state backend (well-defined, recommend doing)

*(2026-11-05: a third backend, `delta`, is now the demo default — see the note at the top of this
doc; "default, today's behaviour" in the table below refers to the time of writing.)*

A small `SyncState` interface replaces the direct psycopg2 calls: `require()` (the precondition,
with the backend's DDL in the error), `read(sync_name)`, `write(sync_name, version, schema)`, and
`create()` for the demo's setup. Two implementations:

| | `postgres` (default, today's behaviour) | `duckdb` |
|---|---|---|
| Where | the `postgres` resource, explicit `state_table` | a file path (`state_path`), same table/columns as today |
| Watermark semantics | unchanged: append-only, freshest-row-wins | same |
| Precondition | `to_regclass` check, DDL in the error | file+table check, `CREATE TABLE` in the error |
| The `postgres` resource | required | **not required** — the sync's required resources become backend-dependent (computed at build time) |
| Reset | clears the sync's rows | same |
| delta-rs pre-check | unchanged | same, through the interface |

`duckdb` is already a project dependency (the Jobotron scans run on it), so the only new code is
one small implementation. The tests already run against real local Delta tables; the DuckDB state
tests use a real temp file the same way.

Flat YAML attributes (matching section 11's style — no nesting):

```yaml
state_backend: duckdb          # default: postgres
state_table: reverse_etl_sync_state   # postgres only
state_path: /var/lib/sync/state.duckdb   # duckdb only
```

##### 12.3 The target (one real fork — D14)

**Option A — targets stay consumers of the topic (recommended).** The component keeps its honest
contract: it produces to Kafka and touches only its state. Which *downstream* stack exists becomes
a YAML choice in the **demo** component (`targets: ["risingwave", "postgres"]` — the demo builds
only the selected target assets and their health check), and a DuckDB target arrives as one more
consumer asset in the demo's pattern (like the Jobotron consume asset: read the topic, upsert by
key into a `.duckdb` file). Teams bring their own consumer; a local DuckDB file becomes one
deployable target without the sync growing a write path.

**Option B — the sync writes the target directly.** `target: {backend: duckdb|postgres|none}` on
the reusable component: after producing, the run upserts the same rows into the target before the
watermark moves (replay-safe like everything else). One run, one transaction boundary — but the
component grows a write path per backend, the "writes to Kafka and the state table and nothing
else" promise dies, and it duplicates what a consumer of the topic already does. The hooks
(`SyncHooks`) remain the right seam for bespoke target care either way.

Recommendation: **A now, B only if a team actually needs in-run delivery** — the hooks can carry a
B-style target later without any YAML-shape change (a hooks implementation is already a component
input in everything but name).

##### 12.4 Steps

1. **State interface.** Extract `SyncState` (postgres implementation = today's code moved); the
   sync asset, pre-check and reset go through it. Postgres-only behaviour, no YAML change yet.
2. **DuckDB state.** The second implementation; `state_backend`/`state_path` on the config and the
   reusable component; the demo's `table_setup` creates the chosen backend's state (Postgres table
   or DuckDB file+table); required resources computed per backend. Tests per backend, and the sync
   asset suite parameterised over both (it already runs two storage modes and two encodings).
3. **Target selection (option A).** `targets` on the demo component gates which target assets the
   demo builds; a `build_duckdb_target_asset` joins the demo's assets; the demo's health check
   follows the selected targets. The reusable component stays Kafka-only, guide updated.
4. **Docs.** Guide (state backends, the DuckDB target), walkthrough, plan status.

##### 12.5 Risks and containment

- **Two state backends drifting** (different upsert/replay semantics) — the sync-asset suite runs
  against both; the property tests' invariants (chunking, watermark) are backend-agnostic by
  construction once the interface lands.
- **DuckDB single-writer** — the state file must not be shared by two syncs concurrently; the
  guide states it, and the path is explicit in the YAML so collisions are visible.
- **Target-selection halves the demo graph** — the demo component's tests assert each selection's
  exact asset set, the same way the reusable component's one-asset test does.

##### 12.6 Decisions for you

| # | Question | Recommendation |
|---|---|---|
| D14 | Target as a consumer selection (A) or a direct write in the sync (B)? | **A** — keeps the component's contract, one new consumer asset gives DuckDB |
| D15 | Should the DuckDB state file be created on first run, or check-only like Postgres (error carries the DDL)? | **Create on first run** — it is a local file, not shared infrastructure; Postgres keeps check-only |
| D16 | Ship DuckDB state together with the explicit-names refactor (section 11) or after it? | **After** — section 11 touches the same YAML fields; landing 11 first keeps each step reviewable |

---

#### 13. Plan: separate the sync from everything downstream (proposal, 2026-10-25)

*Extends sections 11 and 12 — explicit names name the seam; the target backends land on the
downstream side of it. **D17-D19 accepted as recommended 2026-10-25; implemented same day
(live-verified, see the status header).***

##### 13.1 What already holds

After steps 1-9 the reusable component is already exactly what this section asks for: it reads
Databricks and writes Kafka, plus its own state row, and nothing else. Its config
(`CdfSyncConfig`) has no field for any connector, target table or warehouse; its asset needs only
the postgres (state), databricks, kafka and registry resources. The 14 references to connectors
and targets in the config module all live in the demo subclass.

What still mixes the concerns is the **demo layer**: one `ReverseEtlCdfDemo` YAML carries the sync's
fields *and* the connector's, target tables' and health check's; one builder composes both sides;
and the target names sit in the same YAML as the source's. The split below is about that layer.

##### 13.2 The seam: the message contract

The only thing the two sides share is what the sync puts on the topic:

| The sync decides | The downstream sees |
|---|---|
| the topic (`kafka_topic`) | the same topic — its only input |
| the encoding (`json` / `avro`) | how to decode: Connect JSON with the schema embedded, or the registry's `<topic>-key` / `<topic>-value` subjects |
| the key column | the message key (and `primary.key.fields` for the sink, the RisingWave primary key) |
| the envelope name (`<sync_name>.<schema>.<source_table>`) | the Avro schemas' namespace: the RisingWave registration must byte-match the sync's schemas, so it receives the name as opaque text (`envelope_schema_name` on the targets config — found live 2026-10-25, when the split made the RW asset's Avro registration fail without it) |

The downstream component therefore needs **no Databricks resource, no source table, no catalog** —
it cannot know where the events came from. Conversely the sync needs **no connector, no target
tables, no warehouse** — it cannot know what happens after the topic. Target-side schema care
(add missing column before its first message, drop/rename propagation) already runs through the
demo's hooks inside the sync run, so it stays a *composition* input, not a component feature.

##### 13.3 What moves where

| Concern | Owns | Component |
|---|---|---|
| The sync | source table, key column, topic, encoding, **its own state** (section 12's state backend), the sync asset | `ReverseEtlCdfSync` — as today |
| The targets | connector, Postgres target, RisingWave target, sink `tasks.max`, the **sink health check/job/schedule**, and section 12's target backends (a DuckDB target is one more downstream asset) | **new: the targets component** |
| Demo infrastructure | table setup, topic creation, seed, make-change, reset (reset spans both sides — it drops what the demo created, so it stays an infrastructure concern that owns the full name set) | the demo component, composing the two |

##### 13.4 Structure options

**Option A — two `defs.yaml` per sync** (`reverse_etl_delta/` becomes `reverse_etl_delta_sync/` +
`reverse_etl_delta_targets/`): the truest separation — the targets file cannot even name the
source table. Costs: ten YAML files where there were five, and the demo's setup/reset jobs and
shared topic asset need a home (a third, infrastructure-level instance per sync, or the targets
instance doubling as the demo host).

**Option C — one demo YAML, two config objects** (recommended): `ReverseEtlCdfDemo`'s attributes
become a `sync:` block and a `targets:` block, each mapping onto its own config object; the demo's
`build_defs` composes the sync asset (with the demo hooks), the target assets and the demo
infrastructure as today. The separation is real at the config and builder level — the sync builder
takes only the sync config, the targets builder only the targets config — while the five YAMLs and
every job name stay exactly as they are. A team later promotes the `sync:` block to its own
`ReverseEtlCdfSync` YAML verbatim.

Either way, ordering is explicit: the target assets declare an upstream dep on the sync asset by
its name (already explicit under section 11), and the setup job sequences infrastructure → sync →
targets as it does today.

##### 13.5 Steps

1. **Targets builder.** Extract the RisingWave, sink and health builders behind
   `build_target_defs(targets_cfg)` taking only the seam fields plus the target names; the demo's
   builder calls it with the targets half of its config. No YAML change yet — the demo's existing
   attributes fill both halves.
2. **The `sync:` / `targets:` blocks.** The demo component's attributes split into the two blocks
   (one file, option C); validation errors name the block. The five YAMLs are rewritten into the
   blocks with today's exact values — no name moves.
3. **Section 11 lands on the split shape.** The sync block's external names are `sync_name`,
   `source_table`, `state_table`, `kafka_topic`; the target names (`connector_name`,
   `postgres_table`, `risingwave_table`) become the targets block's explicit attributes. The
   golden-names test covers both blocks.
4. **Docs.** Guide (the seam, and how a team composes targets), walkthrough, plan status.

##### 13.6 Risks and containment

- **The seam leaks** (a target field needed "just this once" on the sync side) — the sync builder's
  signature only accepts the sync config, so a leak cannot compile; the fake-contract tests already
  pin which resources each asset may touch.
- **Splitting the YAML breaks the demo jobs** — step 1 keeps every job name and selection identical
  (verified by the component tests' job assertions and one live reset+setup cycle).
- **Hooks straddle the seam** (they write to targets inside the sync run) — documented as the
  demo's composition choice; the reusable component's hook contract already defines the only two
  points where that is safe.

##### 13.7 Decisions for you

| # | Question | Recommendation |
|---|---|---|
| D17 | Option C (one demo YAML with `sync:` / `targets:` blocks) or option A (separate YAML per concern)? | **C** — real config separation at half the file count; promoting the sync block later is mechanical |
| D18 | One targets component (RisingWave + JDBC sink together) or separate per-target components? | **One** for now — they share the seam fields and the health check; splitting per target is easy later if a team wants only one |
| D19 | Where does the sink health check live? | **The targets side** — it checks the connector and the lag, not the sync; it moves with step 1 |

---

#### 14. Follow-up (not scheduled): make the first-run replay cheaper

*Observed 2026-10-25: the company sync's migration replay (fresh state table) processed its 9 source
versions as 9 chunks at ~10 s each — ~90 s of fixed per-chunk I/O (a delta-rs ADLS read, the demo hook's
RisingWave call, Avro registry + Kafka produce/flush) for 1-2 rows per chunk. Normal incremental runs pay
the fixed cost once: one chunk, a few seconds.*

The per-version chunking is the correctness mechanism (schema evolution replays in order), so treat both
options below as design changes, not cleanups:

- **Batch consecutive schema-stable versions** into one chunk on backfill — keeps the replay order and
  every rename/drop, collapses only the runs where the schema did not change.
- **Baseline on first run** (like the aged-out-history path already does) — one chunk, but the replay no
  longer carries the source's rename/drop history to the targets.

If replays become routine (state migrations, backend switches), plan this properly before anyone touches
the chunk loop.

---

## Document 14: `docs/poc/REVERSE_ETL_LIBRARY_README.md`

**Original source:** `docs/poc/REVERSE_ETL_LIBRARY_README.md`

### kaizen-dagster-reverse-etl (README skeleton)

*The README the extracted library ships with (release design step 9). This skeleton lives in
the PoC so the eventual extraction is a move, not a rewrite: the env contract below is
already the released code's docstring contract
(`orchestration/assets/reverse_etl_connections.py`), and the boundary rule is already
enforced by the hygiene test (`tests/components/hygiene/test_import_hygiene.py`). At
extraction, replace this prose with the destination's real paths and versions.*

Reverse ETL for Kaizen teams: read a Databricks Delta table's changes, put them on Kafka as
Debezium-style events, and let per-target components consume them — with zero Python files
adopted per team and zero Dagster resources anywhere.

#### What teams adopt

One YAML per concern under `src/<team>/defs/<name>/defs.yaml`:

- `ReverseEtlCdfSync` — the sync: reads the table's changes, produces to the topic, keeps the
  watermark. Builds the sync asset, the topic asset (optional) and the bootstrap job.
- `ReverseEtlRisingwaveTarget` / `ReverseEtlPostgresTarget` / `ReverseEtlDuckdbTarget` — one
  per target; the presence of the YAML is the selection. Postgres ships the sink health
  check with its job and schedule.

Minimal attributes only: the label `name`, the source's location, the key column, the state
backend. Everything `reverse_etl_<name>[_<role>]` is derived (naming policy: minted names
are derived, owned names are typed). The full attribute surface and examples:
docs/poc/REVERSE_ETL_COMPONENT_GUIDE.md.

#### The env contract

The components declare **no Dagster resources** — one defs.yaml deploys to staging and
production, and the environment is the only layer that differs. Connections resolve through
env-fed functions that read `os.environ` **at call time** (never import time), so a
reconfigured process picks values up on the next call:

| Connection | Variables |
|---|---|
| State Postgres (the sync's watermark) | `POSTGRES_HOST` (**required** — no default), `POSTGRES_PORT` (5432), `POSTGRES_DB` (postgres), `POSTGRES_USER` (postgres), `POSTGRES_PASSWORD` ("") |
| Demo schema helpers (Postgres, `postgres` db) | the same variables, 10 s connect timeout |
| RisingWave | `RISINGWAVE_HOST` (frontend-node-0), `RISINGWAVE_PORT` (4566), `RISINGWAVE_DB` (dev), `RISINGWAVE_USER` (root), `RISINGWAVE_PASSWORD` ("") |
| Databricks (delta-rs storage + control plane) | `DBT_DATABRICKS_HOST`, `DATABRICKS_AZURE_TENANT_ID`, `DATABRICKS_AZURE_CLIENT_ID`, `DATABRICKS_AZURE_CLIENT_SECRET` — **service principal, never a SAS token** (a SAS token expires and silently broke every MV refresh once) |
| Kafka output cluster (sync producer, connector, targets) | `KAFKA_OUTPUT_BOOTSTRAP` (**required**), optional `KAFKA_OUTPUT_SASL_USERNAME`/`_MECHANISM`/`_PASSWORD` |
| Kafka demo cluster (topic asset) | `KAFKA_BOOTSTRAP_SERVERS` + the cluster's `KAFKA_*_SASL_*` |
| Connector JDBC coordinates | `HOST_POSTGRES_URL`, `POSTGRES_USER`; the password stays the literal `${env:POSTGRES_PASSWORD}`, resolved by the Connect worker — it never passes through Dagster |
| Kafka Connect REST | `KAFKA_CONNECT_URL` at the call site |
| Schema registry | none — the URL is a config field with an org-specific default |

The rule the table follows: **names and decisions in files, values in the environment.**
Everything env-adjacent that is not a credential stays in YAML or config; no
environment-specific value ever lives in a component YAML (one defs.yaml deploys to stg and
prd; a filled-in URL would make a branch deploy write to production's database).

#### The boundary rule

The library imports nothing from any team's project and nothing demo-shaped — no demo
assets, no demo hooks, no change/reset scaffolding. Enforced in this repo by
`tests/components/hygiene/test_import_hygiene.py` (the released components' import graph
must not reach `reverse_etl_demo_*` / `reverse_etl_change` / `reverse_etl_reset`), and stated
as policy in the workspace: official `dagster-*` packages provide integration mechanics;
internal libraries provide Kaizen-specific behavior. The components are wiring-agnostic —
`build_defs()` runs identically under `Definitions.merge` + `load_defs` (this PoC) and
`@definitions` + `load_from_defs_folder` (the workspace), pinned by
`tests/components/compat/test_defs_folder_load.py`.

---

## Part III — Background, alternatives, and comparison paths

These documents explain how the current design was reached and how it compares with notebooks, DRT, Jobotron, Spark, and earlier PoC approaches. They are context rather than current setup instructions.

## Document 15: `docs/poc/REVERSE_ETL_CDF_POC_PLAN.md`

**Original source:** `docs/poc/REVERSE_ETL_CDF_POC_PLAN.md`

### Reverse-ETL POC in risingwave-test: Databricks CDF → Kafka STG

> **Update 2026-10-03:** the pipeline later gained a Debezium JDBC sink into Postgres, and the Kafka output is now
> a **single topic** (then `rw_poc_reverse_etl_cdf_out_jdbc`, now `reverse_etl_cdf_topic`), with an embedded Kafka Connect schema, read by both the
> RisingWave table and the sink. The schemaless `rw_poc_reverse_etl_cdf_out` topic described below was retired, and
> the RisingWave table is created from the live Databricks columns with real types. See
> [`REVERSE_ETL_DEBEZIUM_JDBC_SINK.md`](REVERSE_ETL_DEBEZIUM_JDBC_SINK.md); the sections below describe the
> original design and its history. **2026-10-05:** an Avro variant (schemas in a registry instead of embedded) was
> built as a trial sync, `avro`; see section 14.1.1 of the sink doc.
>
> **Update 2026-10-04:** every object was later renamed to a uniform `reverse_etl_<label>_<role>` scheme (for the
> POC, label `cdf`: tables `reverse_etl_cdf_source` / `_state` / `_target`, jobs `reverse_etl_cdf_setup_job` /
> `_reset_job`, assets `reverse_etl_cdf_table_setup`, `_to_kafka`, ...), the pipeline is built by a reusable Dagster
> component, and the seed script was replaced by a seed asset. **The names in the sections below are the original
> ones and are kept as a record; use the names in the sink document.**
>
> **Update 2026-10-05:** drt was later tried in a demo against the same source table, and compared with this
> pipeline: [`REVERSE_ETL_DRT_COMPARISON.md`](REVERSE_ETL_DRT_COMPARISON.md). The statement below that drt has no
> Kafka destination still holds (checked in drt 1.0.0). Timestamps now keep microseconds (sink document, section 4.3).
>
> **Update 2026-10-15:** the APR-233 tool evaluation is closed with the remaining candidates assessed:
> [`REVERSE_ETL_TOOL_EVALUATION.md`](REVERSE_ETL_TOOL_EVALUATION.md) (drt, dlt, commercial SaaS) — the custom
> component stands.
>
> **Update 2026-10-16:** a code walkthrough of the Dagster implementation (config → assets → sync
> backends → Kafka → targets) is in [`REVERSE_ETL_CODE_WALKTHROUGH.md`](REVERSE_ETL_CODE_WALKTHROUGH.md).

#### Context

This continues the APR-233 evaluation (Kaizen's "Explore & Standardize Batch
Reverse ETL" epic). We established that **drt** (the leading OSS reverse-ETL
candidate) has no Kafka destination and, by its own architecture (ADR 0004),
deliberately does not do CDC-based extraction. Databricks' own **Change Data
Feed (CDF)**, read in **batch** mode (`table_changes()`, not Structured
Streaming), is the right mechanism to sync new/changed/deleted rows without
adopting a third-party tool.

> **2026-10-14:** the built syncs default to `extraction: oss_spark` — the CDF
> is read straight from Delta storage with OSS Delta on Spark (same batch
> semantics and event grouping) and the watermark is MERGE'd back with OSS
> Delta, so the sync itself costs zero Databricks DBUs. `table_changes()` via
> the Statement Execution API remains available as the `databricks_sql`
> backend. The rest of this document describes the SQL path as originally
> designed; see [`docs/poc/REVERSE_ETL_DBU_COST_NOTES.md`](REVERSE_ETL_DBU_COST_NOTES.md) for the zero-DBU
> backend, its verification, and the billing actuals.
>
> **2026-10-19 (superseded):** both backends are gone — the syncs read with the
> delta-rs reconstruction (`reverse_etl_delta_reader.py`), no Spark, no CDF
> read, no `extraction` field. See [`REVERSE_ETL_SPARK_FREE_FINDINGS.md`](REVERSE_ETL_SPARK_FREE_FINDINGS.md).

A first cut was scaffolded as a throwaway sandbox project
(`~/Projects/dagster-test/dagster-poc/reverse-etl`) to prove the design:
watermark-owned-by-the-caller, a safe first-run baseline (no full-table
backfill unless explicitly requested), and CDF's `_change_type` /
`_commit_version` columns carried into the Kafka payload.

`~/Projects/risingwave-test` was identified as the better long-term home: it
already has a live Dagster orchestration graph, Databricks Unity Catalog
conventions, a **verified real staging Kafka cluster**
(`stg-ocp-kfk01-bootstrap.kaizengaming.net:9096`, SASL_SSL/SCRAM-SHA-512)
already serving other output topics, and a real Apicurio schema registry
integration (currently read-only).

Decisions made:
- **New, dedicated Databricks table + new Kafka topic** for this POC — not
  touching any real E&A table or data.
- **JSON payload, no schema registry** for this first cut.
- **Scope: build + unit-test only.** No live run against real staging
  Kafka/Databricks/Apicurio without a separate, explicit go-ahead.

**Live-checked against the real workspace** (`adb-1608121643336927...`, via
`databricks schemas/tables list --profile personal`):
- `de_dev.rw_poc` — real, exists, owned by the pipeline's own service
  principal. This is what `casino_prd_setup.py` / `databricks_optimize.py` /
  `landing_to_bronze.py` hardcode. `.env`'s `DATABRICKS_SCHEMA=risingwave_poc`
  is a red herring — that's a separate, unrelated schema also owned by an
  admin group, not used by any of these assets.
- `de_dev.sr_poc_external` — also real, **owned by the author**, already a
  personal scratch schema for one-off POC tables (dated/probe-suffixed names
  like `rw_funnel_uc_probe_20260905`, `trino_probe_poc`, etc.). **This is
  where the new reverse-ETL POC table goes** — lower friction than the
  shared, service-principal-owned `rw_poc`, and matches existing usage of
  this schema.
- The pipeline's own service-principal auth (`DATABRICKS_AZURE_CLIENT_ID` /
  `DATABRICKS_AZURE_CLIENT_SECRET`, required by the existing `_get_token`
  helper in `databricks_optimize.py`) is **not currently set in `.env`** —
  those two vars are simply absent, so `casino_prd_setup.py`'s assets
  couldn't run from this laptop today either, independent of this change.
  The working credential right now is the personal OAuth CLI profile
  (`databricks auth login --profile personal`), which is a different auth
  path than the code's existing `requests`-based client-secret flow. See
  "Auth for the live run" below.

#### Approach

##### 1. New Databricks POC table, CDF enabled at creation

New module `orchestration/assets/reverse_etl_cdf_setup.py`, following the
`_UC_TABLES` / `databricks_uc_tables_setup` *pattern* in
`orchestration/assets/casino_prd_setup.py` (lines ~30–153) — idempotent
probe-then-create — but targeting the personal scratch schema, not the
shared one:

```sql
CREATE TABLE IF NOT EXISTS de_dev.sr_poc_external.reverse_etl_cdf_source (
    id BIGINT NOT NULL,
    value STRING,
    updated_at TIMESTAMP
) USING DELTA
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
```

Because CDF is enabled **at creation**, this table has no "pre-existing
table" bootstrap problem — version 0 already carries real CDF data, so the
POC can read from version 0 safely.

**Revised after live testing** (see "Live run results" below): rather than
hard-coding "skip backfill by default, require an explicit override" — which
turned out to be the wrong default for a table like this one — the asset
auto-detects whether a full backfill is safe, via `DESCRIBE HISTORY`'s
earliest available version: `0` means the full commit history back to
table creation is intact (true for both a freshly created table like this
one, and a real pre-existing table whose retention has always comfortably
covered its whole lifetime), so the first run backfills everything and every
run after that is a cheap delta. Only when the earliest available version is
`> 0` (some history has already aged out of `delta.logRetentionDuration`) does
it fall back to baselining at the current version with no historical rows
synced — because a full backfill in that case would silently reconstruct an
*incomplete* picture (Databricks' own fallback: pre-CDF-enablement versions
return as synthetic full-table inserts) rather than error, which is worse
than declining. An explicit `REVERSE_ETL_BACKFILL_FROM_VERSION` env var still
overrides both, e.g. to deliberately start from the exact version CDF was
enabled at. This one asset now handles new and pre-existing tables without
the caller needing to know or declare which case applies.

A small bookkeeping table, isolated from user data (same shape as drt's own
tracked-mirror state tables):

```sql
CREATE TABLE IF NOT EXISTS de_dev.sr_poc_external.reverse_etl_cdf_poc_state (
    sync_name STRING, last_commit_version BIGINT
)
```

New asset `reverse_etl_poc_table_setup`: creates both tables if absent,
using the same `SELECT 1 ... LIMIT 0` existence-probe idiom as
`databricks_uc_tables_setup` (`casino_prd_setup.py` lines ~113–152).

##### 2. New Kafka STG topic

`orchestration/assets/kafka_topics_setup.py`: add `"rw_poc_reverse_etl_cdf_out"`
to the existing `OUTPUT_TOPICS` list (lines 6–12). No new asset — the
existing `kafka_output_topics_setup` asset already creates/verifies every
topic in that list against `KAFKA_OUTPUT_BOOTSTRAP` / `KAFKA_OUTPUT_SASL_*`.

##### 3. CDF batch read → Kafka produce asset

New asset `reverse_etl_cdf_to_kafka` in `reverse_etl_cdf_setup.py`,
`deps=[reverse_etl_poc_table_setup, kafka_output_topics_setup]`:

- **Databricks side**: `SELECT * FROM table_changes('de_dev.sr_poc_external.reverse_etl_cdf_source', <since_version>)`,
  executed via the Statement Execution API and parsed from its
  `result.data_array` + `manifest.schema.columns` response shape — the one
  real adaptation vs. the dagster-poc version, which used a DB-API cursor.
  See "3b. Auth for the live run" below for which client issues this call.
- **Kafka side**: `confluent_kafka.Producer` (already a repo dependency)
  against `KAFKA_OUTPUT_BOOTSTRAP` + `KAFKA_OUTPUT_SASL_*`, matching
  `kafka_topics_setup.py`'s `_admin_client()` credential convention exactly
  — deliberately *not* the `KAFKA_SASL_*` / `KAFKA_SECURITY_PROTOCOL` naming
  used by `scripts/produce_protobuf_casino_rounds.py`, to avoid introducing
  a third env-naming scheme for what is the same "topics this project
  writes to" credential set.
- **Payload — revised to a Debezium-style envelope** (see "3c. Debezium
  envelope" below): originally plain JSON per raw CDF row (`_change_type` /
  `_commit_version` / `_commit_timestamp` inline). Kept for reference since
  `_next_watermark` still consumes raw rows in this shape; the produced
  Kafka messages no longer look like this.
- **Watermark logic**: the pure, client-agnostic function from
  `dagster-poc/reverse-etl/src/reverse_etl/defs/cdf_to_kafka.py`
  (`_next_watermark`) ported unchanged — no Databricks/Kafka client
  dependency. `_read_state` / `_write_state` / `_read_changes` /
  `_get_current_version` are rewritten against `_run_sql`'s REST response
  shape instead of a DB-API cursor. The original `_build_kafka_message` and
  raw-CDF `_summarize_change_types` were superseded by the Debezium-envelope
  versions below.

##### 3b. Auth for the live run

**Update after first live attempt:** the original plan here used
`databricks-sdk`'s `WorkspaceClient(profile="personal")`, reasoning that the
personal CLI profile (`~/.databrickscfg`) required zero new credentials.
That worked from a laptop shell but **failed inside the Dagster container**
(`ValueError: default auth: cannot configure default credentials`) — the
container has no `~/.databrickscfg`, and its `DATABRICKS_AUTH_TYPE=azure-client-secret`
env var conflicts with profile-based resolution. By the time this was hit,
`.env` already had real `DATABRICKS_AZURE_CLIENT_ID`/`DATABRICKS_AZURE_CLIENT_SECRET`
values (populated after the plan was written), so the fix was to **drop the
`databricks-sdk` dependency entirely** and reuse `_get_token`/`_submit`/`_poll`
from `databricks_optimize.py` — the same Azure AD service-principal +
Statement Execution API flow `casino_prd_setup.py` already uses successfully
in this exact container. One auth path, no new dependency, matches the
originally-flagged "reuse what's there" preference.

##### 3c. Debezium envelope (revised payload)

Prompted by two questions while figuring out how to *show* the results: (1)
would a plain JSON-per-CDF-row payload be easy for StarRocks (or anything
else) to consume, and (2) why couldn't a RisingWave materialized view do
*real* deletes reconstructing current state from that payload. Both answers
pointed the same direction: RisingWave's ingestion layer only recognizes two
conventions for "this message is a delete" — a null-value message (`FORMAT
UPSERT`) or a `"op": "d"` envelope (`FORMAT DEBEZIUM`) — and our raw
CDF-row JSON was neither, so the only way to get "current state" out of it
was a `ROW_NUMBER() ... WHERE _change_type != 'delete'` view that has to
retain the *entire* change history per key forever, not a real compacted
upsert table.

Switched `_build_kafka_message` (now fed by a new `_to_debezium_events`
grouping step) to emit `{"before": {...} | null, "after": {...} | null,
"op": "c" | "u" | "d", "source": {"commit_version", "commit_timestamp"}}`
per logical change instead of one message per raw CDF row:

- CDF's `update_preimage` + `update_postimage` pair (same key, same
  `_commit_version`, no guaranteed adjacency in `table_changes()`'s output —
  grouped by `(key, commit_version)` rather than assumed-adjacent) collapses
  into one event's `before`/`after`, instead of two separate messages. No
  information is lost — `before` still carries the old value, `after` the
  new one — it's the same content restructured, not fewer facts.
- `_change_type`'s four raw CDF values collapse to Debezium's three-value
  `op` vocabulary (`c`/`u`/`d`). `_commit_version`/`_commit_timestamp` move
  into `source`, matching Debezium's own convention of separating
  change-event metadata from row content.
- This is what lets **RisingWave** ingest the topic as a genuine
  `FORMAT DEBEZIUM ENCODE JSON` upsert table (see "7. RisingWave table"
  below) — real physical deletes, not a derived view — and is a far more
  portable shape for **StarRocks** (Routine Load's own `__op` convention is
  the same idea) or any other CDC-aware consumer than the original
  Delta-specific `_change_type` field.
- Verified offline (pure logic, no I/O) with synthetic rows deliberately
  out of preimage/postimage order, confirming the `(key, commit_version)`
  grouping doesn't depend on `table_changes()` row ordering (which it does
  not guarantee).

##### 4. Dagster wiring

`orchestration/definitions.py`: import `reverse_etl_poc_table_setup`,
`reverse_etl_cdf_to_kafka`, and `reverse_etl_cdf_risingwave_table` (see
"7. RisingWave table" below) alongside the existing `casino_prd_setup`
import block, add all three to the `Definitions` asset list, group_name
`reverse_etl_poc`.

##### 5. Synthetic traffic (minimal)

A small script, `scripts/reverse_etl_poc_seed.py`, issuing a handful of
INSERT/UPDATE/DELETE statements against
`de_dev.sr_poc_external.reverse_etl_cdf_source` (same client as the main
asset — see "3b. Auth for the live run") — just enough for the POC to have
something to sync. Not a configurable load generator like
`scripts/wallet_producer.py`.

Wired into the script runner (`./bin/0_script_runner.sh`, port 4001) so it's
runnable from the UI rather than the CLI. `scripts/script_runner.py` lists
scripts from a hardcoded `SCRIPTS` tuple (lines 38–64), not directory
scanning, so this needs two additions matching the existing one-shot style
of `3_run_dbt.sh` (no background/pattern entry needed — this seed script
runs a handful of statements and exits, unlike the long-running
`wallet_producer.py`):

> **Later removed:** the seed script, this wrapper and the script-runner entry below were deleted. Seeding is
> now the `reverse_etl_<label>_seed` asset, the last step of each sync's setup job (see
> [`REVERSE_ETL_DEBEZIUM_JDBC_SINK.md`](REVERSE_ETL_DEBEZIUM_JDBC_SINK.md), section 14.4).

- `bin/3_run_reverse_etl_seed.sh` — thin wrapper, same shape as
  `bin/3_run_wallet_producer.sh`: `exec uv run python scripts/reverse_etl_poc_seed.py`.
- One new entry in `scripts/script_runner.py`'s `SCRIPTS` list:
  `("3_run_reverse_etl_seed.sh", "🔁 Seed Reverse-ETL POC", "Insert/update/delete a few rows in the reverse-ETL CDF POC table")`.

##### 6. Tests

This repo has **no existing pytest coverage for any `orchestration/assets/*.py`
setup-style asset** (confirmed: only `scripts/test_ml_training.py` exists,
no pytest config or `conftest.py` anywhere else). Matching that convention,
verification will be via `dagster asset materialize` (same as
`casino_prd_setup`'s existing assets), not a new test suite — unless the
pure watermark/transform functions should be unit-tested the way
`dagster-poc/reverse-etl` already does, in which case a small `tests/`
module should be added and flagged explicitly as a deviation from this
repo's current convention.

##### 7. RisingWave table + one-click setup job

New module `orchestration/assets/reverse_etl_risingwave_setup.py`, asset
`reverse_etl_cdf_risingwave_table`, following `risingwave_countries_table.py`
/ `risingwave_udfs.py`'s exact `psycopg2` connection convention
(`RISINGWAVE_HOST`/`PORT`/`DB`/`USER`/`PASSWORD`):

```sql
CREATE TABLE IF NOT EXISTS reverse_etl_cdf_target (
    id BIGINT PRIMARY KEY,
    value VARCHAR,
    updated_at VARCHAR
)
WITH (
    connector = 'kafka',
    topic = 'rw_poc_reverse_etl_cdf_out',
    properties.bootstrap.server = '<KAFKA_OUTPUT_BOOTSTRAP>',
    scan.startup.mode = 'earliest',
    properties.security.protocol = 'SASL_SSL',
    properties.sasl.mechanism = '<KAFKA_OUTPUT_SASL_MECHANISM>',
    properties.sasl.username = '<KAFKA_OUTPUT_SASL_USERNAME>',
    properties.sasl.password = '<KAFKA_OUTPUT_SASL_PASSWORD>'
)
FORMAT DEBEZIUM ENCODE JSON
```

Because the topic now carries Debezium-shaped `before`/`after`/`op` events
(see "3c. Debezium envelope"), RisingWave applies them as real upserts and
deletes against this table's own storage, keyed by `id` — not a
`ROW_NUMBER()`-over-append-log view. `updated_at` is typed `VARCHAR` rather
than `TIMESTAMP`: this hand-rolled envelope doesn't follow real Debezium
connectors' epoch-micros temporal encoding, so declaring it as a native
temporal type risked a parse mismatch; safest for a POC, castable downstream
if needed.

`deps=[kafka_output_topics_setup, reverse_etl_cdf_to_kafka]` — ordered after
the CDF sync purely for job-run narrative (confirms messages exist by
materialize time), not a functional requirement:
`scan.startup.mode = 'earliest'` reads from the topic's beginning regardless
of creation order.

**One-click job**, `reverse_etl_poc_setup_job` in `orchestration/definitions.py`,
following `wallet_pipeline_setup_job` / `kafka_topics_setup_job`'s exact
pattern (`define_asset_job` + `in_process_executor`, avoiding the
multiprocess-executor per-step reimport cost those jobs' own comments
document): selects all four assets — `reverse_etl_poc_table_setup`,
`kafka_output_topics_setup`, `reverse_etl_cdf_to_kafka`,
`reverse_etl_cdf_risingwave_table` — so one run creates every object *and*
performs an initial sync, rather than materializing four separate assets by
hand.

#### Explicitly not doing (per scope decision)

- No live execution against real staging Kafka, Apicurio, or the real
  Databricks workspace as part of this change. `CREATE TABLE`, topic
  creation, and the CDF read/produce step only run when the assets are
  explicitly materialized later.
- No Apicurio schema registration (Debezium JSON payload, no schema
  registry).
- No changes to any existing E&A table, topic, or asset.

#### Verification (once a live run is separately approved)

1. `uv run dagster asset materialize --select reverse_etl_poc_table_setup` —
   confirms the source + state tables exist in `de_dev.sr_poc_external`.
2. `uv run dagster asset materialize --select kafka_output_topics_setup` —
   confirms `rw_poc_reverse_etl_cdf_out` exists on `KAFKA_OUTPUT_BOOTSTRAP`.
3. Seed: now the last step of `reverse_etl_cdf_setup_job` (the seed asset
   `reverse_etl_cdf_seed`; the original `scripts/reverse_etl_poc_seed.py` was
   removed) — inserts/updates/deletes a few rows.
4. `uv run dagster asset materialize --select reverse_etl_cdf_to_kafka` —
   confirms rows land on the topic (verify via `kcat` / Redpanda console) and
   `reverse_etl_cdf_poc_state.last_commit_version` advances.
5. Re-materialize step 4 with no new writes — confirms it's a no-op (0 rows,
   unchanged watermark), proving delta-only behavior.
6. `reverse_etl_poc_setup_job` (Dagster UI or
   `uv run dagster job execute -j reverse_etl_poc_setup_job -m orchestration.definitions`),
   then confirm `SELECT * FROM reverse_etl_cdf_target` in RisingWave
   (`psql -h localhost -p 4566`) reflects current state — present rows for
   inserts/updates, absent for deletes — without needing a reconstruction
   view. **Done, see item 7 in "Live run results" below.**

#### Live run results — ✅ end-to-end verified, including the Debezium envelope + RisingWave table + one-click job (2026-09-27)

All five verification steps above were run live against the real workspace
and staging Kafka on 2026-09-25. Three real issues surfaced and were fixed
in the process (beyond the auth swap in "3b. Auth for the live run" above):

1. **Warehouse permission gap.** The `.env`-configured service principal
   (`27a78a40-...`, display name `sp-stkznneusrpoccdddevstd-contributor` —
   an ADLS/storage-scoped identity, not one previously used for Databricks
   SQL) had zero grants on warehouse `4d06eca1e71a9ccc`, despite already
   having `ALL_PRIVILEGES` on `de_dev.sr_poc_external` itself. Fixed by
   granting it `CAN_USE` on the warehouse (a real, explicitly-approved
   change to shared workspace infrastructure — not something automated).
2. **Off-by-one in watermark resumption.** `table_changes()`'s
   `startingVersion` is inclusive, but the code originally resumed from
   `last_version` itself rather than `last_version + 1`, which would have
   redelivered the last-synced version's rows on every subsequent run.
   Fixed in `reverse_etl_cdf_to_kafka`.
3. **`DELTA_CDC_START_VERSION_AFTER_LATEST`.** Once caught up, the very next
   run's `next_version = last_version + 1` can exceed the table's current
   latest version — `table_changes()` errors in that case instead of
   returning empty. This is the common case for any daily batch once past
   its initial backlog, not an edge case. Fixed by checking
   `_get_current_version()` before querying and treating
   `next_version > current_version` as "nothing new" rather than a query.
4. **String-typed REST responses.** The Statement Execution API's JSON
   response returns every column value as a string regardless of SQL type
   (confirmed directly: `_commit_version` came back as `"6"`, not `6`).
   `_next_watermark()`'s `max()` over uncast strings would sort
   lexicographically rather than numerically, and also failed
   `MetadataValue.int()`'s type check. Fixed by casting explicitly.

Confirmed via direct consumption of `rw_poc_reverse_etl_cdf_out` (throwaway
consumer group, no offset commits): all 8 rows across commit versions 4–6
(insert ×2, update_preimage/update_postimage ×2, delete ×1 — plus the
duplicate insert from running the seed script twice) landed correctly,
keyed by `id`, carrying `_change_type` / `_commit_version` /
`_commit_timestamp`. The core question this POC was built to answer —
*can Databricks CDF, read in batch, cheaply sync new/changed/deleted rows to
Kafka without a third-party reverse-ETL tool* — is answered: **yes.**

5. **First-run design flaw, found after the fact — and fixed + re-verified
   live.** The original "skip backfill by default" behavior meant this POC's
   *own* first run (versions 1–3: the seed script's initial
   insert/update/delete) never made it to Kafka — only the second run's
   changes (4–6) did. That's not what a first run should do on a table like
   this one, where backfilling everything is completely safe. Fixed per
   "1. New Databricks POC table" above (auto-detect via `DESCRIBE HISTORY`'s
   earliest available version), then verified live: reset
   `reverse_etl_cdf_poc_state` (deleted the `reverse_etl_cdf_poc` row) to
   force a genuine first run, re-materialized `reverse_etl_cdf_to_kafka`, and
   confirmed the log line `"...full history is intact (earliest available
   version is 0), backfilling from the beginning"` followed by all 14 rows
   across versions 1–6 (`{'update_preimage': 3, 'update_postimage': 3,
   'insert': 6, 'delete': 2}`) — matching the seed script's two runs exactly.
   Watermark correctly settled at `6`. Re-consuming the topic showed 22 total
   messages (8 from the earlier delta-only run + 14 from this backfill,
   versions 1–6 all present) — Kafka is at-least-once by design here, so the
   overlap between the two test runs is expected, not a bug; a real
   downstream consumer would key on `id` + `_commit_version`.

6. **Payload switched to Debezium envelope, RisingWave table + one-click job
   added.** All of steps 1–5 above ran against the *original*
   flat-JSON-per-CDF-row payload. After discussing how to show results
   (RisingWave/StarRocks table? which format is easiest to consume? why
   can't a view do real deletes?), the payload was redesigned as a
   Debezium-style `before`/`after`/`op` envelope (see "3c. Debezium
   envelope") and a `reverse_etl_cdf_risingwave_table` asset +
   `reverse_etl_poc_setup_job` were added (see "7. RisingWave table").
   `_to_debezium_events`'s grouping logic was verified offline first against
   synthetic CDF rows (including out-of-order preimage/postimage).

7. **Live-verified end-to-end, two more real bugs found and fixed in the
   process:**
   - **Numeric columns arrive as JSON strings, and RisingWave's Debezium
     parser does not coerce them.** First live run of the new payload:
     `reverse_etl_cdf_poc_current` stayed empty despite `reverse_etl_cdf_to_kafka`
     reporting events produced. RisingWave's compute-node log had the exact
     answer: `` failed to parse message, skipping error=Cannot parse value
     `1` with type `string` into expected type `Int64` `` — every message
     was silently dropped because `id` was JSON `"1"` (a string, same root
     cause as the earlier `_commit_version` string-typing issue) against a
     declared `BIGINT` column. Fixed by explicitly casting `id` to `int` in
     `_row_without_cdf_columns` (`NUMERIC_ROW_COLUMNS`).
   - **Event order across commits wasn't guaranteed, and it mattered.**
     After the type fix, the table populated but `id=2` was stuck on
     `"second"` instead of the true current value `"second-updated"`.
     `_read_changes()` issued no `ORDER BY` on `table_changes()` (documented
     as a known gap in "3c. Debezium envelope" for preimage/postimage
     pairing, but not fixed for cross-commit-version order) — so Databricks
     could return a later commit's row before an earlier one's, and RisingWave
     (applying before/after/op events strictly in delivery order) ended up
     one version behind for that key. Fixed by adding `ORDER BY _commit_version`
     to the `table_changes()` query. Confirmed self-correcting: a *second*
     watermark-reset + backfill with the fix in place, appended after the
     first (wrongly-ordered) one, converged `id=2` to the correct final value
     without needing to touch the Kafka topic or drop the RisingWave table —
     each key's row is just overwritten by whatever arrives last.
   - **Final confirmed state**, `SELECT * FROM reverse_etl_cdf_poc_current`:
     `id=1 → "first"`, `id=2 → "second-updated"`, no `id=3` row — exactly
     matching the Databricks source table's true current state (`id=3` was
     deleted). RisingWave is doing real upserts and deletes against its own
     table storage, sourced directly from the Debezium-shaped Kafka topic —
     no reconstruction view involved.

8. **Duplicate-key discovery, a third grouping bug, and the actual limit of
   "mirroring" a table Databricks doesn't enforce uniqueness on.** After
   manually running an ad-hoc insert/delete/update against the Databricks
   table, its row count stopped matching RisingWave's: Databricks showed
   3 rows (`id=1` appearing *twice*), RisingWave showed 2. Root cause of the
   duplicate: `scripts/reverse_etl_poc_seed.py` did a blind `INSERT`, no
   uniqueness constraint stops a second run from inserting `id=1`/`id=2`
   again as fresh physical rows — so having run the seed script twice during
   earlier testing left real duplicate-keyed rows sitting in the source
   table. Two distinct fixes came out of chasing this:
   - **Explored: can Databricks enforce a real PRIMARY KEY the way RisingWave
     does?** Checked current Databricks docs rather than assume. Answer:
     no — Unity Catalog PK/FK/UNIQUE constraints are **informational only**,
     by permanent design ("Databricks does not enforce uniqueness during
     writes to avoid the massive performance overhead"), unlike `NOT NULL`/
     `CHECK`, which *are* enforced. `ALTER TABLE ... ADD CONSTRAINT ...
     PRIMARY KEY` would not have stopped the duplicates. Databricks' own
     documented recommendation for real uniqueness: enforce it in the write
     path via `MERGE INTO`, not a database-level constraint.
   - **Fixed the actual duplicates**: deleted both `id=1` rows and
     re-inserted a single fresh one (a plain `DELETE WHERE id=1` cannot
     target "just one" of two value-identical rows — no distinguishing
     column exists — so delete-both-then-reinsert-one is the practical fix).
     Databricks and RisingWave now match exactly.
   - **Fixed `scripts/reverse_etl_poc_seed.py`** to `MERGE INTO` (upsert) for
     the insert step instead of blind `INSERT`, so re-running it can no
     longer recreate this class of duplicate.
   - **Found and fixed a third real bug in `_to_debezium_events` while
     investigating**: a duplicate-keyed source row is not just a source-data
     hygiene issue, it's a *sync* correctness issue too. A single commit
     touching two physical rows sharing the same key (e.g. `UPDATE ... WHERE
     id = 1` hitting both duplicates) produces two `update_preimage` +
     two `update_postimage` rows, all sharing the same key and
     `_commit_version` — confirmed live via a direct `table_changes()` query.
     The grouping code kept a single dict entry per `(key, commit_version,
     change_type)`, so the second occurrence silently overwrote the first,
     collapsing 2 real row-level changes into 1 emitted event. It happened
     not to produce a visible discrepancy so far only because every
     duplicate pair in this POC's test data always carried identical values.
     Fixed by accumulating a *list* per change type instead of a single row,
     and pairing `update_preimage`/`update_postimage` positionally
     (`itertools.zip_longest`) rather than assuming exactly one of each per
     key per commit. Verified offline against a reconstruction of the exact
     live scenario (2 duplicate deletes + 2 duplicate update pairs sharing
     commit versions) — all 4 events now correctly preserved instead of
     collapsing to 2.

9. **Kafka messages surfaced in the Dagster UI, and a metadata-surfacing bug
   found and fixed in the process (2026-09-28).** To make it possible to
   inspect what a `reverse_etl_cdf_to_kafka` run actually produced without
   going to `kcat`/Redpanda console, both `reverse_etl_poc_table_setup` and
   `reverse_etl_cdf_to_kafka` were changed from `return {...}` to
   `context.add_output_metadata({...})` — the repo's existing convention
   (`databricks_optimize.py`, `landing_to_bronze.py`, etc.). Returning a
   plain dict from an `@asset` function does not surface it as UI metadata;
   Dagster instead treats it as the asset's own output value and silently
   pickles it to `/workspace/storage/<asset_name>` via the default IO
   manager — confirmed live: the op-count/event-count metadata added
   earlier was never visible in the Dagster UI, only the pickled-output
   `path` was.
   - `reverse_etl_cdf_to_kafka` now also reports `kafka_messages`: the
     decoded `(key, value)` pairs actually produced this run (via a new
     `_message_previews()` helper), capped at `MESSAGE_PREVIEW_LIMIT = 50`
     with a `kafka_messages_truncated` boolean flag, so a full backfill
     doesn't dump unbounded data into run metadata.
   - **First-run gotcha, not a bug**: materializing `reverse_etl_poc_setup_job`
     against a freshly-created source table produced 0 events and left both
     the Kafka topic and `reverse_etl_cdf_poc_current` empty — the setup
     job only creates the tables/topic and runs an initial (empty) sync, it
     does not seed any data itself. Running `bin/3_run_reverse_etl_seed.sh`
     followed by re-materializing `reverse_etl_cdf_to_kafka` produced real
     events, visible via the new `kafka_messages` metadata, and
     `reverse_etl_cdf_poc_current` populated correctly in RisingWave —
     confirmed live.

---

## Document 16: `docs/poc/REVERSE_ETL_DRT_COMPARISON.md`

**Original source:** `docs/poc/REVERSE_ETL_DRT_COMPARISON.md`

### Reverse ETL with drt: findings and comparison with the CDF pipeline

A small demo of [drt](https://github.com/drt-hub/drt) (v1.0.0, Apache-2.0), an open-source
YAML-driven reverse-ETL tool, run against the same Databricks table our CDF pipeline syncs.
The goal was a side-by-side comparison, not a replacement. The pipeline it is compared with is
described in [REVERSE_ETL_DEBEZIUM_JDBC_SINK.md](REVERSE_ETL_DEBEZIUM_JDBC_SINK.md).

Status: demo only, tested live on the local stack. The drt demo is separate from the CDF pipeline; the
only pipeline changes made along the way are the timestamp fixes in section 3.3.

#### 1. What the demo does

```
Databricks  de_dev.sr_poc_external.reverse_etl_<label>_source
   │  (drt reads it with a SQL query: SELECT *)
   ▼
Postgres    reverse_etl_<label>_drt_target        (mode: mirror, strategy: tracked)
```

There is no Kafka, no change feed and no RisingWave in this path. The same source table feeds
our pipeline in parallel, which is what makes the comparison direct. It exists for two syncs,
label `cdf` (the POC) and `orders`; the rest of this document uses `cdf` in its examples and
section 2 says how a label is added.

| Piece | Where |
|---|---|
| drt project | `orchestration/drt_demo/drt_project.yml` (one project, one sync file per label) |
| Sync definitions | `orchestration/drt_demo/syncs/reverse_etl_<label>_drt.yml` |
| Generic code | `orchestration/assets/reverse_etl_drt.py` (`build_drt_defs(cfg)`), component `orchestration/components/reverse_etl_drt_sync.py` (`ReverseEtlDrtSync`) |
| One instance per label | `orchestration/defs/reverse_etl_<label>_drt/defs.yaml`, with `name: <label>` |
| Dagster asset | `reverse_etl_<label>_drt_to_postgres` (group `reverse_etl_<label>_drt`, built with `dagster-drt`'s `@drt_assets`) |
| Dagster jobs | `reverse_etl_<label>_drt_setup_job` (creates the target table) and `reverse_etl_<label>_drt_reset_job` (drops it again) |
| Install | `pyproject.toml`: `drt-core[databricks,postgres]==1.0.0` and `dagster-drt>=0.5.0,<0.6`, locked in `uv.lock` |
| Target table | Postgres `reverse_etl_<label>_drt_target` (plus drt's own `_drt_synced_keys`, shared by all drt syncs) |

The names follow `reverse_etl_<label>_<role>`; the drt sync's own name is `reverse_etl_<label>_drt`.

#### 2. How it is installed and run

- drt and the community package [dagster-drt](https://github.com/drt-hub/drt/releases/tag/dagster-drt-v0.5.0)
  are regular dependencies in `pyproject.toml`, locked in `uv.lock` with the other packages, so the
  Dagster image and the devbox environment get them from the same lockfile and they survive
  container recreation. drt adds seven packages (`databricks-sql-connector`, `drt-core`,
  `et-xmlfile`, `oauthlib`, `openpyxl`, `pybreaker`, `thrift`) and dagster-drt one; none already
  locked changes. Earlier versions of the demo used a separate virtualenv and then a `drt`
  subprocess started by hand-written code; a dry-run install showed no dependency clash, and
  dagster-drt replaced the subprocess.
- **A reusable pattern, one label per sync.** `build_drt_defs(cfg)` takes the same
  `ReverseEtlSyncConfig` the pipeline uses (source table, key column, names) and builds the
  asset, the setup job and the reset job; every name is derived from `cfg.sync_name`. The
  component `ReverseEtlDrtSync` calls it for the label given in its `defs.yaml`, which must be the
  `name` of an existing `ReverseEtlCdfSync` instance. **To add a sync for another label:** add
  `orchestration/defs/reverse_etl_<label>_drt/defs.yaml` (`type:
  orchestration.components.reverse_etl_drt_sync.ReverseEtlDrtSync`, `name: <label>`) and
  `orchestration/drt_demo/syncs/reverse_etl_<label>_drt.yml` (copy an existing one and change the
  name, target table and source table). The sync file repeats names the config derives, so the
  asset checks it against the config before running (name, target table, key column, source
  table) and fails with the differences. That check was written but never triggered in a test.
- **The asset.** `reverse_etl_<label>_drt_to_postgres` is a Dagster asset made by `@drt_assets`
  from the sync file, renamed to our convention with a `DagsterDrtTranslator`, and depending on
  the Databricks source table's asset (`reverse_etl_<label>_table_setup`), so it appears
  downstream of the source in the asset graph. Each run records `rows_extracted`, `rows_synced`, `rows_failed`,
  `rows_skipped` and `duration_seconds` as metadata. It is materialized, not run as a job.
- The setup job `reverse_etl_<label>_drt_setup_job` creates the target table, because drt never
  does. It reads the Databricks source table's columns and creates `reverse_etl_<label>_drt_target`
  with the matching Postgres types (the mapping the Debezium sink uses) and `rid` as the primary
  key. It uses `CREATE TABLE IF NOT EXISTS`, so it does nothing when the table exists and never
  adds columns.
- The reset job `reverse_etl_<label>_drt_reset_job` drops the target table and deletes **only that
  sync's rows** from drt's `_drt_synced_keys` table. That table has a fixed name, lives in the
  destination database and is shared by every drt sync there, but has a `sync_name` column, so one
  sync can be reset without touching another (tested: after resetting `orders`, the `cdf` rows
  were intact and its next run did not baseline again). The job refuses to run unless the target
  table name starts with `reverse_etl_`, and it does not touch the Databricks source. drt's local
  run state in the work directory is not cleared; the tracked mirror's state is the key table.
  After a reset, run the setup job; the next sync baselines again.
- Before drt runs, the asset copies `orchestration/drt_demo/` to a writable work directory
  (`/home/dagster/drt-demo`; drt writes state next to the project and the source mount is
  read-only) and writes `~/.drt/profiles.yml` with only the workspace host and SQL warehouse path.
  The sync definitions are read from the read-only project at load time; the run uses the
  resource's `project_dir`, the copy.
- **Credentials:** the Databricks token is minted with the same service-principal flow the other
  assets use and put in an environment variable for the run, never written to a file. **dagster-drt
  runs drt inside the Dagster run process**, not as a subprocess, so drt can see that process's whole
  environment, including the service principal's client secret and the Kafka credentials. The
  earlier subprocess version started drt with a minimal environment; that isolation is gone
  [source: `dagster_drt/resource.py`]. The Postgres destination in the sync file
  sets host, port, database and user and **no password**: with neither `password` nor `password_env`
  set, drt's `resolve_env` returns `None` and `_connect` passes `password=None` to psycopg2
  (`destinations/postgres.py`), so this only works because the local Postgres accepts the
  connection without one. For a real database, set `password_env` in the sync file (drt reads the
  password from the named environment variable) and set that variable in the asset before the run.
- The asset sets `PGTZ=UTC` in the environment (see 3.4) and **raises when `rows_failed` is above
  zero**. Tested without that check, with a source column the target lacks: dagster-drt logged
  `2 extracted, 0 synced, 2 failed` and the row errors as WARNING lines, **the run ended
  SUCCESS**, and a materialization was recorded with `rows_synced: 0` and `rows_failed: 2`. With the
  check the same run fails and the row errors are in the log.
- With the earlier subprocess version, the stderr line `Token exchange failed, using external token:
  'access_token'` appeared on every run, including successful ones, and did not affect any result.
  It was not looked for in the dagster-drt runs.

#### 3. Findings (tested live unless a point says it comes from source)

##### 3.1 Inserts, updates and deletes

Changes made to the Databricks source, then one drt run and one run of our pipeline:

| Change | drt (`mirror: tracked`) | CDF pipeline |
|---|---|---|
| Insert a row | applied | applied |
| Update a row (with `updated_at` deliberately not changed) | applied | applied |
| Delete a row | applied | applied |

The drt target, our Postgres target and our RisingWave target ended with identical rows.

- drt's `mirror` mode reads the **whole table** every run and compares it with what it wrote
  before, so it does not depend on `updated_at` or any change column. The cost is a full read
  per run; our pipeline reads only the change feed.
- **Deletes are tracked by drt itself.** `tracked` keeps a `_drt_synced_keys` table in the
  destination. The first run only baselines it (log line: "no prior state ... baselining this
  run's 2 key(s); no deletes this run"); deletes are detected from the second run on.
- drt's summary line counts upserted rows ("2 synced" for an update plus an insert). The delete
  is **not** in that count, so confirm deletes in the table, not in the summary.

##### 3.2 A new source column breaks the sync

After `ALTER TABLE ... ADD COLUMNS (drt_probe STRING)` on the source:

- drt: `0 synced, 2 failed`, with `column "drt_probe" of relation "reverse_etl_cdf_drt_target" does
  not exist`. drt does not create or alter the destination table, and the model is `SELECT *`, so
  the first row fails and the rest of the batch is rolled back. **One new source column stops the
  whole sync** until someone alters the target by hand.
- CDF pipeline: the Dagster job `reverse_etl_notebook_sync_job` added the column to RisingWave,
  the notebook sent it through Kafka, and the Debezium sink added it to Postgres. `hello` arrived
  in both targets.
- After `ALTER TABLE reverse_etl_cdf_drt_target ADD COLUMN drt_probe text` the drt sync succeeded
  and the targets matched.

A fixed column list in the drt `model` (instead of `SELECT *`) would keep the sync running, but
then new columns would not be synced at all (reasoning from how the model works; not tested).

##### 3.3 Timestamps: sub-millisecond digits differ

Before the fix below, drt's `updated_at` carried microseconds (`04:39:21.903665`) while our
pipeline's copy showed milliseconds (`04:39:21.903`). **Our pipeline was the side that truncated.**
The Databricks column holds microseconds, and drt receives them untouched. The notebook rendered
timestamps with
`date_format(..., "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")` (`notebooks/reverse_etl_cdf_to_kafka.py`,
`as_json_friendly`), which keeps three fractional digits.

**Fixed in both paths.**
- Notebook: the format is now `.SSSSSS`; the notebook was uploaded to DEV and STG. A fresh update of
  one row arrived as `2026-10-05 02:53:05.595302` in our Postgres target, our RisingWave table and
  the drt target alike (tested on DEV; the STG copy was not run).
- Dagster asset `reverse_etl_<label>_to_kafka`: the Statement Execution API returns a `TIMESTAMP`
  with three fractional digits (`2026-10-05T02:55:42.345Z`) even though the column keeps six, so
  `_read_changes` now formats each timestamp column, and `_commit_timestamp`, with `date_format`
  (`orchestration/assets/reverse_etl_cdf_setup.py`). Tested: the source holds
  `02:55:42.345053` and both of our targets received `02:55:42.345053`.

Only changes made after these fixes carry the new precision; rows synced earlier keep their three
digits until they change again. Tested for both syncs: `orders` id 2 (source `02:58:14.167726`) arrived
as `02:58:14.167726` in Postgres and RisingWave.

##### 3.4 Timestamps: a 3-hour shift unless the session timezone is UTC

Without any setting, drt's `updated_at` values were exactly 3 hours earlier than Databricks and
our pipeline. The Postgres server timezone is Europe/Athens (+03). Cause, from drt's installed
source and the connector it uses (drt 1.0.0, databricks-sql-connector 4.6.0):

- The connector maps `TIMESTAMP` to `pyarrow.timestamp("us", None)` (`backend/thrift_backend.py`)
  and builds Python objects with `timestamp_as_object=True` (`result_set.py`), so drt gets a
  **naive `datetime`** (no timezone) holding the UTC wall-clock value.
- drt's Postgres destination has no timezone handling at all (no `tzinfo`, `astimezone` or
  `timezone` in `destinations/postgres.py`, `sql_base.py` or the Databricks source). It hands the
  naive value to psycopg2, which sends it as a plain timestamp.
- Postgres reads a timestamp without a zone, written into a `timestamptz` column, in the
  **session timezone**. Europe/Athens is UTC+3 here, so 04:39 UTC became 04:39 Athens, which is
  01:39 UTC.

Confirmed by test: rerunning drt with `PGTZ=UTC` wrote values that match ours. The Dagster asset
sets `PGTZ=UTC`. When running drt by hand, set it too, or use a plain `timestamp` column. This
also means the result depends on the Databricks session timezone being UTC, which it was here; I
did not test a workspace configured differently.

#### 4. Comparison: drt versus the Kafka / Debezium pipeline

Both read the same Databricks table and write to Postgres. The pipeline is: Delta change feed, a
Databricks notebook or Dagster asset, a Kafka topic with Debezium-shaped messages, the Debezium JDBC
sink into Postgres and a RisingWave table (see the sink doc). drt is: one SQL query, one YAML file,
one process.

Each claim is tagged by how I know it:
**[tested]** I ran it in this project; **[source]** I read it in drt's installed code or in our
code, without running it; **[judgement]** my assessment, not a measurement.

##### 4.1 At a glance

| | drt (`mirror: tracked`) | Kafka / Debezium pipeline |
|---|---|---|
| What reads Databricks | SQL warehouse, the whole table, every run [source] | SQL warehouse (Dagster asset) or a cluster (notebook), only the changed rows via the change feed [tested] |
| Moving parts | drt, one YAML file, one Dagster asset [tested] | notebook or asset, Kafka topic, Kafka Connect worker, Debezium connector, RisingWave table, Dagster assets and jobs [tested] |
| Destinations | Postgres here; drt has many destination types, but no Kafka destination [source] | Postgres (JDBC sink) and RisingWave, from the same topic [tested] |
| Deletes | Yes, tracked in a `_drt_synced_keys` table in the destination [tested] | Yes, from the change feed [tested] |
| New source column | Sync fails until the target is altered by hand [tested] | Added to RisingWave and Postgres automatically [tested] |
| Dropped column or changed type | Not tested; a dropped column would break a `SELECT *` model [judgement] | Both tested; additive only in practice, see the sink doc section 10.4 [tested] |
| Prerequisites on the source table | None beyond read access [source] | Change Data Feed enabled, an identity key column (`rid`) from table creation [tested] |
| Setup effort | Minutes [judgement] | Large; this was the whole PoC [judgement] |

##### 4.2 Where drt is better

1. **Far fewer moving parts.** One tool and one file replace the topic, connector, worker and
   RisingWave table. Less to deploy, monitor and break. [tested]
2. **No prerequisites on the source table.** It works on any table or query result, including
   tables without Change Data Feed and without an identity column. Our pipeline needs both, and
   `rid` cannot be added to an existing table (sink doc section 13). [source]
3. **Natural fit for transformed data.** The source is a SQL query, so you can join, filter or
   aggregate in Databricks and sync the result. Our pipeline syncs one table's change feed as it
   is. [source]
4. **No dependence on change feed history.** Our pipeline reads from a version number, and old
   versions age out of retention: on a first run it baselines instead of backfilling when history is
   gone (`_get_earliest_available_version` in `reverse_etl_cdf_setup.py`). I did not test a later run
   whose start version had aged out. drt re-reads the current table, so it has no such window. [source]
5. **Stateless with respect to versions.** No watermark shared between a notebook, an asset and
   a job, so there is no "use one trigger per change" rule. Its state is the key table in the
   destination. [tested]
6. **Many destination types** if the target changes later (warehouses, SaaS APIs, files); our
   pipeline's second leg is Kafka plus a JDBC sink, which only fits databases. [source]
7. **Row-level error handling in the Postgres destination.** drt can isolate a failing row with a
   savepoint when `on_error` is configured, and it retries transient Databricks errors. Our
   asset flushes to Kafka once and does not inspect delivery errors (sink doc section 13). [source;
   the drt error options were not exercised]
8. **Preview before writing.** `drt run --dry-run --diff` showed which rows would be added before
   anything was written. [tested]

##### 4.3 Where drt is worse

1. **Full table read on every run.** Cost and run time grow with the table, not with the amount
   of change. Fine for thousands of rows; not tested at all on a large table (see 4.7 for what
   would happen at billions of rows). [source/judgement]
2. **Delete detection needs all keys each run.** The `tracked` strategy compares the full key set
   with the previous one, so it presumably scales with table size too [judgement]. The first run only
   baselines and detects no deletes [tested].
3. **Schema changes break the sync.** drt never creates or alters the destination table. One new
   source column fails the whole batch, rolled back, with no rows written, until someone alters the
   target. A fixed column list avoids the failure but then the new column is not synced. [tested]
4. **No Kafka and no RisingWave target.** drt cannot write to either, so it cannot feed streaming
   consumers directly. In our pipeline the same topic also builds the RisingWave table. [source]
5. **No history of changes.** drt writes the latest state only. A Kafka topic keeps the change
   events, so it can be replayed, audited or read by a new consumer later. [judgement]
6. **Timezone and type care.** Timestamps lost 3 hours until `PGTZ=UTC` was set (section 3.4); the
   destination column types are ours to define and keep right. [tested]
7. **Weaker summary.** The "N synced" line does not count deletes (section 3.1). [tested]
8. **Third-party dependencies.** drt is a v1.0.0 open-source project, and dagster-drt (v0.5.0,
   classified Alpha, community-maintained) wraps it. Both are installed
   from PyPI, pinned by version and by the hashes in `uv.lock`, and it shares Dagster's environment, so
   its dependencies can clash with Dagster's in a future upgrade. Our Debezium plugin is pinned by sha512 and
   verified at build time (sink doc section 8). [tested]
9. **Latency is bounded by how often it runs.** Each run is a full read, so running it every few
   seconds is expensive; our pipeline is also batch-triggered today but reads only changes. [judgement]

##### 4.4 Where the Kafka / Debezium pipeline is better

1. **Reads only what changed**, so cost follows the change volume. [tested]
2. **Schema evolution for added columns**, end to end, with no manual step. [tested]
3. **Several consumers from one topic**: Postgres and RisingWave today, and any later one can
   subscribe without another read of Databricks. [tested]
4. **A replayable record of changes** in Kafka, with before and after images and operation types.
   [tested]
5. **Delete and update ordering handled by the change feed and commit versions**, with deletes
   exact rather than inferred from a key comparison. [tested]
6. **Runs inside the platform we already operate** (Kafka, Kafka Connect, Dagster), with a reset
   job, a seeding asset and a component to add syncs. [tested]
7. **Timestamps are stored at a fixed UTC instant** — the JSON syncs as `ZonedTimestamp`
   strings (`timestamptz` columns), the Avro syncs as epoch microseconds (`timestamp` in
   Postgres, the connector's UTC wall-clock; `TIMESTAMPTZ` in RisingWave) — so the Postgres
   session timezone does not change the stored instant; drt needed `PGTZ=UTC` for that
   (section 3.4). [tested]

##### 4.5 Where the Kafka / Debezium pipeline is worse

1. **Much more to build and run.** Six or more components, a custom message format (Debezium
   envelope with embedded JSON schema) that we construct by hand, and a Kafka Connect worker to
   keep alive. [tested]
2. **Source table prerequisites.** Change Data Feed enabled, and an identity `rid` key from the
   start. [tested]
3. **Change feed limits.** A read that spans a column drop fails
   (`DELTA_CHANGE_DATA_FEED_INCOMPATIBLE_SCHEMA_CHANGE`, sink doc section 10.4) [tested], and old
   history can age out of retention (see 4.2 item 4) [source].
4. **Schema evolution is additive only** in practice; drops and type changes need a careful order,
   and the two targets can disagree afterwards. [tested]
5. **Type coverage is limited**; types outside the mapping table (for example `DECIMAL`) arrive as
   `text`. `DATE` is typed (`date` column) since 2026-10-25, verified on the `company` sync. [source: sink doc
   section 13]
6. **Manual trigger and shared watermark.** No schedule or sensor, and the notebook, asset and
   Dagster job must not be mixed for one change. [tested]
7. **The notebook job lives outside git** and depends on one person's access and cluster. [tested]
8. **Kafka delivery errors are not inspected**, and the watermark advances regardless (a partial read of the
   Databricks result used to do the same and now fails the run, sink doc section 13). [source]
9. **Heavier per-message cost** (schema repeated in every JSON message). Avro with a registry was about 12.6
   times smaller for one four-column event, computed offline (sink doc section 14.1.1). [source]
10. **A failed sink task is silent by default.** Kafka Connect shows the connector as RUNNING while its task is
    FAILED and does not restart it; this happened on all three syncs on 2026-10-07 and went unnoticed until a
    health check was added (sink doc section 11). The check only shows in the Dagster UI; nobody is notified.
    drt is one process, so a failure is the run's own failure. [tested]

##### 4.6 Which to choose

- **drt fits** a small or medium table that needs to land in one database, where the source has no
  change feed or identity key, where simplicity matters more than efficiency, and where a person
  can alter the target when columns are added. A transformed query as the source is also a good fit.
- **The Kafka / Debezium pipeline fits** large or fast-changing tables, several consumers (including
  RisingWave), automatic handling of new columns, and a need for a change history.
- **They are not exclusive.** drt could handle small reference tables while the pipeline carries
  the high-volume ones. This is a suggestion from this one demo, not a tested setup.

##### 4.7 A very large table: billions of rows, millions of changes a day

Nothing in this section was run at that scale; the demo tables have a handful of rows. The first
points come from drt's installed source (drt 1.0.0, databricks-sql-connector 4.6.0) and the key table
as observed in the demo; the rest is reasoning, tagged as such.

**The setup used in this demo (`mirror`, strategy `tracked`) would not work.**
- **Full scan every run.** The model is `SELECT * FROM <source table>`, so every run reads the whole
  table, however little changed. The Databricks source reads rows by iterating the cursor, one row
  at a time, in a single Python process [source].
- **Every row is written again.** Each row, changed or not, is written with
  `INSERT ... ON CONFLICT ... DO UPDATE` [source], in batches of `sync.batch_size`, which defaults
  to 100 rows [source]. Millions of rows are then tens of thousands of batches. [judgement]
- **A key table as big as the source.** `tracked` keeps one row per key in `_drt_synced_keys`
  (`sync_name`, a 64-character `key_hash`, the key as JSON) and compares it with the source's keys
  on every run to find deletes [tested on two rows]. At billions of rows that table is as large as
  the source. [judgement: its cost and the run time were not measured]
- So the daily cost would follow the size of the history, not the size of the change. I would expect
  runs of many hours or failures. [judgement]

**What drt offers instead: `incremental` mode.** drt can fetch only rows whose cursor column is
greater than the last watermark, either through `cursor_field` (for example `updated_at`) or a
`{{ cursor_value }}` / `{{ watermark }}` placeholder in the model SQL (`engine/resolver.py`) [source].
That reads only the daily delta, if Databricks can apply the filter cheaply. The conditions:
- **No deletes.** Incremental mode does not detect deletes; that needs `mirror`, which is the full scan
  above. Deletes would have to be handled another way. [source: the delete tracking is a `mirror`
  feature]
- **A trustworthy cursor column.** It must be set on every insert and update and never backdated;
  rows that arrive late with an older value are missed. [judgement]
- **Where the watermark lives.** By default in drt's local state in the work directory, which in our
  setup is inside the Dagster container and is lost when the container is recreated. drt also
  supports the state backends `local`, `gcs`, `s3` and `warehouse` [source: `state/factory.py`];
  I did not evaluate them.
- **Scan cost in Databricks.** Without clustering or partitioning on the cursor column the query may
  still scan most of the table. [judgement]
- **Throughput.** A single process writing a few million rows a day row by row is plausible but was
  not measured. [judgement]

**Deletes in `incremental` mode: using the Delta change feed (tested).** drt's own source says
cursor-based incremental can never detect a delete, and that `incremental_strategy: diff` is the only
strategy that can; `diff` needs a Postgres source, so it does not apply to Databricks
(`config/sync_options.py`) [source]. The remaining idea is to read the change feed, which lists deleted
rows, through drt. I tried it on a scratch Delta table with the change feed on: `mode: incremental`,
`cursor_field: _commit_version`, `watermark.default_value` set to the table's version, and a model
`SELECT rid, id, value, _change_type, _commit_version FROM table_changes('<table>', {{ cursor_value }})
WHERE _change_type <> 'update_preimage' ORDER BY _commit_version` [tested]:
- The templated cursor and `table_changes()` run, the first run uses `default_value`, and the stored
  watermark advanced to the latest commit version.
- **A deleted row is upserted, not deleted.** After an insert, an update and a delete on the source,
  the deleted key arrived as an ordinary row with `_change_type = delete`. drt's Postgres destination
  deletes only in the `mirror` pass, never per row [source: `destinations/postgres.py`], so a separate
  `DELETE ... WHERE _change_type = 'delete'` in Postgres is needed.
- **Deleted rows come back.** The cursor window is inclusive, so the next run re-read the last commit,
  with no new source changes, and re-inserted the key I had just cleaned up.
- **`{{ cursor_value }} + 1` avoids that but fails when there are no new commits:**
  `DELTA_CDC_START_VERSION_AFTER_LATEST: Start version 5 ... exceeds the latest table version 4`. A guard
  that checks the table's latest version first would be needed (our asset has one).
- The target also receives the change-feed columns (`_change_type`, `_commit_version`) unless a view
  hides them, and the watermark is kept in `local`, `gcs` or `bigquery` storage (`WatermarkConfig`
  [source]); locally it is lost when the container is recreated.

So it works, but only with a cleanup step, a first-run value and a no-new-commits guard around drt,
which rebuilds the watermark, delete handling and error cases the change-feed pipeline already has.
For a table with deletes that must reach Postgres, the pipeline is the better fit. Other options
for deletes in `incremental` mode: soft deletes in the source (a flag and an updated timestamp instead
of a physical delete) or accepting stale rows; neither was tested.

**How the Kafka / Debezium pipeline compares at that size.** It reads only the change feed, including
deletes, so the billions of historical rows do not matter. The two ways of running it differ:
- **The notebook** runs on Spark and is the one that should scale.
- **The Dagster asset** reads through the Statement Execution API with inline results. A test on
  2026-10-07 found that the API returns a large result in chunks and the asset read only the first one:
  a delete commit of 80,300 rows produced 49,152 events and the run still succeeded (sink doc section
  13). That is fixed: the asset now reads every chunk and fails if the rows read differ from the
  manifest's `total_row_count`, and a 100,000-row insert and delete both arrived in full in Postgres and
  RisingWave. The roughly 25 MiB inline cap I remembered earlier is still not verified; a few million
  changed rows may well exceed it, in which case the notebook, or the API's external-links mode in the
  asset, would be needed.
- Neither path was run at the scale of a few million rows (the largest test was 100,000).

**Conclusion.** For billions of rows with millions of daily changes, `mirror`/`tracked` is not
viable, and drt only fits in `incremental` mode with a trusted cursor column and a separate answer
for deletes. The change-feed pipeline (through the notebook) is the better fit. This agrees with
section 4.6: drt for small or medium tables, the pipeline for large ones. A test with a large
synthetic table would be needed to put numbers on any of this.

##### 4.8 Recommendation for tables with billions of rows and millions of daily changes

A recommendation from what was tested and read in this project. **None of it was run at that scale.**

**Use the change-feed pipeline through the notebook** (Delta change feed, Kafka, Debezium JDBC sink),
not drt.
- Cost follows the daily change, not the history: the change feed reads only the delta, where drt's
  `mirror` rescans everything every run and keeps a key table as large as the source (4.7). [source]
- Deletes come from the change feed itself. In drt's `incremental` mode they need a separate cleanup
  step and guards that rebuild what the pipeline already has (4.7). [tested]
- Added columns, microsecond timestamps, resets and the reusable component are already built and
  tested for this pipeline. [tested]
- A few million changes a day is on average only tens of rows per second (3 to 5 million a day is
  roughly 35 to 60), which should be modest for Spark, Kafka and Postgres, though bursts matter.
  [judgement]

**What to change or check before using it at that size**
1. **Run the notebook, not the Dagster asset.** The notebook runs on Spark. The asset reads through the
   Statement Execution API with inline results; it now reads all result chunks (fixed 2026-10-07, tested to
   100,000 rows), but I believe inline results are also capped at roughly 25 MiB (from memory, not
   tested), so a few million changed rows may still break it.
2. **The sink throughput is not the limit at this volume; raise `tasks.max` for backfills.** Tested
   locally on 2026-10-05 (300,000 insert messages of about 1.7 KB each, 12 partitions, local Redpanda
   and Postgres): one task drained about 35,000 to 40,000 rows a second, four tasks about 92,000.
   `dialect.postgres.unnest.insert.enabled` made no visible difference and larger batches
   (`batch.size` and `max.poll.records` 2000) were slower. A few million changes a day is tens of rows
   a second, so the default of one task is far more than needed; the setting is now `sink_tasks_max` on
   the component (sink doc section 13). For a billion-row backfill, extrapolating the local rates gives
   roughly 8 hours with one task and 3 hours with four [judgement]. Not tested: updates to existing
   keys, millions of rows, a real network to the staging Kafka, concurrent load on Postgres; the runs
   were 3 to 9 seconds, so differences under about 30% are noise. [tested]
3. **Load the history separately.** The pipeline's first run baselines at the table's current version
   without loading the existing rows, unless a backfill is requested (the asset's first-run logic
   in `reverse_etl_cdf_setup.py`, the notebook's `backfill_from_version`, and
   [`REVERSE_ETL_CDF_POC_PLAN.md`](REVERSE_ETL_CDF_POC_PLAN.md)). A backfill through the change feed is limited to the retained
   history, so the billions of historical rows need their own initial load, for example a Spark
   batch job into the target. That is not built. [source]
4. **Match the Delta history retention to the trigger schedule.** The change feed reaches back only as
   far as the table's retained history, so a run that waits longer than that cannot resume; a read
   that spans a column drop also fails (sink doc section 10.4). [tested for the drop]
5. **Reconsider the message format.** Each message carries its schema as JSON; at volume Avro with a
   schema registry (sink doc section 14.1) or compression would make messages smaller. [Avro now tried: the
   `avro` sync works and its messages were about 12.6 times smaller for a four-column update, sink doc section
   14.1.1; not tried at volume.]
6. **Check that Postgres is the right target** for billions of rows; that depends on what reads it.
   [judgement]
7. **Source prerequisites.** The table needs Change Data Feed enabled and an identity `rid` key from
   creation, and `rid` cannot be added to an existing table, so existing large tables would need a
   rebuild or another key choice (sink doc section 13). [tested]

**Where drt could still fit.** Small or medium reference tables; a large table that never has deletes;
or one that handles deletes as soft deletes (a flag and an updated timestamp), using `incremental`
mode with a trusted cursor column. [judgement; soft deletes were not tested]

**What to do first.** A scale test before committing: a synthetic table with the change feed on and a
few million changes per run, measuring the notebook's runtime, the Kafka Connect lag and the load on
Postgres, which would turn the points above from reasoning into numbers.

#### 5. Not tested

- drt `incremental` mode (cursor on `updated_at`) and the `diff` strategy (needs a Postgres
  source, so not usable with Databricks as the source).
- Behaviour and run time on a large table (the demo table has a handful of rows); section 4.7 is
  reasoning from the source, not a measurement.
- Failure handling beyond the missing-column case (network loss, a partly failed batch).
- Running drt on a schedule.
- dagster-drt features beyond one asset: its own `DrtSyncComponent` YAML component (ours is a separate
  component that calls `build_drt_defs`), the dry-run run
  config, partitions, and `build_drt_change_sensor`. The sensor's README lists only `deltalake`,
  `iceberg`, `snowflake` and `sqlserver` source profiles, not the `databricks` profile used here
  [source].
- Other destinations (the demo only writes to Postgres).
- The sync-file check in `_check_sync_file` (see section 2), and the `orders` sync beyond setup, one
  sync and a reset: its failure cases, changes to the source after the first run and added
  columns were not repeated for `orders`.
- A dropped source column or a changed type in drt (section 4.1 reasons about it, nothing was run).
- drt's `on_error` options and its retry behaviour.
- The notebook change on STG (uploaded, last re-uploaded 2026-10-07, never run; STG has no job) and the drt demo against STG.

#### 6. Reproducing it

1. Build the Dagster image (`docker compose build dagster-webserver`; it installs drt from the
   lockfile) and start the stack. Make sure the pipeline sync for the label is set up
   (`reverse_etl_<label>_setup_job`; labels `cdf` and `orders`).
2. Run `reverse_etl_<label>_drt_setup_job` to create the target table in Postgres.
3. Materialize the asset `reverse_etl_<label>_drt_to_postgres` (Assets tab). The first run
   baselines the tracked mirror; change the source and run it again to see updates and deletes.
4. To see the schema case, add a column to the source and materialize the asset again (the run
   fails, with the row errors in the log), then add the column to the target by hand (`ALTER TABLE`;
   the setup job does not add columns) and materialize it again.
5. To start over, run `reverse_etl_<label>_drt_reset_job`, then the setup job again. Tested for
   both labels: after the reset the target and that sync's key rows were gone, and setup plus sync
   rebuilt the target (the first sync of the `cdf` label baselined, "no prior state ...
   baselining this run's 2 key(s)").

---

## Document 17: `docs/poc/REVERSE_ETL_JOBOTRON.md`

**Original source:** `docs/poc/REVERSE_ETL_JOBOTRON.md`

### REVERSE_ETL_JOBOTRON.md — the Jobotron producer (the team's delta-to-kafka component)

> **Superseded (2026-11-12).** The producer moved on twice since this was written: the
> publish path is the **Jobotron component** (`kaizen-dagster-jobotron`, APR-336 — the
> notebooks' 13-field envelope, not plain JSON), and the three per-market instances are
> **one fan-out instance** (`orchestration/defs/unverified_customers/defs.yaml`,
> `include: [CYSTX, GRSTX, ROBTN]`, partition keys = comCodes). The current design and
> its rationale: [`JOBOTRON_KYC_NOTEBOOK_PATTERNS.md`](JOBOTRON_KYC_NOTEBOOK_PATTERNS.md)
> (§8 records the build deltas). This document stays as the historical record of the
> delta-to-kafka adoption.

**Status: v4 — ADOPTED (2026-11-11). The producer is the Jobotron team's own component
(`kaizen-dagster-delta-to-kafka`, MR !166 on `feature/APR-293-jobotron`), vendored as a wheel and
driven entirely by `defs.yaml`. The local producer code, the 13-field envelope, the zero-DBU scan
engines, and the cost meter are all gone — the team's revised component publishes plain JSON
instead (the envelope descoped under "Productionise Delta-to-Kafka"). The pre-!166 design lives on
in [`JOBOTRON_CONTRACT_PARITY.md`](JOBOTRON_CONTRACT_PARITY.md) and [`JOBOTRON_PORT_PLAN.md`](JOBOTRON_PORT_PLAN.md)
(historical; the RFC context §1–§8 there is unchanged and still the background).**
The KYC team's own Jobotron notebooks (the upstream jobs this component must eventually serve
beyond variant A) are analyzed in [`JOBOTRON_KYC_NOTEBOOK_PATTERNS.md`](JOBOTRON_KYC_NOTEBOOK_PATTERNS.md).

---

#### 1. What runs now

```
orchestration/defs/unverified_customers_{cy,gr,ro}/defs.yaml      ← DeltaToKafkaComponent instances
        │  (Dagster renders {{ env(...) }} in the Resolver fields)
        ▼
kaizen_dagster_delta_to_kafka (vendored wheel, publish-only)
        │  query → Statement Execution API (the SQL warehouse) → one JSON message per row
        ▼
Kafka topic jobotron_unverified_customers_<market>  ──►  the demo's consume asset mirrors to Postgres
```

- **The publish asset is the library's.** Each `defs.yaml` declares
  `type: kaizen_dagster_delta_to_kafka.components.delta_to_kafka.DeltaToKafkaComponent` — the
  query, the warehouse call, the auth, the encoding, the Kafka producer, and the per-run dry-run
  switch all live in the wheel. This repo carries **zero publish-side code**.
- **The local side is demo plumbing only** (`orchestration/assets/reverse_etl_jobotron.py`, ~340
  lines): setup (create the topic), consume (mirror to Postgres), reset (delete topic + drop
  mirror). The library is publish-only by design; these stand in for the worker and the
  scheduler's scaffolding.
- **Vendor mechanics**: `vendor/kaizen_dagster_delta_to_kafka-0.1.0-py3-none-any.whl`, wired via
  `[tool.uv.sources]` in `pyproject.toml`. Rebuild after the team updates the branch:

  ```bash
  # in ~/Projects/dagster-workspace (no branch switch):
  rm -rf /tmp/d2k-build && mkdir -p /tmp/d2k-build
  git archive feature/APR-293-jobotron libraries/kaizen-dagster-delta-to-kafka | tar -x -C /tmp/d2k-build
  cd /tmp/d2k-build/libraries/kaizen-dagster-delta-to-kafka && uv build
  cp dist/kaizen_dagster_delta_to_kafka-*.whl ~/Projects/risingwave-test/vendor/
  # same-version replacement needs:
  uv sync --reinstall-package kaizen-dagster-delta-to-kafka
  ```

  The wheel pins `requires-python >=3.14,<3.15` — a future Python 3.15 bump here is blocked by it.
  The 2026-12-14 image probe therefore retained Python 3.14. Its Python 3.15 build also fell back
  to compiling `pyarrow==25.0.1` from source and failed because the Arrow C++ CMake package was
  unavailable; revisit the base only with compatible library and PyArrow releases.

#### 2. The wire contract (the team's, not ours)

One JSON message per selected customer, keyed by `CustomerId` (`message.key_column`). The payload
is the query's result columns plus the component's metadata:

```json
{"CustomerId": 490301250, "CompanyId": 7, "processed_at": "2026-11-11T05:30:17Z", "run_id": "1fba69e5-…"}
```

No registry, no Avro, no envelope — no `JobId`/`ItemNumber`/`ItemPayloadHash`. The mirror dedups
on the **Kafka key** (`CustomerId`, last write wins), not on a content hash. The full-set-every-run
semantics are unchanged: the worker (here, the mirror) owns dedup.

#### 3. The instance YAML

Three folders, one per market — see `orchestration/defs/unverified_customers_cy/defs.yaml` for the
fully commented example. The shape is the team's own (their inverness instance is the reference);
repo-specific differences and why:

| Field | Ours | Why |
|---|---|---|
| `workspace` | `"{{ env('DBT_DATABRICKS_HOST') }}"` | no `databricks-workspaces.yaml` here — the literal-host escape hatch |
| `warehouse` | `"{{ env('DATABRICKS_WAREHOUSE_ID') }}"` | env templating instead of a hardcoded id |
| `topic` | `jobotron_unverified_customers_<mkt>` | real names — the demo UI's topics/checks keep working |
| `metadata` | `[processed_at, run_id]` | the component's run metadata on every message |
| `dry_run` | `true` explicitly | documents the safe default; the YAML value governs blank launches |
| `preview_limit` | omitted (=0) | customer data — the run echoes no previews |

The query is the notebook's SQL with tables qualified to the market's physical shard
(`de.voperdb_<mkt>` holds only that market's company — a 29-way UNION scan becomes a
seconds-class statement; evidence in the parity doc).

**Auth**: the component resolves credentials via `read_credentials`: `MULTI_WORKSPACE_ARM_*` →
`ServicePrincipal` (azure-client-secret), else `AmbientCredentials`. **The SDK's ambient chain does
not read `DATABRICKS_AZURE_*`** — so `orchestration/definitions.py` derives the
`MULTI_WORKSPACE_ARM_{TENANT_ID,CLIENT_ID,CLIENT_SECRET}` aliases from the canonical
`DATABRICKS_AZURE_*` values at load time (same SP as the reverse-ETL bridge). The Kafka profile is
the library's baked-in `openshift_kafka_connect` (SASL/SCRAM on the staging cluster); its password
env is `OPENSHIFT_STG_KAFKA_PASSWORD`, derived the same way from `KAFKA_OUTPUT_SASL_PASSWORD` (the
profile pins the name). The aliases are **not stored in `.env`** — one copy of each secret, no
duplication. The recovery script's C0/C0b probes derive them inline (they load `.env` standalone).
Editing `.env` breaks the dagster containers' single-file bind mount — `docker restart
dagster-webserver dagster-daemon` rebinds.

#### 4. Demo plumbing (local, topic-parameterized)

| Asset/job | What it does |
|---|---|
| `<instance>_setup` | create-if-not-exists topic (1 partition). **Dry-run default: no-op — not even a Kafka connection.** |
| `<instance>_consume` | drain the topic from the earliest offset (watermark-verified, no timing races), decode JSON, dedup on the Kafka key, mirror into Postgres table named after the topic (`customer_id TEXT PRIMARY KEY … payload JSONB`, `ON CONFLICT DO UPDATE`) |
| `<instance>_reset_job` | delete the topic + drop the mirror. Allowlisted: only `jobotron_*` names |
| publish | **the library asset** (`jobotron/unverified_customers_<mkt>`), launched through `__ASSET_JOB` |

Jobs keep the pre-adoption names (`jobotron_unverified_customers_<mkt>[_setup|_consume|_reset_job]`),
so the demo UI is unchanged. `Definitions.merge` reaches the demo defs via the module attribute
(`reverse_etl_jobotron.jobotron_demo_defs`) — Dagster 1.13 refuses two module-scope
`Definitions` in one file.

#### 5. Running it (demo UI, Dagster, or CLI)

Demo UI: `http://localhost:4002/jobotron` — market tabs, per-market buttons
setup → publish (dry-run checkbox) → consume, plus topic/mirror checks and reset.
Publish takes ~11 s wall: ~3 s statement + ~2 s Kafka + ~6 s Dagster multiprocess overhead.

**Dry-run semantics**: the checkbox (or run config) overrides the YAML default per run. With it on,
the full path runs — real query, real message build — and nothing is sent: the run log says
`Dry run: built N message(s) … and sent NOTHING`. The YAML default (`dry_run: true`) governs
blank/scheduled launches, and a request that omits the field entirely is treated as a dry run —
omission is never a real publish.

**Run-config gotcha (found live 2026-11-11, guarded by `tests/test_demo_server.py` + a mutation):**
the per-run config's ops key must be the **full op name** — the asset prefix folds in with a
double underscore:

```json
{"ops": {"jobotron__unverified_customers_cy": {"config": {"dry_run": false}}}}
```

Keyed by the bare asset name, Dagster accepts the run and **silently ignores the config** — the
"real" publish runs as a dry run. The demo server handles this; it matters only if you launch
manually.

##### Single terminal, no UI (`dagster asset materialize`)

The cy cycle end-to-end from one terminal, without the Dagster UI or daemon — each command runs
the asset **in-process** and exits. From inside `devbox shell` (which puts the venv's `dbt` on
PATH — required by `_ensure_valid_manifest` — and loads `.env`; only `POSTGRES_HOST` needs
exporting, since `.env` deliberately omits it for the containers):

```bash
devbox shell
export POSTGRES_HOST=localhost      # the one var .env omits on purpose
which dbt                           # sanity: should print .venv/bin/dbt

# 1. setup — create the topic (create-if-not-exists; no-op if it's there)
dagster asset materialize --select jobotron_unverified_customers_cy_setup \
  -m orchestration.definitions \
  --config-json '{"ops":{"jobotron_unverified_customers_cy_setup":{"config":{"dry_run":false}}}}'

# 2. publish — DRY RUN first (real query, real message build, nothing sent)
dagster asset materialize --select 'jobotron/unverified_customers_cy' \
  -m orchestration.definitions \
  --config-json '{"ops":{"jobotron__unverified_customers_cy":{"config":{"dry_run":true}}}}'

# 3. publish — real
dagster asset materialize --select 'jobotron/unverified_customers_cy' \
  -m orchestration.definitions \
  --config-json '{"ops":{"jobotron__unverified_customers_cy":{"config":{"dry_run":false}}}}'

# 4. consume — mirror into Postgres
dagster asset materialize --select jobotron_unverified_customers_cy_consume \
  -m orchestration.definitions
```

Omitting `--config-json` on a publish means the YAML default — `dry_run: true` — so omission is
still a dry run. The other markets work the same way with `_gr`/`_ro` in the names.

Check the mirror directly (`PGUSER`/`PGDATABASE`/`PGHOST` defaults are set by `devbox.json`, so a
bare `psql` works inside the shell):

```bash
psql -c "SELECT count(*) FROM jobotron_unverified_customers_cy"
psql -c "SELECT customer_id, left(payload::text, 120) FROM jobotron_unverified_customers_cy LIMIT 3"
```

#### 6. Ops notes (the things that bit us)

- **SP grants regress** (three times as of 2026-11-10): the demo SP periodically loses SELECT on
  the market schemas. Fix by application id, via the `personal` CLI profile:
  `GRANT SELECT ON SCHEMA de.voperdb_<mkt> TO '<sp application id>'`. Failure signature: the
  publish fails fast with `[INSUFFICIENT_PERMISSIONS] … does not have SELECT on Table
  'de.voperdb_<mkt>.cCustomer'`. The durable fix (Entra group mapping) is tracked in the port-plan
  doc.
- **Publish before setup fails fast** — the demo server preflights the topic before a real publish
  and rejects with "run setup first" (~1 s) instead of the library's 120 s `UNKNOWN_TOPIC_OR_PART`
  retry loop. Setup creates the topic; the library deliberately does not. A publish request that
  **omits** the dry-run field is a dry run, not a real publish (guarded by mutations: "an omitted
  mode publishes for real", "publish skips the topic preflight").
- **Recovery**: `bin/2_recover_demo_state.sh` rebuilds the demo end-to-end; its C0 gate waits for
  Databricks storage readiness and its **C0b preflight probes SELECT on every market schema**
  (`de.voperdb_{cy,gr,ro}.cCustomer` + `de.metadatadb.mVerificationStatus`) before the rebuild —
  a missing grant aborts up front with the GRANT command to run, instead of a mid-demo
  `[INSUFFICIENT_PERMISSIONS]` failure.
- **Verified live 2026-11-11** (post-adoption smoke, all three markets):
  cy 51, gr 669, ro 1452 — topic count == mirror count on every round trip; dry-run verified
  side-effect-free.
- Tests: `tests/test_jobotron.py` (plumbing), `tests/test_demo_server.py` (launch shapes),
  mutation groups under `jobotron` in `tests/mutation_check.py`. The wheel's own 148 tests cover
  the component internals.

#### 7. Non-goals (unchanged from the RFC era)

Everything the RFC assigns to Jobotron itself: the worker, the WebAPI, the state database, dedup
beyond the demo mirror, eligibility re-validation, Iris/CustomerService/VOperDB actions. The
producer's guarantee is at-least-once, current-as-of-run; the worker is the safety net.

---

## Document 18: `docs/poc/REVERSE_ETL_SPARK_FREE_FINDINGS.md`

**Original source:** `docs/poc/REVERSE_ETL_SPARK_FREE_FINDINGS.md`

### REVERSE_ETL_SPARK_FREE_FINDINGS.md — the reverse-ETL syncs without CDF or Spark

**2026-10-19.** The refactor that removed both extraction backends — the local
JVM (`extraction: oss_spark`, `reverse_etl_spark_reader.py`) and the
`table_changes()` SQL path — and replaced them with one delta-rs backend that
reconstructs the change feed from snapshot diffs alone. This doc records what
was built, what was verified live, the delta-rs findings it surfaced, the
measured performance against the Spark era, and the assessment of where each
approach belongs. Companion docs: [`REVERSE_ETL_DBU_COST_NOTES.md`](REVERSE_ETL_DBU_COST_NOTES.md) (the cost
experiments this graduated from), [`REVERSE_ETL_CODE_WALKTHROUGH.md`](REVERSE_ETL_CODE_WALKTHROUGH.md) §6 (the
backend's internals), [`REVERSE_ETL_JOBOTRON.md`](REVERSE_ETL_JOBOTRON.md) (the full-snapshot producer).

#### 1. What changed

- **Deleted**: `reverse_etl_spark_reader.py` (a Spark session bootstrapped
  inside the Dagster webserver container), the `table_changes()` read path, the
  `update_preimage`/`update_postimage` collapse (the reconstruction yields
  before/after pairs directly), and the `extraction` config field with its
  dispatch. The four syncs' `defs.yaml` files lost their `extraction` line.
- **New**: `orchestration/assets/reverse_etl_delta_reader.py` (~400 lines,
  append fast-path included).
  For each commit version in the requested range: diff the snapshot at v-1
  against the snapshot at v → CDF-shaped rows (`insert`,
  `update_preimage` + `update_postimage`, `delete`), ordered by
  `_commit_version`, pinned to the version the watermark advances to.
- **Kept unchanged**: the Debezium envelope building, Kafka production,
  RisingWave + JDBC-sink targets, drop propagation, chunked backfill
  (`_version_chunks`, `REVERSE_ETL_CDF_CHUNK_VERSIONS`), the delta-rs no-op
  pre-check, and the Databricks notebook comparison path (Spark by definition,
  deliberately kept as the baseline).
- **The one warehouse touch left**: the watermark write — a single small SQL
  INSERT per sync that moved data (~1.5-1.7s, metered). delta-rs cannot commit
  to the warehouse-created state table (this runtime stamps rowTracking and
  domainMetadata writer features delta-rs 1.6 refuses); the state table keeps a
  single writer by design.

#### 2. Verified delta-rs findings

1. **delta-rs 1.6.6 returns all-None columns for warehouse-written
   column-mapped sources.** Column mapping as a *writer* feature with no reader
   features, and `to_pyarrow_table()` produces the logical schema with every
   value None — the physical→logical rename (`delta.columnMapping.physicalName`)
   is not applied. Verified on **both** flavors the demo creates: UniForm v2
   (`icebergCompatV2` + `universalFormat=iceberg`) and the plain column-mapped
   one (`uniform: false`). Earlier claims that "OSS Delta reads column-mapped
   tables fine" held for delta-rs-written tables and are wrong for this shape.
2. **The fallback that makes reads correct**: the reader detects the all-None
   scan and re-reads the snapshot's parquet files directly, renaming via the
   schema's `physicalName` metadata with pyarrow's `AzureFileSystem` (the same
   service principal, no extra credentials). Deletion-vector sources were
   refused outright at first — file reads cannot apply DVs — and both
   source-creation paths keep DVs off anyway (see finding 3). Amended
   2026-10-20: the reader now applies deletion vectors (per-version keep-masks
   via delta-rs's `deletion_vectors()`, commit actions from the JSON log), so
   DV sources sync correctly — partitioned ones included, with partition
   columns injected from the add actions' typed values; only a no-Azure
   DV source is still refused.
3. **DVs + CDF is a correctness trap the old path barely dodged** (verified
   2026-10-14, [`REVERSE_ETL_DBU_COST_NOTES.md`](REVERSE_ETL_DBU_COST_NOTES.md) §5): with DVs enabled, a 1-row
   DELETE made CDF emit the whole touched file — 300,000 change rows for a
   100k-row table, which relayed verbatim would have deleted 100,000 legitimate
   target rows. Snapshot diffs do not have this failure mode: a diff of two
   snapshots is exact regardless of how the engine physically rewrote files.
4. **Per-version diffing is required for correctness.** A key deleted in one
   commit and reinserted in the next must emit both events; a diff over a whole
   version range would net them out to nothing. The cost is one extra snapshot
   load per version, amortized by carrying the previous snapshot forward.
5. **delta-rs history() is unreliable on version-pinned handles** (verified
   2026-10-19). Pinned below the table's latest version, `history()` returns the
   full log with every entry's `version` field offset by the pin, and
   `history(1)` reports the *newest* commit's operation and timestamp under the
   pinned version's label. The full log through a *current* (non-pinned) handle
   is correct. The reader therefore builds its per-version commit-timestamp map
   from the current handle's `history()`, keyed by each entry's version — the
   first implementation used `history(1)` per version, and every event from a
   multi-version read carried one wrong `_commit_timestamp`.
6. **The schema a sync names its events with must be pinned to the same version
   as the data it read** (verified live 2026-10-19, the rename-column demo). The
   sync pinned its read range from the pre-check, but read the envelope's schema
   "live" — and a `RENAME COLUMN` committed *between* the two reads named the
   envelope's columns with the new schema while the rows still carried the value
   under the old name. `_coerce_row` projects by `row.get(name)`, so the
   populated value was silently replaced with null, the message carried
   `renamed_col_1: null` in both images, and the state row recorded the new
   schema — the next sync saw no rename to propagate, so the loss was permanent.
   Fix: `get_row_fields`/`get_column_ids` take a version, and the sync pins both
   to the chunk's top commit (this deployment sets single-version chunks,
   `REVERSE_ETL_CDF_CHUNK_VERSIONS=1`; the code default is 10, and a populate
   plus a rename inside one multi-version chunk can still misname). Re-verified
   after the fix: a populated renamed column reaches Postgres and RisingWave
   with its value intact.
7. **Three sync-flow defects the rename demo surfaced in one afternoon**
   (verified live 2026-10-19, all fixed and re-verified with the exact
   add → populate → rename → one-sync sequence):
   - **0-row chunks skipped the watermark.** The chunk loop `continue`d past
     the watermark update when a commit produced no rows, so a schema-only
     commit landing after the last data event in the same sync was read but
     never watermarked -- the watermark stranded on the last data commit and
     the change's propagation deferred to the next sync (the user's "rename
     didn't show in Postgres"). The watermark now advances for every chunk.
   - **The envelope schema was resolved once and reused.** `row_fields` was
     read at the first event-bearing chunk and reused for every later chunk,
     so a column added between chunks never made it into later events'
     envelopes -- `_coerce_row`'s projection silently dropped those values
     (the populate's new-column value was lost exactly this way when the seed
     backfill shared the sync). The schema is now re-read per event-bearing
     chunk, pinned to that chunk's top commit.
   - **Renames entirely inside the unsynced window were invisible.** The
     propagation diffs the state table's `last_schema` against the final
     schema -- but `last_schema` predates an add+rename that both happened
     since the last sync, so there was no recorded old name to detect. The
     sync now also diffs the schema the events were actually enveloped with
     (the last event-bearing chunk's) against the final one, and propagates
     what changed: the rename reaches the targets data-preserving in the SAME
     sync, matching the source.
8.  **Re-adding a column whose schema was registered before silently fails on
    RisingWave** (verified live 2026-10-19, the demo's second add → rename →
    drop → add cycle). Confluent-compatible registries dedupe registration by
    content: registering a schema whose bytes already exist as an OLDER version
    of the subject returns that version's schema id and does NOT create a new
    version, so the registry's latest stays wherever it was. RisingWave
    validates every `ADD COLUMN` against the registry's latest, so "the sync
    registered the schema" is not enough -- the built schema must BE the latest.
    The demo hits this on every second cycle: the re-add's envelope is
    content-identical to the first add's version, the register no-ops, and
    RisingWave answers `Column "new_col_1" is defined in SQL but not found in
    the source`. Two more registry behaviours surfaced while fixing it: the
    latest-version READ lags the writes for a few seconds (a register returned
    the new version's schema id while `get_latest_version` still reported the
    old one, which made a verify-once check fail against a state that was about
    to be true), and a SOFT-deleted version's content stays resolvable by id, so
    messages already on the topic still deserialize. Fix, in
    `_register_avro_schemas`: decide from the register's returned schema id
    against a snapshot taken BEFORE the write -- a fresh read after the write is
    useless, because the lag outlasted a 4s retry budget in live testing (the
    first fix verified the latest with `get_latest_version` after registering,
    and the check kept failing against the stale old value even though the
    register had just created the version). The returned id is authoritative:
    unknown to the snapshot = a new version was created (the latest is ours);
    matching the version that WAS the latest = the dedup landed there (the
    latest is ours); matching an OLDER version = retire the versions after it
    (soft delete) and register again -- the dedup then lands on that version,
    now the latest. Re-verified live with both failing sequences: add + populate +
    rename in one unsynced window, and then drop + add + populate + rename in one
    unsynced window (the second cycle) -- both propagate end to end, and a no-op
    sync confirms the watermark at the rename's commit.

#### 3. Live proof — all four syncs, full cycles (2026-10-19)

Each sync ran: reset → setup → backfill sync → insert / update / delete change
ops, each followed by a sync. **18/18 steps green per cycle, all four syncs.**

| sync (envelope) | backfill | insert | update | delete |
|---|---|---|---|---|
| cdf (JSON) | `{c:3, d:1, u:1}` | `{c:1}` | `{u:1}` before/after | `{d:1}` preimage |
| avro (Avro wire, staging registry) | `{c:3, d:1, u:1}` | `{c:1}` | `{u:1}` before/after | `{d:1}` preimage |
| orders (JSON, extra `total` column) | `{c:3, d:1, u:1}` | `{c:1}` | `{u:1}` before/after | `{d:1}` preimage |
| delta (plain column-mapped Delta, Avro) | `{c:3, d:1, u:1}` | `{c:1}` | `{u:1}` before/after | `{d:1}` preimage |

The backfill `{c:3, d:1, u:1}` is the seed's own history (3-row MERGE insert,
then an update, then a delete) reconstructed from versions 0→3 — the same
picture `table_changes()` produced. Updates arrive as one Debezium `u` with the
full before/after (the reconstruction's preimage/postimage pair collapsed by
the unchanged `_to_debezium_events()`); deletes as `d` with the full preimage
and `after: null`. Watermarks advanced exactly one commit per cycle (3→4→5→6).

**Both targets per sync** — Postgres (Debezium JDBC sink) and RisingWave
(FORMAT DEBEZIUM) — agreed on the final state in every case (e.g. `first`,
`second-updated`; the inserted-then-deleted row gone from both), which means
upserts, deletes and ordering all survived the backend swap with zero
downstream changes.

#### 4. Measured: Spark era vs now

| scenario | Spark + CDF (recorded) | delta-rs reconstruction (measured 2026-10-19) |
|---|---|---|
| Full loop, 1 update event | 36.7s including Spark startup | **16-18s** |
| Backfill of the seed history | same order | 24-27s |
| No-op sync | ~17s typical, ~8s best with the pre-check | **7-8s, `0.0` warehouse seconds** (no state write, no JVM) |
| Sync with data, Databricks cost | warehouse DBUs for `table_changes()` | **~1.5-1.7 warehouse seconds** — the watermark write only; reads free |
| 1M-row backlog (10 × 100k-row commits, the `bulk_1m` op) | 126-187s reading only change files | naive: 215s, `2.1` warehouse s — **with the append fast-path: 120s, `1.66` warehouse s**, 1,000,005 events, both targets caught up (1,000,002 rows each), no OOM on the 1.5GiB run worker |

The eliminated floor dominated at demo scale: every real sync paid Spark
session startup and planning cycles before reading a row. The reconstruction's
fixed cost is two snapshot loads. No-ops additionally cost nothing on
Databricks now, because the unchanged-version check runs before anything that
meters.

#### 5. Assessment — which approach is better

**For this use case — per-operator reverse-ETL of eligibility segments
(small-to-medium dimension tables, batch cadence, worker-side dedup and
re-validation) — the non-Spark approach wins, and not closely.** The deciding
factors are not the DBUs:

1. **The worker contract neutralizes CDF's main advantage.** The RFC's own Safe
   Execution principle (stale input must not produce wrong actions; the worker
   dedups and re-validates) makes a full-snapshot producer correct by
   construction. CDF buys "only what changed", and the consumer architecture
   discards that information. The RFC's Spark/CDF producer and its own Safe
   Execution principle are in tension.
2. **The failure modes retired compound.** DV+CDF explosion, schema-change read
   errors and their bisection machinery, JVM memory inside the webserver
   container, duplicate-row state confusion — each was a live incident in this
   POC's history. The reconstruction has one job (diff two snapshots) and its
   edge cases are visible, owned code.
3. **The valuable part of CDF was the contract, not the feature.** The proof
   above shows snapshot diffs reproduce the Debezium-shaped contract exactly,
   with zero downstream changes. The feature — Databricks-managed change
   tracking — turned out to be unnecessary for every flow in this repo.

**Where CDF (with Spark or a streaming engine) remains the right tool**:

- Large, update-heavy sources with many commits per sync window — CDF reads
  only change bytes; the reconstruction reads two full snapshots per version.
- Sub-minute freshness — the reconstruction is inherently batch-per-run;
  continuous CDC wants CDF feeding a streaming engine (the repo's RisingWave /
  Debezium paths already cover that shape for streaming sources).
- Preference for vendor-supported semantics over owning the diff logic.

#### 6. Honest limits — now measured, then optimized

- **The 1M-row benchmark (2026-10-19), two measurements.** The `bulk_1m` op
  loaded 1,000,000 rows in 10 × 100k-row commits (the commit size the Spark
  path proved safe); the Spark path measured 126-187s on the same load reading
  only change files.
  - **Naive reconstruction (full snapshot diff per version): 215s, `2.1`
    warehouse seconds** — it re-read ~11M row-versions (the cumulative
    snapshots) versus CDF's 1M changed rows, survived the 1.5GiB run worker
    without OOM, and still landed in the same order of magnitude as Spark.
  - **With the append fast-path (shipped after the naive measurement): 120s,
    `1.66` warehouse seconds** — 44% faster on the identical load, and the
    read-side share improved further (the 1M Avro serializations and Kafka
    production are a constant floor the optimization does not touch). Per
    commit, the reader compares file sets (a log-only read): an append-only
    commit reads only its NEW files' rows; rewritten files fall back to the
    full snapshot diff, whose base materializes lazily. Memory is now the
    commit size for append-heavy histories -- the same shape as CDF.
- **The full-snapshot wall — identified, then removed (2026-10-19).** It fired
  on **any** sync window that contained a rewrite commit (one UPDATE, one
  DELETE, one MERGE — or a background `OPTIMIZE`/compaction, which also removes
  files): the fast path compares file sets and only fired for pure appends, so
  a rewrite window materialized the pre-image snapshot as a key-dict (carried
  forward for the rest of the run) and scanned the full current snapshot —
  **two full-table scans and O(all rows) memory, sized by the TABLE, not the
  change**. The 1.5GiB run worker held ~1M-row snapshot dicts (the naive
  measurement survived); a billion-row table would have needed ~1000× that and
  OOMed long before its I/O finished. **Fixed the same day: the rewrite path
  now diffs only the REWRITTEN FILE PAIRS** — a commit's log names exactly
  which files it removed and added, and the changed rows live only in those
  pairs (deletion vectors included since 2026-10-20: each touched file's rows
  are filtered through its per-version DV keep-mask), so memory and I/O are
  sized by the touched files. Verified live: update and delete windows produce the
  identical events the full-snapshot diff produced, at touched-file cost.
  What remains: partitioned tables and no-Azure-filesystem runs keep the full
  snapshot fallback (correct at any shape, sized by the table), the first sync
  is O(history) by design (a backfill), and each sync walks the full commit
  log once for the per-version timestamp map (`history()`) — O(total commits),
  fine at demo scale, worth revisiting if a table ever accumulates hundreds of
  thousands of commits. A 1M-row **single** commit is also the same memory
  ceiling the Spark path documented.
- **Retention truncation**: if the requested start version has aged out of the
  log, `get_earliest_available_version()` (bisection on `load_as_version`)
  drives the existing baseline-vs-backfill decision; a mid-run truncation
  between reading the watermark and the diff fails loudly and is retried on the
  next sync.
- **The columnMapping fallback reads files directly**, so it bypasses any
  future delta-rs improvements to that path; if a delta-rs release fixes the
  rename, the all-None detection simply stops triggering and the direct scan
  takes over.

---

## Document 19: `docs/poc/REVERSE_ETL_TOOL_EVALUATION.md`

**Original source:** `docs/poc/REVERSE_ETL_TOOL_EVALUATION.md`

### Reverse-ETL tool evaluation: why a custom Dagster component (APR-233)

Decision record for the tool candidates named in the [APR-233] epic ("Explore &
Standardize Batch Reverse ETL"), evaluated against the working pipeline in this
repository (`ReverseEtlCdfSync` — Databricks CDF → Kafka → RisingWave/Postgres).
Written 2026-10-15.

Related: [REVERSE_ETL_CDF_POC_PLAN.md](REVERSE_ETL_CDF_POC_PLAN.md) (design and
lessons), [REVERSE_ETL_DEBEZIUM_JDBC_SINK.md](REVERSE_ETL_DEBEZIUM_JDBC_SINK.md)
(sink and costs), [REVERSE_ETL_DBU_COST_NOTES.md](REVERSE_ETL_DBU_COST_NOTES.md)
(zero-DBU read path).

#### 1. The candidates named in the epic

The epic's constraint: "avoid adding SaaS cost (Hightouch, Census, RudderStack,
etc.) for a need that open-source tooling can likely satisfy", with Dagster
already the committed orchestration layer. Two open-source candidates were named.

##### drt (drt-hub/drt)

The epic's closest fit on paper ("reverse ETL for the code-first data stack,
community-maintained Dagster integration"). Ruled out before this evaluation, in
[REVERSE_ETL_CDF_POC_PLAN.md](REVERSE_ETL_CDF_POC_PLAN.md) and confirmed by a
live side-by-side demo in
[REVERSE_ETL_DRT_COMPARISON.md](REVERSE_ETL_DRT_COMPARISON.md) (drt 1.0.0): by
its own architecture (ADR 0004) **drt has no Kafka destination and deliberately
does not do CDC-based extraction** — both are the core of this pattern. Its demo
sync reads the source with a `SELECT *` (SQL warehouse, DBUs per sync) and
mirrors current state into Postgres only — no Kafka, no change feed, no
RisingWave.

##### Commercial SaaS (RudderStack, Hightouch, Census)

Excluded on the epic's own cost grounds. Independent of price, a SaaS reverse-ETL
tool would still need to read the Databricks tables somehow (a warehouse
connection — DBUs per sync — or the same direct-to-storage credential setup this
repo already uses), so it would add cost without removing any engineering.

##### RisingWave native sinks

Out of scope by the epic: real-time/streaming activation is already covered by
RisingWave's sink connectors (Kafka, Postgres, Redis, Elasticsearch, ... with
sub-second latency). The batch pattern here and the streaming pattern there are
complementary, not competing.

#### 2. dlt (dlthub) — the remaining candidate

The epic positioned dlt as the fallback: "not reverse-ETL-specific, but supports
custom destination functions; could be used to hand-roll Kafka sink pipelines
orchestrated by Dagster if drt proves too immature or its connector catalog too
thin."

What dlt offers as of 2026-10-15 (verified against the project README and docs):

- **20+ destinations** (Snowflake, BigQuery, Postgres, Databricks, filesystem,
  Iceberg, Delta, ...) and explicit support for **custom reverse-ETL
  destinations** — a supported extension point.
- **No Kafka destination**, and upstream states new destinations are unlikely to
  be merged ("due to high maintenance cost") — a Kafka destination is a
  permanent, never-merged custom module.
- **Sources**: REST APIs, SQL databases (SQLAlchemy), filesystem, DataFrames /
  Arrow. **No Databricks CDF source.** The `sql_database` source against
  Databricks reads through a SQL warehouse — the per-sync DBU cost this POC just
  eliminated (see [REVERSE_ETL_DBU_COST_NOTES.md](REVERSE_ETL_DBU_COST_NOTES.md)). Our OSS Delta read only fits
  as a custom DataFrame resource.
- **Incremental loading** with dlt-managed state, kept in dlt's own state store.
- A **Dagster integration** (dagster-dlt) exposing pipelines as assets.

##### Fit against the working pipeline

| Pipeline concern                    | dlt gives                          | Still hand-built |
| ----------------------------------- | ---------------------------------- | ---------------- |
| Read the CDF                        | nothing (no CDF source)            | all of it        |
| Produce to Kafka                    | nothing (custom destination)       | all of it        |
| Debezium envelopes (`c`/`u`/`d`, before/after, preimage+postimage join) | nothing — dlt's model is row-level merge/append and has **no change-op concept** | all of it |
| Avro + schema registry              | nothing                            | all of it        |
| Watermark                           | its own state store, conflicting with the shared Databricks watermark table used by both the Dagster asset and the notebook paths | reconciliation glue |
| Column evolution to RisingWave/Postgres, sink health checks | outside its scope | all of it |
| Dagster lineage                     | yes, via dagster-dlt               | — the existing assets already carry richer lineage, checks and run metadata |

The deepest mismatch is semantic: dlt loads *rows* with upsert/merge semantics;
reverse ETL must transmit *change events* — including deletes as events and
updates as one joined before/after pair. That shaping is the heart of this
pipeline and cannot be delegated.

##### Where dlt would be the right tool

- A destination that is a **direct analytics load** (Databricks → Snowflake /
  Postgres, bypassing Kafka): dlt's `databricks` source + incremental merge is a
  mature path there.
- Deployments that want many SQL/analytics destinations and are indifferent to
  change-event semantics.

Neither is this epic's shape: activation goes through Kafka, and every other
activation destination already consumes the same topic (RisingWave, Debezium
JDBC sink) without any loader library.

#### 3. Decision

Build and keep the custom Dagster component. By the epic's own fallback criteria
("if drt proves too immature or its connector catalog too thin"), both open-source
candidates fail the same test:

- **drt**: no Kafka destination, no CDC-based extraction (architecture).
- **dlt**: thin catalog for this shape — no Kafka destination (and none will be
  merged), no CDF source — so it would become the custom source + custom
  destination this component already implements, minus a dependency, with worse
  lineage and a second, conflicting state store.
- **SaaS**: excluded on cost, and it would not remove the extraction engineering
  either.

This document closes the tool evaluation for APR-233. The zero-DBU read path
(OSS Delta on Spark) and its cost measurements live in
[REVERSE_ETL_DBU_COST_NOTES.md](REVERSE_ETL_DBU_COST_NOTES.md).

#### 4. Broader OSS scan (2026-10-15)

A web scan of the 2026 open-source reverse-ETL landscape found no tool meeting
the epic's criteria better than the built component. The recurring theme: every
scanned platform reads warehouses with SQL (Databricks → DBUs per sync) and
ships row-syncs to SaaS business tools — none produce change events (Debezium
format) to Kafka, and none read Databricks storage directly.

- **Multiwoven** (1.6k stars, Ruby, Elastic License 2.0 — not OSI-open): the
  "open-source Hightouch/Census". UI-driven batch syncs, warehouse → SaaS
  destinations (Salesforce, HubSpot, ...). Databricks read via warehouse. No
  Kafka destination, no change events.
- **drt** (v0.10, Apache-2.0): notably evolved since the live comparison —
  Delta Lake and Iceberg **sources** now read storage directly, dagster-drt
  ships event-driven sensors, 20+ destinations. But the destination list still
  has **no Kafka** (ADR 0004 holds in 2026): REST/Slack/HubSpot, Sheets, SQL
  upserts, Notion, Twilio, Salesforce, S3/Azure/Elasticsearch, File.
- **Estuary Flow** (Apache-2.0 core): real-time CDC *capture* from operational
  databases (Postgres/MySQL/Mongo/Kafka) — does not read Databricks at all;
  wrong direction for activation from the lakehouse.
- **Airbyte** (MIT core / ELv2): has a Kafka destination and a Databricks
  source, but the source reads via JDBC (warehouse DBUs), syncs are batch
  snapshots without change-event semantics, and it is a standalone platform
  with its own orchestration — the "invisible side effect" the epic rejects.
- **Early / not viable**: condor-retl (1 star), Duckle (no-code DuckDB
  platform), ETLX (Markdown-config framework), PyReverseETL (proprietary
  license; Kafka explicitly not wired in).

The three properties that make this pipeline non-generic — Databricks CDF as
change events, Debezium format to Kafka, and zero-DBU direct-storage reads —
are absent from every scanned tool. The closest architectural alternative is
Databricks-native streaming to Kafka (Structured Streaming / Lakeflow Kafka
sink on Databricks compute), which is the notebook path's cost profile —
Databricks DBUs per run — already measured in section 14.1.2 of the sink doc.

#### Sources

- APR-233 "Explore & Standardize Batch Reverse ETL" (epic, read 2026-10-15 via ACLI).
- dlt project README and docs (github.com/dlt-hub/dlt, fetched 2026-10-15).
- [REVERSE_ETL_CDF_POC_PLAN.md](REVERSE_ETL_CDF_POC_PLAN.md) — drt / ADR 0004 finding.
- [REVERSE_ETL_DBU_COST_NOTES.md](REVERSE_ETL_DBU_COST_NOTES.md) — warehouse vs OSS Delta cost measurements.

[APR-233]: https://kaizengaming.atlassian.net/browse/APR-233

---

## Document 20: `docs/poc/REVERSE_ETL_VIEW_COPY.md`

**Original source:** `docs/poc/REVERSE_ETL_VIEW_COPY.md`

### Reverse ETL from a copy of a Databricks view

The reverse-ETL pipeline reads a Delta *table*, not a view, so to sync a view
(here `de_dev.kaizen_wars.dim_company`) you first materialize a copy of it as a
table next to the demo sources, then point a sync at that copy. The sync
machinery is identical to
[REVERSE_ETL_EXISTING_TABLE.md](REVERSE_ETL_EXISTING_TABLE.md); this note
records the view-specific steps and checks. Written 2026-10-25.

#### 1. What the view is

`de_dev.kaizen_wars.dim_company` is a view over two tables (read from the
Databricks table metadata):

| Source | Type | Role |
|---|---|---|
| `de_dev.voperdb.mcompany` | VIEW (`select * from de_dev.metadatadb.mcompany`) | Base company list |
| `de_dev.masterconfigdb.dim_company_metadata` | MANAGED table | Left-joined on `comCompanyID = CompanyId` |

The view adds derived columns (area code, release date, active flag, country
grouping, brand) with `CASE` logic keyed on the company ID. `Company_ActiveFL`
depends on `current_date()`, so a copy is a snapshot that drifts until it is
refreshed.

#### 2. Where the table goes, and the properties

- **Schema:** `de_dev.sr_poc_vented_test2`, where the reverse-ETL source tables
  live (not `de_dev.sr_poc`).
- **Name:** `reverse_etl_<name>_source`. The reset job only touches names with
  the `reverse_etl_` prefix in the configured schema, and with `name: company`
  every derived name (`_source`, `_state`, `_topic`, `_target`, `_sink`) lines
  up with no `source_table` override.
- **Properties:** none. Change Data Feed is not needed (the delta-rs reader
  diffs table versions) and Databricks' defaults are fine, including deletion
  vectors. `USING DELTA` is optional: Delta is the default table format.

#### 3. The key

The sync needs one column that is the table's real primary key: **unique and
non-null**. The key is written to Kafka as a non-optional key field and used as
`primary.key.fields` by the Debezium JDBC sink, so duplicates or nulls break
the pipeline downstream.

Check on the view before creating the copy:

```sql
SELECT COUNT(*)                       AS total_rows,
       COUNT(DISTINCT Company_ID)     AS distinct_keys,
       COUNT(*) - COUNT(Company_ID)   AS null_keys
FROM de_dev.kaizen_wars.dim_company;
```

Result on 2026-10-25 (serverless starter warehouse): 32 / 32 / 0, so
`Company_ID` is a valid key. The risk to re-check later is the left join to
`dim_company_metadata`: more than one row per company there would duplicate
`Company_ID`.

#### 4. The process

##### Step 1 — Create the source table (SQL editor or a serverless warehouse)

```sql
CREATE TABLE de_dev.sr_poc_vented_test2.reverse_etl_company_source
AS SELECT * FROM de_dev.kaizen_wars.dim_company;
```

##### Step 2 — Define the sync

`orchestration/defs/reverse_etl_company/defs.yaml`:

```yaml
type: orchestration.components.reverse_etl_cdf_demo.ReverseEtlCdfDemo

attributes:
  name: company
  sync:
    sync_name: reverse_etl_company
    source_table: reverse_etl_company_source
    state_table: reverse_etl_company_state
    state_schema: sr_poc_vented_test2
    state_backend: iceberg
    read_engine: databricks_sql
    kafka_topic: reverse_etl_company_topic
    catalog: de_dev
    schema_name: sr_poc_vented_test2
    key_column: Company_ID
    encoding: json
    propagate_drops: false
  targets:
    connector_name: reverse_etl_company_sink
    postgres_table: reverse_etl_company_target
    risingwave_table: reverse_etl_company_target
    starrocks_table: reverse_etl_company_target
    targets: ["risingwave", "postgres", "starrocks"]
```

`source_columns` is left unset. It is optional: it is only the column DDL for
when the setup asset has to *create* the source table, as the demos do. With
it unset the setup asset treats the table as existing: it checks the table is
there (a Unity Catalog lookup, no warehouse) and fails if it is not, rather
than creating it from the key alone. The `make_change` demo helper builds its SQL
from `source_columns` and a business key called `id`, so a sync defined this way gets no `make_change` asset or job
(since 2026-10-25); change the source table with SQL instead. `seed_statements` stays unset.

##### Step 3 — Restart Dagster

```bash
docker compose restart dagster-webserver dagster-daemon
```

Wait about 30 seconds for `localhost:3000`, then confirm the
`reverse_etl_company_*` assets and `reverse_etl_company_setup_job` appear.

##### Step 4 — Run the setup job

Dagster UI → Jobs → `reverse_etl_company_setup_job` → Launch run. It validates or creates
the state table, Kafka topic and all three targets, then runs a forced current-version
snapshot and waits for every target to deliver the source rows. Company remains Connect
JSON with embedded schemas, so no Avro registry subjects are created. Its StarRocks target
is a Primary Key table fed by a JSON Routine Load; the external source table is only read.

##### Step 5 — Verify

```bash
psql -h localhost -U postgres -d postgres -c "SELECT COUNT(*) FROM reverse_etl_company_target;"
psql -h localhost -p 4566 -U root -d dev -c "SELECT COUNT(*) FROM reverse_etl_company_target;"
docker exec starrocks mysql -h starrocks -P 9030 -u root -D reverse_etl -e \
  "SELECT COUNT(*), COUNT(DISTINCT Company_ID), MIN(Company_ReleaseDate), MAX(Company_ReleaseDate) FROM reverse_etl_company_target;"
```

All three targets should return the current source count, with one StarRocks row per
`Company_ID` and populated release dates. The original 2026-10-25 verification had 32 rows.
The JSON Routine Load maps `$.payload.after.<column>`, falls back to
`$.payload.before.Company_ID` for deletes, converts Connect's epoch-day
`Company_ReleaseDate` to a StarRocks `DATE`, and needs no schema registry.

##### Step 6 — Refresh later

Change the table with `MERGE` or `UPDATE`, then materialize
`reverse_etl_company_to_kafka`. `CREATE OR REPLACE` on the source keeps the
table history and is safe. Do not drop and recreate the source while the state
table survives: the source's version numbers restart at 0, below the
watermark, and every later sync reads zero changes (see "The drop+recreate
trap" in [REVERSE_ETL_EXISTING_TABLE.md](REVERSE_ETL_EXISTING_TABLE.md)).
Never `CREATE OR REPLACE` the state table.

##### Step 7 — Schedule (optional)

Add a cron automation to the `reverse_etl_company_to_kafka` asset (Dagster UI
→ Automation).

##### Permissions: only demo-owned table recreation needs MANAGE

Reset no longer drops Databricks source/state tables, and this existing-table configuration never recreates its
external source. `MANAGE` is needed only for a demo-owned table (`source_columns` configured) whose incompatible
options make setup drop and recreate it. In that case grant the service principal once, after creating the table
(a recreated table starts with no grants). For service principals the grant takes the **application ID**, not the
display name, and the principal name needs back quotes:

```sql
GRANT MANAGE ON TABLE de_dev.sr_poc_vented_test2.reverse_etl_company_source
TO `27a78a40-69f4-40e0-9768-ba39d58a6a55`;   -- sp-stkznneusrpoccdddevstd-contributor
```

Find the ID with `databricks service-principals list --profile personal`.

##### If a reset fails halfway

Reset clears this sync's watermark rows in its own UC Iceberg state table,
`de_dev.sr_poc_vented_test2.reverse_etl_company_state`, then clears the location cache. It does not drop either
Databricks table. The clear is best-effort: if the table does not exist yet (a reset before the first setup),
reset logs "State clear skipped" and carries on. The following forced snapshot establishes the new watermark only
after Kafka delivery. If you manually drop and recreate the source outside this flow, clear stale watermark rows
first — a warehouse `DELETE` in a Databricks SQL editor (the asset uses PyIceberg over vended credentials):

```sql
DELETE FROM de_dev.sr_poc_vented_test2.reverse_etl_company_state
WHERE sync_name = 'reverse_etl_company';
```

The library's Postgres backend (`reverse_etl_sync_state`) remains for other deployments; there the manual
clear is `DELETE FROM reverse_etl_sync_state WHERE sync_name = 'reverse_etl_company';`.

#### 5. The same copy through drt

The drt comparison sync for this table is two files; the first points at the existing `company` sync for the
source table and key:

- `orchestration/defs/reverse_etl_company_drt/defs.yaml` (`ReverseEtlDrtSync`, `name: company`)
- `orchestration/drt_demo/syncs/reverse_etl_company_drt.yml` (source `SELECT * FROM
  de_dev.sr_poc_vented_test2.reverse_etl_company_source`, target `reverse_etl_company_drt_target`, `upsert_key:
  [Company_ID]`, mirror mode with the tracked strategy). The drt asset refuses to run if this file's names
  disagree with the sync config.

To run it: restart Dagster, run `reverse_etl_company_drt_setup_job` (creates the Postgres table with a `date`
column), then materialize `reverse_etl_company_drt_to_postgres`. Reset with `reverse_etl_company_drt_reset_job`.
Mirror mode scans the whole table on every run and deletes rows drt synced earlier that are gone from the source.
drt reads through a SQL warehouse, so it uses DBUs; the Debezium pipeline reads storage directly and uses none.
Verified 2026-10-25: 32 rows, identical to the Debezium target; an update and a delete on the source were
applied on the next run, and the restore too.

##### Timing comparison (2026-10-25, 32 rows, VPN, warm serverless warehouse)

Dagster step durations, single runs:

| Scenario | drt | Debezium pipeline (`to_kafka` step) |
|---|---|---|
| First full load | 6.9 s | 14-16 s |
| Re-run, nothing changed | 2.7-3.2 s (still a full scan) | 1.4-1.9 s (watermark pre-check) |
| Incremental, 2-4 changed rows | 3.1-3.9 s | 25-45 s (about 10-12 s per Delta commit read) |

End to end, one single-commit change, from launching the run until the value shows in the target (two trials):

| | drt, Postgres | Debezium, Postgres | Debezium, RisingWave |
|---|---|---|---|
| Change | 11.9 s | 22.2 s | 23.7 s |
| Restore | 11.5 s | 21.2 s | 25.0 s |

Both include about 8 s of Dagster startup. The sink and RisingWave hops add only seconds: the value reached
Postgres a few seconds before Dagster marked the run successful. The incremental cost of the Debezium path is
per Delta commit, so one change per commit (as in this test) costs a chunk each; a batch of changes in one commit
costs about one. drt's cost grows with table size, the Debezium path's with the number of commits and changed files,
so on a large table the gap would shrink or flip. Two trials, one row, one table: indicative only.

#### 6. Types and names in the targets

- **`DATE`** is carried as a real date: `Company_ReleaseDate` is `date` in Postgres, RisingWave and StarRocks (see the
  `DATE columns` paragraph in [REVERSE_ETL_DEBEZIUM_JDBC_SINK.md](REVERSE_ETL_DEBEZIUM_JDBC_SINK.md)). Connect JSON
  carries it as epoch days; StarRocks converts it with `date_add('1970-01-01', INTERVAL Company_ReleaseDate_raw DAY)`.
- **Column case.** The sink runs with `quote.identifiers = true`, so `Company_ID` and the other mixed-case names
  keep their case in Postgres. Quote them when querying (`"Company_ID"`); RisingWave keeps the case too.
  Without it Postgres folds names to lowercase.
- **Timestamps** are `timestamptz` in Postgres; RisingWave on Avro reads them as `varchar` plus a generated
  `<column>_ts`. This table has none.
- **Rebuild after a type or quoting change.** Existing targets keep their old column types and names. Run
  `./bin/3_rebuild_reverse_etl.sh company`. It preserves the source copy, clears the company watermark, recreates
  the topic and selected targets, and forces a fresh snapshot; refresh the source copy separately only if needed.
- **Snapshot drift.** The copy does not follow the view until it is refreshed (step 6).

## Document 21: `docs/poc/REVERSE_ETL_VS_JOBOTRON.md`

**Original source:** `docs/poc/REVERSE_ETL_VS_JOBOTRON.md`

### Reverse ETL syncs vs the Jobotron producer

The orchestration contains two kinds of Kafka producers over Databricks Delta
tables. They sit on the same infrastructure — direct Delta reads (delta-rs; the
Jobotron adds the delta extension's streaming `delta_scan` as a second scan
engine), Avro, the staging
schema registry, Kafka — but they solve different problems: the four reverse
ETL syncs are a **CDC pipeline** (state replication), while the Jobotron
producer is the RFC's **upstream publisher** (a job that fans out rows matching
a business rule). This note records the exact overlap and the exact differences.

#### Shared infrastructure

Both are defs.yaml-driven Dagster components that:

- **Read Delta directly, no compute** — filesystem scans through the
  service principal (delta-rs in all four syncs; the Jobotron's per-job
  `scan_engine` knob also supports the delta extension's streaming
  `delta_scan`), no warehouse, no Spark, no DBUs.
- **Produce Avro to Kafka** via confluent_kafka's `AvroSerializer`, with one
  `<topic>-key` and one `<topic>-value` subject per topic in the shared
  staging Apicurio registry.
- **Wrap payloads in an envelope** and carry the Dagster `run_id` with every
  message.

The registry interaction is common enough that both hit the same quirks (see
findings §2.8): registering content that matches an older version returns that
version's id, and reading back the "latest" version lags the write by seconds —
which is why registration decides from the returned schema id, never from a
read-after-write.

#### Where they differ

| | Reverse ETL syncs (`avro`, `cdf`, `orders`, `delta`) | Jobotron producer |
|---|---|---|
| **What it reads** | Changes since a watermark — the change feed is reconstructed by diffing Delta versions (append fast path, rewritten-file-pair diff, full-snapshot fallback; see the reader's docstring and findings §6) | Current state — full scans registered in DuckDB (per-job `scan_engine`: delta-rs snapshots, or the delta extension's streaming `delta_scan` views), then the YAML's `query` selects candidates (day-one engine: no predicate pushdown, hence `scan_columns`) |
| **Incremental?** | Yes — the watermark lives in the sync's state table; each sync emits only what changed since it last committed | No — every run re-selects whoever currently matches the query; nothing tracks what was sent before |
| **What it emits** | Debezium-style change events: `{"before", "after", "op": "c"/"u"/"d", "source": {"commit_version", "commit_timestamp"}}`, keyed on the natural key `id` (the demo retired its surrogate `rid` identity column). An update's preimage/postimage pair collapses into one event's `before`/`after` | The selected rows as-is: `{"run_id", "job_type", ...row}`, keyed on `key_columns` (the `customer_id`). No ops, no before-images |
| **Routing** | One topic per sync | One topic per operator (`topic_template` filled from `operator_column`) |
| **Downstream** | Kafka → Debezium JDBC sink → Postgres, and RisingWave consuming the topic directly (registry-validated when Avro) | The demo's consume asset archives each operator's topic into its operator table |
| **Encoding** | JSON by default (schema embedded in every message); `encoding: avro` opts into the registry (the `avro` and `delta` syncs) | Avro only; key/value schemas are built from the DuckDB result schema at run time |

#### Two different questions

The syncs answer **"what changed in the source?"** — their whole design exists
to keep the targets (Postgres, RisingWave) converged with the source table:
a watermark decides where to read from, per-version diffing decides which
events to emit, and the Debezium envelope shape is what lets RisingWave's
primary-key tables apply `c`/`u`/`d` in order.

The Jobotron producer answers **"who matches the rule right now?"** — the RFC's
example job ("send a PM to customers that remain unverified") is a selection
over current state, not a change stream. Its value is the fan-out semantics
(one message per selected customer, to its own operator's topic), not delta
detection.

The practical consequence: a row updated twice between two syncs produces two
update events on the sync topics (per-version diffing, never netted out), while
a Jobotron re-run produces the customer's current row again regardless of how
many times it changed.

#### Where the code lives

- Syncs: `orchestration/components/reverse_etl_cdf_sync.py`,
  defs at `orchestration/defs/reverse_etl_{avro,cdf,orders,delta}/`,
  change-feed reader `orchestration/assets/reverse_etl_delta_reader.py`,
  sync asset `orchestration/assets/reverse_etl_cdf_setup.py`
  (envelope construction, registry registration).
- Jobotron: `orchestration/components/reverse_etl_jobotron.py`, defs at
  `orchestration/defs/reverse_etl_jobotron/`, producer/consume assets in
  `orchestration/assets/reverse_etl_jobotron.py`.

#### See also

- [REVERSE_ETL_CODE_WALKTHROUGH.md](REVERSE_ETL_CODE_WALKTHROUGH.md) — the
  sync's read paths and schema flow.
- [REVERSE_ETL_JOBOTRON.md](REVERSE_ETL_JOBOTRON.md) — the producer demo, its
  RFC framing and registry behavior.
- [REVERSE_ETL_SPARK_FREE_FINDINGS.md](REVERSE_ETL_SPARK_FREE_FINDINGS.md) —
  §2.8 (registry id-based dedup), §6 (reader scaling, the file-pair diff).

---
