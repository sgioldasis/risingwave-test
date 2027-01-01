# Reverse-ETL technical design — every decision and its reason

Design record for **kaizen-dagster-reverse-etl 0.2.22** (the library) and the demo
deployment built on it in the `risingwave-test` repository. Companion file:
`reverse_etl_library_code.md` — the complete library source, every module, which this
document references by module name. Read the two together: this document says *why*;
the code file says *what, exactly*.

---

## 1. What the library is — and deliberately is not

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

## 2. The context that shaped every credential decision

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

## 3. Architecture: modules, dependency rules, extension points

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

## 4. The sync run, end to end — every step and its reason

A run of `cdf_to_kafka` (components/cdf_sync/sync.py) proceeds:

### 4.1 Preconditions and the idle pre-check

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

### 4.2 First run: snapshot, never time travel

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

### 4.3 Chunking: why 10 versions, and why the SQL engine reads one statement per chunk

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

### 4.4 Schema handling inside the window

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

### 4.5 The watermark advances for every chunk — including 0-row ones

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

### 4.6 Production and the single flush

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

### 4.7 The state write, hooks, and drop propagation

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

### 4.8 Run-scoped metadata reuse (0.2.17)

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

## 5. The replay contract — the central invariant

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

## 6. The wire: the Debezium envelope and its two encodings

The wire contract (core/wire.py) is the thing consumers depend on; the builders are
"the contract's text".

### 6.1 The envelope and CDF grouping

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

### 6.2 Two encodings, one envelope

- **Kafka Connect JSON with embedded schemas** (`{"schema": ..., "payload": ...}`) —
  what the Debezium JDBC sink consumes. The key is non-null so the sink can resolve
  the primary key; deletes carry the row in `before` with `op="d"`.
- **Confluent-wire Avro** with schemas registered under `<topic>-key`/`<topic>-value`.
  Every row column is a nullable union defaulting to null — "so a column added later
  is a backward-compatible schema change". Schemas are registered in the **compact
  canonical form** (compact JSON, namespace only on the top-level record): "the
  Confluent converter looks the schema up in the Avro library's compact canonical
  form" — any other spelling would miss the registry match.

### 6.3 The timestamp decision (the one Avro/JSON divergence)

JSON carries timestamps as ISO-8601 ZonedTimestamp strings (the form that yields
`timestamptz` in the sink). Avro carries `long` epoch **microseconds**, declared BOTH
as the `timestamp-micros` logical type AND as `io.debezium.time.MicroTimestamp`.
Reason (verified live 2026-12-12): RisingWave 3.1.2 maps by the logical type onto
TIMESTAMPTZ, while the Debezium JDBC sink connector (3.7.1) maps by the Connect schema
name onto TIMESTAMP — "a shape with only one of the two lands as a raw bigint in the
other engine". The conversion uses exact integer arithmetic (`(dt - epoch) //
microsecond`) because "float seconds lose microsecond precision at 2026-era magnitudes
(float64 has ~256-micros granularity past 2^53 micros)".

### 6.4 The hand-written Avro serializer (performance decision)

`WireAvroSerializer` replaces confluent-kafka's `AvroSerializer` — output byte-identical,
but the stock one "costs ~1.5 ms per message — at a 1M-row sync that is ~25 minutes of
pure overhead against ~0.01 ms/msg here (measured 2026-11-09: 1.46 ms/msg via
AvroSerializer, 0.009 ms/msg via fastavro.schemaless_writer)". The schema id resolves
**once at construction**: `use_latest=True` mirrors the conf the old path passed when
the schemas are already registered (get_latest_version), `use_latest=False` mirrors
`auto.register.schemas` (register at construction). Framing is hand-written (magic
byte 0, big-endian int32 schema id, payload).

### 6.5 The registry dance (Apicurio's realities)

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

## 7. Watermark state: four backends, one semantics, and the guard

### 7.1 The four backends (core/state.py)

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

### 7.2 The state's evolution (why it moved twice)

Delta-next-to-source → Postgres → Iceberg/UC. The original Delta state "was a Delta
table next to the source (full-snapshot scans, plain-Delta/protocol constraints, a
metered SQL write) — it moved to Postgres, which deleted all of that along with the
sync's last warehouse touch"; then the post-RBAC world moved it to UC Iceberg over
vended credentials, deleting the last direct-storage identity.

### 7.3 The watermark guard (the rename/collision decision table)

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

## 8. The two read engines

### 8.1 delta-rs reconstruction (core/delta_reader.py) — the zero-DBU engine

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

### 8.2 The SQL warehouse engine (core/databricks_sql_reader.py) — the credential-free engine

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

### 8.3 The Statement Execution client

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

### 8.4 The version probe's evolution (three designs, two lessons)

1. UC tables API `properties.delta.lastUpdateVersion` — cached, ~200ms — **retired**:
   it LAGS warehouse commits by minutes on catalogManaged tables (live: property 1,
   DESCRIBE HISTORY 4), silently idling syncs on fresh commits.
2. `SELECT max(version) FROM (DESCRIBE HISTORY fqn)` — always fresh (~1s statement per
   sync).
3. 0.2.14 added the **delta-rs pre-check in front of everything** (thread + 5s
   watchdog, fail-open) so idle no-ops cost zero warehouse statements again — the
   warehouse probe now runs only when the sync is actually going to read.

### 8.5 The credential axis: `storage_credential` — service_principal vs vended (0.2.15)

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

### 8.6 What schema evolution each engine can — and cannot — miss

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

## 9. Metering (core/warehouse_meter.py)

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

## 10. The env contract (core/connections.py)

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

## 11. Naming policy (components/cdf_sync/naming.py)

"Minted names are derived, owned names are typed." Everything
`reverse_etl_<label>[_<role>]` comes from one formula (`dagster_names`), "so every
consumer of the sync's names derives byte-identical values by arithmetic, not
discipline". Infrastructure names (topic, watermark key) are never derived — explicit
in YAML — unless overridden; every derived field keeps an override "for migrations".
The watermark guard (§7.3) exists because the one name a replay silently depends on is
`sync_name`.

---

## 12. Hooks (SyncHooks)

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

## 13. The demo deployment built on the library

### 13.1 Topology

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

### 13.2 Schema-change propagation (the hooks in action)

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

### 13.3 The bulk load generator (make_change)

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

### 13.4 The demo's other deliberate choices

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

### 13.5 Validated runtime images (2026-12-14)

The deployment's current image set is StarRocks FE/CN **4.2.0**, Redpanda
**26.3.2**, Lakekeeper **0.15.3**, Grafana **13.4.0**, and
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

### 13.6 The Delta Sharing read engine (2026-12-18)

APR-351 moved from exploration to a live share: Infra opened an open Delta Sharing
share (`open_sharing_test`) over `de_dev.sr_poc_vented_test2` with a Token recipient
(activation link → single-line JSON profile at `~/.databricks/shares/`, mounted
read-only into both Dagster containers) and an OIDC-federation recipient still
pending. Open sharing costs **zero DBU** on both the catalog and data paths — no
warehouse, no serverless, no SQL statement history.

The library gained a third read engine (0.2.23→0.2.26): `read_engine:
delta_sharing` + `sharing_profile`/`sharing_share`. `core/sharing_reader.py`
mirrors `databricks_sql_reader`'s surface (`get_current_version`, `get_row_fields`,
`read_changes`, `iter_snapshot_rows`, `rows_match_fields`), and `sync.py` dispatches
a light engine as `sql_engine or sharing_engine` across all 23 branch sites, with
three-way `extraction`/`databricks_compute` labels (`databricks_sql` /
`delta_sharing` / `delta_rs`). Two protocol facts shaped it: the official
`delta-sharing` client is the only reliable path (raw protocol curls 404 on the
open-sharing endpoint), and CDF must request `use_delta_format=True` — the default
arrow format is rejected by `delta.columnMapping.mode=name` tables
(`DS_UNSUPPORTED_DELTA_TABLE_FEATURES`). 23 flow/unit tests plus a dedicated
six-mutation group cover the engine.

The delta source flipped back to **catalogManaged without UniForm** — the real
tables' shape — and stays that way: the sharing engine reads catalogManaged
natively (UC tracks versions server-side; the client polls them), so the demo no
longer needs the plain-Delta experiment, and the library's setup no longer drops
the UC stamp for the sharing engine. Live verification: row-for-row parity with
`table_changes()` across a 1.1M-row CDF range, ~4.8x faster on big diffs, zero
warehouse seconds on every run. All five syncs (avro, cdf, orders, company, delta)
now run on the share and were rebuilt and delivered through it.

The live prototype caught two genuine library bugs, both fixed with regression
tests and mutations:

- **A watermark ahead of the source silently skipped changes.** After a
  drop-and-recreate of a source, recorded versions (440) dwarf the new table's
  version space (≤10); the no-op guard treated the gap as "nothing new," baselined
  past unread changes, and the UI showed SUCCESS with stale targets. The sync now
  fails loudly and points at the forced-snapshot re-baseline.
- **State backends ordered by version, not append time.** A lower-version row
  appended later must win; the read now orders by `updated_at DESC,
  last_commit_version DESC` in all four backends (postgres, duckdb, delta,
  iceberg).

The share's Iceberg face closed the reader side for other engines: PyIceberg's
REST catalog connects with `warehouse` = the **share name** (the metastore catalog
name is rejected), and 18 of the share's 20 tables expose an Iceberg face — the
only two without one are the plain-Delta experiments. StarRocks got a
`databricks_share` external catalog on that endpoint (REST catalog + bearer token,
wired into `starrocks/init_catalog.sh` with compose env), making the shared tables
queryable from SR with zero UC-side configuration.

The same week, iceberg-kafka-connect **1.12.0** was verified against UC managed
Iceberg: the 45-jar Maven assembly needs explicit `hadoop-client-api/runtime` 3.4.1,
Debezium scans `KAFKA_CONNECT_PLUGINS_DIR=/kafka/connect` one level deep, and —
the auth correction — UC vending requires an **Entra-minted** AAD token
(`login.microsoftonline.com` client-credentials); the Databricks OIDC endpoint
rejects the Entra SP secret with `invalid_client`.

One live incident closed the day: the StarRocks FE was recreated mid-session (its
metadata is container-local — no volume, by design; every recreate wipes all
databases), leaving the sync targets and Routine Loads gone while the sources,
watermarks and the other targets stayed intact. The recovery script rebuilt both
serving targets through their Dagster assets, but its replay probe misread the
freshly-created, not-yet-scheduled loads (`NEED_SCHEDULE`, empty
`LatestSourcePosition`) as "no history to replay" — the loads then self-scheduled
and converged on their own minutes later (delta to exactly 10,003, zero rejected
rows; PK upsert replay is idempotent, so no state was lost either way). The probe
now waits up to 120s for the scheduler before judging, and re-probes the row count
afterwards — the demo's cached UI counts (the stale "3 rows") and "SR unknown"
delivery checks clear on the next poll/sync run.

The share also restored Trino's Databricks read path the same day. Trino cannot
vend UC credentials (trinodb/trino#23238), so its `databricks` catalog (UC IRC +
the SP's own ADLS identity) could list the whole `de_dev` metastore but read no
managed-table data — every query died with `[84148225] Error accessing metadata
file` on UC's system-managed `__unitystorage` paths, and `rw_poc`'s objects are
views with no Iceberg face. The new **`databricks_share`** catalog connects to the
share's Iceberg REST endpoint with the recipient bearer token and
`iceberg.rest-catalog.vended-credentials-enabled=true` + `fs.azure.enabled=true`
(Trino's own module validation demands a native cloud fs to receive vends): the
data files are read with **server-vended Azure SAS tokens** — no storage identity
of ours anywhere, zero DBU. One discovery along the way: the share's Iceberg face
vends SAS credentials rather than serving pre-signed URLs, unlike what the
PyIceberg path suggested. The dead `databricks` catalog was removed and
`TRINO_FEDERATION.md` carries the dated supersession note. Trino also joined the
reverse-ETL startup (`DEMO_SERVICES` + a parallel `wait_trino` gate probing a real
`SELECT 1`), and CloudBeaver got the connection — where two live quirks were
baked into `scripts/setup_cloudbeaver.py`: Trino rejects credential-less JDBC
calls (`X-Trino-User` must be sent even with no authenticator — the explicit
`userName: cloudbeaver` fixes it), and the connection description now steers
browsing to `databricks_share` with the `[84148225]` explanation so the
breadth-but-unreadable `databricks` mistake can't recur.

The demo closed the loop with a fourth consumer: the **"DuckDB reads the
share"** inspect card (both pages). One `load_as_arrow` call pulls the
company source as a pyarrow table over the share and DuckDB registers and
scans it in place — no StarRocks, no warehouse, no storage identity; the
recipient profile is the only credential (`check_share` +
`/api/check/<sync>/share` in the demo server, in-process like the DuckDB
over Flight card). Two probed boundaries are baked into the card text:
`funnel_summary_historical` is unreadable on the sharing protocol — the
SR-written UC table carries the `typewidening` table feature, which 400s
on both read formats, so its Iceberg face is the only sharing-based read —
and the endpoint serves no server-side pushdown (`limit` hints 400,
`jsonPredicateHints` predicates are silently ignored), so snapshots always
pull the whole table. Three service-free tests cover the card (report
shape over a real DuckDB execution with a faked loader, the
missing-profile activation hint, the rejected-credential message); the
live call answers 33 rows in ~1.5s.

The 100k-row bulk-insert demo then caught the one call site the sharing-field
threading had missed: the demo server's `_target_row_count` built
`risingwave_target_config()` without the sharing fields, and the config's own
validation (the sharing engine requires them) raised — while RisingWave held all
110,003 rows. The UI masked it twice over: the counts code surfaces only the
exception *type* (a bare "ValueError" / "rows unavailable"), and the run's
delivery check reports "RW unknown" on the same path. Fixed with the fields
passed like every other call site, plus a regression test that fails on the old
code and pins the exact count SQL.

Two small features closed the share arc: **token-expiry visibility** — the
demo server parses the recipient profile's `expirationTime` best-effort
and surfaces it in `/api/ping` (the helper pill shows a permanent
"share token 29d" countdown), the share card, and the startup script's
log line, so the 2027-01-17 rotation never sneaks up — and the
**sync-aware share card**: the DuckDB-over-share card reads the selected
sync's own source, labeled as the same path the sync engine reads. Its
queries **discover the table's schema from the Arrow types** (first integer
column keys, first string column buckets, first timestamp as the time cut,
each optional) — the shipped per-sync spec table lasted an hour: the delta
source's string column is `description`, not `value`, and the card 400'd on
the live click (BinderException). The time cut renders as deterministic UTC
(DuckDB's str() shows the host's local offset). The 3D cards are also
content-sized now — bottom-anchored, growing upward, capped near the
viewport; the old 28vh cap scrolled medium cards for no reason, and the
first tall fix (pinning top AND bottom) made a 2-row card full-height.

### 13.7 Dagster storage on Postgres (2026-12-18)

The decided SQLite→Postgres migration shipped the same day: the Dagster
instance storage is now the **`dagster` database inside the running
`postgres-0` container** (which also holds RisingWave's `metadata` DB —
separate databases, one instance). The trigger had been met: SQLite's
single-writer lock stalled parallel rebuilds and UI polling with
"Commit failed due to a concurrent update, retrying", and the demo's
parallel-rebuild-plus-live-UI pattern is the norm. Three gotchas the
migration surfaced, all recorded in the yaml comments and a regression
test: the config nests the URL under `storage.postgres` (the flat
`storage.postgres_url` is rejected), the image needed the
`dagster-postgres` dependency (the webserver crashed with
`Couldn't import module dagster_postgres` until it was added), and
`dagster.yaml` is baked into the image, so yaml edits ride the standard
input-hash rebuild. History policy: 6_down's devbox table-drop cannot
touch the dagster DB; 6_down's postgres-0 *volume* wipe resets Dagster
history with the stack — the same wipe-on-reset the SQLite volume had,
now explicit in the docs. The `dagster-storage` volume survives for
compute logs only.

One live gap closed the same hour: the first post-migration start recreated
the postgres-0 container **with a fresh volume** (6_down had wiped it), so the
hand-created `dagster` database vanished and the webserver retried forever on
`database "dagster" does not exist`. The fix is declarative and
self-healing: a `docker/postgres-init/01-dagster-db.sql` mounted at the
postgres image's `/docker-entrypoint-initdb.d` — init scripts run only on an
empty data dir, which is exactly the wipe-on-reset cadence, so every fresh
boot recreates the database without touching volume-preserving starts.

---

### 13.8 The hms retirement and the opensharing IP-ACL incident (2026-12-20)

**hms removed entirely.** The HMS shim's last theoretical consumer — Trino's `delta.properties` thrift catalog — had been inert since the `delta_federation` retirement (2026-12-12), and the reverse-ETL demo already ran without the container. Removed on 2026-12-20: the `hms` service and `hms_derby` volume from compose, the `SERVICES` entry in `bin/3_run_starrocks_superset_demo.sh`, the volume-preserve skip in `bin/6_down.sh`, `trino/catalog/delta.properties`, the `./hms/` build directory, and the `risingwave-test/hms:local` + `apache/hive:4.2.1` images (~2.35 GB). Every live StarRocks catalog is REST (`databricks_uc`, `databricks_share`, `lakekeeper_local`) or JDBC (`risingwave`, `postgres_local`); nothing resolved `thrift://hms:9083` anymore. Reviving the federation path means restoring `./hms/` from git history and rebuilding.

**The share-catalog init no longer dies, and no longer leaks.** The mysql client echoes a failed statement verbatim, which put the sharing bearer token into the logs twice (2026-12-18, 2026-12-20). The `databricks_share` block in `starrocks/init_catalog.sh` now captures the client's stdout+stderr, redacts the token with `sed` (POSIX `sh` has no `${var//pat/repl}`), and — critically — demotes a catalog-creation failure to a warning instead of aborting the init: the remaining catalogs (`lakekeeper_local`, `risingwave`, `postgres_local`) and the planner-timeout setting now always apply, and the Superset demo starts even while `databricks_share` is blocked (the dashboards don't use it).

**The opensharing endpoint's IP access list (blocked all day).** The share's Iceberg face began rejecting every request pre-auth: HTTP 403 `PERMISSION_DENIED ... IP address (194.154.40.58) not in IP Access List`. Routing forensics settled the attribution: Databricks-bound traffic **bypasses the VPN entirely** (LAN route via `en7`; Cisco Secure Client purges any foreign host route, so tunnel rerouting is impossible), the corporate perimeter NATs **per destination** (ipify → 194.154.36.68, AWS → 217.114.160.40, Databricks → 194.154.40.58, stable across probes), and the UC workspace accepted the same address the opensharing deployment rejected — so the rejection is deployment-specific list config, not the token (valid to 2027-01-17), a proxy (none anywhere; containers pin `NO_PROXY=*`), or the VPN. Because the ACL evaluates before authentication, "our address moved" vs "the list moved" is indistinguishable from outside; the list's modification history is the disambiguator. Filed on APR-351 (amended after the VPN-rotation attribution proved wrong): add the Databricks-facing egress — ideally `194.154.32.0/20`, minimally `194.154.40.58`. Impact while blocked: all five syncs fail at the source read (the sharing reader wraps *any* 401/403 as `SharingCredentialError: expired or rotated` — misleading; a clearer error is a known follow-up), and the `databricks_share` catalog cannot initialize. The Superset dashboards, RisingWave's UC path, and the UC control-plane probes were unaffected throughout.

### 13.9 The StarRocks demo feature UI (2026-12-20)

**One page per capability, served straight from the engine.** The four Superset dashboards present the StarRocks PoC's features as BI tiles; the new demo UI (`docs/poc/starrocks_demo_ui.html` + `scripts/starrocks_demo_ui_server.py`, port 4003) retells them as a 17-view tour: a thesis/index page, 13 feature pages (federated hot+cold serving, live-vs-cached resilience, AGGREGATE KEY, exact/BITMAP/HLL distincts, PRIMARY KEY upserts, sync rollup MV, async-MV rewrite over Iceberg, join-MV rewrite, computed columns, ASOF join, GROUPING SETS, UNIQUE KEY, workload groups), and two ingestion pages (stream load, delete-via-load). Each view carries its own live charts (ECharts 5.6.0 vendored to `docs/poc/js/` — no CDN), a prose explanation with a WITH/WITHOUT-StarRocks counterfactual block, the SQL behind the charts, and prev/next/←/→/⌂ navigation. Charts read StarRocks directly (pymysql → :9030) through a stdlib `ThreadingHTTPServer` API with the `{"columns","rows","meta","error","cached","took_ms"}` wire contract, TTL-cached successes only, classified human errors (RW down routes to the cached-serving page; Databricks/VPN failures to the ACL note), and a route-generation counter so a slow fetch can't paint a page the user already left. Started by `bin/4_run_starrocks_ui.sh` (port-guarded, detached — survives the launching session), auto-started by the Superset demo script and exposed as its own script-runner entry; runbook in `docs/SR_POC_DEMO_UI.md`. 34 fake-connection unit tests pin the SQL shapes, action safety (allowlists, the `Expect: 100-continue` curl running *inside* the superset container because the handshake hangs through Docker's host port-forward), cache behavior, and error classification.

**Demo actions must visibly change data.** The first-cut actions were idempotent, which reads as broken: a fixed stream-load payload landed the same SKU rows on every click, and fixed delete keys made repeat tombstone runs a no-op. Both pages now generate fresh state per click — the stream-load batch is randomized (3–5 SKUs, varied qty/price; the exactly-once retry deliberately re-POSTs the *identical* payload under the same label, which is the whole "Label Already Exists" proof), and delete-via-load derives its run keys from epoch seconds (the earlier `ms % 100000` scheme wrapped every 100 seconds and silently broke age ordering). The tombstone run corrects a *previous* run's row (`__op=0`, so the value flips where the user can see it) and removes the *oldest visible* row (`__op=1`) — a vanishing row otherwise leaves no trace, so the action captures the victim's full row before tombstoning and the page renders it as a struck-through ghost at the top of the live table, with a server-memory tombstone ledger (last 12, resets on restart) as the permanent record. Because the table now mixes two `tx_id` eras (5–6 digit ms-era keys vs 10-digit epoch keys), raw string ordering interleaves them wrong in *both* directions — rows sort era-aware in Python (epoch over legacy, run number desc, suffix asc: without the suffix tiebreak the stable sort leaked engine order as `-1, -3, -2`).

**Charts must not need tooltips, and clicks must not vanish.** Daily-line series direct-label their terminus (`endLabel`, text ink, overlap-hidden) and sparse bar series (≤12 points) carry top value labels edge-aligned per group (first series' label extends left, last extends right — centered labels on grouped bars collide and `hideOverlap` silently drops one, seen live). Buttons give instant busy feedback, show "— running…" while disabled (single-flight: a click during the 2–4 s POST window is otherwise swallowed without a trace), and the stream-load table retries until the new label is actually visible (12 attempts, `?force=1` cache bypass) with the batch highlight surviving error payloads.

**Teach from zero, most-important-first, StarRocks-only.** A review pass retold every page for a reader who has never seen StarRocks: each page now states what the capability is, names the mechanism, shows its example SQL (open by default), graphs it live, and carries the WITHOUT-StarRocks counterfactual. Features reordered most-important-first (ingestion 1–4, aggregation 5–8, serving 9–10, toolbox 11–15) with all renderers resolving features by id — index-based `FEATURE_ORDER[i]` lookups broke silently after the reorder. Page 2 became StarRocks-only: the RisingWave sink statement is RW SQL, not an SR feature, so it left the tour and the page now teaches the same-topic/two-table-models story — the DUPLICATE KEY log keeps every event, the PRIMARY KEY twin collapses re-sent keys, and the gap between the bars IS the upsert semantics (a partial-update proof table replaced a decorative chart). Its Routine Load comment first referenced the log table's ingest job without showing it; the fix was to add the third job verbatim from `SHOW CREATE ROUTINE LOAD`, so every comment claim corresponds to a visible statement.

**SQL as a colored artifact, comments as the lesson.** The vendored highlight.js build gets four composable post-passes. StarRocks-specific vocabulary (`ROUTINE LOAD`, `AGGREGATE KEY`, `SUM` as a merge annotation) renders teal via a gap-tolerant phrase regex — hljs splits multi-word keywords and HTML-escapes quotes across spans, so every pass matches the &quot;-escaped, span-interleaved HTML. RisingWave segments (marked `-- @RW` at source) render as a banded foreign-SQL block with SINK/SOURCE in their own purple. `kafka_topic` name+value pairs render red (review moved them off green), and the red follows into prose comments via ⟦Z:topic⟧ markers. Every created object renders as a type-colored chip — tables blue, MVs pink, routine loads red, catalogs/resource groups gold, RW sinks purple — at its CREATE and at every use site: a registry pass re-wraps occurrences with an optional schema prefix so a bare `ON wallet_transactions_log` chips exactly like the qualified FROM form. Comments sit above their statements, blocks are dependency-ordered (an audit of all 15 blocks reordered three: pages 1/3/4 used objects before defining them, and the same audit caught a stale hardcoded date and a stream-load comment contradicting its own exactly-once proof), every chart/table maps to its verbatim query, and auto-refresh is gone — pages update on ↻ or navigation only. The mid-demo RW-resume freeze (resume succeeded, the streaming plane stayed dead) got a permanent fix: `bin/3_toggle_risingwave.sh` now verifies recovery by watching new meta-log lines for "recovery success" and escalates meta-restart → full 5-container stop/start before reporting failure.

**Every pixel maps to a statement.** A correspondence audit walked each page's renderer (chart titles, series, table cards, KPI chips) against its SQL block and the server's endpoint queries. Six pages were missing the SQL behind rendered surfaces: cached-serving's four KPI chips had no `SELECT MAX(window_start)` seam queries; approximate-distincts' two per-day series — the `COUNT(DISTINCT)` recompute and the `BITMAP_UNION_COUNT`/`HLL_UNION_AGG` merge over the MV's stored sketches — were unshown; computed-columns had no read at all; and unique-key's second chart series (the AGGREGATE twin), the stream-load landed-rows table, the delete-via-load current-rows table, and both workload-groups reads (snapshot bridge + `SHOW RESOURCE GROUPS ALL`) were likewise absent. One page claimed SQL for a surface that doesn't exist — federated-serving's block described an hour chart the renderer never draws (removed). The sync-MV page gained its missing half: the AGGREGATE KEY twin's DDL (`total_amount DECIMAL SUM`, `event_count BIGINT SUM`, `last_event_time DATETIME REPLACE` — merge rules as column annotations, maintained by a Routine Load rather than a query) and both chart-series reads, verbatim, orange and teal labeled. The audit's rule, now in the runbook: if it renders, its query is in the block; if it's in the block, it renders. Page 2's title names both table models ("PRIMARY KEY vs DUPLICATE KEY tables") — the contrast is the lesson.

**RW is not a feature — page 10 proves it by not needing it.** A reviewer's "why the RW point? what if we don't have RW?" gutted the cached-serving page's framing: RisingWave was never in that view's query path — the stored MV reads the lake's Iceberg table through the UC catalog, and the tail branch reads the Routine-Load tables StarRocks ingests from Kafka itself (it is the RW-free variant built after the original live JDBC branch failed ANALYSIS whenever RW was down, §8-era lesson). Title, subtitle, WITH-box, and SQL comments now lead with the SR mechanism — a stored checkpoint MV; "stop RisingWave, or any other service, and this page still serves" — and the WITHOUT counterfactual anchors on the missing checkpoint, not on RW. Page 9 keeps its RW story because federation genuinely needs it; the pairing is now legible: 10 is the page that doesn't.

**Chips went tour-wide, and the tour re-grouped by story.** The object-chip registry was per-SQL-block, so references to objects created elsewhere rendered bare; it now collects every CREATE across all 15 blocks plus an explicit type map for objects no block creates (dbt models as views, init tables as tables, the `databricks_uc` catalog) — every reference on every page chips with its real type. And UNIQUE KEY moved from the toolbox (14) to position 3, next to PRIMARY/DUPLICATE KEY: the three table models now read as one chapter, which is the grouping a newcomer needs. The cost was renumbering every page-number cross-reference in SQL comments, code comments, and the runbook — the kind of tax that argues for referencing features by id, never by number, if the tour grows again.

**Cold-start parity with the reverse-ETL demo.** Clicking 📊 StarRocks Demo in the script runner measured 141s cold (every volume fresh after a 6_down) against the reverse-ETL demo's ~90s, and the breakdown pointed at two fixes, not one. First, the three readiness gates — Dagster health, StarRocks FE+CN + catalog init, Superset dashboard import — ran serially; they are independent, so they now run concurrently (the reverse-ETL script's `WAIT_FAIL` pattern): cold-start cost becomes max(gates), not sum(gates). Second, the setup job's 91s long pole was the unified-MV asset, whose `WITH SYNC MODE` post-hook blocked for the full 13-117s Iceberg rebuild — the hook now submits the refresh async and the step returns in ~3s (verified live: refresh state RUNNING at t+0, SUCCESS at t+75s, 3,859 rows landed). That is safe for a reason worth keeping: the tour starts at page 1, and the rebuild completes long before anyone reaches the cached-serving pages — whose KPI chips surface the MV's refresh state in the interim. `WITH SYNC MODE` survives where someone is genuinely waiting: the demo UI's force-refresh button, which reports elapsed live. The bytecode precompilation (feb420e) was already in both repos, so what remains of the cold start is inherent: ~35s of 23-container bring-up plus the demo building its own data.

**SR-only is the default start, and every surface says so.** The session's last arc made RisingWave optional end-to-end and taught each surface to speak its absence honestly. The 📊 script-runner click now defaults to SR-only: compose brings up the base services with `--no-deps` (mandatory — dagster-webserver/daemon `depends_on frontend-node-0`, so a plain `up` silently pulls the RW containers back in) and runs `starrocks_demo_setup_sr_only_job`, which cannot build the RW-dependent dbt closure (`hot_funnel_summary` reads `risingwave.funnel_summary` through SR's JDBC catalog at build time, so any dbt run touching it fails wholesale with RW down — the SR-only job excludes those five models by selection). A probe-first pass (`2_recover_demo_state.sh`'s pattern) decides SKIP vs BUILD per click: SR-side objects and RUNNING Routine Loads always required; the RW-dependent views and RW's own tables required only when RW answers. The probe carries three hard-won subtleties: a fresh stack's `USE sr_local_db` fails 5501 "Unknown database" — the expected BUILD signal, routed quietly; `mv_wallet_type_rollup` is deliberately NOT required because sync (rollup) MVs never appear in `SHOW MATERIALIZED VIEWS` (they are index-like, visible only via `DESC <base> ALL` — requiring it via that check would BUILD-loop forever); and BUILD pauses the producers first, because the wallet_transactions dbt rebuild racing the producer is the known bad order. RW answers on the **postgres wire or not at all**: after a resume its MySQL-wire handshake hangs (every pymysql connect times out) while pgwire/psql/psycopg2 answer fine — the probe checks RW via psycopg2 with `statement_timeout`, never pymysql. The toggle's resume runs `--setup-only --with-rw`; the `--with-rw` is load-bearing — when SR-only became the default, the resume silently inherited SR-only semantics (adapter and AI Risk skipped, the summary claiming "RisingWave: not started" mid-start, seen live), and a volume-wiped stack hands RW a *blank catalog* (0 public tables) that only the full job heals — it includes RW's own pipeline (`realtime_funnel_dbt_assets`), so one resume rebuilds everything (verified: resume → 33s, `purchase_risk` live; SR-only cold from wiped volumes 97s; warm re-click ~20s). The probe's RW window is ~25s; RW's wire can take ~60-90s after "recovery success", in which case the pass skips with a visible warning and any later click self-heals — no blocking waits (a 3.5-minute dead-wire wait earlier the same day was the user's explicit "defeats the purpose").

**The dashboard and demo UI degrade by design, with messages that name the cure.** The modern dashboard starts in every mode (user request — "it works with SR only; it is part of the demo"): its live tab is Kafka-direct, predictions are its own consumer + MinIO checkpoints, and both the Queries tab (all four query endpoints) and the Analytics tab (`/api/funnel/enriched`, `/api/funnel/health`) gained a third fallback tier — `funnel_summary_direct`, the pure SR view over the Routine-Load raw tables, RW-free by construction and recomputed per query, so it serves with neither RW nor the closure views present (`dashboard_funnel_serving_cached_direct` is RW-free at *query* time but built by the RW-dependent closure, which is exactly the gap the third tier fills). The tier chain is honest at every rung: `degraded: true` lights the tab's existing badges ("served directly by StarRocks over the Kafka-ingested events" / "RW-independent by design"). Two failure-surface bugs fell out of the same session: the Queries tab swallowed its 503 with a `console.error` — the button looked dead instead of explaining itself — so it now renders the server's error as a banner; and the AI Risk tab, the one genuinely RW-dependent surface (`purchase_risk` is an RW MV), states "RisingWave is required for this tab" with the ⏯️ resume path. In the demo UI, the same truth demanded structure: probing every endpoint on an SR-only stack showed exactly two pages fail (`federated-serving`, `cached-serving`), so the tour reordered — 13 SR-native pages, then a section gate ("The following pages need RisingWave", a new view whose live RW-health chip polls `/api/health` and whose receipt names the resume path), then the two RW pages last; the page-numbering stayed generated (`${i}. ${f.title}`) so the reorder renumbered itself, but one hardcoded "(10)" cross-reference still rotted — the tax noted before, now with a second instance. The missing-object error classifier had promised "the Dagster setup job rebuilds the demo objects" — false on an SR-only start, where nothing rebuilds them — so it now probes RW once (federated, through SR, bounded) and tells the two cases apart: RW down → "RisingWave isn't running — start it via ⏯️ Pause/Resume RisingWave"; RW up but objects missing → the original rebuild-and-poll message, which is true only in that window.

**The polish pass: small surfaces, each telling the truth.** Four fixes closed the arc, all the same shape — a surface that silently showed the wrong state now shows the right one. The script-runner's StarRocks UI entry rendered a blank square because the demo UI's HTML pointed at `/favicon.ico` the server never served; the real StarRocks mark was already in the repo (the 3D page's LOGOS map stamps it on its nodes), so it was extracted, downscaled to a 3KB 64px PNG, and embedded both as the HTML's data-URI icon and served verbatim at `/favicon.ico` — after live fetches of starrocks.io's own favicon 404'd (a HubSpot CDN path), which is the recurring lesson that vendored assets beat re-fetching. The runner's cards reordered to natural top-down flow — 🚀 Start all services above ⛔ Stop Everything (whose comment had claimed "first for quick access"). The computed-columns page got an empty-state note: on a fresh stack its table fills only on the 1-minute SUBMIT TASK's first tick (~2 min after the producers start), a window in which the page rendered a healthy-but-empty payload as a dead-looking blank chart — it now says the data is coming and to hit ↻. And the gate page's RW-status pill shows its full message: the `.dot` pill's 340px ellipsis truncation (tooltip-first) is right for the overview health strip, wrong where the text is the content.

**Every chart gets its lineage.** The 🧬 on every chart and table card opens a modal that diagrams that specific surface's dependency graph: nodes typed exactly like the SQL chips (tables blue, MVs pink, Routine Loads red, catalogs and resource groups gold, RW objects purple, Kafka topics hollow orange circles, tasks/query-time steps teal), arrows pointing downstream ("feeds"), and the subgraph feeding the surface's own source lit while everything else dims — the lit set *is* the answer to "which objects does this chart need", and it extends along the read's edges, so a two-series chart lights both of its sources' chains. The surface's own SELECT is a first-class node — "the chart's read (SELECT)", pinned at the bottom, fed by the objects the surface reads — and clicking it shows the verbatim read in the pane; clicking any other node shows its CREATE SQL, extracted from the page's own block through `colorSQL`, the coloring pipeline extracted from `sqlDetails` so the blocks and the modal share one implementation and one set of conventions. The graphs are authored data: a `LINEAGE` map over two shared backbones (funnel-direct, wallet), with a per-surface `readMatch` where the root's name alone can't find the right read chunk (two-table charts, the SHOW-based workload table, query-time ASOF/GROUPING SETS pseudo-nodes). Three bugs shaped it, all visible in the first renders: the graph series' bbox-fit stretches node positions to the viewport edges, so the layout is computed in final pixels with width-aware per-layer wrapping (six wide Routine Loads on one layer overlapped into unreadable red) and two invisible corner pins forcing an identity mapping; the read extractor must strip comment lines before matching, because a comment saying "the SELECT below reads them instantly" dragged its whole CREATE TABLE into the read pane; and a lineage modal must die on hash navigation — the overlay otherwise survives the route change and silently intercepts every click on the next page. The read/DDL split needed one more precision pass: the read pane requires the statement to *start* with SELECT or SHOW (a task's INSERT…SELECT contains a SELECT and otherwise rode along under a "the chart's read" label), while a task node's click shows exactly that INSERT — the mechanism — found by the engine's real task name (the map had invented a `_task` suffix the DDL lacks, and the name may live only in a comment above the statement, so the name test runs on the full chunk while the statement-type gate runs comment-stripped). The visuals took a review pass of their own: curved edges were tried to break collinearity — single-column pages stack nodes at one x, so straight collinear edges read as ONE line piercing every node — and rejected for straight ones with a placement fix instead: narrow rows stagger alternately so consecutive hops draw as distinct diagonals, and node fills are SOLID (the chip color blended opaque over the card background, bright chip-colored label on top) because edges render center-to-center and translucent fills showed the stubs behind each node as an X; a 72% blend made labels pink-on-pink unreadable, so the blend stays at 22% — dark tint, bright text, the chip convention preserved. The rewrite pages' card titles are built with template literals, so exact-key surface lookups silently missed and the read pane said "(not in this page's block)" — the lookup now falls back to case-insensitive key matching, and each `LINEAGE` entry can carry a `readNote`: on the rewrite pages it states the lesson the read's SQL provokes ("the read never names the MV — transparent query rewrite swaps it in at PLAN time"), because a reviewer who sees the MV in the diagram but not in the SELECT is exactly right, and the answer is the point of the page. Stream Load got the same treatment from the other side: `POST` joined the statement-type gate and a node can carry an explicit `match` name for when its display label isn't the object's name in the block (the two Stream Load POST nodes match `/_stream_load` and `__op`), so clicking a POST node shows the HTTP contract the server-side curl executes — the endpoint, the `Expect: 100-continue` handshake, the idempotent label, the computed columns.

**The lake read path became a switch.** The StarRocks demo read `sr_poc_vented_test2` through exactly one path — the `databricks_uc` external catalog (UC's Iceberg REST with credential vending) — so when the open share's recipient token began rotating on a five-day TTL (and the vended path has its own lapse modes), neither path could back the other up. Now one `.env` line flips the whole demo between them: `DATABRICKS_READ_CATALOG=databricks_share`. The mechanism is deliberately shallow — `sources.yml` declares a second source (`databricks_share`, same schema, same tables) next to `databricks_uc`; the four lake-reading models (`dashboard_funnel_serving`, `mv_unified_funnel_summary`, `mv_funnel_daily_country_rollup`, `mv_iceberg_countries_cache`) use `source(var('lake_read_catalog'), …)`; the var resolves from `env_var('DATABRICKS_READ_CATALOG', 'databricks_uc')` in `dbt_project.yml`; compose passes the variable into both Dagster containers; and the demo UI server's rewrite SQL + its Databricks health probe, plus the setup job's preflight, follow the same environment variable so no surface probes a catalog the objects weren't built on. Two assets deliberately stay on `databricks_uc`: the historical-table watermark (it *writes* a probe row — the share is read-only) and the casino setup. Verified live on a full start with the flip: compose recreated the Dagster containers with the variable, the setup job built the closure through the share, the MVs' live DDL references `databricks_share`, and every read works (checkpoint MV 3,957 rows, rewrite MV 23, countries cache 20, federated view 3,960 — zero UC vending, zero DBUs) — with `dbt compile` confirming both states compile to their respective catalogs. A free bonus surfaced in verification: the share's **Iceberg face serves the three `typewidening` tables the Delta face rejects** (the stale-protocol rejection is Delta-protocol-only), so the SR path is immune to that Infra issue; the two faces complement each other — Iceberg for the Databricks-managed tables, Delta for the delta-rs-written ones — and both are now verified end-to-end from the demo. Trino joined the share consumers too: the StarRocks demo's base services now include `trino` with a fourth parallel readiness gate (a real SELECT — the JVM answers `/v1/info` before the coordinator accepts queries), so one stop/start cycle brings up the full share path — StarRocks' `databricks_share` catalog, Trino, and CloudBeaver's share browsing (which goes through Trino) — all on the same bearer token.

**The lineage audit: every node answers for its SQL.** The 🧬 modal's first cut resolved a node by "which block *mentions* the name" — a matcher that produced confident falsehoods visible the moment the sources were checked: Kafka topics resolved to a Routine Load's DDL that merely referenced them, and `page_views_direct` resolved to a downstream MV's CREATE that merely reads it. The audit that followed (51/51 nodes, driven in the real UI) rebuilt resolution in tiers: tour-wide CREATE search requiring the **created-or-written name** — the token right after `CREATE <kind>` / `INSERT INTO` / `SUBMIT TASK` / `POST` on comment-stripped statements, with an opt-in full-chunk tier only for task/match nodes whose names live in comments; then the server's model fetch; then honest per-object origin notes; and nothing else — zero generic fallbacks. The server side grew the missing sources: `/api/model/` now serves both `dbt_starrocks/models` (pre-compilation, jinja and all) and the setup assets' extracted `sql/starrocks/` files — which are **str.format templates by convention** (`sql_loader.py` fills `{schema}`, `{cols}`, `{jsonpaths}`, `{topic}` for the owning Dagster asset), so serving them verbatim would have shown raw braces; the server now renders them exactly as the assets do, with a small registry replicating `funnel_direct_kafka_setup._TABLES` and `funnel_agg_key_setup._LOAD_JOBS` parameter values (verified byte-for-byte against the **live** jobs' `columnToColumnExpr` and jsonpaths via `SHOW ROUTINE LOAD FOR` — the rendered `viewers = 1, carters = 0, purchasers = 0` literals match what the engine actually runs), plus an alias for the one job whose file is named for its table (`wallet_log_kafka_load` → `wallet_transactions_log_load.sql`). When the fetch lands, the pane is replaced but the object's *specific* origin note survives above the source — only the generic "defined outside the tour" filler is made obsolete by the SQL appearing under it. Genuinely file-less objects (the RW-side MV, the snapshot writer) stay notes, which is the honest state.

**The review pass on the same modal: chips, dead steps, dead reads.** Three more classes of silent wrongness fell to the same audit method — drive the real UI, check what actually renders. The chip registry's hand-authored `stack` map (objects no tour block creates) had nine gaps found by diffing every dbt model and `sql/starrocks` object against it: the direct-load trio's two unsung siblings (`cart_events_direct`, `purchases_direct` — `page_views_direct` had been added alone when one page needed it), the PK table `wallet_transactions` (dbt-owned; only its `_kafka`/`_log` twins are tour-created), four dbt views/MVs referenced inside *fetched* sources (`funnel_summary_direct_20s`, `dashboard_funnel_serving_cached`, `dashboard_funnel_enriched`, `mv_iceberg_countries_cache`), the lake table `iceberg_countries`, and two catalogs (`lakekeeper_local`, `databricks_share`); the audit itself needed a correction — registry keys are schema-qualified, so the lookup is prefix-insensitive — and two names were deliberately left untyped (`rw_funnel_summary` renders nowhere, `superset_demo` is a user, not an object). The query-time step nodes (ASOF JOIN, GROUPING SETS) "did nothing" on click because their handler re-rendered the chart's read — which is the modal's *default* view — so identical pixels returned; they now get their own pane ("No DDL — this step runs inside the query itself"), which both responds and teaches. And three second-card surfaces showed "(not in this page's block)" because `readMatch` values double as SQL anchors — each card's entry names the node labels that also appear in the read's SQL — and the twins carried the entry while these cards had none; the fix was one anchor each (`wallet_transactions_log`, `country_scores`, `dim_users`), and a tour-wide drive of every 🧬 on all 15 pages now finds zero dead reads. The recurring meta-lesson holds: the unit of correctness is not the code path but the rendered surface.

**The 4.2.1 upgrade, and the driver bug it dragged in.** A "are we on the latest versions?" sweep (curl against GitHub/Docker Hub/PyPI — WebSearch still broken) found 13 of the pinned components exactly latest, three patch-bumps available, two vendored assets behind (ECharts 6 major, highlight.js 10.7 from 2020), and one unfixed surprise: Redpanda's GitHub release marker *lags* its Docker Hub tags, so "latest release v26.2.2" coexists with v26.3.2 being the current stream. StarRocks 4.2.1 (released three days prior) was taken for its unusually relevant fixes — duplicated/lost JSON documents in streaming loads (the Routine Load path), `avg(DISTINCT)` answered wrongly from a materialized view (the rewrite pages), and vended credentials without a session token rejected (the UC vending path) — and it broke the federation immediately: the setup job failed on `dashboard_funnel_serving`/`hot_funnel_summary` with `5501 Unknown database 'public'`. The diagnosis chain is worth keeping whole. The Dagster step-failure event carried an empty `error_info` — the real error lived only in the LocalComputeLogManager's `.err` file (query the event_logs table for the run id, then read the compute log; the GraphQL `events` shape differs across versions and 400s on guesses). The failing query was pgjdbc's `getSchemas()` — `nspname OPERATOR(pg_catalog.!~) '^pg_temp_'` — which RisingWave cannot execute (`!~` unimplemented, their issue #112) even though it serves `pg_namespace` and the *plain* `!~` operator fine. Bisecting pgjdbc source: 42.7.0 through 42.7.14 emit plain operators, 42.7.15 (the version bundled in the 4.2.1 images) qualifies all 56 of its metadata queries — and SR 4.2.1 *added* the driver-version-sensitive database validation, so the bundled driver now poisons every read. The catalog's pinned Maven URL for 42.7.7 was no escape: its download fails behind the VPN and SR silently falls back to the bundled jar, and `driver_url` alone can't win anyway because `DriverManager` resolves the already-registered bundled class. The fix is vendored and offline-durable: CloudBeaver's `postgresql-42.7.14.jar` found by hunting the local images (the recurring lesson — vendored assets beat re-fetching), bind-mounted twice into the FE (once *shadowing* `/opt/starrocks/fe/lib/postgresql-42.7.15.jar`) and once for FE+CN distribution at `/opt/starrocks/jdbc_drivers/`, with all three catalog DDLs (init ×2, dbt hook) pointing at `file:///opt/starrocks/jdbc_drivers/postgresql-42.7.14.jar` — the `file://` prefix is load-bearing (a bare path fails "Cannot get driver from url"), and the Maven URLs had to be repointed in *both* init catalogs or the next init behind a VPN would have silently re-broken everything. Verified by running 42.7.14's exact metadata SQL against RW before touching anything, then end-to-end: `SHOW DATABASES FROM risingwave` enumerates, the federated read routes through the CN, `dashboard_funnel_serving` built and served 4,009 rows, UC reads intact. Two adjacent truths fell out of the same arc: the SR FE/CN kept their meta in **anonymous volumes** — any container recreate (image bump, compose change) silently wiped StarRocks, which is why the upgrade start rebuilt everything and why the diagnostic recreates kept resetting it (now `starrocks-fe-meta`/`starrocks-cn-storage` named volumes); and RW 3.1.2 has no MySQL wire to escape to (4567 refused, no config for it), SR documents no validation bypass, and a 4.2.0 downgrade was moot — the recreates had already wiped the journals it would have had to read. Dead-end taxonomy: one error message ("Unknown database") was DNS-shaped, protocol-shaped, and permission-shaped in past incidents, and this time it was a *driver version* — always bind the failing SQL text before matching it to a known cause.

**The 4.2 features came free, and the tour took the first one.** The upgrade's side effect: the tour had jumped from 4.1.7 to the 4.2 line without ever picking up 4.2.0's feature set, so the release notes were re-read as a *backlog* and filtered for what this stack can actually teach (Kafka topics we produce, the lake via UC/share, RW federation, the one-page-per-feature pattern). The first pick — **DataSketches Theta sketches** on the approximate-distincts page — completes a story the page already tells: HLL cannot intersect at all (union is its only merge) and bitmap intersects exactly but grows with cardinality; theta is fixed-size AND intersectable, which is what "users who viewed AND bought" needs. Two live confirmations shaped it: `ds_theta_accumulate` is MV-able on 4.2.1 (a probe MV accepted the aggregate), and the intersection function is **`ds_theta_intersect`** — the docs sitemap found it as a *scalar* over two merged sketches after `ds_theta_intersection` failed in every arity ("no matching signature" twice; the -ion name doesn't exist). The shape that works: per-day merged sketches in two MVs (`mv_funnel_theta_viewers_daily`/`mv_funnel_theta_purchasers_daily`, dbt models with the page's 1-minute refresh + sync post-hook), joined per day and intersected at query time against an exact `INTERSECT` ground truth — theta 206 vs exact 208 at review time, the ~1% error band the page already teaches. The increment also caught the reviewer's eye on layout: a chart appended inside the fetch callback lands *below* the SQL details block (charts are created before `sqlDetails` runs, or the DOM order betrays the page pattern).

**ECharts 6 and the chart-polish pass.** The vendored ECharts went 5.6.1 → 6.1.0 (single file, offline still) and the feared breaking changes never landed — because `baseChart()` had already overridden every theme-sensitive default (own palette, `legend: {top: 0}`, text colors, grid, tooltip): side-by-side screenshots of the lineage modal, the bar charts, and the two-chart rewrite page were visually identical. The upgrade's one real catch came from the user's review, not a script: "I don't see the rounded tops" — the mark-craft pass had set `series.borderRadius`, which is a **pie** option; bars carry it under `itemStyle.borderRadius`, and ECharts silently renders the top-level form square *while it still shows in `getOption()`* — the option appearing to apply is the trap. That polish pass itself was the answer to "can the charts be more impressive?", and its design rule was that every flourish had to teach something: rounded ends + gaps + staggered entrance everywhere (one choke point in `mount()`, so per-chart overrides still win); soft area gradients under lines at low alpha; crosshair tooltips on line-only charts; interactive range sliders on every history ≥14 points ("scrub time while the MV refreshes underneath" — the federated page's demo moment); and four annotations that draw the pages' theses — the amber dashed **seam** ("RW's earliest window") with the hot region tinted on the federated page (the server computes the seam live from RW's own MIN(window_start)), the **±2% tolerance corridor** around the exact count on the distincts page (index-pair markArea coordinates — same-category pairs drew full-width bands on single-day axes), the **OFF baseline** on the rewrite cost chart, and the **pinned weight** line on workload groups. Hover state verified headlessly the same way it was questioned: real mouse events produce tooltip + series dimming + lift; the reviewer's "hover shows nothing" screenshot turned out to be the stale pre-fix HTML (square bars were the tell) — hard refresh as the first diagnostic of any "it doesn't work" that headless checks contradict.

**The AI-functions dead end: topology, not configuration.** SR 4.2's `ai_complete` was the most-wanted feature for the AI Risk story — LLM adjudication *inside* the engine — so the feasibility probe dug through three layers before conceding. The functions exist and parse on 4.2.1: `CREATE AI PROVIDER <name> TYPE chat` + `ai_complete(prompt[, provider])` planning fine, but every call returned a silent NULL. The un-silencing chain is worth keeping: the docs' `ai_function_on_error` knob is absent from the 4.2.1 build; a neutral-name `/etc/hosts` entry (FE container) pointing a fake hostname at the gateway revealed the real error — `AI function model endpoint is unavailable or invalid backend [id=10001]` — because **the SSRF guard is two-layered**: the FE rejects endpoint *names* resolving to private IPs at planning, and the CN re-checks the *resolved IP class* at request time (adding the hosts entry to the CN made it NULL again — the BE gate). The hosted LLM gateway sits behind the entra-auth proxy on a private address (10.16.x), so no configuration reaches it: a public 40.4s timeout (unreachable public IP) is the only shape that gets past both gates, and the adapter holding the only token is deliberately loopback-only. What survives: the System One adapter gained an OpenAI-compatible `POST /v1/chat/completions` route (translating to the Anthropic-style gateway call, so SR's `chat` provider type — which speaks the OpenAI protocol — would connect the moment an endpoint is network-reachable), and one inert `systemone` AI provider stays in the engine as the one-DDL path back. Classification: not a bug, not a config gap — a security feature working as designed against exactly this topology.

**The rejection ledger: SR 4.2 keeps what it says no to.** The stream-load page's malformed row used to vanish silently; now it's evidence. Capture needs three things at once — `enable_rejected_record_sync = true` on the CN (persisted in `cn-entrypoint.sh`; the SQL forms `ADMIN SET BACKEND CONFIG`/`SET GLOBAL` don't parse on the 4.2.1 shared-data build, but the CN's HTTP API `POST /api/update_config?enable_rejected_record_sync=true` works and validates keys), a non-zero `max_filter_ratio` on the load (else it fails whole), and `log_rejected_record_num = -1` to keep every rejected row. The action's third load carries one row missing the NOT NULL `label` among four good ones; SR filters exactly that row, the load SUCCEEDS, and `_statistics_.rejected_records` holds the raw record + the reason, queryable like any table (the page renders it as a ledger card). Two live-verified subtleties: the capture syncs **lazily** — a freshly rejected row surfaces seconds later, so the page says the ledger may lag one refresh; and SR *coerces* where it can — a non-numeric `qty` string becomes NULL and LOADS (filtered rows are unrecoverable-shape failures, not value noise). A probe failure taught the negative case: a load whose filter ratio *exceeds* the threshold never commits, so its rejects never reach the ledger — the load must succeed for its rejected rows to be kept.

**The autonomous feature batch: EXPLAIN REFRESH, flexible partial update, and two honest reversals.** With the shortlist one-by-one (theta → AI → rejections done, vector search skipped by request), the remaining picks ran in judgment order. **EXPLAIN REFRESH** (4.2) joined the cached-serving page as a second action: it returns the plan the 13-117s refresh *would* run without running it — and the plan's own tail is the teaching moment (`RefreshMode: PCT`, the partition-change-tracking selection, the `PREDICATES: window_start < …` pushed into the Iceberg scan). Its wire shape bit once: EXPLAIN REFRESH returns the whole plan as ONE row with embedded newlines, so the row-count-based plan-head cap would pass it whole — the action joins rows and renders pre-wrapped. **Flexible partial update** (the 4.2.1 loading flagship) became the stream-load page's fourth load: re-sending ONE existing key with only `qty`, under `partial_update_mode=flexible_row`, which merges supplied columns into the stored row *without reading it first* — price and `loaded_at` keep their first-write values (verified: qty 40, price 160.22 from the original batch). Three live probes shaped it: the mode requires `enable_flexible_partial_update = true` on the FE **and** the CN (both entrypoints now persist it; the FE's flag is runtime-immutable on this build, hence conf-file + restart), JSON loads additionally need `partial_update: true` (the FE error names it after the config exists), and the `columns` header must explicitly list the key columns — a JSON payload without it fails "key column label not in partial update columns". One contract subtlety is the demo's point: the LOAD's label must be fresh (a reused label is rejected as Already Exists — the dedup contract) while the payload's `label` column points at the existing PK row. Two candidates were rejected with mechanisms, not shrugs: **group-level query queues** remain impossible on 4.2 — Query Queue v2 is the default since 4.1 and v2 has no resource-group queueing (the v1 path is inert), and the only working alternative, the *global* `enable_query_queue_load`, would queue the tour's own 1-minute MV refreshes behind demo INSERTs; and the version audit's "highlight.js 10.7 from 2020" was a misread — the vendored file was already 11.11.1, so the re-vendor went 11.11.1 → 11.13.0 (core + the yaml grammar the two reverse-ETL pages load, both re-fetched from the same CDN build, API unchanged). Leftovers were swept: the two probe AI providers dropped (`systemone` remains by design), the probe routine load already gone, probe rows deleted.

**The AI workaround that worked: StarRocks' Python UDF runs the RW contract.** The native `ai_complete` dead end turned out to have an escape hatch one architectural layer down: SR 4.2 has **Python UDFs**, and the SSRF guard gates only the engine's own AI client — user code is trusted exactly like RW's embedded UDFs. So `sql/ai_risk_sr_demo.sql` re-hosts the *identical* adapter contract (`/v1/systemone`, same three typed questions, same schema-valid answers) as `CREATE FUNCTION ai_risk(STRING, STRING) type='Python'`, called per purchase by a `SUBMIT TASK … SCHEDULE EVERY (INTERVAL 1 MINUTE) AS INSERT …` with a LEFT-JOIN anti-join on unseen keys into a PRIMARY KEY verdict table, unpacked by a view into the same three columns the dashboard renders — and the AI Risk tab gained an engine toggle (⚡ RisingWave — streaming / 🪨 StarRocks — task) driving `/api/risk/current?source=sr|rw`; both engines score the same stream and agree (200 scored / 3 flagged each, avg 0.137 vs 0.158). Getting there cost a boot-loop archaeology worth keeping whole: the CN **validates `python_envs` at startup** (`be/src/platform/python/env.cpp`) and exits cleanly when the env lacks **`bin/python3`** — a venv fails differently (the worker sets `PYTHONHOME` to the env, and a venv has no stdlib: `No module named 'encodings'`), so the env must be a full prefix (symlinked `bin/python{,3}`, copied stdlib, pyarrow + grpcio installed into **`dist-packages`** — Ubuntu's `site.py` ignores site-packages in a custom prefix); `enable_udf` is FE-conf-only (runtime-immutable); `CREATE FUNCTION` params must be positional `STRING` (named params end the statement after the signature — a parser quirk that cost a rewrite via the mysql client after pymysql looked blamed); and `SUBMIT TASK` needs `AS` before its body. The clean-exit crash loop itself was found by `docker inspect`'s exitcode=0 plus the `start_failure.cpp` line in cn.INFO — "unsupported python env" — after guessing the checked path from the binary's strings. Throughput: ~8 calls/s across the CN's Python workers (740-row backlog in ~90s; the PENDING runs during the batch were queued ticks merging, not a hang). Two operational truths fell out of the same arc: a CN outage PAUSES all ten Routine Loads and they never self-resume (all resumed by hand — the demo start script now sweeps any PAUSED loads after its readiness gates), and the task queues its PENDING runs through the same outage and catches up after. The durability follow-up shipped the same day: the Python runtime is **baked into a derived CN image** (`starrocks/cn-Dockerfile` → compose builds `sr-cn-py:4.2.1` — the stock cn-ubuntu ships libpython but no interpreter, and the CN validates `python_envs` at startup, so a post-start install could never be trusted) with the entrypoints persisting `enable_udf` (FE) and `python_envs` (CN), each guarded on its own key — the guard lesson generalized after the rejection ledger's piggybacked guard silently never fired on existing containers. Verified the way it will actually be hit: recreating the CN mid-demo — the UDF answered a live adjudication from the fresh container, the verdict table caught up (926 = 926 with the purchases stream), and the task's queued runs merged through the downtime.

**The tour took the story: pages 14–15 retell the UDF and the AI twin (19 views now).** Both placed before the RW section gate because both are SR-native. Page 14 (**Python UDFs**) teaches the mechanism with the builder's scars as content: inline `type='Python'`, one Python worker per pipeline driver over Arrow Flight, and the validator's rules read as a checklist (bin/python3 or the CN exits at startup; venvs die on the stdlib; pyarrow + grpcio in dist-packages) — then names the escape-hatch framing outright: the SSRF guard gates the engine's own AI client, UDFs are trusted user code. Its one action calls the real `ai_risk` with a fixed synthetic state (no writes) and renders the pretty-printed schema-valid verdict beside the round-trip time. Page 15 (**LLM adjudication — the RW pipeline's SR twin**) is the pipeline page: the task, the anti-join, the PK verdict store, the unpacking view, the SR-floor schedule — with live surfaces over the real verdict stream (a band-colored risk histogram, the closed-world team routing, KPI chips, the latest-verdicts table) and an "adjudicate the next purchase now" action that runs the task's own INSERT once, timed (610ms live). Machinery that grew for them: a green **F chip type** wired through all three marker passes (the file stores ⟦ as literal `⟦` escapes — each regex site needed its own escape-form match, and `blurbCard` uses textContent, so the ⟦markers⟧ only ever worked in SQL comments, not blurbs); `/api/ai/verdicts` over the view; two actions; and an error-classifier rule so an adapter outage reads "the System One adapter (:8011) is down" instead of a raw SQL exception. Three live-found bugs shaped the wiring: the server's connection has **no default database**, so the db-scoped function must be called schema-qualified (`sr_local_db.ai_risk(…)` — unqualified calls fail as "No matching function" regardless of signature); `json_object` returns JSON and needs an explicit STRING cast in a bare SELECT (the INSERT path coerces implicitly, which is why the task works uncast); and the lineage chain had to be drawn **linearly** — the first cut fed the task into both the UDF and the verdict table, which dimmed `ai_risk` exactly when the page's point is that it's ON the path. And the page-numbering tax paid itself a third time: the generated tour renumbered itself silently, but the runbook's hardcoded cross-references (16→18 for cached-serving, "15 blocks"→17, "17 views"→19) needed the manual sweep.

**Pages 16–17: the scale finale and the lake-write capstone (21 views).** Two more SR-native pages closed the tour before the gate. **The benchmark catalog** (4.2's built-in `type='benchmark'` catalog — `CREATE EXTERNAL CATALOG sr_benchmark PROPERTIES('type'='benchmark','scale'='1')`, persisted in init_catalog.sh) generates TPC-H/TPC-DS/SSB at query time: the page shows the generated sizes (6,001,215 lineitem rows, zero bytes of storage) and a band-colored revenue chart from the Q1-shape aggregation (0.88s over all six million), with a button running the full nine-aggregate TPC-H Q1 verbatim, timed (928ms live). **StarRocks writes the lake** completed the read-pages' story with the probe finding that matters most: the DML matrix is a v2/v3 pincer — SR 4.2.1 refuses UPDATE/MERGE on Iceberg v3 ("UPDATE is only supported for Iceberg V2 tables") while UC's vending endpoint rejects delete files below v3 ("Iceberg delete files are not supported with format version < 3", surfaced from the UC side with a request_id) — an empty intersection on the Databricks path, where only INSERT works (re-verified on 4.2.1: 4.9s incl. commit, against the November scratch table). Lakekeeper — the local OSS Iceberg REST catalog — accepts v2 delete files, so the page runs the full battery there: SR **created the table itself** through the REST catalog, INSERT 0.61s / UPDATE 0.16s / MERGE 0.16s, final state exact, and the proof is the lake's own commit log — 4.2's new `$snapshots` metadata table, queryable from SQL, showing `append` for the INSERT and `overwrite` for every copy-on-write DML commit. The action MERGEs one upsert + one rotating insert per click (188ms live; rows and snapshot count both move). The page's first render also caught a real tour bug: the use-site chip pass ran once per registry key, and a catalog-named schema prefix (lakekeeper_local, C) colliding with a created table's qualified key (lakekeeper_local.public.x, T) made the short key re-wrap inside the long key's marker — the fix is one position-aware combined pass where the longest matching key wins, which is also strictly more correct for every existing page. And the runbook sweep paid a fourth time (gate 18, cached-serving 20, "19 blocks", "21 views") — the tax is now a named recurring cost with three prior incidents. A review follow-up made the Databricks path a first-class surface on the same page rather than a new one — INSERT-only is not a distinct feature, and a UC page's core action would write into the company schema on every click — so page 17 now renders the UC scratch table's rows read-only (per-card degradation when the VPN is down, never page-wide), carries the catalog matrix as KPI chips, and offers the UC append as a bounded one-row-per-click action the user explicitly drives (epoch-keyed, so repeats never collide; 4.4s live). One operator-facing footnote the first browse surfaced: CloudBeaver caches a connection's catalog list — new catalogs (sr_benchmark today, databricks_share and risingwave before it) don't appear until the connection is refreshed, which reads as 'where is my table?' when the table exists and is queryable. And the teardown/rebuild cycle closed the loop on manual setup: the wipe carried away the hand-applied SR AI objects, so they moved into `starrocks/apply_sr_ai_demo.sh` — an idempotent applier wired into the start script after the setup job (UDF via attempt-and-classify, tables via IF NOT EXISTS/OR REPLACE, the task via the registry guard; the sentinel backfill deliberately excluded — a fresh stack has no backlog and the task scores purchases live from birth). Its first run re-taught a known shell pitfall at cost: `docker exec` without `-i` doesn't forward heredoc stdin, so mysql executed NOTHING and exited 0 — every success message lied until the re-run with `-i` created the objects and the second run's guards reported 'already present' across the board. Verified on a live fresh stack: SR recreated from the derived image, init_catalog re-registered sr_benchmark, the applier brought the AI twin and the lake-write table back, and the only step left to the full start is the task submission, which needs purchases_direct from the setup job that always precedes it.

---

## 14. Alternatives considered and rejected

| Alternative | Why rejected |
|---|---|
| Spark `readChangeFeed` (OSS or Databricks) | A JVM and/or DBUs; the delta-rs reconstruction replaces it byte-for-byte on the row contract |
| delta-rs + vended SAS, catalogManaged sources | Still blocked by `catalogManaged` (delta-rs needs `with_max_catalog_version`; upstream delta-io/delta-rs#4549). **Shipped for plain-Delta sources in 0.2.15** — `storage_credential: vended` (§8.5); the demo keeps its source plain with the setup's drop-at-create lifecycle. Flip `read_engine`/`storage_credential` per sync |
| HMS-shim federation (`delta_federation`) for StarRocks | Retired 2026-12-12: UniForm + `databricks_uc` over UC needs no shim, no self-healing, no static creds. The `hms` container itself was removed entirely 2026-12-20 (§13.8) |
| Direct JDBC into StarRocks for serving (bypassing Kafka) | Rejected in planning: Kafka stays the fan-out point — targets decouple, each keeps its own pace; the sync's contract stays one topic |
| Routing ML predictions through StarRocks | Tried and reverted the same day: "too much operational complexity for the benefit" |
| Exactly-once delivery | Needs transactional coordination across Kafka + targets no target provides; at-least-once + upsert-by-key gives the same effective result for table targets |
| In-place watermark upserts | Append-only + freshest-row-wins: cheap single-statement writes, free history, identical semantics on all four backends |
| A prefetch thread for chunk reads | Measured 187s vs 126s (GIL contention); `flush=False` is the overlap that pays |
| confluent-kafka AvroSerializer | 1.46 ms/msg → 0.009 ms/msg hand-rolled (byte-identical output) |
| Reading the whole unsynced range in one statement | Collected every row up front on wide backlogs; per-chunk statements are change-proportional and bounded |

---

## 15. Failure modes and what the system does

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

## 16. Testing philosophy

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

## 17. Known limits and cliff inventory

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
- The demo UI's charts had converged on one look — nearly every page was the same
  line-or-bars form — so the tour was redrawn as an ECharts showcase with the form
  chosen by what the data IS: the overview's pipeline as a sankey, the federated
  funnel as a themeRiver (the hot/cold seam became KPI chips — markLine is
  cartesian-only and a river has no axis to pin to), ingest-vs-direct as twin
  mirrored bowtie funnels (identical shapes computed two ways ARE the thesis — and a
  funnel renders fully even on a one-day stack, where a line with a single point draws
  nothing), sketch accuracy as effectScatter dots inside a ±2% band plus a THETA-vs-exact
  agreement scatter on the y=x diagonal, upsert as a horizontal stack (current state +
  collapsed-by-upsert = every event), the two mechanisms as coincident radar polygons
  (per-indicator min so negative reversal totals don't clamp), rewrite cost as a
  speed-up gauge, minute-rates as an hour x metric heatmap, ASOF as a step line (the
  staircase IS the semantics, views and risk split onto one axis each), GROUPING SETS
  as a treemap (the rollups already are the tree), the twin totals as polar bars, the
  resource groups as parallel coordinates, the UDF verdict as a gauge with the >=0.5
  flag band on the dial, and the benchmark catalog as log-scale bars plus a nightingale
  rose. The shared mount() pass learned one rule the hard way: cartesian-only styling
  (dataZoom sliders, bar-end labels, area gradients) must stay off non-cartesian
  coordinate systems — a dataZoom with no matching axis renders as an inert frame —
  and sparse histories need forced labelled dots, because an unsymbolled line with a
  single point draws nothing at all.
- The rewrite pages went through four user catches that each became a rule. The card
  title claimed IDENTICAL while today's bars visibly trailed — titles must be computed from
  the same arrays that draw the chart. The tooltip said 'identical' over a 30-row gap because
  a name-contains selector grabbed the history series first, whose null slipped a `!== null`
  guard as undefined, and undefined < undefined is false — compare the today pair explicitly.
  '1.0x slower' was a rounding artifact of a 48-vs-47 ms tie — timing noise needed a neutral
  band ('a wash at this scale'), and a single-shot ~40 ms measurement whipsawed 0.7x-2.4x on
  jitter, so the server moved to best-of-3 (the minimum, the benchmarking convention). And
  the deepest one: at demo scale the rewrite's win simply wasn't visible — dim_users went
  1M -> 100M rows in its dbt model so the raw join scans ~200 ms while the MV serves ~17 ms,
  a stable 11-17x; the scale lives in the model file, so every fresh start rebuilds it, and
  the extra users are never referenced by events so no other page's numbers moved. The chart
  splits history (the coincident line pair) from today (its own marked bar slot), the gauge's
  dial max follows the data, and the tooltip lists only series that have a value at the slot. The measurement method is stated on the page itself — the KPI chips read 'best of 3'
  rather than leaving the claim in code — and the twin-funnel page gained cost chips
  (ingest read vs query-time read, live-timed from the same payload) because the values
  story and the cost story belong side by side.
- Page 9's first chart became the tour's boxplot debut after two rounds of user catches. The
  original overlaid value lines were literally invisible — three engines agreeing within ~0.1%
  stack into one series — so accuracy moved to the only scale where it exists: ERROR vs exact,
  HLL dots wandering inside the ±2% tolerance band. A per-day error scatter then gave way to the
  distribution form (boxplot per engine, day-dots overlaid; two single-item boxplot series lay
  their boxes side by side in the FIRST category band, so one series carries both). The chart
  also surfaced a subtlety worth its own tooltip: bitmap's per-day numbers come from the 1-minute
  MV, so its box collapses onto zero for history while today's dot trails the live events —
  bitmap's 'error' column is really an MV-freshness column, and the tooltip says so. The overlap chart went the same way: the calibration scatter (dots vs a y=x diagonal, machine-float axis labels, three dots crammed in a corner) became per-day THETA-vs-exact rows where a ringed dot means the sketch nailed it and the row's deviation % is the printed verdict — green under 1%, amber over, in the row AND the tooltip. Three honesty rules came out of it: a drawing decision must never be worded as a data claim ('the two coincide' over 412-vs-413 became '421 vs 422.6 — too close to draw separately'); a color idiom borrowed from another page needs its key printed on the page (the ringed-dot glyph got a caption — which then needed reserved grid space to not sit on the axis labels); and a tooltip lists only what the hovered slot holds. The polish round that followed tightened the same chart four more ways, each a small rule: the key's glyphs are drawn as real shapes (a one-color text glyph cannot show an amber core in a teal ring); the tooltip's markers are hand-built to match the chart's marks (a custom series has one color, so both bullets inherited amber); an axis max of data-max x 1.15 (e.g. 511) draws the last splitLine (500) and the axis end as two lines a hair apart — round headroom to a clean step; and the verdict threshold in the tooltip mirrors the one in the rows. One more catch closed the set: the verdict labels sat in a fixed right-edge column, impossible to associate with their rows' dots — the label follows its dot now, clamped before the edge. The meta-rule across all of them: proximity IS the association — a label that isn't next to its mark needs a reason, or it needs to move.
- Page 10's chart went through three forms and settled on the one the data is. The hour-mean heatmap averaged away the derived columns' variation; the two-series candlestick was busier than the data and hid a real bug — candlestick values carry a category-index prefix internally, so a naive destructure read the index as a rate ('open 700.0%'). The final form: two per-minute lines over the raw 60 windows, scaled axis, end labels. Two formatting rules came out of the follow-ups: a chart whose axis speaks percentages must format EVERYTHING that quotes it (tooltip lines, crosshair tags, end labels), and the crosshair tag's formatter param is {value, axisDimension} — the plausible axisDim key doesn't exist, and returning undefined silently falls back to the raw float, which only a live probe of the formatter's actual arguments revealed.
- The ASOF page's two charts each went through an honesty round. The risk chart's second
  series, 'attach points', was an effectScatter plotting the day-avg line's OWN values again —
  decoration with a pulse, and the first user question ('what is attached points?') exposed it:
  a series that carries no data of its own will be caught, because there is nothing to explain.
  The rebuild plots the real thing — the server publishes the country_scores version rows
  alongside the aggregate (GROUP BY ts, risk_score dedupes the six per-country copies; the demo
  republishes hourly), the staircase is drawn step:'end' at that true cadence (the day-avg line
  had flattened 26 real changes into 2 steps), purple dots mark the landings, and each step is
  colored by the level it holds through a hidden visualMap on the y-value — a second read of what
  y already says, not a new variable. Three follow-up rules: an encoding with no printed key is
  invisible to everyone but its author (the legend icon became the ramp itself — a mini
  dark-teal→amber gradient — and the label reads 'color = level held'); a tooltip that uses
  jargon must ground it in the same breath ('score version' became 'risk score 0.1975 — one
  country_scores publication'); and dense date-time ticks gave way to one tinted markArea band
  per day with hour-only ticks below (the tour's existing 'today' slot idiom, reused). The map
  caught the other failure mode of honesty: the seeded risks are nearly identical
  (~0.13-0.18), so a risk choropleth rendered every country the same shade — color moved to
  what actually differs (views), risk reads as each country's 3-line label, and when a linear
  0-max scale then let the 4x leader compress everyone else into one dark teal, the fills went
  rank-stepped (a piecewise visualMap, one ramp step per distinct count — the exact values are
  printed on the labels, so the fill's job is telling the countries apart). Layout lessons that
  stuck: a map legend parked at left:'center' lands ON the geography (the empty Atlantic corner
  is the key's home), and a map bottom-aligned at layoutCenter 55% clips the edge region's
  3-line label — Cyprus cleared the card at 48%.
- The grouping-sets treemap rounded out the honesty set with two layout-grade catches. A leaf
  label that doesn't fit its tile doesn't just look broken — it LIES: the full date clipped to
  its first pixels read as a value ("2026-1…" showing as "20" next to real counts), so tiles
  too small for the short "Dec 26" form drop the label entirely (treemap area is proportional
  to value, so a value threshold tracks the pixels; the tooltip carries the tile). And the
  5-color country palette silently cycled on the 6th country — Cyprus repeated Romania's amber
  while two more countries landed on near-identical teals — a categorical palette must have one
  hue per series, never cycled. User preference settled the formats: "Dec 26" on tiles, "26 Dec
  2026" in tooltips, ISO in the data and the table. Flags next to country codes came free: the
  emoji are computed from the ISO-2 code itself (regional-indicator codepoints, no lookup
  table) and macOS renders them in canvas text, so treemap bands, tooltip paths and the asof
  map's labels all carry them.
- The workload-groups page accumulated its own set of rules, one per user catch. A single
  parallel series with per-DATA lineStyle colored every non-pinned group the same gray and
  keyed nothing — one series PER group gives each line a legend key, and the hue list rides the
  option-level color palette so the lines and the legend icons are driven by one source and
  cannot drift apart. A legend that clears the middle axis's name at one viewport height sits
  right on it at a shorter window — pixel clearances don't survive responsiveness; the legend
  became a solid chip (background + border, the tooltip's own recipe) and is readable over
  whatever it lands on. The data lines painted straight over the tick numbers whose values they
  share (cpu 100/80 are exactly where two groups live) — each tick number rides a knockout chip,
  a background in the card's own darkness with a same-color border that erases the line around
  the text. 'min since update' was ungrounded jargon for the snapshot row's age; the axis reads
  'snapshot age (min)' and the tooltip carries the purpose of every group ('what are the other
  groups used for?' — only rg_superset_demo has a classifier; default_mv_wg is the engine's
  throttled refresh slice, default_wg the catch-all). And the timezone lesson: the cluster
  stores UTC-naive DATETIMEs, and printing one bare read as a wrong local clock even when the
  minutes-ago arithmetic was right — tooltips now render the viewer's locale FIRST (the browser
  knows the zone) with the stored UTC frame in parentheses. The live SHOW RESOURCE GROUPS ALL
  table dropped the nine columns the demo never sets (big-query quarantine limits at 0,
  exclusive CPU null) for the five that carry the story — a column of nulls and zeroes is not
  honesty, it is noise the reader pays for.
- The Python-UDF page got reframed as what it always demoed: user code AND in-engine AI
  ('user code (and AI) inside the engine') — the probe's verdict IS a model answer, and page 15
  builds the pipeline on it. Its verdict chart then went through the deepest honesty round of
  the tour: the single gauge depicted ONE field of a ten-field response, so the card became one
  panel per question, each in the form its data is — probability as a gauge (band = the >=0.5
  flag), categorical choice as a donut (choice exploded amber, hole names it), ordered score as
  bars over the question's NAMED levels (routine (0) / today (1) / immediate (2) — the score is
  a position on that scale, not a probability). Four rules fell out of the live responses. LLM
  outputs are sloppy: the level probabilities don't sum to 1 (80+60+20 seen live), so
  percent-of-total labels lie — show the model's own numbers; and scores are fractional (0.5),
  so highlight the ARGMAX bucket, never bucket === score, and a tie (0.4/0.4) must light BOTH.
  Label placement has no universal win: outside labels collided with the neighboring panel and
  caption, inside labels overflowed onto the dark card at narrow widths — the values moved into
  the legend ('payments · 30%'), the hole kept the choice (painted z-above the slices, centered
  on the PIE — left:"center" centers on the chart, and a left-percent anchors the text's LEFT
  edge), and a sublabel grounds the bare word ('the model's choice'). Confidence and the level
  distribution are two separate model outputs — a bare 'confidence 0.5' under a 60% bar read as
  the same number twice, so the caption splits: the score with the level it sits at/between
  ('0.5 (between routine and today)'), then 'confidence in that score: 0.5'. And two small
  ones: '647 ms' beside 'high_risk' read as a second risk score — say 'ms round trip'; and one
  legend cannot key two encodings — the urgency bars dropped the team's teal for neutral gray,
  leaving amber to mean 'the salient answer' in both panels.
- The demo UI's charts got their impressive-moment round (2026-12-27), and it started with a
  rejection that set the terms: two Visualize-skill 3D lessons (a rewrite-mechanism deep-dive
  and a seven-station tour, both through the full evidence pipeline) were built and then
  deleted — 'complicated to navigate and not clear what's going on'. The lesson the user's own
  demo UI already knew: one page per feature with plain explanations beats guided machinery.
  What survived into :4003 is the ONE place 3D is semantically honest — the e-commerce funnel
  IS a shape: a three.js particle funnel hero on the overview (events pour through a tube whose
  radii narrow by the REAL conversion, stage rings pulse when rows land, chips carry the actual
  counts with percentages), reusing the already-vendored three.module.js rather than adding a
  second copy, drag-orbit + scroll-zoom like the 3D reverse-ETL page, one static frame under
  prefers-reduced-motion. Data arrives over SSE (/api/stream): one server thread snapshots the
  stage totals at most every 2s regardless of subscriber count (no listeners = no queries; slow
  tabs drop ticks), every open tab gets the same frame, and the header LIVE dot shows stream
  state. The stream feeds ONLY the hero — the feature pages keep the no-auto-refresh rule
  (2026-12-20). Two mount lessons: a MutationObserver only sees changes AFTER it starts (the
  overview usually renders before the module — check once immediately), and while SR is down
  the stream pushes honest error frames while the hero holds its last numbers.
- The setup job's dim_users failure (2026-12-27) was a two-layer memory lesson about the same
  100M-row single-statement INSERT the rewrite-join story needs. Layer one: the CN's load
  budget — default 30% of mem_limit (~1.2GB soft on a 4GB container) — killed the load in ~5s
  ('memory limit exceeded ... load_process_max_memory_hard_limit_ratio'); fixed with
  load_process_max_memory_limit_percent = 45 as a guarded append in cn-entrypoint.sh (the
  file's own pattern, durable across recreates) — and the dead ends matter: ADMIN SET BACKEND
  CONFIG is a syntax error on SR 4.2.1 and the BE HTTP show_config/update_config routes 404;
  information_schema.be_configs is the readable truth. Layer two: the retry then failed with
  'Memory of process exceed limit. Used: 4611874280, Limit: 4348654387' — the QUERY pipeline
  materializing 100M rows needs ~4.6GB, more than the CN's 5GB cgroup allowed its process
  limit (4.35GB). The compose deploy limit went 5G → 7G (MemLimit now 5.67GB) and the same
  single statement passed untouched — the statement's cost is the demo's story, so the fix had
  to widen the envelope, not shrink the workload. Diagnostic chain that worked: the dbt error
  names the model, docker logs dagster-webserver | grep STEP_FAILURE names the SQL, SHOW
  COMPUTE NODES carries the FE's view of MemLimit, be_configs the live config.
- The live hero's first day produced four honesty catches in a row (2026-12-27), each one a
  user screenshot. The KPI auto-update appended instead of replaced — a repaint that doesn't
  clear stacks one strip per poll, and four rows of slowly-growing counts read as four
  different metrics. The hero counted funnel_summary_direct's windowed-DISTINCT users while
  the KPI strip counted raw rows, AND the two were sampled seconds apart (hero on the 2s SSE
  tick, KPIs on a 15s poll) while the producer wrote ~10 rows/s — windowed-distinct is always
  ≤ raw, so 395-vs-389 with the hero ON TOP was the timing lie, not a semantic one. The fix is
  agreement by construction, not by explanation: the hero counts the same raw rows the KPI
  strip counts (page_views_direct / cart_events_direct / purchases_direct), and the KPI strip
  rides the SAME SSE snapshot as the hero — one query moment feeds both, the 15s poll demoted
  to stream-down fallback. A wrong label then beat the bug: the explanatory note called
  funnel_summary_direct 'RisingWave funnel windows' when it is an RW-FREE SR view over the
  direct-Kafka tables (the model's own header says so) — the user spent a round chasing an RW
  dependency that did not exist, and the overview is in fact SR-only end to end (SR up =
  everything works). The wallet pair's gap moves BOTH ways and the note had told only one
  direction: wallet_transactions is PRIMARY KEY current state (RisingWave's sink upserts into
  it, re-sent keys collapse, tombstones delete — pages 2 and 5; with RW down it stalls) while
  wallet_transactions_direct_kafka is the DUPLICATE log that keeps every event, so PK-below-log
  after a delete demo and PK-stalled-while-log-grows with RW down are both the design talking.
  The meta-lesson: when two numbers on one screen can be read as agreeing, they must agree —
  by construction where possible, by a true caption always, because a caption that explains
  the wrong relationship costs a round of trust.
- The badge round (2026-12-27) turned the demo UI into a categorized, value-tagged shelf —
  and its real lesson is that a UI debate about pixels was a debate about CLAIMS. The user
  asked for category badges ('Cost Reduction', 'Performance', 'AI Integration') and got a
  nine-category taxonomy where the interesting decisions were the EXCLUSIONS: the RisingWave
  gate gets no badge (a divider is not a capability), cached-serving gets no freshness claim
  (it is deliberately stale — that is its lesson), and the ASOF page's hourly score versions
  earn nothing between Realtime and nothing. The 0-DBU badge started scoped to the four
  features that touch Databricks data, then the user reframed it: 'all our reports read
  Databricks tables (which costs DBUs) — if we introduce SR don't we avoid that?' — so the
  badge widened to every feature (every SR-served report replaces a warehouse read), while
  the tooltip keeps the mechanism for the four pages with a real lake interaction: UC's
  Iceberg REST with vended credentials is control-plane + storage reads, never compute.
  Freshness got the same honesty treatment — Realtime only where the path is streaming-fed,
  Near-realtime for minute-cadence tasks and MVs, silence elsewhere. The header alignment
  took six rounds and ended with the USER's structural sketch winning over every nudge:
  two columns — the two-line title block (title, pills, sub under it) and a centered widget
  column — plus a middle column that spaces the badge group from the docs button. Two CSS
  traps cost real rounds: the `hidden` attribute loses to any explicit `display` (a pill and
  a link each rendered through their own display rule after being hidden — the fix is one
  `[hidden]{display:none}` per offending class), and `visibility:hidden` preserves layout
  space, which is why an invisible 'Open in Superset' link was shoving the live buttons
  around. And the economics question that started it — 'when we read Databricks through SR
  do we burn DBUs?' — is answered by the catalog's own type: iceberg/rest, never JDBC-to-
  warehouse; SHOW CREATE CATALOG is the ground truth, read it before theorizing about billing.
- The live-tick round (2026-12-27) turned the feature pages from static snapshots into live
  views without breaking their no-polling contract. The SSE stream already fed the hero, so
  the payload grew per-page slices (badges.pages) derived from the engine's own objects —
  per-type PK/log counts, the UNIQUE/AGGREGATE twins, rollup rows, the verdict stream — and
  each page registers a small tick handler that repaints its chart from the snapshot and
  removes itself when its DOM does. The pulse came with it: pulseBars flashes the marks whose
  values moved (fresh-green border and shadow, 700ms revert), and it ended up on EVERY form —
  bars, polar bars, treemap country blocks, histogram bands, donut slices — because the user
  audited page by page and asked "I don't see a pulse" until they all agreed. The tick tables
  followed the same agreement logic: a chart ticking next to a frozen table is a lie in
  progress, so pages 3, 6, 12 and 15 repaint their tables from the same snapshot under a
  "— live" title, and page 6's payload grew event_count/last_event_time so its table could
  tick without a second query. Two silent killers cost the debugging rounds: mount()'s
  few-points auto-labeler stamps full-precision numbers onto any bar series left unlabeled
  (the ghost was in the framework, not the config), and the CDP probes kept "proving" tables
  broken because innerText returns CSS-uppercased text — the tables were ticking all along.
- The numbers round (2026-12-27) was four chart forms each refusing labels until the right
  form was found. The polar UNIQUE-vs-AGGREGATE chart ate three rounds: full-precision labels
  collided with radial ticks, tip labels rendered rotated along the radius, and Chrome's
  heuristic cache made each fix LOOK unfixed — the honest end state is compact numbers inside
  one series, radial ticks off, and the twin table carrying both twins' exact values. The
  radar was the deep one: with a negative indicator minimum, the reversal vertex lands at the
  chart's geometric CENTER, so its label reads as "on the 0" no matter how it is styled — the
  user caught it twice — and the fix was never styling but FORM: first values folded into the
  spoke names at the rim, then the radar replaced outright by diverging horizontal bars where
  the reversal extends LEFT of a visible zero line and both twins label their bars with the
  identical number, making the page's point (rewrite and ingest maintenance agree) literal.
  The histogram's band colors turned out to have been gray forever — per-band colors passed
  as an ARRAY are silently ignored by ECharts; only a color function renders. Money columns
  got one rule at the tableCard layer (name-based: amount/total/price → 2 decimals with
  separators, probabilities excluded) so every table in the app rounds the same way, and the
  treemap's zoom breadcrumb — which drew "RO › 2026-12-27" INSIDE a block and read as a stray
  date — went off. The meta-lesson: when a number is hard to place, the chart form IS the
  bug; no label styling survives a geometry that puts the value in the wrong place, and a
  color that "should work" but doesn't render deserves a screenshot before a theory.
- The self-heal round (2026-12-27) was two cold-start races wearing the same coat. The 5018:
  a Routine Load created early in an SR-only cold start failed with "we only support 0*16
  tasks" because the FE computes schedulable slots at CREATE time and the just-starting CN
  contributes none — while seven existing loads kept running, because slots are only checked
  on creation. The fix is a bounded retry on that one errno in the shared _ensure_routine_load
  helper (5 attempts, 12s apart), with FROM_FAILURE re-execution as the cure for steps that
  already failed. The second race was an ASSUMPTION: the SR-only start skipped the System One
  adapter on the stale belief that "the AI Risk UDF lives in RisingWave" — but the SR twin's
  10-second SUBMIT TASK calls the same adapter, so the verdict table sat empty with the
  producer running. Lesson: a skip-log line is a hypothesis about what a component needs;
  verify it against the component that breaks, not the one that starts.
- The dbt round (2026-12-27) added the missing page: the integration that built everything
  else. The manifest.json is the ground truth — 22 models joined with live SR state, where
  "not built (RW-dependent?)" is the honest row for the closure an SR-only start cannot
  rebuild. The lineage modal got the real DAG (one node per model, ids = model names, edges
  from depends_on) so the modal's own DDL lookup finds each model's SQL file — the payload
  ASSIGNS the lineage at fetch time because the modal reads the registry at open time. The
  badge wanted to be first and orange and called "DBT Integration", and the docs link wanted
  to stop looking like a badge — which exposed the best bug of the round: a leftover
  half-open span from an earlier edit silently swallowed the docs link, and the browser's
  recovery styled its SIBLINGS. When a restyle "doesn't apply", check the DOM's structure
  before the CSS — a broken element upstream wears the blame of everything downstream.
- The Zen round (2026-12-27) is the reminder that not every bug is in the page: external
  docs links kept opening as a floating panel over the tour through THREE page-side fixes
  (target=_blank, window.open, a Settings toggle) — the culprit was Zen's Glance, rendering
  external links as previews on top of the current tab. The engine toggle got the real logos
  and learned that asset names lie (the colored StarRocks logo was the file called
  dark_logo.svg; the one called starrocks-logo.svg was white-only), and the AI Risk tab now
  greets with the engine that always works — StarRocks first, RisingWave second — because
  the default tab should be the one that survives the start mode you just used.
- The canary round (2026-12-27) turned the scariest demo path into a demo asset. The resume
  demo hung for 1h35m on CREATE MATERIALIZED VIEW purchase_risk — the post-resume streaming-
  plane freeze, whose shape is now known (wire answers, new streaming jobs never complete)
  but whose root lives in RW's recovery internals. The cure is the full 5-container bounce;
  the prevention is the setup script hard-capping each creation attempt at 180s and bouncing
  RW ITSELF between attempts, so the audience sees a longer pause instead of a silent hang.
  The same run exposed the producer bug: the end-of-script "already running?" checks tested a
  snapshot taken BEFORE the producers were paused, so after every pause neither producer
  restarted (the wallet twin only came back by accident). Both fixes are the same principle
  stated twice: state captured at script start is a hypothesis about the end — check live at
  the point of action. And the demo closed the loop with a watcher on the risk API: pause →
  red "RisingWave is down right now" banner → resume → 200 verdicts backfilled live. The
  resume path went from the thing that could ruin the demo to a three-act resilience story.
- The badge-polish round (2026-12-27) taught the same lesson twice with different props. The
  docs link "looked like a badge" through a CSS restyle that didn't apply — the real bug was
  an orphan half-open span from an earlier edit silently wrapping the link, and the browser's
  recovery styled its SIBLINGS: when a fix doesn't take, inspect the DOM's structure before
  blaming the CSS. StarRocks' docs reorganization 404'd the dbt page's link — audit EVERY
  doc URL, not just the one reported (17 of 18 were fine). And the docs link kept opening as
  a floating panel over the tour through three page-side fixes before the culprit was named:
  Zen's Glance, rendering external links as previews — the third environment (page, server,
  browser) always deserves a turn as suspect. The round also made the degradation honest at
  the API layer: risk/current now says rw_down=true, and the banner states "RisingWave is
  down right now" in red with an icon — a health statement instead of a generic requirement.
- The contract-chart round (2026-12-27) turned page 4's exactly-once story into a picture and
  spent its budget on language. The chart groups each action's THREE loads server-side — the
  clean batch's landed rows, the malformed twin's good rows, and the row SR kept-rejected —
  because the first client-side grouping let same-second loads split a pair into two groups;
  GROUP BY the base label in SQL so the tie cannot happen. The round's real work was naming:
  raw labels like sr_demo_ui_17983720843831-rej became "Load 11a — clean" / "Load 11b — has
  a broken row" (assigned at fetch time so chart and table agree — the review catch was "I
  can't see Load 11 in the table"), "malformed" became "a row without a label" after "What
  is a malformed?", and the action was renamed "Stream load two batches" with a 4-step
  numbered explanation, one step per line. Colors were re-specified THREE times before
  landing as semantics: clean=teal, good rows=amber, rejected=red — a color is a claim about
  meaning, not a decoration. Two quiet bugs: painting the chart with ALREADY-fmt-converted
  local times double-shifted it +2h past the table (convert once, at the edge), and the
  newest-first sort shipped inverted (oldest first). "Where can I see the POSTs?" grew the
  receipts: each receipt now expands to its exact POST — labels, headers, body, with the
  malformed one annotated "← the row WITHOUT a label is the one SR will keep-reject" and a
  colored JSON highlighter. The newest rejection row highlights red in the ledger. And the
  question asked twice ("Why does it take time for the rejection?") moved onto the page:
  a "Why the wait?" note above the ledger explains the lazy sync — good rows land instantly,
  the rejected row is buffered and flushed in the background, and SR never pays a table-write
  on the load's fast path. The round's meta-lesson: a question a demo audience asks twice is
  a missing feature in the page, and demo labels must name a thing by its role in the story,
  not its wire format.
- The bridge round (2026-12-27) turned three days of "can anyone read pure Delta" archaeology
  into demo page 15. The wall: UC's REST door is Iceberg-shaped, so a pure-Delta table
  (columnMapping, identityColumns, catalogManaged) is invisible to SR — and SR's JDBC layer
  whitelists databases, so DuckDB's own JDBC driver LOADS but every query dies "not support
  yet": being on the classpath is not speaking the house dialect. The bridge is ONE host DuckDB
  process wearing two hats — Delta Sharing client (the OSS client SR and Trino both lack) and
  Postgres-wire server (duckflight) — with SR reaching it through the vendored pgjdbc, the exact
  combination the RisingWave catalog already proves. The trick that skipped TLS: Docker
  Desktop's host.docker.internal dials the host's LOOPBACK, which is exactly duckflight's
  plaintext rule. Views over delta_share_read() re-execute per query, so SR always reads the
  share's LATEST version; the share's own listing drives view creation (de_dev__<table> — a
  name must carry its identity into every surface it appears in: SR catalogs, CloudBeaver
  trees, lineage graphs), and typewidening tables skip only their own bind, staying readable
  on their Iceberg face. The SR-hot twin went into the startup applier — a page-payload seed
  is a fallback, not a lifecycle. And the wall held exactly where it should: Delta Sharing is
  a READ protocol with no commit path, so the write side stays on UC; the bridge's value is
  being the live read the write paths can never be.
- The collision round (2026-12-27) was two memory hogs introduced by a scheduler. On a cold
  start, dim_users' 100M-row insert and the rollup MV's sync refresh started 0.2s apart under
  dbt's threads, and together they blew the CN's process limit (6.128 vs 6.088GB) — the only
  failed model of 20, and a RACE, meaning a retry would have passed and hidden it. The tell
  was the dbt.log timestamps: before calling a memory failure transient noise, read when each
  node actually ran. The fix is a dbt resource-ordering edge — "-- depends_on:" exists for
  exactly this — serializing the heavy backfill after the heavy load for ~25s of cold-start
  cost. The same session's VPN gap added the network twin: the opensharing endpoint is NOT
  VPN-immune the way the main Databricks endpoints are — a gap flips its egress to a
  non-ACLed IP and share reads deny; when a share read fails, check the VPN state before
  blaming the token. And the classified-error messages now carry the raw exception tail,
  because a message that paraphrases the cause can paraphrase it wrong — the page said
  "token may be stale" while the ACL was denying the IP. The round's epilogue asked whether
  Power BI (and MotherDuck) change the picture, and the answer sharpened the page: Power BI's
  first-party sharing connector rides the SAME wire — zero DBUs, the syncs' bill proves it —
  but IMPORT mode plus a no-pushdown endpoint makes "incremental" refresh incremental in name
  only, and at billions of rows raw fact-grain import dies on model ceilings and hours-long
  whole-table re-pulls. That is not a Power BI gap; NO BI tool queries the fact grain — they
  read summaries, which is precisely what SR's serving layer produces. The page now teaches
  the boundary of its own trick: the bridge is the live-read door for StarRocks, Power BI is
  the supported BI door, and BOTH consume aggregates — never serve the fact grain out of the
  lake; serve the rollup.
- The tour round (2026-12-28) reorganized 22 flat pages into 7 chapters after
  the user asked to sort "by value" — and defining value took four attempts:
  time saved, then capability expansion, then realtime enablement, then the
  final four-factor rubric (development time saved, performance gains,
  realtime-ingestion enablement, AI enablement). The lesson: a ranking is
  only as good as the factor definition underneath it, and the user will
  keep sharpening the definition until it names what they actually weigh.
  Chapters put Realtime ingestion first and AI last ("I think ai should be
  last"), each page wears a chapter eyebrow ABOVE its title (a heading, not
  a badge), and a single CHAPTERS declaration is the tour's source of truth.
  The round's new page is the Kafka ingestion health panel, and its bugs were
  all vocabulary: SHOW ROUTINE LOAD unqualified dies "No database selected"
  (qualify FROM sr_local_db), SR 4.2 renamed the columns (OffsetLag, not
  Lag; DbName, not DatabaseName — project by header name and degrade), and
  Progress/Lag arrive as JSON to format server-side. The UI engineering
  catches compound into a small doctrine: tableCard APPENDS a card per call,
  so a polling page must drop the last tick's card or stale tables stack and
  the top one reads old (the chart ran ahead of the table it sits above —
  user catch); document.hidden pauses the poll by convention, so a CDP-driven
  headless verifier sees nothing until bringToFront; mount() re-inits
  ECharts, repaints go through setOption; a pulse glows only the values that
  CHANGED since the last paint (glow everything and it is noise; the poll
  uses ?force=1 so a tick never serves the TTL cache). Per-topic colors are
  assigned by NAME, never by rank — a topic that overtakes another must not
  steal its color — the legend swatch needs the series-level color (per-dot
  colors don't feed it), a 10% background wash read as gray for the darker
  hues so the topic NAME wears the full color instead ("table colors are
  washed out"), and offset labels cross the next gridline as values climb,
  so each number rides an opaque chip. Lineage for the page merged the two
  existing bases into the full topic→load→target graph, and readMatch had to
  name the LOADS: topics appear in no SQL statement, so the read pane sat
  empty — a read surface must point at something the SQL block actually
  says. And the runbook's renumbering left three stale page references
  behind; a table renumber is a diff that must be audited against its own
  cross-references.
- The self-audit round (2026-12-28) turned the demo's own UI against itself.
  Page 2 compared two objects but defined only one — the twin's CREATE VIEW
  went in verified against the live SHOW CREATE VIEW (document what runs,
  not what the model file intends). Seven lineage surface keys had drifted
  from their card titles, so seven pages' 🧬 opened a graph with no focus, an
  empty read pane and a floating read node — the 🧬 button closes over the
  CREATION-TIME title (cardHeader's closure), which made the rewrite pages'
  data-rewritten headers permanently unmatchable; the checker is now a
  static audit of every surfaces/readMatch key against real card titles.
  The twin-funnels graph's two read feeds converged into one corridor ("the
  two sources are not clear") — fixed with per-entry readLabels, opposite
  bows pinned to the origin node (index parity would flip when edges
  change), and a post-layout align that snaps a sink onto the read node's
  column, width-independent. Then the page's own claim broke live:
  "identical numbers" showed 3,082 vs 3,086 — two minutes later 3,136 vs
  3,134, the drift had FLIPPED direction. The cause is structural: the two
  sides are fed by two independent consumers of the same topic, and a
  snapshot catches their offset gap; a live probe proved SR 4.2.1 rejects
  mapping kafka_offset into a Routine Load, so stream-position alignment is
  unavailable. The page got an honest caveat instead of a fake claim, and
  the design question it forces is the next round's work: identical numbers
  at all times require reading the same stream through ONE consumer —
  comparing two live consumers compares offsets, not data.
- The realtime round (2026-12-28) answered that design question with the
  engine, not a one-minute compromise: three day-grain SYNC ROLLUP MVs
  (mv_funnel_{viewers,carters,purchasers}_daily_sync) over the raw tables —
  single-table indexes the engine maintains in the raw load's OWN
  transaction (one consumer, zero lag, no REFRESH). The mechanics fought
  back: sync MVs are not standalone-queryable ("Unknown table" — they are
  an index inside the base table, reachable only through rewrite),
  COUNT(*) is rejected in the aggregate (COUNT(col)), SHOW ALTER TABLE
  ROLLUP history lies across rebuilds (DESC <base> ALL is the honest
  existence check, now a Dagster setup asset). Identity by construction
  put BOTH chart sides in ONE statement: the aggregate side's
  date_trunc('day', …) matches the rollup's GROUP BY so rewrite serves the
  MV cells, the recompute side's DATE(…) is a different shape the rollup
  cannot serve — a true raw scan; one statement, one snapshot. The measure
  had to align too: the serving view's per-window DISTINCT is not the
  event count (carters 1246-vs-1244 live), so the direct side counts raw
  events. The last drift source was the demo itself: the SSE tick kept
  pushing totals from the old two-statement reads, so the page announced
  identity while its live feed disagreed — the feed now reads the same
  aligned SQL, and animation:false stopped the fade that made screenshots
  look stale. Verified across 8 spaced polls + 12 SSE samples with one
  documented blip (a load batch committing between the statement's two
  scans, ~1 in 14 payloads, self-heals). The description then went through
  its own review loop: name the chart's real sides (the AGGREGATE KEY
  table is the multi-writer exhibit, funnel_summary_direct the timed
  recompute read — not the chart), cut the forensic numbers ("the point of
  the description is to illustrate the feature"), say WHY the sides
  differ (same work, paid at ingest vs per query) and WHAT in the SQL
  decides the path (the day expression's shape — the only lever, since a
  sync rollup answers only through its base table). The lesson generalizes:
  identical twins need one consumer AND one snapshot AND one measure —
  and the engine's cheapest guarantee is the one you don't have to refresh.
- The lazy-table round (2026-12-28) caught the error classifier lying —
  honestly. The stream-load page's tables are created by its ACTION (CREATE
  IF NOT EXISTS on first click), not by the setup pass, so a fresh page's
  contract query raised "unknown table"; the global classifier saw it,
  probed RisingWave, found it down, and blamed the RW-dependent setup pass
  — on a page whose data is pure StarRocks. The classifier's logic was
  fine; the invariant its caller broke is that only UNRECOVERABLE states
  may escape a builder. Recoverable ones ("no data yet") must be answered
  by the builder itself — the _demo_table_rows pattern, applied one builder
  later than it should have been. The fix rippled twice more: the
  hint→click→chart path needed a container restore (the error path wipes
  the chart div's height, so the remount drew a 0-height chart — a
  wipe-and-return must be paired with a restore on the way back in), and
  the tables' row washes turned out to be gated on the last click's batch
  ("I don't see colors in the tables" after any reload) — colors now follow
  the row's own label, matching the chart's series: clean = teal, the
  broken-row batch's good rows = amber, the ledger's kept-rejections = red.
  Verified with RW down: invite before the click, receipts and the full
  three-bar contract chart after it, the red bar lighting up when the
  ledger's lazy sync landed. The lesson: an error message is a UI contract
  with the same weight as the data — and a demo table that exists only
  after its button is pressed needs its empty state designed, not
  classified.
- The credential-claim round (2026-12-28) was one question with a lesson
  bigger than its diff: "is it safe with no DB credentials in the client?"
  The stream-load blurb's "no DB credentials" read as "no authentication" —
  and a reader who assumes that is right to push. The claim's truth: the
  client holds no database IDENTITY (no driver, no SQL session), but HTTP
  Basic still rides every request, and the safety story is the blast
  radius — a stream load can only land rows into the table named in its
  path (no SELECT, no JOIN, no DROP, no arbitrary SQL), which a SQL-session
  client could do. The blurb now answers its own objection: credentials
  exist (Basic, not a database identity), surface = one table, and the
  posture line (production: load-only user over TLS; demo: root over the
  internal Docker network, so plaintext never leaves it). The lesson: a
  "no X" security claim must name the layer authentication moved TO, or
  the reader fills the gap with "none" — negative claims need their
  positive counterpart stated.
- The zero-refresh round (2026-12-28) put the sync-rollup mechanism's WHY
  on page 6, where the claim lived without its proof. "Zero lag, zero
  refresh" is structural, not a performance trick: there are no two copies
  to reconcile. The MV is an index inside the base table, and every insert
  applies its aggregate delta (SUM += value, COUNT += 1, MAX = max) in the
  load's own transaction — the raw row and the aggregate advance on ONE
  timeline, atomically. An async MV must re-run a query to discover what
  changed (that is what a REFRESH is); a rollup never re-discovers
  anything — each arriving row hands the engine its own update: O(row)
  during ingest instead of O(history) after the fact. The recurring shape
  of these rounds: a claim the page makes must survive the reader's "why?"
  — the same requirement that put the day-expression mechanism on page 2
  and the credential story on page 3. Descriptions illustrate features;
  mechanisms justify claims; a page that states a property without its
  cause is an assertion, not a demo.
- The one-consumer-theorem round (2026-12-28) applied page 2's invariant
  to its sibling page. Page 6's chart compared the sync MV against the
  AGGREGATE KEY twin — two ingest-maintained mechanisms fed by two
  independent Routine Load consumers — so every snapshot caught their
  offset gap: a rolling few-seconds drift that flips direction and never
  settles while the producer runs (four probes, four different
  footprints). The construction that removes it ports cleanly: the chart
  now reads ONE consumer two ways in ONE statement — the bare
  SUM(amount) per type that the rollup serves (EXPLAIN: rollup:
  mv_wallet_type_rollup, and the scan output IS the pre-aggregated
  column sum(mv_sum_amount)) vs SUM(amount + 0), a different aggregate
  input the rollup cannot serve (EXPLAIN: rollup:
  wallet_transactions_log) — identical by construction, the zero-lag
  claim proven live instead of asserted under an asterisk. The design
  principle that chose it: a FEATURE page demonstrates the feature, not
  an ingestion artifact — the offset-gap lesson belongs to the Kafka
  page, where the lag column tells it. And the concept-vs-construction
  distinction answered "isn't this page 2?": the CONSTRUCTION (one
  consumer, one snapshot, one measure) is the demo family's shared
  invariant — the only drift-free shape — while the FEATURES differ
  (page 2: the AGGREGATE KEY table model; page 6: the MV object, its
  rewrite transparency, its COUNT(*) and Unknown-table gotchas). The
  lineage was rebuilt with the redesign: the MV node is the surface, the
  read never names it (rewrite swaps in at plan time — a readNote now
  says so, mirroring the rewrite pages), the twin's branch renders
  dimmed, and a stale surface key that matched no card ("Base-table
  aggregate — served by the sync MV") left with the old chart. A twin
  kept for its merge-rules lesson does not need a live chart; a drift
  kept for honesty does not belong on the page whose claim it contradicts.
- The file-drops round (2026-12-29) gave the demo its third ingestion
  leg — batch files from object storage, the leg every real producer
  eventually needs (nightly exports, partner drops, backfills). One
  click runs BOTH trigger models StarRocks offers: the PULL (a labeled
  Broker Load the engine executes — job lifecycle in
  information_schema.loads, exactly-once per label) and the WATCH (a
  Pipe polling s3 inbox/ every 5s, loading each NEW file with per-file
  exactly-once tracking). The page's hard-won grammar, all probed
  live: FILES() takes EVERY parameter as "key"="value" pairs including
  the path itself; LOAD LABEL on 4.2.1 rejects FORMAT AS CSV and SKIP
  HEADER (CSV is the default and files must be headerless — a header
  row lands as data); INTO TABLE takes the UNQUALIFIED name; CREATE
  PIPE validates the path AT CREATION (the pattern must match ≥1
  existing file, so the first upload happens before the pipe exists).
  The pipeline's sharpest edge: the pipe dedups by file PATH — a
  re-uploaded same-name file is skipped even with new content, even
  after the table was truncated (its ledger already counts that key);
  the demo action dodges it with epoch-suffixed names, and the page
  teaches the rule ("new data needs a new file name"). A labeled load
  registration was once silently lost under load (the job never
  appeared in the ledger; resubmitting was NOT rejected) — the action
  now resubmits once on silence, safe because the label contract makes
  identical resubmissions idempotent ("Label Already Exists").
  The two-times design came from the user's "loaded_at is behind"
  catch: the column held the CSV's own stamp while the user expected
  the landing time. The honest fix is BOTH columns — event_time (what
  the file SAYS happened) and loaded_at (the engine's landing stamp,
  filled by DEFAULT now() for any column the load doesn't map on the
  pull path, by the pipe's SELECT *, now() on the watch path; a
  broker-load column transform was probed and is rejected on this
  build). A stale file now SHOWS its latency instead of hiding it.
  Two more user catches fixed the read paths: "latest landed rows"
  sorted by event_time so a just-landed file with old stamps sat past
  the LIMIT (the card promises the LANDING order — sort by loaded_at),
  and the jobs panel filtered to the pull labels so a manual upload's
  pipe arrival was invisible (the ledger holds BOTH models' rows —
  BROKER labels and pipe-file_drops_pipe-task-* INSERTs — now
  interleaved newest-first and labeled pull ·/arrival ·). The
  malformed-data story was probed live rather than assumed: an
  unparseable VALUE in a NULLABLE column lands as NULL (the row
  survives; filtered_rows stays 0; max_filter_ratio never engages);
  rows are FILTERED only when a NOT NULL column receives NULL — then
  max_filter_ratio 0 fails the whole load, and a tolerance lets the
  good rows land with the rejects kept in _statistics_.rejected_records
  (the Stream Load page's ledger); an EMPTY CSV field is an empty
  string, not NULL. Lazy-table honesty held throughout: the contract
  chart answers its own absence with an invite, never the global
  classifier (which would blame RW for a StarRocks-only page).
- The inverted-index round (2026-12-29) probed before building and
  found the feature under a different name: on 4.2.1 the DDL keyword is
  GIN, not INVERTED INDEX (the index-type grammar: {GIN, VECTOR, BITMAP,
  NGRAMBF}), and its sharpest edges ARE the demo: the index must be
  declared in the CREATE DDL — the post-hoc CREATE INDEX "succeeds" but
  is never served and no BUILD INDEX exists, so text search cannot be
  retrofitted (dim_users' 100M rows stay unindexed; recreating a
  load-bearing table for a demo index was rejected); the parser IS the
  feature — a bare USING GIN stores parser="none" and MATCH_ANY
  'error' answers 0 with NO error on rows containing 'error' (wrong
  parser = silently wrong answers, the quietest failure class in the
  demo); MATCH without GIN fails loudly ("Match can only used as a
  pushdown predicate on column with GIN", BE:10001) — and because
  EXPLAIN never names the index reader on this build, the proof is
  behavioral: the same predicate that errors on a no-index twin works
  on the indexed table. The page (2M funnel URLs seeded by ONE
  server-side INSERT…SELECT over dim_users' row stream) runs the same
  predicate three ways — LIKE scan ~110-190ms vs MATCH_ANY ~11-40ms
  vs MATCH_ALL ~6-30ms — and teaches the scaling rule (at 40-char
  paths the gap was 18-vs-12ms: rows × text length is the multiplier;
  short enums don't need GIN). The category-badge call: Performance,
  not Data Modeling — the badge is the feature's main BENEFIT (the
  10×), the DDL story is the mechanism; the chapter stays "The table
  models" because categories and chapters are deliberately independent
  (ingest-aggregates already wore Performance inside the Ingestion
  chapter). The colocate-join probe that preceded it killed feature #2
  cleanly: the COLOCATE WITH keyword is absent from this build's
  grammar entirely (while the FE config shows internal lake-scheduler
  colocate machinery — users just can't create groups), exactly what
  the probe-first step is for.
- The JSON round (2026-12-29) filled the SQL toolbox's last gap: the
  COLUMN type every load in the demo rides but no page taught. The
  probe found the extraction family is a matrix, not one operator —
  attrs->'type' returns the JSON-ENCODED value ('"cart"', quotes
  included; the quoting trap: WHERE attrs->'type' = 'cart' matches
  NOTHING), CAST and get_json_string return text, and the ->>' text
  arrow is REJECTED on this build. The three nothings (JSON null, a
  missing key, SQL NULL) all read NULL through every extractor — and
  the by-type aggregate keeps the honest edge: view/cart events carry
  a JSON-null amount so their SUM is NULL, not 0, not hidden. The
  build itself argued for json_object(): hand-concatenating envelope
  strings through three escaping layers (python heredoc → python
  string → SQL string) broke three times before the escape-free
  constructor replaced the surgery — the SQL block got simpler too.
  The bloom-filter probe that preceded it killed the shortlist's
  other half cleanly: on this stack the columnar scan + warm datacache
  is so fast at demo scale that the rowset-skipping win is
  noise-dominated (2M rows: 18.3 vs 12.4ms; wider tables at 5M went
  NEGATIVE — 22.7 vs 14.2ms, the BF's own probe cost exceeds the
  scan it saves) — the page would have needed the "trust me at
  production scale" asterisk the demo's honesty bar rejects. Probes
  killed it in minutes; the classic equality bloom filter is also a
  table PROPERTY on this build (bloom_filter_columns), not an index
  object, and NGRAMBF serves LIKE instead.
- The RBAC round (2026-12-29) closed the original shortlist: one role
  (SELECT on payload_log only), one user, and the bench connecting AS
  that user with denials kept verbatim — StarRocks names the exact
  missing privilege in every denial ("you need (at least one of) the
  SELECT privilege(s) on TABLE wallet_transactions"), so the engine
  teaches its own model. The probe bought three structural lessons the
  pitch didn't have: granted ≠ ACTIVE (after GRANT role TO USER the
  session shows 'Current role(s): NONE. Inactivated role(s): [...]'
  until SET ROLE); the wall has TWO layers (connecting WITH a database
  fires the db-level ANY check at connect time — the bench connects to
  no database, activates the role, qualifies table names); and
  privileges are per-ACTION (SELECT-only denies INSERT on the same
  table). The action's password is generated server-side and never
  echoed, and CREATE USER IF NOT EXISTS silently keeps an existing
  user's password — the ensure verifies the login and recreates when a
  stack reset orphaned the user. GRANT USE ON DATABASE is rejected on
  this build ('GRANT USE' isn't in the grammar); the connect-time
  database check stands as observed, not solved.
- The window-functions round (2026-12-29) taught the SQL surface the
  demo used on every page but never explained: gaps-and-islands
  sessionization over 120k seeded clickstream events (5,000 users,
  bursts of 20-59s gaps plus ~4h pauses, seeded by one server-side
  INSERT…SELECT). The probe's sharpest finding shaped the page before
  it existed: StarRocks REJECTS nesting analytic expressions — LAG
  inside SUM(…OVER) errors with 'Nesting of analytic expressions is
  not allowed' — so the two-step CTE (gaps in w, the running
  gap-flip SUM in s) is not a style choice but the only legal shape;
  the page reproduces the error verbatim and teaches the canonical
  pattern the engine enforces. The data got its own honesty pass: the
  blurb first said "bimodal (5 and 20)" and the live histogram said
  four bands (4/5/13/20 — the seed jitter widened it), so the text
  was corrected to the data, not the other way around.

- Query profile page (22): EXPLAIN ANALYZE runs two curated queries (funnel join, sessionization) per payload and the page parses the text profile — Summary time breakdown (Scan/Network/Schedule), ranked "Top Most Time-consuming Nodes" leaderboard, per-operator blocks with ESTIMATED vs ACTUAL rows; the est-actual gap is the optimizer-accuracy lesson (HASH_JOIN est 441,754 vs actual 27 live); ANSI codes stripped server-side (SR 4.2.1 shared-data).

- DuckDB bridge: vended mode BUILT then RETIRED then REBALANCED (2026-12-30, one day): with DATABRICKS_READ_CATALOG=databricks_uc it read the schema via pyiceberg over UC's vended credentials, materializing heartbeated snapshots into the bridge DB (19/21 tables) — built because the share endpoint's recipient IP ACL blocked the perimeter egress. Retired at the user's call ("I don't want to materialize locally any tables"): zero-copy share-only — every view a per-query delta_share_read(), the heartbeat retrying the share LISTING when startup found the endpoint blocked. Then rebalanced twice on the user's follow-ups ("can it materialize just the tables needed for page 24?" → an explicit DUCKBRIDGE_MATERIALIZE allowlist; then "but do we need the bridge to read this table?" → no: the table has an Iceberg face) and SETTLED: page 24's live join runs SR-NATIVELY (databricks_uc.sr_poc_vented_test2.reverse_etl_avro_source over vended credentials — always-on, no bridge), and the bridge is OPT-IN — the start script launches it only when .env sets DATABRICKS_READ_CATALOG=databricks_share, then pure zero-copy (DUCKBRIDGE_MATERIALIZE=none; the allowlist machinery stays for manual use, default none). The architecture story: SR reads the Iceberg-faced tables natively via its own databricks_uc catalog (never the bridge); the bridge's unique cargo is the pure-Delta class only. Same-day probes worth keeping: UC VENDS for pure-Delta tables (POST /api/2.1/unity-catalog/temporary-table-credentials with the table_id — user-delegation SAS, no Iceberg face needed), and DuckDB's delta extension reads them straight from ADLS with that SAS via `CREATE SECRET (TYPE AZURE, CONNECTION_STRING 'AccountName=…;SharedAccessSignature=…')` + `delta_scan('<abfss url verbatim>')` — both extensions install from the DEFAULT repo (community 404s; azure is core, delta is duckdb/duckdb-delta) on the bridge's own 2.0.1 — but the delta KERNEL refuses catalog-managed tables ("reading it directly from storage would skip commits") and reverse_etl_delta_source was stamped catalogManaged at creation (bisect: refused from version 0), so on this workspace that path has no cargo; the diagnosis lesson stands: only the real delta-sharing client's error is authoritative (hand-rolled API paths return misleading ENDPOINT_NOT_FOUND). DuckDB lessons: session-registered views are invisible to the served schema (materialize into main), fetchone() leaves a result open (drain with fetchall), and the community iceberg extension has no 2.0.1 build — hence pyiceberg.

- SR-native serving completed (2026-12-30): the checkpoint MV's hot tail reads funnel_summary_direct instead of hot_funnel_summary (the RW JDBC view) — the last RisingWave thread in the live-vs-cached chain. The MV, its serving view and the setup now build on a cold SR-only stack (removed from the SR-only job's exclusion list), verified live with RW stopped: 5,140 windows served and the MANUAL refresh completes. The history writer itself predates this: the RW Iceberg sink was retired 2026-11-15 for a 1-minute SR SUBMIT TASK (watermark + NOT EXISTS, append-only). Page 25 graduated from the RW gate to the lake chapter.

- The incremental checkpoint (2026-12-30): the serving view's history branch now reads `funnel_serving_checkpoint`, an SR-local PRIMARY KEY table ((window_start, country) — key columns FIRST in schema order, SR's rule) that a 1-minute SUBMIT TASK keeps current from funnel_summary_direct with the same MAX-watermark + 3-minute cutoff the lake's watermark task uses — the PK is the dedup (idempotent upserts), each tick reads only windows newer than the table's edge, and Databricks is never read. A fresh checkpoint seeds itself from the MV's stored copy (one NOT EXISTS pass — the cheapest full-history pass there is); the macro (dbt_starrocks/macros/create_checkpoint_task.sql) runs on-run-end beside the watermark hook. The async MV stays as the manual alternative behind the page's refresh button (13-117s full re-read); the two edges are chips 1-2 on page 25, and live they agree to the minute with the lake's edge (same source, same cutoff). Verification lesson: a tick that inserts nothing is not a stalled task — at tick N only windows older than N-3min qualify, so the edge advances with a built-in 3-minute lag; check `information_schema.task_runs` (STATE/ERROR_MESSAGE — the tasks view lacks those columns on 4.2.1) before suspecting failure. The kinship worth naming: this is the reverse-ETL pattern collapsed into one engine — MAX-watermark cursor, PK-idempotent upserts, finalized-only cutoff — the same skeleton the stack runs in three placements (the Databricks→SR syncs, the SR→lake watermark task, and this view→table checkpoint); only the boundary and the cursor's home change.

- Vector/ANN page (28, 2026-12-30): the shelf's #1 item built after a live
  probe on 4.2.1 shared-data. The recipe that works: an ARRAY<FLOAT> column
  declared NOT NULL (the index refuses nullable, verbatim), CREATE INDEX …
  USING VECTOR ("index_type"="hnsw", "dim"="n", "metric_type"=
  "cosine_similarity" | "l2_distance" | "inner_product") — the analyzer
  demands the properties in turns, each error naming the next — and the
  index builds ASYNC as a schema-change job (shadow tablets, ~30s at demo
  scale; poll SHOW ALTER TABLE COLUMN for FINISHED; the ANN path switches on
  only then). Exact search is ORDER BY cosine_similarity/l2_distance LIMIT k
  (brute force, no index needed); the ANN path is approx_cosine_similarity
  (+ approx_l2_distance, approx_inner_product) with the ann_params session
  hint (JSON, efsearch = graph-search candidate list; CREATE-time knobs:
  efconstruction, m, quantizer flat/sq4/sq8/pq; refine: enable_vector_index_refine,
  k_factor, pq_refine_factor). The probe's sharpest catch: the approx call
  MUST sit in the select list — an order-by-only shape silently plans
  VECTORINDEX: OFF and brute-forces anyway (RewriteToVectorPlanRule matches
  the order-by slot against the scan's projection); EXPLAIN's scan node
  prints VECTORINDEX: ON/OFF as the truth marker. The page: 40 deterministic
  synthetic casino games in 4 genre clusters (first two dims = the genre's
  quadrant, so the scatter's map shows the corners — the first seed put
  three clusters in one corner of the plot dims and the map collapsed),
  one rotating query game per click, exact vs ANN side by side with
  agreement count and both round-trip times (6/6 agreement live, ~40-60ms
  both paths). Honestly labeled synthetic — the page teaches the search
  mechanics, not embedding quality. Also probed same day: DICTIONARY tables
  work on 4.2.1 with sharp edges (source table resolved against the CURRENT
  database unqualified; consumer statements want the UNQUALIFIED dictionary
  name; value columns INT/BIGINT/VARCHAR/DATE only — no DOUBLE/DECIMAL);
  row/column-level security is a dead end on 4.2.1 (no row-policy DDL in
  the grammar, CREATE ROW POLICY → parse error, confirmed live); ANALYZE
  works but auto-analyze already covers the demo tables at startup.

- Dictionary page (9, 2026-12-30): the second autonomous build. A
  DICTIONARY is an engine-built key→value cache over a table's columns,
  consumed as a scalar function — dictionary_get('dict_support', 'GR') →
  {"team":"payments-eu","sla_hours":4} — no join, no base-table read. The
  probe nailed four structural walls worth teaching: ① CREATE DICTIONARY
  resolves its USING table against the CONNECTION's current database and
  passes a qualified name through LITERALLY ("does not exist") — the
  server's _query grew a db= parameter for this; ② the consumers
  (dictionary_get/REFRESH/DROP) want the UNQUALIFIED name — only
  CREATE/SHOW accept db.name; ③ value columns are INT/BIGINT/VARCHAR/DATE/
  DATETIME/BOOLEAN only — DOUBLE/FLOAT/DECIMAL rejected, so the demo's
  DECIMAL money can NOT ride a dictionary (the page says so); ④ the value
  cache loads ASYNC (REFRESHING → FINISHED, kicked by REFRESH DICTIONARY;
  a lookup before FINISHED fails 'no cache for dictionary'). The sharpest
  edge, rendered verbatim on the page: an unknown key is a hard ERROR
  ('key not found in dictionary cache: BE:10001'), and the LEFT-JOIN NULL
  is OPT-IN — dictionary_get(dict, key, true) returns NULL instead. The
  page's demo: a support-routing lookup (country → team + SLA) seeded
  idempotently, one rotating country per click shown three ways
  (dictionary_get vs the JOIN — a timing wash at 6 rows, stated honestly —
  plus the error/NULL contrast).
- Bitmap/bloomfilter: probed to a NO-GO (2026-12-30), recorded so it isn't
  re-proposed: both index types work on 4.2.1 (inline INDEX ... USING
  BITMAP; PROPERTIES "bloom_filter_columns"), but a 2M-row twins bench
  shows no visible win — bitmap count 12→9ms (then 6→5ms), bloom point
  lookup a wash even with a SCRAMBLED distribution that defeats the zone
  map (the first bench's monotonic seed was pruned by min/max alone — the
  scramble is the honest test). The wins live at 100M+ scale the demo
  can't seed in reasonable time; a page teaching an invisible win would
  break the demo's honesty standard (the GIN page's 10× is real). Same
  class as the query-queue rejection: mechanism over shrug.

- SR demo cold start (2027-01-01): the setup job's 86s was 94% two
  blocking SYNC-refresh post-hooks. Measured from the dbt log inside the
  dagster-webserver container (per-model durations parsed from
  NodeStart/NodeFinished pairs): starrocks_unified_dbt_assets = 81.9s of
  the 86s job — mv_funnel_daily_country_rollup 64.3s + mv_iceberg_countries_
  cache 12.8s (both carried post_hook="REFRESH … WITH SYNC MODE", forcing a
  SECOND full INSERT OVERWRITE over external Iceberg — SR's MV task
  machinery prices one pass at 20-46s regardless of resources — while their
  ASYNC schedules (1min / 20s) populate the MV right after CREATE anyway),
  dim_users 11.6s (100M generate_series — cheap), everything else
  sub-second. Fix: both post-hooks removed + dbt_starrocks/profiles.yml
  threads 2 → 6, dbt parse in the container + Dagster restart (the
  documented cycle), manifest confirmed post_hook-free. Verified on the
  next real cold start: the dbt step 81.9s → 18.4s (4.5×), the rollup
  64.3s → 0.7s, the countries cache 12.8s → 1.4s; dim_users (12.8s) is now
  the critical path. The cost moved, not vanished: the rollup's first
  1-minute tick populates it after the job reports success, so page 20's
  ON series starts empty for that first minute — rendered as the intended
  drift. Probe-first skip note: an ordinary 📊 re-click SKIPS the job
  (objects exist), so the gain only shows on a 6_down + start.

- RBAC cold-start self-heal (2027-01-01): the first cold start after the
  probe-first skip broke the RBAC bench both ways — the action AND the
  page's 15s poll failed 'cannot find table payload_log' (the cold start
  wipes payload_log; it was only created by page 10's seed action, while
  the RBAC ensure's GRANT needed it to exist). Fix: the shared
  _rbac_ensure now creates payload_log (empty, same DDL as page 10's
  seed) BEFORE the GRANT — both paths self-heal, page 10 still owns the
  data (100k envelopes), and the bench demonstrates allow/deny on the
  empty table (COUNT = 0). Regression test pins the ordering (CREATE
  TABLE before GRANT). Discovered because the cold-start work made cold
  starts routine again — the probe-first skip had been masking
  action-created objects for a while.
