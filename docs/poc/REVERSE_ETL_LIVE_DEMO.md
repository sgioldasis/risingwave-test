# Reverse-ETL live demo: Databricks -> Kafka -> Postgres and RisingWave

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

## What the audience sees

```
Databricks table (Change Data Feed)
   -> Dagster asset or Databricks notebook: reads the changes since the last watermark
   -> Kafka topic reverse_etl_avro_topic (Debezium-style before/after/op messages, Avro)
        -> Debezium JDBC sink (Kafka Connect) -> Postgres table reverse_etl_avro_target
        -> RisingWave table reverse_etl_avro_target (FORMAT DEBEZIUM ENCODE AVRO)
   schemas: shared staging Apicurio registry (reverse_etl_avro_topic-key / -value)
```

## The components

Names are for the `avro` sync. Every name is `reverse_etl_<label>_<role>`, so for `cdf` or `orders` replace `avro`.
The demo also has a `delta` sync whose source table is a **catalogManaged Delta table without UniForm** —
the shape of the project's real tables (Change Data Feed + column mapping, no Iceberg face). All five syncs
read over Infra's open **Delta Sharing share** (`read_engine: delta_sharing`, library 0.2.26): the official
`delta-sharing` client serves current versions, metadata and CDF from the share endpoint with `use_delta_format=True`,
so a sync costs **zero DBUs**, presents no storage identity, runs no warehouse compute, and works on catalogManaged
sources natively (UC tracks versions server-side) — the setup asset therefore keeps UC's automatic `catalogManaged`
stamp instead of dropping it. The trade-off visible in StarRocks: the share's tables reach SR through the share's
own Iceberg face via the `databricks_share` external catalog (18 of the share's 20 tables expose one); the delta
source (catalogManaged, plain Delta underneath) is among the tables *without* an Iceberg face, so SR serves the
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

### Validated runtime images (2026-12-14)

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
only at the old Hadoop config path bypasses the shim.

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

### Diagram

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

### Batch-accurate live animation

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

### Interactive launch latency and restart behavior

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

### Databricks (DEV workspace, `de_dev.sr_poc_vented_test2`)

| Object | What it is |
|---|---|
| `reverse_etl_avro_source` | The Databricks table you change in the demo. It is also a UniForm table, so Iceberg readers can query it (see section 6). Change Data Feed is on, and `id` is the key everywhere downstream (the demo retired its surrogate `rid` identity column on 2026-12-12). |
| `reverse_etl_avro_state` | The watermark table — one UC Iceberg table per sync (`state_backend: iceberg`, explicitly selected by every demo sync). Append-only watermark rows, freshest row wins, with the last table version already synced; the next run reads from the version after it. PyIceberg reads and writes it over short-lived vended credentials, so the sync presents no direct storage identity. Setup creates and unlocks the table with warehouse statements; the steady-state watermark path needs no warehouse. The reusable library's fallback remains `delta`, not the demo's selection. |
| Notebook `reverse_etl_cdf_to_kafka` | The sync as a PySpark notebook, one notebook for every label (the `label` and `encoding` widgets choose the sync and the format). |
| Databricks job `reverse_etl_notebook_sync` | Runs that notebook, with `label` and `encoding` as job parameters. It runs on the author's cluster and exists only in the DEV workspace. |

### Dagster (http://localhost:3000)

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

### Kafka, registry and Connect

| Object | What it is |
|---|---|
| Topic `reverse_etl_avro_topic` | On Kaizen's staging Kafka cluster. Each message is one change: the key is `{id}`, the value has `before`, `after`, `op` (`c`, `u` or `d`) and `source`, in Avro. |
| Apicurio registry | The shared staging registry (anonymous read and write, used by other teams). Holds the schemas `reverse_etl_avro_topic-key` and `reverse_etl_avro_topic-value`, through its Confluent-compatible API (`/apis/ccompat/v7`), in the default group. Messages carry only a schema id; readers look the schema up. Every sync run registers both schemas again; an identical schema returns the existing version, so a version is added only when the schema changes. One wrinkle the sync handles for you: re-registering a schema that matches an OLDER version (the demo's second add → rename → drop → add cycle) does not make it the latest — the registry returns the old version's id and RisingWave then rejects the new column. The sync verifies the built schema IS the latest (deciding from the register's returned id — the registry's latest-version read lags its writes for a few seconds) and, when it deduped to an older version, soft-deletes the versions after it and registers again, so the version list can shrink by those retired numbers. |
| Container `kafka-connect` | Kafka Connect with the Debezium JDBC sink plugin and the Confluent Avro converter, running locally. Its own bookkeeping topics are on the local Redpanda. |
| Connector `reverse_etl_avro_sink` | Reads the topic (consumer group `connect-reverse_etl_avro_sink`) and upserts or deletes rows in Postgres, one task. Created by the `reverse_etl_avro_jdbc_sink` asset. |

### Targets (local)

| Object | What it is |
|---|---|
| Postgres, table `reverse_etl_avro_target` | On the host Postgres (database `postgres`). Created by the sink on the first message; the sink also adds new columns. |
| RisingWave, table `reverse_etl_avro_target` | Reads the topic itself, with `FORMAT DEBEZIUM ENCODE AVRO`. The timestamp arrives as text in `updated_at`, and a generated `updated_at_ts` column is the real `timestamptz`. New columns are added by the sync asset before the messages that carry them. |

### Where the code is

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

### Which run does what

| You want to | Run |
|---|---|
| Sync a change from Databricks | `reverse_etl_avro_to_kafka` (or the notebook through `reverse_etl_notebook_sync_job`; use one trigger per change, they share a watermark) |
| Build everything from scratch | `reverse_etl_avro_setup_job` |
| Throw everything away | `reverse_etl_avro_rebuild_job` — one run: teardown, rebuild, seeds delivered |
| Tear down without rebuilding | the `reverse_etl_avro_reset_all` asset |
| Check the sink is alive | `reverse_etl_avro_sink_health_job` (or wait for the schedule) |

## Before you start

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

## 1. Start clean (skip the first time)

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

## 2. Setup

Run **`reverse_etl_avro_setup_job`**. It validates or creates the Databricks source and watermark tables (Change
Data Feed on, UniForm Iceberg reads on, keyed on `id`), the topic, the RisingWave table and the Debezium sink,
resets the source to two final rows, force-snapshots them, and waits until both targets contain them. Run rebuild
instead when downstream history or old topic contents must be discarded.

Show:
- The registry has the schema: `curl -s http://staging-schema-registry.kaizengaming.net/apis/ccompat/v7/subjects/reverse_etl_avro_topic-value/versions`
  returns `[1]`.
- Both targets contain the two final rows: `select * from reverse_etl_avro_target;` in `pg` and in `rw`.

## 3. Sync behavior

Setup/rebuild has already delivered the first snapshot. After a later Databricks change, run
**`reverse_etl_avro_sync_job`** (or materialize **`reverse_etl_avro_to_kafka`**) for an incremental sync.

How it reads the changes depends on the sync's configured engine. All five syncs now use
`read_engine: delta_sharing`: `kaizen_dagster_reverse_etl.core.sharing_reader` serves current versions,
row fields and CDF from Infra's open share through the official `delta-sharing` client (CDF requested in
delta format, which columnMapping sources require) — no Spark, no warehouse, no storage identity, zero DBU.
(The superseded engines remain in the library: `databricks_sql` ran `table_changes()` over Statement
Execution at ~2–5s warehouse per sync; `delta_rss` + vended credentials read Delta logs directly but cannot
read catalogManaged tables.) Before any data read, a no-op check compares the source's current version with
the watermark and ends when they are equal — and a watermark *ahead* of the source (a dropped-and-recreated
table) fails loudly instead of silently skipping changes. Every demo sync stores that watermark in its own
UC Iceberg state table, read and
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

## 4. Change data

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

## 5. Add a column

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

## 5b. Drop a column (propagated)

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
a UniForm feature, it is simply what lets Delta accept `DROP COLUMN` (the catalogManaged no-UniForm `delta`
source included).
One caveat for hand-testing: the Postgres sink caches the table schema in
memory, so if you drop a column in Postgres *manually* while the source still sends it, the task fails
unrecoverably and needs `POST /connectors/<sink>/tasks/0/restart` — the automated path avoids this because
events stop carrying the field before the sync drops the column. Add and drop in the *same* unsynced window is
fine on the page's syncs too — the zero-DBU reconstruction diffs each commit version's snapshots, so schema
changes inside the window never break the read (the chunking is by version count, not by schema change; the
optional Databricks notebook path does differ there — sync between changes on it).

## 5c. Rename a column (propagated, data-preserving)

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

## 5d. Bulk-load rows (every sync with source_columns)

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

## 6. Run the sync from Databricks (optional)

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

### Read the same table from outside Databricks (optional)

The avro, cdf, orders and company sources are UniForm tables: Delta with Iceberg metadata generated
next to it, so StarRocks reads them through Unity Catalog's Iceberg REST — no copy and no pipeline.
StarRocks already has that catalog (`databricks_uc`), so in a SQL client on StarRocks:

```sql
SELECT * FROM databricks_uc.sr_poc_vented_test2.reverse_etl_avro_source;
```

The delta source is **catalogManaged Delta without UniForm** (the real tables' shape), so it has no Iceberg
face and does not appear in `databricks_uc`; StarRocks instead serves the delta *target* through Routine
Load. The other four sources read from the share's Iceberg face through the `databricks_share` external
catalog (PyIceberg-compatible REST endpoint, warehouse = the share name) as well as through `databricks_uc`:

```sql
SELECT * FROM databricks_share.sr_poc_external.reverse_etl_avro_source;
```

The separate watermark tables are UC Iceberg for all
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
  The four UniForm sources need the creation-time UniForm properties; the delta source (catalogManaged, no
  UniForm) is intentionally excluded from this read path — the share's Iceberg face covers it for tables that
  expose one, which the delta source does not.
- Not tested yet: a long run of syncs on a UniForm table. A short run (inserts, an update, a delete) was verified.

## 7. Show the sink health check (optional, about 5 minutes)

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

## 8. Clean up

Materialize the **`reverse_etl_avro_reset_all`** asset. It also removes the two registry subjects, so nothing is
left in the shared staging registry. (The `reverse_etl_avro_rebuild_job` does the same teardown and then
rebuilds, if you want the demo back immediately.)

## Talking points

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

## Showing microseconds

A DB client may display `updated_at_ts` as `2026-10-05 10:09:16.675 +0300`. The stored value has microseconds (the
`updated_at` string next to it shows `...16.675967Z`); the client is formatting to milliseconds.
- Quick check: `select updated_at_ts::text from reverse_etl_avro_target;`.
- DBeaver: Settings (`⌘,` on a Mac) -> Editors -> Data Editor -> Data Formats, then tick "Use native date/time
  format" or set the Timestamp pattern to `yyyy-MM-dd HH:mm:ss.ffffff`; re-run the query.
- `psql` shows the full value. The `+0300` is just the session time zone.

## Editing the Databricks source in CloudBeaver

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

## If something goes wrong

- **Is the sink alive?** Each sink asset has a `sink_healthy` check (Checks tab of `reverse_etl_avro_jdbc_sink`),
  run every 5 minutes; it fails if the connector or a task is not RUNNING (section 7 shows it and how to recover).
- **Sink connector FAILED:** `docker exec kafka-connect curl -s localhost:8083/connectors/reverse_etl_avro_sink/status`
  shows the cause. Two failures were seen: a schema registered in the wrong string form (`The given schema does
  not match any schema under the subject ...`), fixed in the code, where a reset plus setup recovers; and a
  transient DNS error (`No resolvable bootstrap urls`), fixed by `POST /connectors/<name>/tasks/0/restart` on Connect.
- **A Dagster run fails at the Databricks step:** check the VPN and the credentials in `.env`.
- **A column did not arrive in RisingWave:** it only fills a column from messages read after the column exists;
  run the sync asset again after the column is added, and see section 10.1 of the sink doc.
