# StarRocks demo feature UI (:4003)

A guided tour of every feature the StarRocks demo showcases — one page per
feature, each with its own live charts, a plain-language explanation, the SQL
behind it, and a link to the Superset dashboard that first presented it.

    http://localhost:4003

Started automatically by `./bin/3_run_starrocks_superset_demo.sh`; standalone
via `./bin/4_run_starrocks_ui.sh` (port-guarded + detached: re-running never
restarts a live UI). `bin/6_down.sh` stops it. Log: `/tmp/starrocks_demo_ui.log`.

Navigate with ⌂ (home), the ◀ ▶ buttons or the **←/→ arrow keys** (both wrap
around); each feature's header links its 📖 StarRocks docs page. Pages do not
auto-refresh — data updates on navigation or via the ↻ button, which forces a
refetch (the header shows whether a payload came from the server's TTL cache).
The overview's state strips are the exception: the health dots re-poll quietly
every 15s while the overview is open, and so do its KPI counters (2026-12-27 —
a state strip going stale under a live hero reads as broken); feature pages
keep the no-auto-refresh rule.

## The overview hero (live)

The overview opens with a three.js particle funnel: events pour through a tube
whose radii narrow by the real conversion (page → cart → purchase), stage rings
pulse when rows land, and the chips carry the actual counts with conversion
percentages — raw rows of the direct-Kafka tables (`page_views_direct`,
`cart_events_direct`, `purchases_direct`), the SAME numbers the KPI strip
below shows, delivered in the same SSE snapshot so the two can never disagree
(user catches 2026-12-27: windowed-distinct vs raw rows read at different
moments looked like a bug). Everything the hero and the KPI strip read is
StarRocks-only: SR up = the overview works, RisingWave not required. Drag to
orbit, scroll to zoom;

## Category and value badges

Every feature carries three badges — on its overview card and in the header:

- **Category** (one per feature, its main benefit): Ingestion (01, 03, 05),
  SQL (06, 08, 09, 10, 11), Data Modeling (12, 13, 15, 16, 17), Operations
  (21, 22, 23), Lakehouse (24, 26), Federation (25, 31), AI Integration
  (27, 28, 29) — with a second badge where a page is also category
  material: 02, 04, 07, 14 (Performance), 26 (Cost Reduction). The RW gate
  (30) is a divider, not a capability — no badge.
- **Databricks 0-DBU** (only where it applies): every SR-served report replaces a
  Databricks-warehouse read. The five features that actually touch Databricks
  data (20, 24, 25, 26, 31) do it via UC's Iceberg REST catalog with vended
  credentials — metadata + storage reads only, no warehouse or cluster, so
  the badge's tooltip spells the mechanism out.
- **Freshness** (only where the data path earns it): Realtime (01, 02, 03,
  04, 07, 08, 11, 15, 26) = streaming ingest served seconds after landing
  (26's live tail via the direct branch; its MV branch is manual on
  purpose);
  Near-realtime (05, 13, 15, 18, 20, 27, 28) = minute-cadence SUBMIT TASK /
  async MV refresh — and 05's pipe, which lands a batch file queryable
  within ~5s of its arrival without a continuous stream. No claim on 07 (hourly score versions), 10 (the seeded
  payload log — a bench, not a flow), 11 (the seeded session log — a
  bench, not a flow), 09, 14, 17, 21, 22, 23, 29 (live probes, no flow), 25, 26, 31. The badge's absence is as honest as its presence.
`prefers-reduced-motion` renders one static frame.

The data arrives over **SSE** (`/api/stream`): one server thread snapshots the
stage totals at most every 2s (never per tab — no listeners means no queries)
and every open tab gets the same frame; the header's **LIVE** dot shows the
stream state (green = connected, gray = falling back to polling). The stream
feeds only the hero — the feature pages keep their no-auto-refresh behaviour
(2026-12-20) and their ↻ buttons. While StarRocks is down the stream pushes
honest error frames and the hero keeps its last numbers.

**Live ticks (2026-12-27):** the stream also carries per-page payloads (under
`badges.pages`, derived from the engine's own objects), and five feature pages
register a tick handler that repaints from it — twin funnels on *Upsert
semantics*, the polar UNIQUE-vs-AGGREGATE bars, the sync-MV radar, the
GROUPING SETS treemap, and *LLM adjudication*'s risk histogram + routing pie +
KPI chips (its counts are now full-table, agreeing with the header badges).
Marks whose values moved flash the same fresh-green glow the hero funnels use
(`pulseBars`, 700 ms revert); pages keep their ↻ buttons and tick only while
mounted. Page 27's verdict card stays action-driven by design — the probe
result carries the nested probabilities the flat `sr_purchase_risk` row lacks.

## The tour

| # | Page | What it teaches | Source dashboard |
|---:|---|---|---|
| | **Chapter 1 — Ingestion** | | |
| 1 | Kafka ingestion — Routine Load | The consumer the DATABASE runs: point it at a topic and the engine subscribes, parses and lands rows continuously — no connector, no consumer fleet. The health panel: every load's live STATE, topic, committed progress and lag (a RUNNING job at zero lag = the realtime claim, checkable). The ops vocabulary is documented from live incidents: PAUSED loads are auto-resumed by the start script (CN-outage self-heal), and the cold-start NEEDS_SCHEDULE trap — the FE computes schedulable slots at CREATE, a CN still settling contributes none ('we only support 0*16 tasks') — is survived by a bounded retry (5 attempts, 12s apart) in the shared loader | — |
| 2 | Ingest-maintained aggregates | Real-time Kafka ingestion + aggregates maintained at ingest, compared against a query-time recompute — identical numbers at ALL times by construction: the ingest side is served by three day-grain SYNC ROLLUPS over the raw tables (engine-maintained in the raw load's own transaction — one consumer, zero lag, no REFRESH), both sides read in one statement (one snapshot), same measure (events). The AGGREGATE KEY table (three independent Routine Load writers merging into one row — the merge-rule lesson) stays as the page's SQL-block exhibit: its parallel consumers carry an offset gap, and comparing two live consumers compares offsets, not data | funnel-dashboard |
| 3 | Stream Load (HTTP ingestion) | Plain-HTTP POST with an idempotent label — exactly-once by construction; each click lands a fresh randomized batch + one malformed row that SR filters and KEEPS in `_statistics_.rejected_records` (SR 4.2's rejection ledger; the capture syncs lazily — one ↻ if the newest row lags) + one flexible partial update (SR 4.2: one key, one column — `partial_update_mode=flexible_row` merges without reading the row, so price/loaded_at keep their first-write values) | — |
| 4 | Synchronous rollup MV | Engine-maintained aggregation with NO REFRESH statement; COUNT(*) is rejected in sync MVs | wallet-upsert-demo |
| 5 | File drops (batch ingestion) | The third ingestion leg: a CSV lands in MinIO and the engine pulls the batch itself — a labeled Broker Load (PENDING → LOADING → FINISHED in `information_schema.loads`, the batch cousin of Routine Load's exactly-once labels) plus the one-statement `FILES()` variant with schema inference. S3 credentials ride in the statement; 4.2.1 gotchas probed live: `INTO TABLE` takes the unqualified name, and `FORMAT AS CSV` / `SKIP HEADER` are rejected inside LOAD LABEL (headerless files; `FILES()` has `csv.skip_header`) | — |
| | **Chapter 2 — The SQL toolbox** | | |
| 6 | ASOF JOIN (point-in-time lookup) | Both sides must be real tables; the temporal condition accepts BIGINT/DATE/DATETIME. Two result surfaces: a Europe choropleth — color = views (they differ 4×), label = the risk attached as text; the seeded risks are nearly identical (~0.13-0.18), so a risk-colored map renders every country the same shade and says nothing — and the attach-mechanics chart: the risk staircase drawn from the REAL country_scores versions (the demo republishes hourly), each step holding until the next lands, purple dots marking landings; the day-avg line it replaced flattened 26 real changes into 2 steps | — |
| 7 | Exact / BITMAP / HLL distincts — and Theta overlap | Bitmap IS exact; HLL ~1-2%; sketches merge, COUNT DISTINCT doesn't; THETA sketches (SR 4.2) intersect — the funnel overlap estimated from stored sketches vs exact INTERSECT | funnel-dashboard |
| 8 | GROUPING SETS | Every rollup granularity in one scan; GROUPING() flags mark collapsed dims | starrocks-serving-features |
| 9 | Dictionary tables — the lookup cache | A DICTIONARY is a key→value cache the engine builds FROM a table (country KEY, team VALUE, sla_hours VALUE); queries fetch values BY KEY — dictionary_get('dict_support', 'GR') — without a join, without reading the base table. The page teaches the mechanism AND the four probed walls: the USING table resolves against the CONNECTION's current database (a qualified name 'does not exist'); consumers want the UNQUALIFIED dictionary name (only CREATE/SHOW take db.name); value columns are INT/BIGINT/VARCHAR/DATE/DATETIME/BOOLEAN only — DOUBLE/DECIMAL rejected, so the demo's money can NOT ride a dictionary; the value cache loads ASYNC (REFRESHING → FINISHED, kicked by REFRESH DICTIONARY — a lookup before FINISHED fails 'no cache for dictionary'). The sharpest edge, rendered verbatim: an unknown key is a hard ERROR ('key not found in dictionary cache: BE:10001') — the LEFT-JOIN NULL is OPT-IN via the third argument true. Honesty note on the page: at 6 rows the JOIN is exactly as fast (both timings in the receipt) — the mechanism is the lesson | — | |
| 10 | JSON columns — the schema in the data | The COLUMN type the loads always rode but no page taught: attrs JSON holds the whole envelope — new keys need no ALTER. The extraction family is a matrix (attrs-> returns the JSON-ENCODED value; CAST/get_json_string return text; the ->>' text-arrow is REJECTED on this build — probed). Two traps render live: the quoting trap (WHERE attrs->'type' = 'cart' matches NOTHING — extract as text first) and the three nothings (JSON null, a missing key and SQL NULL all read NULL through every extractor). The per-type aggregate shows the honest edge: view/cart carry a JSON-null amount, so their SUM is NULL — not 0, not hidden | — |
| 11 | Window functions — sessionization | The SQL surface the demo USES but never taught, over 120k seeded clickstream events: LAG pulls the previous event, TIMESTAMPDIFF makes the gap a number, a running SUM of the gap-flip assigns every event to its session (30-min rule) — gaps-and-islands in three windows. The probe's sharpest finding shapes the page: StarRocks REJECTS nesting analytic expressions (LAG inside SUM(…OVER) → 'Nesting of analytic expressions is not allowed', probed live) — the two-step CTE is mandatory, not a style choice. The chart shows the mechanism: the gap distribution clusters in two places — 92k bursts of 20-59s, 23k pauses of ~4h, zero in between — so the 30-minute threshold can't misfire; 28,000 sessions come out the other side | — |
| | **Chapter 3 — The table models** | | |
| 12 | Upsert semantics (PRIMARY KEY vs DUPLICATE KEY) | PRIMARY KEY turns events into current state: same topic, two SR table models (DUPLICATE log keeps every event; PK collapses re-sent keys); partial-update status writer; both writers pure StarRocks | wallet-upsert-demo |
| 13 | UNIQUE KEY + SUBMIT TASK | The third table model, right after PK/DUPLICATE: whole-row REPLACE upserts on a 1-minute schedule, vs its AGGREGATE twin | starrocks-serving-features |
| 14 | Inverted index (GIN) — text search | A term→row map built at load time over a text column, with a tokenizer ("parser") deciding what a term IS: MATCH_ANY = term OR, MATCH_ALL = term AND — predicates that only exist because the index does. The bench: 2M funnel URLs (~120 chars) seeded by ONE INSERT…SELECT — the LIKE scan ~110-180ms vs MATCH_ANY ~11-35ms (an order of magnitude that grows with rows × text length), counts identical to the scan. The failure modes render live on two 100-row twins with identical data: no index → MATCH fails loudly (BE:10001); bare GIN (parser="none") → MATCH answers 0 with NO error — the parser IS the feature. The index must be declared in the DDL: the post-hoc CREATE INDEX succeeds but is never served and this build has no BUILD INDEX, so text search cannot be retrofitted (dim_users stays unindexed) | — |
| 15 | Computed columns | Rates defined once in DDL, derived at write time; 1-min SUBMIT TASK feeds it | starrocks-serving-features |
| 16 | Delete-via-load (CDC as data) | Upserts, `__op=0` corrections and `__op=1` tombstones ride in the rows — no SQL session; the destroyed row renders as a struck-through ghost + ledger | — |
| 17 | dbt integration | The models own the DDL: the page reads the project's own manifest.json (22 models) and joins it with the live database — what dbt DECLARES and what StarRocks RUNS are the same objects, row counts included; the DAG is the documentation | — |
| | **Chapter 4 — Performance & operations** | | |
| 18 | Query rewrite (join) | Join MV rewrite needs query_rewrite_consistency='loose'. dim_users is scaled to 100M rows (dbt model, 2026-12-26) so the raw join's cost is real: the OFF session scans all 100M dim rows (~200 ms) while the MV serves ~17 ms — a stable 10-17× the gauge can show honestly. Timings are best-of-3 per side server-side (`_rewrite_pair` takes the minimum of three runs — a single ~40 ms shot is scheduler noise; the KPI chips say so on the page). The extra users are never referenced by events, so no other page's numbers change | query-rewrite-demo |
| 19 | The benchmark catalog | SR 4.2's built-in catalog GENERATES TPC-H/TPC-DS/SSB at query time — 6M lineitem rows, zero storage. Table-size + revenue charts over generated data, and the button runs the full nine-aggregate TPC-H Q1, timed (~0.9s) | — |
| 20 | Query rewrite (rollup) | Identical SQL, two sessions; ON trails OFF by 0-2 min (1-min ASYNC tick + 20-46s force rebuild) — the design, not a bug. On a COLD start the MV fills on its first 1-minute tick (the setup job no longer blocks on the initial populate — the blocking SYNC post-hook measured 64.3s of the dbt step's 81.9s, removed 2027-01-01; the MV now creates in 0.7s and populates itself), so the ON series starts empty for that first minute | query-rewrite-demo |
| 21 | Workload groups | superset_demo pinned to rg_superset_demo so BI and MV refresh can't starve each other | starrocks-serving-features |
| 22 | RBAC — the privilege wall, probed live | One role (SELECT on payload_log only), one user holding it, and the bench connecting AS that user — denials kept verbatim (the error NAMES the missing privilege). The ensure creates payload_log itself when a cold start wiped it (empty — page 10's seed owns the 100k-envelope DATA), so the bench self-heals instead of failing 'cannot find table payload_log'. Two structural gotchas probed: granted ≠ ACTIVE ('Current role(s): NONE. Inactivated role(s)' until SET ROLE) and the wall's two layers (connecting WITH a database fires the db-level check at connect time — connect to no database, activate, qualify). Privileges are per-ACTION: SELECT-only denies INSERT on the same table | — |
| 23 | Query profile (EXPLAIN ANALYZE) | The statement runs the query and attaches the real profile: per-operator timings with percentages, actual output rows next to the optimizer's estimates, memory, and a ranked leaderboard of the most time-consuming nodes — parsed on the page (ANSI stripped). The funnel join: the scan dominates at ~93%, and the post-join aggregate's estimate (17,437 rows) vs actual (21) is an 830× miss — the est-vs-actual gap is the optimizer asking for statistics. The sessionization profile names both ANALYTIC_EVAL windows separately | — |
| | **Chapter 5 — Federation & the lake** | | |
| 24 | StarRocks writes the lake | UPDATE and MERGE INTO on Iceberg (4.2): SR created the demo table itself through the Lakekeeper REST catalog and commits copy-on-write DML sub-second; the page shows the lake's own commit log ($snapshots — append vs overwrite) and the catalog matrix (UC vending takes delete files only on v3, SR's DML wants v2 — Lakekeeper takes v2). The Databricks path is INSERT-only and visible here too: the UC scratch table's rows read back live, and a bounded one-row-per-click append commits to the company's UC schema | — |
| 25 | SR ⋈ Databricks — native vended federation (the DuckDB bridge is opt-in) | The page's LIVE JOIN runs SR-natively — `databricks_uc.sr_poc_vented_test2.reverse_etl_avro_source` over vended credentials, no bridge. The page teaches the DuckDB-bridge pattern (one host process: Delta Sharing CLIENT via duckdb_delta_sharing + Postgres-wire SERVER via duckflight; SR's `duckdb_bridge` JDBC catalog over vendored pgjdbc) and the who-can-read-what matrix. The bridge is OPT-IN: the stack starts it ONLY when `.env` sets `DATABRICKS_READ_CATALOG=databricks_share`, then pure zero-copy (per-query share views); its unique cargo is the pure-Delta tables no Iceberg-shaped door serves. Manual start: `bin/4_run_duckbridge.sh` (log: /tmp/starrocks_duckbridge.log) | — |
| 26 | Live vs cached serving | RW-free end to end (2026-12-30): history is owned by an INCREMENTAL checkpoint — funnel_serving_checkpoint, an SR-local PRIMARY KEY table a 1-minute SUBMIT TASK upserts each closed window into (same source + 3-min cutoff as the lake's watermark task; zero Databricks reads), seeded once from the MV's stored copy; the direct window owns the tail and the cutoff prevents double-counting. The async MV (mv_unified_funnel_summary, MANUAL refresh, 13-117s full re-read) stays as the manual alternative behind the button. Everything builds SR-only, verified live with RW stopped. Lives in the lake chapter now, not behind the gate | funnel-dashboard | |
| 27 | Python UDFs + AI | User code inside the engine — and in-engine AI on top of it. The engine runs your Python per row: inline `type='Python'`, the CN's Python worker (python_envs validated at startup — bin/python3, full stdlib, pyarrow+grpcio in dist-packages), and the SSRF-guard contrast: native ai_complete is gated, UDFs are trusted user code — so a row can call an LLM, which is exactly what ai_risk is (in-engine AI built on this machinery; page 27 builds the full pipeline on it). The button calls the real ai_risk UDF (no writes) and shows the verdict JSON + worker round-trip; the chart unpacks the WHOLE response, one panel per question — the flag gauge (band = the ≥0.5 threshold, caption says "ms round trip" so the timing can't read as a score), the team choice as an exploded donut slice with the values in the legend (slice labels collided at every width, and the model's probabilities don't always sum to 1 — 80+60+20 seen live), and the urgency distribution over the question's named levels (routine (0) / today (1) / immediate (2) — the score is a position on that scale, not a probability; bare "score 0/1/2" said nothing — user catch: "what is score 0, 1, 2?"), captioned with the level the score sits at/between AND a second line pinning the confidence to that score (a bare "confidence 0.5" under a 60% bar read as the same number twice — user catch: "why is confidence 0.5 while in the chart it is 60%?") with every maximal bucket amber (the score can be fractional, and ties must light both — user catch: "does the chart depict all the information from the llm response?") | — | |
| 28 | LLM adjudication — the RW pipeline's SR twin | The same adapter contract as RisingWave's ai_risk, driven by a `SUBMIT TASK` every 10s (SR's floor) with an anti-join on unseen keys into a PK verdict table; a view unpacks the JSON. Risk-distribution + routing charts over the live verdicts, and the button adjudicates the next unseen purchase on demand (the task's INSERT, once, timed). The dashboard's AI Risk tab toggles between the engines | — | |
| 29 | Vector search — find games like this one | StarRocks searches by SIMILARITY: an ARRAY<FLOAT> embedding column (NOT NULL — the index refuses nullable, verbatim error) with a VECTOR index (hnsw · dim · metric — the analyzer demands each in turn; builds ASYNC as a schema-change job, ~30s here, ANN path switches on only at FINISHED). Two searches at the SAME query vector, side by side with agreement count and both round-trip times: exact cosine_similarity (brute force, always correct) vs approx_cosine_similarity + the ann_params efsearch hint (the HNSW graph proposes candidates). Probed-live planner gotcha on the page: the approx call MUST sit in the select list — order-by-only silently plans VECTORINDEX: OFF. Catalog: 40 deterministic synthetic casino games in 4 genre clusters (the scatter's quadrants), honestly labeled as synthetic — the page teaches the search mechanics, not embedding quality. Probed 2026-12-30 on 4.2.1 shared-data, VECTORINDEX: ON verified in the plan | — | |
| 30 | **The following pages need RisingWave** (section gate) | Everything before this page runs entirely inside StarRocks; the gate polls RW's health live and explains the ⏯️ resume path | — | |
| 31 | Federated hot + cold funnel serving | One SQL surface over RisingWave (JDBC catalog, hot) and Databricks Iceberg (UC REST, cold); the seam is RW's earliest window, not a calendar date. Needs RW live + the VPN | funnel-dashboard | |
  2026-12-30: the bridge respects DATABRICKS_READ_CATALOG — with
  databricks_uc it reads the same schema via pyiceberg over vended
  credentials (heartbeated snapshots; 19/21 tables — the 2 pure-Delta
  ones are share-only), which is how it stays up while the share
  endpoint's IP ACL blocks the perimeter egress.
| | **Chapter 6 — AI inside the engine** | | |
| | **Chapter 7 — Federation (behind the gate)** | | |

The tour is organized into CHAPTERS (2026-12-28), ordered by each chapter's
value score ((perf + dev-time + realtime-ingestion + AI) per page, chapter
rank = its strongest member): **1 Ingestion → 2 The SQL toolbox →
3 The table models → 4 Performance & operations → 5 Federation & the lake →
6 AI inside the engine** — and then the **section gate (30)** separates
everything that runs purely inside StarRocks from chapter **7 With
RisingWave** (31). Within a chapter the order is story order (Python UDFs
teaches the machinery LLM adjudication runs on); the value scores and their
evidence live in FEATURE_ORDER (docs/poc/starrocks_demo_ui.html). On an
SR-only start (the default 📊 click, which skips RisingWave) the tour is
fully walkable up to the gate; the gate shows RW's live health and the
one-click resume path instead of letting the last two pages fail
mysteriously.

The demo pages with live actions (3, 5, 9, 10, 11, 14, 16, 22, 29) carry them
(the query profile, page 23, re-runs its read-only profiles per payload):

- **Stream Load a batch** (page 3) — HTTP POST straight to the FE's `/_stream_load`
  (run inside the `superset` container: the FE's `Expect: 100-continue`
  handshake hangs through Docker's host port-forward). One click fires four
  loads: a fresh randomized batch (server-computed `loaded_at=now()`); the
  identical re-POST that returns `Label Already Exists` — the exactly-once
  receipt; a malformed load whose rejected row lands in the ledger; and a
  **flexible partial update** (SR 4.2) re-sending one key with only `qty` —
  the row's price and `loaded_at` keep their first-write values. Requires
  `enable_flexible_partial_update = true` on the FE and CN (persisted in
  `starrocks/fe-entrypoint.sh` + `cn-entrypoint.sh`).
- **Fire a CDC tombstone** — upserts 3 rows, corrects one (`__op=0`, whole-row
  replace), tombstones another (`__op=1`, the row vanishes). `__op` is
  reversed from intuition: 0 upserts, 1 deletes. Never TRUNCATEs; the CLI
  demos (`bin/3_starrocks_*.sh`) own their table resets.
- **Run the profiles** (page 23) — read-only: EXPLAIN ANALYZE executes
  both demo queries and the page parses the operator tree; no writes.
- **Seed the session log** (page 11) — one server-side INSERT…SELECT
  expands 120k clickstream events (5,000 users, bursts + multi-hour
  pauses) so the sessionization has real shapes to find.
- **Probe the privilege wall** (page 22) — ensures the demo role and
  limited user idempotently (password generated server-side, never
  echoed) and runs the three-probe matrix as that user: the allowed
  read, the denied cross-table read and the denied INSERT on the
  granted table — denials kept verbatim. The ensure also creates
  payload_log (empty) when a cold start wiped it, so the bench works
  on a fresh stack without visiting page 10 first.
- **Build the catalog / find similar games** (page 29) — the first click
  creates the table, the VECTOR index (hnsw · cosine · 8 dims, built
  async as a schema-change job) and 40 deterministic synthetic games;
  the second rotates a query game and runs the exact and ANN searches at
  the same vector, timing both. Both idempotent; the ANN path answers
  only after the index build FINISHES (the chip tracks it).
- **Build the dictionary / look up a country** (page 9) — the first click
  creates the source table, the DICTIONARY and kicks its cache load
  (REFRESHING → FINISHED); the second rotates a country and shows the
  dictionary_get hit, the JOIN equivalent, and the unknown-key contrast:
  the verbatim ERROR by default vs the opt-in NULL (null_if_not_exist).
  Both idempotent.
- **Seed the payload log** (page 10) — creates `payload_log` with a JSON
  column and builds 100k event envelopes via `json_object()` in one
  server-side INSERT…SELECT; the bench re-reads the extraction matrix,
  both traps and the per-type aggregates.
- **Seed the path log** (page 13) — creates `path_log` WITH its GIN index in the DDL
  (`USING GIN("parser"="english")` — the post-hoc CREATE INDEX is inert on this
  build) and expands 2M funnel URLs in one server-side INSERT…SELECT; two 100-row
  twins demonstrate the failure modes live (no index → loud BE:10001; bare GIN →
  the silent zero).
- **Drop a file and load it** (page 5) — a fresh randomized CSV uploads to the
  `sr-file-drops` MinIO bucket and a labeled Broker Load pulls it in; the
  receipt reports the job state (`information_schema.loads`), rows landed and
  rows filtered. The CSV is headerless: this build rejects `FORMAT AS CSV` and
  `SKIP HEADER` inside LOAD LABEL, so a header row would land as data.

Pages 25 and 18 also expose **REFRESH MATERIALIZED VIEW … WITH SYNC MODE**
(allowlisted to two MVs; the unified MV takes 13-117s — the button disables
and reports elapsed) and **EXPLAIN both sessions** (shows `MaterializedView:`
substitution ON vs the raw `IcebergScanNode` OFF). Page 29 pairs the refresh
button with **EXPLAIN REFRESH** (SR 4.2): the plan the 13-117s job *would*
run — the PCT partition selection, the predicates pushed into the Iceberg
scan, the `RefreshMode` footer — returned before you commit to running it.

## Chart forms — one ECharts capability per page

Each page draws its data in the form the data actually is (variety on
purpose — the tour doubles as an ECharts showcase):

| Page | Form | Why |
|---|---|---|
| Overview | **sankey** | the pipeline as flow: topics → loads → tables → MVs → serving |
| 1 federated | **themeRiver** | funnel stages streaming across 30 days (the seam is a KPI chip — markLine is cartesian-only) |
| 2 cached | **stacked gradient area** | the MV's daily composition |
| 3 ingest-agg | **twin funnels** | the latest day as mirrored bowtie funnels — ingest-maintained left, query-time right; identical shapes ARE the thesis (renders fully even on a one-day stack; the tooltip flags any mid-refresh gap) |
| 4 distincts | **boxplot** (error distribution vs a ±2% band, day-dots overlaid) · **agreement scatter** | the three engines agree within ~0.1%, so overlaid value lines stack invisibly — the chart plots each engine's ERROR vs exact as a distribution: HLL's box breathes inside the band, bitmap's collapses onto zero (except today's dot, the MV freshness trail); per-day THETA-vs-exact rows where a ringed dot means the sketch nailed it and the row's deviation % (green/amber) is the verdict — today's split pair is the MV freshness trail |
| 5 upsert | **horizontal stacked bar** | current state + collapsed-by-upsert = every event |
| 6 sync MV | **radar** | one polygon per mechanism, sitting on top of each other; per-indicator `min` so negative reversal totals don't clamp |
| 7/8 rewrite cost | **gauge** | the speed-up needle (ms pair in the gauge's own title); the dial's max follows the data (a 17× win needs headroom), the text reads the unclamped ratio, and three bands separate a real slowdown from a tie ("≈1.0× — a wash at this scale") |
| 9 computed cols | **per-minute lines** (two series, scaled axis, end labels) | third form tried: the hour-mean heatmap averaged away the derived columns' variation; two interleaved candle series were busier than the data (and candlestick values carry a category-index prefix that broke the tooltip). The raw 1-minute windows as two lines — clarity over variety |
| 10 as-of | **map choropleth** + views area + hourly **step staircase** + landing scatter | the asof result is day × country — the map colors by VIEWS, rank-stepped dark-teal→amber (a piecewise visualMap: each distinct view count its own step — a linear 0-max scale let GR's ~4× lead compress everyone else into one dark teal, user ask: "more color variation in the map"), keyed in the Atlantic's empty corner, and carries the risk as each country's flag+code 3-line label, because the seeded risks are too close together to color by (user catch: "I don't understand the risk"); the risk chart draws the attach mechanics — each country_scores version at its own ts, step:'end' so every step is a version holding until the next lands, each step colored by its held level on the map's dark-teal→amber ramp (a hidden visualMap — a second read of what y already says), one tinted markArea band per day with hour-only axis ticks below (the dense date-time tick row was unreadable — user ask: "bands for day changes"), purple dots at the landings (the old "attach points" series re-plotted the day-avg line's own values and meant nothing — user catch: "what is attached points?"); vendored Europe GeoJSON, docs/poc/js/europe_demo.json, 35 features, polygon-trimmed to a Europe bbox, layoutCenter lifted to 48% so Cyprus's label clears the bottom edge |
| 11 grouping sets | **treemap** | the rollup rows already are the country → day tree; tile labels read "Dec 26" and sub-50 tiles go unlabeled (tooltip carries them) — full dates ellipsized into fragments that read as values (user catch: "some dates are cutoff"); one hue per country — the old 5-color list cycled, so Cyprus repeated Romania's amber (user catch: "different colors per country"); country bands + tooltip paths carry flag emoji computed from the ISO code (user ask: "a flag next to the country code"); tooltips read "26 Dec 2026" |
| 12 unique-key | **polar bar** | radial twin comparison; explicit radiusAxis floor for negative totals |
| 13 workload | **parallel coordinates** | cpu / mem / snapshot-age per group, one hue per group with a legend keying the lines (a single series had colored every non-pinned line the same gray — user catch: "better colors for the lines"); the pinned BI group keeps amber; tooltips say what each group is FOR (user catch: "what are the other groups used for?"), tick numbers ride knockout chips so lines don't paint over them, and the live table is trimmed to the five columns that carry the story (the raw SHOW's null/0 quarantine columns read as noise — user catch); timestamps show local + UTC |
| 14 UDF probe | **gauge** | the verdict as an instrument — the dial band carries the ≥0.5 flag threshold |
| 15 AI | band histogram + **donut** | team routing share (≤4 slices) |
| 16 benchmark | **horizontal log bars** + **nightingale rose** | 6M-vs-10k span; Q1 revenue emphasis |
| 17 lake-write | **pictorialBar** | revenue rows as stacked diamonds (empty-state note until a write action runs) |

The shared `mount()` pass keeps cartesian-only styling (rounded bar ends,
area gradients, dataZoom) away from the new coordinate systems — the
dataZoom slider is only added when every series is line/bar/custom, or it
renders as an inert frame on sankey/pie/treemap.

## Lineage — the 🧬 on every chart/table

Every chart and table card carries a 🧬 button: a popup diagrams the objects
behind **that specific surface** — nodes typed exactly like the SQL chips
(tables blue, MVs pink, Routine Loads red, catalogs/groups gold, RW objects
purple, Kafka topics hollow orange circles, tasks/query-time steps teal),
arrows pointing downstream ("feeds"), and the chain that feeds the surface's
own source lit while everything else dims — the lit subgraph *is* the answer
to "which objects does this chart need". The surface's own SELECT is a
first-class node too: **"the chart's read (SELECT)"** sits at the bottom of
every graph, fed by the object(s) the surface reads (charts with two series
get two feeding edges, and both chains stay lit), and clicking it shows the
verbatim read in the pane. Clicking any other node shows its definition
(subtitle + SQL), resolved in tiers: the CREATE SQL extracted from the
page's own block first, then — tour-wide — any other page's block (cited),
then the server's model fetch (dbt models pre-compilation from
`dbt_starrocks/models/`, setup-asset SQL from `sql/starrocks/` rendered
exactly as the Dagster assets render their templates — verified against the
live Routine Load jobs), and finally honest origin notes for the objects
with no SQL of their own (Kafka topics, RW-side objects, the snapshot
writer). Query-time steps (ASOF JOIN, GROUPING SETS) explain themselves —
they have no DDL; their pane shows the query they run. esc/✕/backdrop
closes. The per-page graphs
are authored in the `LINEAGE` map (`docs/poc/starrocks_demo_ui.html`) over two
shared backbones (funnel-direct, wallet) — when the tour gains a page, add its
entry there and map its card titles in `surfaces` (a title without a mapping
opens the undimmed full graph; a card whose read SQL can't be found by its
root's name needs a `readMatch` entry whose values are node labels that also
appear in the read's SQL).

## The SQL block on every page

Each page's "Example SQL" details block is open by default and colored beyond
plain SQL highlighting: standard keywords stay amber, StarRocks-specific
vocabulary (`ROUTINE LOAD`, `AGGREGATE KEY`, `PRIMARY KEY`…) renders teal, and
RisingWave statements (marked `-- @RW`) sit in a purple band. Created objects
render as type-colored chips everywhere they appear — tables blue,
materialized views pink, routine loads red, external catalogs and resource
groups gold, RW sinks purple — at the CREATE and at every FROM/ON/JOIN/REFRESH
use site (the registry is tour-wide — an object created on any page chips on
every page — and types the dbt/stack objects no block creates);
`kafka_topic` name+value pairs render red.

Comment discipline: every comment sits above its statement, every chart
series, table, and KPI chip maps to its verbatim query, and blocks are
dependency-ordered — tables before the loads/POSTs that fill them (audited
across all 19 blocks: if it renders, its query is in the block; if it's in
the block, it renders).

## Troubleshooting

| Symptom | Cause / fix |
|---|---|
| Red `starrocks` dot; every page shows a StarRocks error | Stack down — `./bin/3_run_starrocks_superset_demo.sh` |
| Page 31 red, page 26 works | RisingWave down after a full-stack build — the federated view can't resolve its hot branch; the cached view was built for exactly this. If RW never started (SR-only), it sits behind the gate (30) |
| Pages 20/24/25 show "is the VPN on?" | The Databricks-cold branch needs the UC catalog → VPN |
| Stream-load action errors about docker | The `superset` container must be running (the curl executes inside it) |
| Stream-load cards read "appears once you press …" | Normal before the first click — the demo tables are created by the actions, not the setup; the cards invite instead of erroring |
| MV refresh "not ready" | It can take up to ~2 min; check `/tmp/starrocks_demo_ui.log` |
| Port 4003 busy | `lsof -ti :4003` — the UI is already running, or kill the stale process |

## Files

- `starrocks/apply_sr_ai_demo.sh` — idempotent applier called by the demo
  start script after the setup job, so a from-scratch start (wiped volumes)
  recreates the SR AI twin (UDF + verdict table/view + the 10s task) and the
  lake-write demo table automatically. Nothing is manually applied anymore;
  the sentinel backfill stays manual-only (it exists solely for mid-stream
  adoption, and a fresh stack needs none).
- `scripts/starrocks_duckbridge.py` + `bin/4_run_duckbridge.sh` — the DuckDB
  bridge (page 25): one host DuckDB process that is a Delta Sharing client
  AND a Postgres-wire server (duckflight); SR's `duckdb_bridge` JDBC catalog
  reads Databricks pure Delta through it. OPT-IN — the start script launches
  it only when `DATABRICKS_READ_CATALOG=databricks_share` (pure zero-copy);
  otherwise it stays down and page 25's join runs SR-natively over
  `databricks_uc`. Supervised, port-guarded on :5433, re-pushes the SR
  catalog from its heartbeat; `6_down.sh` stops it.
- `scripts/starrocks_demo_ui_server.py` — stdlib HTTP server (no framework):
  HTML + vendored JS, `/api/*` JSON via pymysql (env overrides
  `STARROCKS_HOST/PORT/USER`), TTL caches (successes only), six allowlisted
  actions.
- `docs/poc/starrocks_demo_ui.html` — the whole SPA (hash router, 21 views,
  ECharts builders, SQL coloring passes). Dependencies vendored to
  `docs/poc/js/`: `echarts.min.js` + `highlight.min.js` — fully
  offline-capable, like the 3D page's three.js.
- `tests/test_starrocks_demo_ui_server.py` — SQL shapes, rewrite-off session,
  action safety/allowlists, cache + error classification (fakes, no services).
