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

## The tour

| # | Page | What it teaches | Source dashboard |
|---:|---|---|---|
| 1 | Ingest-maintained aggregates | Real-time Kafka ingestion (Routine Load — the consumer the database runs) + AGGREGATE KEY maintained at ingest vs query-time windows — same math, opposite cost profile, 5s Routine Load floor | funnel-dashboard |
| 2 | Upsert semantics (PRIMARY KEY vs DUPLICATE KEY) | PRIMARY KEY turns events into current state: same topic, two SR table models (DUPLICATE log keeps every event; PK collapses re-sent keys); partial-update status writer; both writers pure StarRocks | wallet-upsert-demo |
| 3 | UNIQUE KEY + SUBMIT TASK | The third table model, right after PK/DUPLICATE: whole-row REPLACE upserts on a 1-minute schedule, vs its AGGREGATE twin | starrocks-serving-features |
| 4 | Stream Load (HTTP ingestion) | Plain-HTTP POST with an idempotent label — exactly-once by construction; each click lands a fresh randomized batch | — |
| 5 | Delete-via-load (CDC as data) | Upserts, `__op=0` corrections and `__op=1` tombstones ride in the rows — no SQL session; the destroyed row renders as a struck-through ghost + ledger | — |
| 6 | Synchronous rollup MV | Engine-maintained aggregation with NO REFRESH statement; COUNT(*) is rejected in sync MVs | wallet-upsert-demo |
| 7 | Query rewrite (rollup) | Identical SQL, two sessions; ON trails OFF by 0-2 min (1-min ASYNC tick + 20-46s force rebuild) — the design, not a bug | query-rewrite-demo |
| 8 | Query rewrite (join) | Join MV rewrite needs query_rewrite_consistency='loose' | query-rewrite-demo |
| 9 | Exact / BITMAP / HLL distincts | Bitmap IS exact; HLL ~1-2%; sketches merge, COUNT DISTINCT doesn't | funnel-dashboard |
| 10 | Federated hot + cold funnel serving | One SQL surface over RisingWave (JDBC catalog, hot) and Databricks Iceberg (UC REST, cold); the seam is RW's earliest window, not a calendar date | funnel-dashboard |
| 11 | Live vs cached serving | RW-free by construction: MANUAL-refresh MV owns history + a direct window owns the tail; the cutoff prevents double-counting | funnel-dashboard |
| 12 | Computed columns | Rates defined once in DDL, derived at write time; 1-min SUBMIT TASK feeds it | starrocks-serving-features |
| 13 | ASOF JOIN | Point-in-time dimension lookup; both sides must be real tables | starrocks-serving-features |
| 14 | GROUPING SETS | Every rollup granularity in one scan; GROUPING() flags mark collapsed dims | starrocks-serving-features |
| 15 | Workload groups | superset_demo pinned to rg_superset_demo so BI and MV refresh can't starve each other | starrocks-serving-features |

The tour groups by story: the table models sit together (2–3: PRIMARY vs
DUPLICATE, then UNIQUE KEY), ingestion is 1 and 4–5, aggregation and
acceleration 6–9, serving and federation 10–11, then the feature toolbox
(12–15).

The two ingestion demo pages (4, 5) carry the live actions:

- **Stream Load a batch** — HTTP POST straight to the FE's `/_stream_load`
  (run inside the `superset` container: the FE's `Expect: 100-continue`
  handshake hangs through Docker's host port-forward). The landed rows carry
  a server-computed `loaded_at=now()`; retrying the identical label returns
  `Label Already Exists` — the exactly-once receipt.
- **Fire a CDC tombstone** — upserts 3 rows, corrects one (`__op=0`, whole-row
  replace), tombstones another (`__op=1`, the row vanishes). `__op` is
  reversed from intuition: 0 upserts, 1 deletes. Never TRUNCATEs; the CLI
  demos (`bin/3_starrocks_*.sh`) own their table resets.

Pages 11 and 7 also expose **REFRESH MATERIALIZED VIEW … WITH SYNC MODE**
(allowlisted to two MVs; the unified MV takes 13-117s — the button disables
and reports elapsed) and **EXPLAIN both sessions** (shows `MaterializedView:`
substitution ON vs the raw `IcebergScanNode` OFF).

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
across all 15 blocks: if it renders, its query is in the block; if it's in
the block, it renders).

## Troubleshooting

| Symptom | Cause / fix |
|---|---|
| Red `starrocks` dot; every page shows a StarRocks error | Stack down — `./bin/3_run_starrocks_superset_demo.sh` |
| Page 9 red, page 10 works | RisingWave down — the federated view can't resolve its hot branch; the cached view was built for exactly this |
| Pages 9/10/6 show "is the VPN on?" | The Databricks-cold branch needs the UC catalog → VPN |
| Stream-load action errors about docker | The `superset` container must be running (the curl executes inside it) |
| MV refresh "not ready" | It can take up to ~2 min; check `/tmp/starrocks_demo_ui.log` |
| Port 4003 busy | `lsof -ti :4003` — the UI is already running, or kill the stale process |

## Files

- `scripts/starrocks_demo_ui_server.py` — stdlib HTTP server (no framework):
  HTML + vendored JS, `/api/*` JSON via pymysql (env overrides
  `STARROCKS_HOST/PORT/USER`), TTL caches (successes only), four allowlisted
  actions.
- `docs/poc/starrocks_demo_ui.html` — the whole SPA (hash router, 16 views,
  ECharts builders, SQL coloring passes). Dependencies vendored to
  `docs/poc/js/`: `echarts.min.js` + `highlight.min.js` — fully
  offline-capable, like the 3D page's three.js.
- `tests/test_starrocks_demo_ui_server.py` — SQL shapes, rewrite-off session,
  action safety/allowlists, cache + error classification (fakes, no services).
