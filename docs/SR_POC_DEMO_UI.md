# StarRocks demo feature UI (:4003)

A guided tour of every feature the StarRocks demo showcases — one page per
feature, each with its own live charts, a plain-language explanation, the SQL
behind it, and a link to the Superset dashboard that first presented it.

    http://localhost:4003

Started automatically by `./bin/3_run_starrocks_superset_demo.sh`; standalone
via `./bin/4_run_starrocks_ui.sh` (port-guarded + detached: re-running never
restarts a live UI). `bin/6_down.sh` stops it. Log: `/tmp/starrocks_demo_ui.log`.

Navigate with the ◀ ▶ buttons or the **←/→ arrow keys** (both wrap around).
Every page polls live; the ↻ refresh button forces a refetch (the header shows
whether a payload came from the server's TTL cache).

## The tour

| # | Page | What it teaches | Source dashboard |
|---:|---|---|---|
| 1 | Federated hot + cold funnel serving | One SQL surface over RisingWave (JDBC catalog, hot) and Databricks Iceberg (UC REST, cold); the seam is RW's earliest window, not a calendar date | funnel-dashboard |
| 2 | Live vs cached serving | RW-down resilience by construction: MANUAL-refresh MV owns history + a direct window owns the tail; the cutoff prevents double-counting | funnel-dashboard |
| 3 | Ingest-maintained aggregates | AGGREGATE KEY maintained by Routine Loads vs query-time windows — same math, opposite cost profile, 5s Routine Load floor | funnel-dashboard |
| 4 | Exact / BITMAP / HLL distincts | Bitmap IS exact; HLL ~1-2%; sketches merge, COUNT DISTINCT doesn't | funnel-dashboard |
| 5 | Upsert semantics | PRIMARY KEY upserts via RW sink vs direct Routine Load; partial-update status writer; whole-row replacement | wallet-upsert-demo |
| 6 | Synchronous rollup MV | Engine-maintained aggregation with NO REFRESH statement; COUNT(*) is rejected in sync MVs | wallet-upsert-demo |
| 7 | Query rewrite (rollup) | Identical SQL, two sessions; ON trails OFF by 0-2 min (1-min ASYNC tick + 20-46s force rebuild) — the design, not a bug | query-rewrite-demo |
| 8 | Query rewrite (join) | Join MV rewrite needs query_rewrite_consistency='loose' | query-rewrite-demo |
| 9 | Computed columns | Rates defined once in DDL, derived at write time; 1-min SUBMIT TASK feeds it | starrocks-serving-features |
| 10 | ASOF JOIN | Point-in-time dimension lookup; both sides must be real tables | starrocks-serving-features |
| 11 | GROUPING SETS | Every rollup granularity in one scan; GROUPING() flags mark collapsed dims | starrocks-serving-features |
| 12 | UNIQUE KEY + SUBMIT TASK | Whole-row REPLACE upserts on a 1-minute schedule, vs its AGGREGATE twin | starrocks-serving-features |
| 13 | Workload groups | superset_demo pinned to rg_superset_demo so BI and MV refresh can't starve each other | starrocks-serving-features |

The **Overview** page adds two live ingestion demos (safe + idempotent):

- **Stream Load a batch** — HTTP POST straight to the FE's `/_stream_load`
  (run inside the `superset` container: the FE's `Expect: 100-continue`
  handshake hangs through Docker's host port-forward). The landed rows carry
  a server-computed `loaded_at=now()`; retrying the identical label returns
  `Label Already Exists` — the exactly-once receipt.
- **Fire a CDC tombstone** — upserts 3 rows, corrects one (`__op=0`, whole-row
  replace), tombstones another (`__op=1`, the row vanishes). `__op` is
  reversed from intuition: 0 upserts, 1 deletes. Never TRUNCATEs; the CLI
  demos (`bin/3_starrocks_*.sh`) own their table resets.

Feature 2 and 7 also expose **REFRESH MATERIALIZED VIEW … WITH SYNC MODE**
(allowlisted to two MVs; the unified MV takes 13-117s — the button disables
and reports elapsed) and **EXPLAIN both sessions** (shows `MaterializedView:`
substitution ON vs the raw `IcebergScanNode` OFF).

## Troubleshooting

| Symptom | Cause / fix |
|---|---|
| Red `starrocks` dot; every page shows a StarRocks error | Stack down — `./bin/3_run_starrocks_superset_demo.sh` |
| Page 1 red, page 2 works | RisingWave down — the federated view can't resolve its hot branch; the cached view was built for exactly this |
| Pages 1/2/7 show "is the VPN on?" | The Databricks-cold branch needs the UC catalog → VPN |
| Stream-load action errors about docker | The `superset` container must be running (the curl executes inside it) |
| MV refresh "not ready" | It can take up to ~2 min; check `/tmp/starrocks_demo_ui.log` |
| Port 4003 busy | `lsof -ti :4003` — the UI is already running, or kill the stale process |

## Files

- `scripts/starrocks_demo_ui_server.py` — stdlib HTTP server (no framework):
  HTML + vendored JS, `/api/*` JSON via pymysql (env overrides
  `STARROCKS_HOST/PORT/USER`), TTL caches (successes only), four allowlisted
  actions.
- `docs/poc/starrocks_demo_ui.html` — the whole SPA (hash router, 14 views,
  ECharts builders). Only dependency: `docs/poc/js/echarts.min.js` (vendored —
  fully offline-capable, like the 3D page's three.js).
- `tests/test_starrocks_demo_ui_server.py` — SQL shapes, rewrite-off session,
  action safety/allowlists, cache + error classification (fakes, no services).
