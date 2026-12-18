---
title: Reverse-ETL SQL reader — design for the post-RBAC world (option b)
description: Replacing the delta-rs CDF reader with Statement Execution (`table_changes`) so the syncs need no direct storage access — verified primitives, reader design, cost, testability, rollout
ms.date: 2026-12-11
ms.topic: how-to
status: implemented (library 0.2.3, demo flipped, verified end to end); superseded as the demo's engine by `delta_sharing` 2026-12-18
---

# Reverse-ETL SQL reader — design for the post-RBAC world (option b)

Infra's position (APR-351, comment 22436461): the SP's direct RBAC on `sr-poc-cont1` will be
removed after the PoC and will never exist in production. Everything the sync does must go
through UC permissions + vended credentials or Databricks compute. The watermark state already
moved ([library 0.1.6](../) — Iceberg + pyiceberg over vended credentials). The **one remaining
direct-access dependency** is the sync's read path: delta-rs reading CDF from the source Delta
tables over ADLS with the SP's storage identity.

> **2026-12-18 — superseded as the demo's engine by `delta_sharing` (library 0.2.26).**
> Infra's open share (`open_sharing_test`) removed the remaining dependency *and* this
> engine's cost: the syncs read CDF from the share with zero warehouse seconds, no SP
> compute plane at all, and no `catalogManaged` constraint (the sharing engine reads
> catalogManaged tables natively, so the delta source returned to the real tables' shape).
> The design below stands as the credential-free fallback — `databricks_sql` remains in
> the library and still serves any sync whose source is not on a share.

This design replaces that read with **Statement Execution** — the same CDF data, served by the
warehouse. Every primitive below was verified live against the demo's real sources on the
`risingwave-poc` warehouse (2026-12-11).

## 1. Verified primitives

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

## 2. Reader design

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

## 3. The schema trade-off (rename → drop+add)

The guard's `last_schema` records `[{name, id}]` where `id` is the Delta columnMapping id —
**invisible on every SQL surface** (information_schema, UC REST columns, table_changes: all
verified). The SQL reader records `id: null`, which the library already treats as "renames
appear as drop + add" (that is exactly how unmapped tables behave today). Consequence for
column-mapped sources (ours are): a renamed column no longer carries existing values in the
mirror — the old column drops, the new one starts empty. The rename-vs-drop *detection* the
watermark guard needs (sync identity, not column ids) is unaffected.

## 4. Cost

Per sync: 1 cached REST pre-check + a handful of warehouse statements — the version probe, a schema read and one `table_changes` per ≤10-version chunk — ≈ **2–8s of 2X-Small PRO time** (change-proportional; the demo's 1–3-commit windows are 2–3 statements).
At the demo's cadence that is cents per day. Versus delta-rs: zero DBUs — the deliberate trade
for credential-freedom, and the reversible direction is `read_engine: delta_rss` per sync.

## 5. Testability

The statement client is a seam, faked like everything else: `FakeStatementExecution` returns
canned result manifests + chunk payloads, so the reader's full surface (idle pre-check,
incremental read, chunk iteration, error classification, snapshot fallback, watermark writes)
is testable offline — the same four-backend pattern the state suite uses. The live-gated tests
add one real `table_changes` round-trip against `sr_poc_vented_test2`.

## 6. Cliff inventory (what else dies when sr-poc-cont1 RBAC is removed)

| Dependency | Credential | Fate |
|---|---|---|
| Sync CDF reads | SP RBAC via delta-rs | **This design replaces it** |
| *Future:* `delta_rss` + vending (would restore the zero-DBU engine credential-free) | IRC-vended SAS | **Storage access PROVEN** (2026-12-12: the vended SAS fed to delta-rs's `sas_token` option reads the unity-storage `_delta_log` — no 403) but blocked by the `catalogManaged` protocol feature: delta-rs demands the max catalog version and the deltalake Python binding (1.7.0, latest; `main` checked) exposes no `with_max_catalog_version` — tracked upstream as delta-io/delta-rs#4549, maintainer stance "not sure when". Revisit on a release that wraps it; until then `databricks_sql` is the only credential-free engine (the ~2–5s warehouse cost per sync is the price) |
| Casino demo tables (5 UC tables) | `adlsgen2.account_key` in RW DDLs | **MIGRATED 2026-12-11** to `sr_poc_vented_test2` + `vended_credentials='true'` — round trip verified (prd2 Kafka → MV → sink → UC rows → source read-back, zero static creds) |
| `funnel_summary_historical` + `iceberg_countries` | FE env SP / Trino identity | **MIGRATED 2026-12-11** (data copied via warehouse, SR reads verified 2297 + 20 rows through `databricks_uc`); the SR watermark task's target repointed in the macro — recreated at the new fqn on the next demo setup run |
| Casino prd Kafka sources' proto descriptor | ~~`ADLS_PROTO_SAS_TOKEN` → blob fetch~~ → **Apicurio (SOLVED 2026-12-11)** | The compiled descriptors now live in the staging Apicurio registry (group `bigdata`, artifacts `casinoroundinfodto-desc` / `betinfo-desc`), served over plain HTTP. **Verified end to end**: RW fetched the descriptor from the RW container (HTTP 200, byte-exact), created `src_casino_prd` against prd2 via SASL_SSL, and decoded real messages with the full typed schema. `bin/3_run_casino_prd_demo.sh` prefers `PROTO_CASINO_URL`/`PROTO_BETS_URL` (set in .env) over the legacy ADLS+SAS construction — the last direct-storage read in the demo is gone |
| Trino `iceberg_countries` writer | Trino's configured identity | Trino cannot vend (#23238) — but the table is one-time loaded via warehouse SQL (the Dagster asset only validates); Trino is out of the live path |

## 7. Rollout — DONE (2026-12-11)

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

## 8. The UniForm migration — DONE (2026-12-11, the credential end state)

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
