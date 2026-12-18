# StarRocks — OLAP Serving Layer

StarRocks is a vectorised columnar OLAP engine with a MySQL-compatible protocol. In this stack it serves as an ad-hoc query layer over Iceberg data — both remote (Databricks Unity Catalog via ADLS) and local (Lakekeeper/MinIO). Power BI connects via the MySQL connector.

> **Status: WORKING ✅ (2026-06-07).** Both `databricks_uc` and `lakekeeper_local` external catalogs operational. Benchmarks vs RisingWave completed on local Lakekeeper data.

---

## 1. Architecture

```
Kafka → RisingWave streaming → MVs (Hummock) ──────────────────────► Power BI (PostgreSQL connector)
                                   │                                  (pre-aggregated KPIs, <10ms)
                                   ▼
                           Lakekeeper/MinIO (Iceberg)
                                   │
                          StarRocks lakekeeper_local catalog
                                   │
                                   ► Power BI (MySQL connector)
                                     (ad-hoc analytics, ~150–400ms)

Databricks Unity Catalog (ADLS) ◄──── RisingWave sinks ────────────────────────────
        │
StarRocks databricks_uc catalog
        │
        ► ad-hoc queries, historical data
```

Key point: **RisingWave does the transformation work once** (raw Kafka events → structured MVs), writes to Lakekeeper, and StarRocks reads those results. No duplicated Kafka consumption or streaming computation. StarRocks adds query-time flexibility without redoing the streaming work.

---

## 2. Docker Compose setup

> **⚠️ SUPERSEDED — read before copying anything from this section.** The
> service definition below is the original 2026-06 allin1 shared-nothing
> setup, kept as history. It does **not** match the current stack and the
> build it describes cannot work (`starrocks/Dockerfile` no longer exists):
> the live services are a **FE + CN shared-data pair** on the stack's own
> MinIO (`starrocks/fe-ubuntu:4.2.0` + `starrocks/cn-ubuntu:4.2.0`, OAuth
> for ADLS — SAS is not used), publishing ports 9030/8030/8010 (FE) and
> 8040 (CN), with `starrocks-init` creating the storage volume and catalogs.
> See §12 of this doc and
> [SR_POC_STARROCKS_SHARED_DATA_MINIO.md](../SR_POC_STARROCKS_SHARED_DATA_MINIO.md)
> for the current shape, or `docker-compose.yml` (services `starrocks`,
> `starrocks-cn`, `starrocks-init`) for the truth.

### Service definition (historical — see banner above)

```yaml
starrocks:
  image: risingwave-test/starrocks:4.1.4-sas
  build:
    context: ./starrocks
    dockerfile: Dockerfile
  container_name: starrocks
  entrypoint: ["/usr/bin/tini-static", "--", "/starrocks-entrypoint.sh"]
  ports:
    - "9030:9030"   # MySQL protocol — Power BI / mysql clients
    - "8030:8030"   # HTTP API / StarRocks UI
  volumes:
    - "./starrocks/docker-entrypoint.sh:/starrocks-entrypoint.sh:ro"
  environment:
    - ADLS_ACCOUNT_NAME
    - ADLS_PROTO_SAS_TOKEN
    - STARROCKS_ADLS_AUTH_MODE=sas
    - HTTP_PROXY=
    - HTTPS_PROXY=
    - ALL_PROXY=
    - http_proxy=
    - https_proxy=
    - all_proxy=
    - NO_PROXY=*
    - no_proxy=*
  healthcheck:
    test: ["CMD-SHELL", "mysql -h 127.0.0.1 -P 9030 -u root --connect-timeout=3 -e 'SELECT 1' 2>/dev/null || exit 1"]
    interval: 10s
    timeout: 10s
    retries: 15
    start_period: 60s
  restart: always
  deploy:
    resources:
      limits:
        memory: 3G
      reservations:
        memory: 2G
  networks:
    iceberg_net:

starrocks-init:
  image: alpine:3.23.4
  restart: "no"
  depends_on:
    starrocks:
      condition: service_healthy
  networks:
    iceberg_net:
  environment:
    - DATABRICKS_AZURE_CLIENT_ID=3b7f531f-db93-4186-af75-6566c12c076b
    - DATABRICKS_AZURE_CLIENT_SECRET
    - ADLS_ACCOUNT_KEY
  volumes:
    - "./starrocks/init_catalog.sh:/init_catalog.sh:ro"
  command: sh /init_catalog.sh
```

**No named volume**: StarRocks stores data at `/data/deploy/starrocks/` inside the container. Data is ephemeral across container recreations — this is acceptable for a serving layer where all data lives in Iceberg/MinIO.

### Custom entrypoint — `starrocks/docker-entrypoint.sh`

StarRocks does not forward catalog `PROPERTIES` to Hadoop Configuration. Azure ADLS credentials must be injected via `core-site.xml` for **both FE (metadata) and BE (Parquet scans)** before StarRocks starts:

```bash
#!/bin/bash
set -e

AZURE_XML="
<configuration>
  <property>
    <name>fs.s3.impl</name>
    <value>org.apache.hadoop.fs.s3a.S3AFileSystem</value>
  </property>
  <property>
    <name>fs.azure.account.key.stkznneurwpoccdddevstd.dfs.core.windows.net</name>
    <value>${ADLS_ACCOUNT_KEY}</value>
  </property>
</configuration>"

echo "$AZURE_XML" > /data/deploy/starrocks/fe/conf/core-site.xml
echo "$AZURE_XML" > /data/deploy/starrocks/be/conf/core-site.xml

exec /data/deploy/entrypoint.sh
```

`chmod +x starrocks/docker-entrypoint.sh` is required — Docker will exit 126 otherwise.

---

## 3. Catalogs

### `databricks_uc` — Databricks Unity Catalog (ADLS)

```sql
CREATE EXTERNAL CATALOG databricks_uc
PROPERTIES (
    "type"                              = "iceberg",
    "iceberg.catalog.type"              = "rest",
    "iceberg.catalog.uri"               = "https://adb-1608121643336927.7.azuredatabricks.net/api/2.1/unity-catalog/iceberg-rest",
    "iceberg.catalog.warehouse"         = "de_dev",
    "iceberg.catalog.credential"        = "<CLIENT_ID>:<CLIENT_SECRET>",
    "iceberg.catalog.oauth2-server-uri" = "https://login.microsoftonline.com/<TENANT_ID>/oauth2/v2.0/token",
    "iceberg.catalog.scope"             = "2ff814a6-3304-4ab8-85cb-cd0e6f879c1d/.default"
);
```

**Note on property names**: StarRocks uses the Iceberg Java library names — `credential` (not `oauth2.credential`), `oauth2-server-uri` (not `oauth2.server-uri`). Wrong names produce a 401 "Credential was not sent" error.

**Note on ADLS key**: `hadoop.fs.azure.account.key.*` in `CREATE CATALOG PROPERTIES` is stored but NOT forwarded to Hadoop Configuration. The key must be in `core-site.xml` (see §2 entrypoint). Column scans (BE) fail silently with wrong key even when COUNT(*) works (FE reads only metadata).

**Credential vending**: Unity Catalog's IRC vends SAS tokens, but StarRocks' Azure filesystem implementation falls back to account key. The `core-site.xml` injection is required and not avoidable without a StarRocks patch.

### `lakekeeper_local` — Local Lakekeeper/MinIO

```sql
CREATE EXTERNAL CATALOG lakekeeper_local
PROPERTIES (
    "type"                              = "iceberg",
    "iceberg.catalog.type"              = "rest",
    "iceberg.catalog.uri"               = "http://lakekeeper:8181/catalog/",
    "iceberg.catalog.warehouse"         = "risingwave-warehouse",
    "aws.s3.endpoint"                   = "http://minio-0:9301",
    "aws.s3.access_key"                 = "hummockadmin",
    "aws.s3.secret_key"                 = "hummockadmin",
    "aws.s3.enable_path_style_access"   = "true",
    "aws.s3.region"                     = "us-east-1"
);
```

---

## 4. Query syntax

| Feature | StarRocks | RisingWave |
|---|---|---|
| JSON extraction | `get_json_string(col, 'key')` | `(col::jsonb)->>'key'` |
| JSON cast to int | `CAST(get_json_string(col,'key') AS INT)` | `(col::jsonb->>'key')::int` |
| JSON cast to bool | `get_json_string(col,'is_live') = 'true'` | `(col::jsonb->>'is_live')::boolean` |
| Table reference | `lakekeeper_local.public.rw_casino_transactions` | `src_lakekeeper_casino_transactions` (source) |

### Example — casino transactions by game type

**StarRocks**
```sql
SELECT
    CAST(get_json_string(properties, 'game_type') AS INT) AS game_type,
    get_json_string(properties, 'is_live') = 'true'       AS is_live,
    COUNT(*)                                               AS txns,
    SUM(amount_abs)                                        AS total_amount
FROM lakekeeper_local.public.rw_casino_transactions
GROUP BY 1, 2
ORDER BY txns DESC;
```

**RisingWave (Iceberg source)**
```sql
SELECT
    (properties::jsonb->>'game_type')::int   AS game_type,
    (properties::jsonb->>'is_live')::boolean AS is_live,
    COUNT(*)                                  AS txns,
    SUM(amount_abs::numeric)                  AS total_amount
FROM src_lakekeeper_casino_transactions
GROUP BY 1, 2
ORDER BY txns DESC;
```

---

## 5. Benchmark — RisingWave vs StarRocks

Two benchmarks were run, covering different table types.

---

### 5a. Append-only raw event tables (Iceberg batch scan on both sides)

**Setup**: both engines read the same Parquet files from MinIO via the Lakekeeper REST catalog using `risingwave_source` (RisingWave) and `lakekeeper_local` catalog (StarRocks). Row counts verified identical. Query: JSON extraction + GROUP BY + SUM.

#### casino_transactions (8,385 rows, 424 uncompacted files)

| Run | RisingWave Iceberg source (ms) | StarRocks (ms) |
|-----|:-:|:-:|
| 1 | 409 | 361 |
| 2 | 281 | 228 |
| 3 | 355 | 190 |
| 4 | 312 | 181 |
| 5 | 3,014 ⚠ | **166** |
| **Warmed p50** | ~310–410 | ~166–181 |

#### sportsbook_bets (6,982 rows, 432 uncompacted files)

| Run | RisingWave Iceberg source (ms) | StarRocks (ms) |
|-----|:-:|:-:|
| 1 | 724 | 457 |
| 2 | 349 | 152 |
| 3 | 590 | 146 |
| 4 | 2,236 ⚠ | 125 |
| 5 | 1,095 | **152** |
| **Warmed p50** | ~350–700 | ~125–152 |

StarRocks is ~2–4× faster for ad-hoc JSON extraction queries. However, this is not how RisingWave is meant to be used — reading Iceberg sources bypasses Hummock entirely. See §5b for the correct comparison.

---

### 5b. Pre-aggregated upsert tables — RisingWave Hummock vs StarRocks Lakekeeper

**Setup**: RisingWave queries its own materialized views served directly from Hummock (in-memory, no I/O). StarRocks reads the same data from Lakekeeper Iceberg (the upsert sink output, compacted to 3–9 files). This is the production-relevant comparison.

#### casino_real_bet (13,950 rows, 3 compacted files)

| Run | RisingWave — Hummock (ms) | StarRocks — Lakekeeper (ms) |
|-----|:-:|:-:|
| 1 | 909 | 2,743 |
| 2 | 169 | 331 |
| 3 | 108 | 271 |
| 4 | **68** | 227 |
| 5 | 91 | **190** |
| **Warmed p50** | **~90** | **~230** |

#### turnover_percentage (8,604 rows, 9 compacted files)

| Run | RisingWave — Hummock (ms) | StarRocks — Lakekeeper (ms) |
|-----|:-:|:-:|
| 1 | 55 | 190 |
| 2 | 48 | 174 |
| 3 | 49 | 183 |
| 4 | 46 | 181 |
| 5 | **45** | **191** |
| **Warmed p50** | **~47** | **~183** |

### Interpretation

- **RisingWave is 2.5–4× faster** for its own pre-computed MVs — 45–90ms vs 183–230ms. This is expected: Hummock is in-memory state, StarRocks is reading Parquet from MinIO.
- **StarRocks latency is stable once warm** (~183–230ms) with no checkpoint spikes. The first-query penalty is the Iceberg metadata load + cold MinIO page cache.
- **The comparison is structurally unfair** for pre-computed tables: RisingWave has no I/O at query time; StarRocks always does. StarRocks earns its place for ad-hoc queries on tables that don't have pre-computed MVs in RisingWave.
- **RisingWave checkpoint spikes** (occasional 2–3s outliers in §5a) come from background checkpoint activity, not query execution. These don't affect Hummock MV queries (§5b).
- **Memory constraint**: StarRocks at 2G OOMs on concurrent ADLS + MinIO queries. Raised to 3G — see §10.

---

## 6. Production serving options

### Option A — RisingWave MVs (live dashboards)

Point Power BI at RisingWave's PostgreSQL port (`4566`), querying pre-computed MVs in Hummock.

- **Latency**: <10ms (pre-aggregated, no I/O at query time)
- **Flexibility**: limited to pre-defined MV shapes — ad-hoc drill-downs require new MVs
- **No Iceberg involved**
- **Best for**: live KPI tiles, real-time aggregations, fixed-shape dashboards

### Option B — StarRocks reading Lakekeeper Iceberg (ad-hoc analytics)

StarRocks reads Parquet files from MinIO via Lakekeeper. Every query hits MinIO (with OS cache on subsequent runs).

- **Latency**: ~150–400ms warmed
- **Flexibility**: full ad-hoc SQL, no pre-definition needed
- **No duplicated computation**: RisingWave transforms raw Kafka once, writes to Iceberg; StarRocks reads the output
- **~5s data lag** from RisingWave's `commit_checkpoint_interval = 5`
- **Best for**: ad-hoc analytics, Power BI drill-downs, one-off reports

### Option C — StarRocks native tables (highest performance)

Load data directly into StarRocks' columnar format via Kafka Routine Load. Queries run entirely in-process — no object storage roundtrip.

- **Latency**: sub-100ms, consistent
- **Flexibility**: full ad-hoc SQL
- **Trade-off**: StarRocks consumes Kafka independently of RisingWave — duplicated Kafka consumption and raw data storage. StarRocks aggregates at query time, not pre-computed.
- **Best for**: interactive dashboards requiring consistent sub-100ms regardless of query shape

**Option B is preferred in this stack** because RisingWave already owns ingestion and transformation. StarRocks as an external catalog reader avoids duplicating that work and keeps the architecture clean.

### Recommended split

| Use case | Engine | Why |
|---|---|---|
| Live KPI dashboard tiles | RisingWave (MVs) | <10ms, streaming, pre-computed |
| Ad-hoc analytics / drill-down | StarRocks (Lakekeeper catalog) | ~150–400ms, flexible SQL, no duplication |
| Historical archive queries | StarRocks (Databricks UC catalog) | Direct ADLS scan, no SQL Warehouse cost |
| Power BI — real-time pages | RisingWave via PostgreSQL connector | |
| Power BI — analytical pages | StarRocks via MySQL connector | |

---

## 7. Ad-hoc queries on append-only tables — what the sinks enable

The `rw_casino_transactions` and `rw_sportsbook_bets` Lakekeeper tables expose raw event rows that the pre-aggregated upsert tables (`rw_managed_casino_real_bet`, `rw_managed_turnover_percentage`) cannot answer. The primary use case is **cross-table row-level joins and event-level drill-downs**.

### Example — customers who were active on casino AND sportsbook in the same window

This query finds customers who had real-money casino transactions **and** placed a sportsbook bet within a 10-minute window of each other. It requires individual row timestamps from both tables — impossible from the aggregated MVs which only carry rolling totals.

> **Synthetic data note:** the `in_play` flag in `properties` is not correlated with casino activity in the test data generator, so filtering on `get_json_string(b.properties, 'in_play') = 'true'` returns no rows in the PoC. The filter is omitted below; add it back for production data where the flag is meaningful.

```sql
SELECT
    c.customer_id,
    COUNT(DISTINCT c.transaction_created_at)   AS casino_txns,
    ROUND(SUM(c.amount_abs), 2)                AS casino_stake,
    COUNT(DISTINCT b.bet_id)                   AS concurrent_bets,
    ROUND(SUM(b.stake_euro), 2)                AS bet_stake_eur,
    MIN(c.transaction_created_at)              AS window_start
FROM lakekeeper_local.public.rw_casino_transactions c
JOIN lakekeeper_local.public.rw_sportsbook_bets b
    ON  c.customer_id = b.customer_id
    AND b.placed_at BETWEEN c.transaction_created_at - INTERVAL 10 MINUTE
                        AND c.transaction_created_at + INTERVAL 10 MINUTE
WHERE c.message_type_id = 1
GROUP BY c.customer_id
HAVING casino_txns >= 2
ORDER BY casino_stake DESC
LIMIT 10;
```

**Why this can't be done from the aggregated tables:**
- `rw_managed_casino_real_bet` has one row per `(customer_id, currency_id, event_ts)` with a rolling amount — no individual transaction timestamps to join on
- `rw_managed_turnover_percentage` has one row per customer with lifetime totals — no per-bet timestamps or in-play flags

#### Trino variant

Catalog is `datalake` (see `trino/catalog/datalake.properties`). Two syntax differences from StarRocks:
- `INTERVAL '10' MINUTE` — Trino requires quotes around the numeric literal
- `HAVING` must repeat the full expression — Trino does not allow referencing SELECT aliases in HAVING

```sql
SELECT
    c.customer_id,
    COUNT(DISTINCT c.transaction_created_at)   AS casino_txns,
    ROUND(SUM(c.amount_abs), 2)                AS casino_stake,
    COUNT(DISTINCT b.bet_id)                   AS concurrent_bets,
    ROUND(SUM(b.stake_euro), 2)                AS bet_stake_eur,
    MIN(c.transaction_created_at)              AS window_start
FROM datalake.public.rw_casino_transactions c
JOIN datalake.public.rw_sportsbook_bets b
    ON  c.customer_id = b.customer_id
    AND b.placed_at BETWEEN c.transaction_created_at - INTERVAL '10' MINUTE
                        AND c.transaction_created_at + INTERVAL '10' MINUTE
WHERE c.message_type_id = 1
GROUP BY c.customer_id
HAVING COUNT(DISTINCT c.transaction_created_at) >= 2
ORDER BY casino_stake DESC
LIMIT 10;
```

#### Trino — Databricks UC tables

RisingWave also sinks these tables to Databricks UC (`sink_casino_transactions_databricks`, `sink_sportsbook_bets_databricks`). In Trino the Databricks catalog is named `databricks` (see `trino/catalog/databricks.properties`; `de_dev` is the warehouse parameter, not the catalog name). Same interval and HAVING syntax as the Lakekeeper variant above.

```sql
SELECT
    c.customer_id,
    COUNT(DISTINCT c.transaction_created_at)   AS casino_txns,
    ROUND(SUM(c.amount_abs), 2)                AS casino_stake,
    COUNT(DISTINCT b.bet_id)                   AS concurrent_bets,
    ROUND(SUM(b.stake_euro), 2)                AS bet_stake_eur,
    MIN(c.transaction_created_at)              AS window_start
FROM databricks.rw_poc.rw_casino_transactions c
JOIN databricks.rw_poc.rw_sportsbook_bets b
    ON  c.customer_id = b.customer_id
    AND b.placed_at BETWEEN c.transaction_created_at - INTERVAL '10' MINUTE
                        AND c.transaction_created_at + INTERVAL '10' MINUTE
WHERE c.message_type_id = 1
GROUP BY c.customer_id
HAVING COUNT(DISTINCT c.transaction_created_at) >= 2
ORDER BY casino_stake DESC
LIMIT 10;
```

#### Databricks (Spark SQL) variant

Run in a Databricks SQL warehouse or notebook. `de_dev` is the Unity Catalog catalog name; `rw_poc` is the schema. One syntax difference from StarRocks:
- `INTERVAL '10' MINUTE` — same ANSI quoting as Trino (StarRocks omits the quotes)

```sql
SELECT
    c.customer_id,
    COUNT(DISTINCT c.transaction_created_at)   AS casino_txns,
    ROUND(SUM(c.amount_abs), 2)                AS casino_stake,
    COUNT(DISTINCT b.bet_id)                   AS concurrent_bets,
    ROUND(SUM(b.stake_euro), 2)                AS bet_stake_eur,
    MIN(c.transaction_created_at)              AS window_start
FROM de_dev.rw_poc.rw_casino_transactions c
JOIN de_dev.rw_poc.rw_sportsbook_bets b
    ON  c.customer_id = b.customer_id
    AND b.placed_at BETWEEN c.transaction_created_at - INTERVAL '10' MINUTE
                        AND c.transaction_created_at + INTERVAL '10' MINUTE
WHERE c.message_type_id = 1
GROUP BY c.customer_id
HAVING casino_txns >= 2
ORDER BY casino_stake DESC
LIMIT 10;
```

**Maintenance note:** these are append-only sinks with no RisingWave compaction. Run Trino `optimize` + `expire_snapshots` before heavy queries to avoid scanning hundreds of small Parquet files. See §11.

---

## 8. RisingWave Iceberg sources for Lakekeeper (benchmark only)

Created as dbt models (tag: `lakekeeper`, materialization: `risingwave_source`) so RisingWave can query the same Iceberg tables as StarRocks.

**`src_lakekeeper_casino_transactions`** and **`src_lakekeeper_sportsbook_bets`** — created by running:

```bash
dbt run --select "tag:lakekeeper,config.materialized:risingwave_source"
```

These are batch sources (snapshot scan on each query), not streaming. They are used for benchmarking and cross-engine validation — not for real-time MVs.

---

## 9. Known limitations

| Limitation | Detail |
|---|---|
| **ADLS credential vending doesn't work** | StarRocks' Azure ABFS implementation ignores IRC-vended SAS tokens. Account key via `core-site.xml` is required. Same limitation applies to Trino. |
| **Hadoop properties not forwarded** | `hadoop.*` keys in `CREATE CATALOG PROPERTIES` are stored but not applied to Hadoop Configuration. Must use `core-site.xml`. |
| **Ephemeral catalog state** | `starrocks-init` re-creates catalogs on each stack start (uses `DROP ... IF EXISTS`). Idempotent but adds ~30s startup time. |
| **No partition pruning on Lakekeeper tables** | RisingWave sinks write unpartitioned tables; StarRocks scans all files regardless of `WHERE` filters. |
| **Iceberg metadata cache cold start** | With `iceberg_metadata_memory_cache_capacity > 0`, StarRocks enumerates all historical Iceberg snapshots on first query after restart. At 100+ snapshots this causes a 3-minute cold start. Left at 0 (disabled) until snapshot expiration is working. See §10. |

---

## 10. Caching configuration

Implemented in `starrocks/docker-entrypoint.sh` (appended to FE/BE conf before startup) and `docker-compose.yml`.

### What was changed

| Setting | Before | After | Where |
|---|---|---|---|
| Container memory | 2G limit / 1G reservation | **3G / 2G** | `docker-compose.yml` |
| BE data cache (`datacache_mem_size`) | auto (~332MB) | **640MB explicit** | `be.conf` |
| Background metadata refresh interval | 600,000ms (10 min) | **60,000ms (1 min)** | `fe.conf` |
| Iceberg metadata memory cache | 0 (disabled) | **0 (kept disabled)** | `fe.conf` |

### Why the Iceberg metadata cache is disabled

`iceberg_metadata_memory_cache_capacity = 268435456` was tested. With ~100 accumulated Iceberg snapshots (RisingWave commits every 5 checkpoints ≈ every 20s with the current barrier config), the FE enumerates all snapshot manifests on the first post-restart query, causing a **3-minute cold start**.

Once warm, query latency is comparable to the disabled state (~170–260ms) because the BE data cache (Parquet blocks in MinIO page cache) dominates. The Lakekeeper REST metadata roundtrip saved by the FE cache is only ~50–100ms.

**Re-enable when**: snapshot expiration is working (keeping snapshot count to ~5–10). With 10 snapshots the cold start drops to ~1s, which is acceptable.

### BE data cache status

The BE data cache is operational and confirmed via `information_schema.be_datacache_metrics`:

```sql
SELECT BE_ID, MEM_QUOTA_BYTES, MEM_USED_BYTES, DISK_QUOTA_BYTES, STATUS
FROM information_schema.be_datacache_metrics;
```

After warmup, `MEM_USED_BYTES` grows to fill the quota — subsequent queries on the same tables skip MinIO reads for cached Parquet blocks.

---

## 11. Lakekeeper table maintenance

### RisingWave compaction — upsert sinks only

RisingWave's built-in compaction (`enable_compaction = 'true'`, `compaction.trigger_snapshot_count = '5'`) merges small Parquet files automatically **for upsert-type sinks only**. The casino/sportsbook tables in this stack use two sink types:

| Table | Sink type | RW compaction | Result |
|---|---|---|---|
| `rw_managed_casino_real_bet` | upsert | ✅ working | 3 files despite 90+ snapshots |
| `rw_managed_turnover_percentage` | upsert | ✅ working | 9 files despite 88+ snapshots |
| `rw_casino_transactions` | append-only | ❌ silently ignored | files accumulate unbounded |
| `rw_sportsbook_bets` | append-only | ❌ silently ignored | files accumulate unbounded |

`enable_compaction` was tested on the append-only sinks (RisingWave 2.8.4) — the option is accepted in `CREATE SINK` DDL but stripped from the live sink definition and has no effect.

### RisingWave snapshot expiration — broken on 2.8.4 with REST catalog

`enable_snapshot_expiration = 'true'` is set on the upsert sinks but confirmed **still broken on RisingWave 2.8.4** with the Lakekeeper REST catalog. All snapshots accumulate regardless. Verified by checking `$snapshots` via Trino: oldest and newest spans the full session without any gaps indicating pruning.

This is consistent with the known issue on 2.7.4 and 2.8.0 (see project memory).

### Trino compaction for append-only tables

Run periodically (or on-demand before heavy StarRocks reads) to merge small files and prune snapshot history:

```sql
-- Compact Parquet files (428 files → 1 for casino_transactions in testing)
ALTER TABLE rw_casino_transactions EXECUTE optimize;
ALTER TABLE rw_sportsbook_bets EXECUTE optimize;

-- Expire old snapshots (requires session override — default min retention is 7 days)
SET SESSION datalake.expire_snapshots_min_retention = '1m';
ALTER TABLE rw_casino_transactions EXECUTE expire_snapshots(retention_threshold => '5m');
ALTER TABLE rw_sportsbook_bets EXECUTE expire_snapshots(retention_threshold => '5m');
```

Run via Trino CLI (`docker exec -i trino trino --server http://localhost:8080 --catalog datalake --schema public`) or as a Dagster op using the existing Trino connection pattern.

**Effect on StarRocks**: after `optimize`, query latency on the append-only tables drops from ~350–700ms to ~170–260ms (fewer MinIO roundtrips). After `expire_snapshots`, the Iceberg metadata cache cold start (if enabled) drops from 3 minutes to ~1 second.

## 12. Reverse-ETL consumer test — UC → Kafka → StarRocks (2026-11-08)

End-to-end test of StarRocks as the Kafka consumer of a reverse-ETL sync,
replacing RisingWave. Ran against the **real wire contract**: the demo's
`reverse_etl_delta_topic` (company staging Kafka, SASL_SSL / SCRAM-SHA-512,
Debezium Avro via the staging Schema Registry). Local SR 4.1.7 (FE + CN,
shared-data on MinIO), started with `bin/4_run_starrocks.sh`.

### Result: PASSED

Updates land as PK-table upserts, deletes propagate correctly, final SR state
matches the Delta source. The producer, topic, registry and the RW/Postgres
targets were untouched — SR is just one more consumer group.

**Retest (2026-12-14, SR 4.2.0):** the Delta rebuild delivered exactly two rows to
the PK target, Routine Load reached the latest source positions with no errors,
and `updated_at` retained microsecond precision. The load now sets
`max_batch_interval = "5"` (the supported floor): SR 4.2 otherwise waits its default
10s before rescheduling an empty pre-snapshot load. In a controlled rebuild this cut
readiness from 11.7s to 2.3s and the total Delta run from 56.7s to 49.1s.
An empty pre-snapshot task may still increment `abortedTaskNum`: the 4.2.0 source explicitly
cancels a batch with zero rows and no offset movement because an empty stream-load pipe cannot
finish. Five such retries preceded one successful two-row commit in a slow run; they were not
parse or delivery failures. Judge readiness by the exact count and caught-up offsets, not that
counter alone. With seed prefetch and library 0.2.21, a later warm Delta rebuild took 35s (39s
including the wrapper). The load also sets per-job `task_consume_second = "3"`: a cold
five-way rebuild showed that the reverse-ETL init's 1s FE override let two or all three remote
Kafka consumers time out before EOF, causing three empty retries. The 3s per-job window changed
that cold A/B from **72.6s total / 20.8s readiness / three aborts** to **48.3s / 3.0s / zero
aborts**, without changing the 5s scheduler interval or readiness contract.

### Setup

> **Historical (2026-11 test day).** The snippet keys on `rid` and keeps `updated_at` as
> VARCHAR — both superseded: the key is the natural `id` since the rid retirement
> (2026-12-12), and the wire's timestamp is epoch microseconds (library 0.2.8) with the
> load deriving DATETIME via `from_unixtime(secs) + INTERVAL (micros) MICROSECOND` (the
> asset builds this from the source's row fields — see the timestamp bullet below).

Table (PK keyed on the sync's identity key `rid`):

```sql
CREATE DATABASE IF NOT EXISTS reverse_etl;
CREATE TABLE reverse_etl.reverse_etl_delta_target (
  rid BIGINT NOT NULL,
  id BIGINT,
  updated_at VARCHAR(65533),
  description VARCHAR(65533)
)
PRIMARY KEY (rid)
DISTRIBUTED BY HASH(rid)
PROPERTIES ("replication_num" = "1");
```

Routine Load (credentials from the RW connection DDL, never in chat):

```sql
CREATE ROUTINE LOAD reverse_etl.rldt_a ON reverse_etl_delta_target
COLUMNS (rid_a, id, updated_at, description, op, before_rid,
         rid = if(rid_a IS NULL, before_rid, rid_a),
         __op = if(op = 'd', 1, 0))
PROPERTIES (
  "format" = "avro",
  "jsonpaths" = '[ "$.after.rid", "$.after.id", "$.after.updated_at",
                   "$.after.description", "$.op", "$.before.rid" ]'
)
FROM KAFKA (
  "kafka_broker_list" = "stg-ocp-kfk01-bootstrap.kaizengaming.net:9096",
  "kafka_topic" = "reverse_etl_delta_topic",
  "confluent.schema.registry.url" = "<staging registry url>",
  "property.security.protocol" = "SASL_SSL",
  "property.sasl.mechanism" = "SCRAM-SHA-512",
  "property.sasl.username" = "<from RW DDL>",
  "property.sasl.password" = "<from RW DDL>"
);
```

Events were generated by re-running `reverse_etl_delta_setup_job` (Dagster
GraphQL launch): the seed runs AFTER the sync step by design, so each setup
run produces the previous run's seed as fresh CDF events (idempotent by key,
safe to re-run).

### The two production lessons

1. **Deletes need the before-image fallback.** Debezium delete events carry
   `after: null`, so `$.after.rid` → NULL → NOT NULL rejection *before* `__op`
   can apply. The working mapping coalesces from `$.before.rid` and derives
   `__op = if(op = 'd', 1, 0)` — see the COLUMNS clause above. Without it the
   delete row is rejected and the job PAUSES.
2. **The failure mode is semi-silent** (same theme as every other component
   tested today): `errorRows` counts up and the job pauses — detect via
   `SHOW ROUTINE LOAD`, not via loud errors. Alert on job state + errorRows.

### Gotchas catalogued

- `jsonpaths` goes in `PROPERTIES`, not `FROM KAFKA` (SR 4.1.7 rejects it as
  "invalid kafka custom property" from the KAFKA clause).
- Without explicit jsonpaths, SR maps the envelope's TOP-LEVEL fields
  (`before`/`after`/`op`/`source`) — nothing matches; every row fails.
- A (re)created Routine Load starts at the topic END; events published while
  the job was absent/misconfigured are not replayed. Recovery = re-produce
  (new CDF versions), which the key-idempotent pipeline makes safe — or pin
  `kafka_partitions` + `kafka_offsets` (all zeros) in the CREATE's FROM
  KAFKA, which is what the Dagster asset does (superseded the ALTER path).
  `kafka_default_offsets = OFFSET_BEGINNING` is rejected by 4.1.7 both as a
  FROM KAFKA custom property and as a PROPERTIES entry.
- `DROP ROUTINE LOAD FOR db.name` prints a parser error ("No viable
  statement") but takes effect — a following CREATE with the same name works.
- `updated_at` was mapped to VARCHAR on purpose (2026-11 wire): the wire was Debezium
  `io.debezium.time.ZonedTimestamp` (ISO-8601 string — Avro has no
  zone-aware timestamp logical type). RW's own target did the same (VARCHAR
  + generated `updated_at_ts` cast column). **DATETIME also works (tested,
  same day):** declare the column `DATETIME` and cast in COLUMNS with
  `updated_at = str_to_date(updated_at_raw, '%Y-%m-%dT%H:%i:%s.%fZ')` —
  microseconds preserved, 5/5 rows loaded. Trade-off: DATETIME is
  zone-less, so it fixes the value to UTC (the source's `Z` offset is
  discarded); the VARCHAR contract keeps the raw offset queryable.
  **Superseded 2026-12-12:** the wire carries epoch MICROSECONDS
  (`timestamp-micros` + `io.debezium.time.MicroTimestamp`, library 0.2.8 —
  the string form forced the RW workaround it retired), and the asset's load
  derives DATETIME with `from_unixtime(updated_at_raw div 1000000) +
  INTERVAL (updated_at_raw % 1000000) MICROSECOND` — bare
  `from_unixtime(micros / 1e6)` truncates the fraction on SR 4.1.7
  (verified live).
- Network: the CN (not the FE) makes the broker + registry connections; both
  are plain outbound from the container (broker :9096, registry :443).

### Live state after the test (left running on purpose)

- `reverse_etl.reverse_etl_delta_target` — now owned by the Dagster asset
  `reverse_etl_delta_starrocks_target` (see below); `updated_at DATETIME`.
- The manual test loads (`rldt_dt`, `rldt_a`, `rldt_min`) are dropped; only
  the asset's `reverse_etl_delta_rl` remains.
- SR containers (`starrocks`, `starrocks-cn`) up; catalogs `databricks_uc`,
  `lakekeeper_local`, `risingwave` initialized. The `4_run_starrocks.sh`
  post-init metadata check exits 1 on the stale `databricks_uc.rw_poc`
  schema (old ADLS account, unreachable for the current SP) — harmless;
  catalogs are created before that point.

### From consumer test to first-class target (2026-11-08, later)

The recipe became a Dagster asset (`orchestration/assets/reverse_etl_starrocks_target.py`),
wired into the demo's setup job like the RisingWave and Postgres targets.
Semantics: **rebuild on every materialization** — drop the Routine Load and
table, recreate both, and pin the new load's start offsets to each partition's
beginning **in the CREATE itself** (`kafka_partitions` + `kafka_offsets`, taken
from the old job's state), so replay through the PK table converges on the
topic's full state. This is deliberate: the reset job cannot see StarRocks, so
a table it never touches keeps rows whose deletes were consumed from the old
topic and never re-emitted (observed live: an inserted Databricks row survived
a reset+setup in SR while Postgres, whose table the reset recreates, correctly
dropped it). Schema changes behave like the RW target's: a column added after
setup needs one asset re-materialization — the rebuild recreates the table
from the source's current columns and the replayed events populate the new
field (verified live with `new_col_1`).

**Connect JSON and the company target (2026-12-18).** The same asset now accepts both
`encoding: avro` and `encoding: json`; `company` selects `starrocks` alongside RisingWave
and Postgres while remaining JSON. Avro keeps the direct `$.after` / `$.before` / `$.op`
paths and epoch-microsecond conversion. Connect JSON carries the same Debezium envelope
under `payload` beside its embedded schema, so the generated paths are
`$.payload.after.<column>`, `$.payload.before.<key>` and `$.payload.op`; no schema-registry
property is emitted. JSON `ZonedTimestamp` strings use
`str_to_date(raw, '%Y-%m-%dT%H:%i:%s.%fZ')`, preserving six fractional digits, and Connect
JSON `DATE` integers use `date_add('1970-01-01', INTERVAL raw DAY)`. Deletes use the same
before-image key fallback and `__op` mapping in both encodings. An isolated Routine Load
smoke with the repository's real Connect JSON golden events passed insert, update, delete,
scalar/null handling, `Company_ReleaseDate`-style epoch-day conversion, microsecond
timestamps, catch-up and temporary-object cleanup. The subsequent company-only rebuild
completed in 35s: all three targets delivered 33 rows, StarRocks reached RUNNING and caught
up with zero error rows, `COUNT(*) = COUNT(DISTINCT Company_ID) = 33`, and 21 non-null
release dates spanned 2012-01-01 to 2025-06-25. The source stayed at version 1 with 33 rows.
Schema add/rename/drop handling and offset-pinned replay are encoding-independent; recovery
discovers both configured targets and calls the asset's DDL builder rather than maintaining
a second SQL mapping.

**Column renames are silent on the wire, but the hooks propagate them
(2026-11-08, verified live).** A Delta `ALTER TABLE RENAME COLUMN` is a
metadata-only commit: CDF returns no rows, so the sync emits nothing and no
event ever carries the new field name — on the wire (Avro/Debezium) a rename
is drop+add, there is no rename. RisingWave and Postgres still follow renames
correctly because the demo's sync hooks do it explicitly
(`reverse_etl_demo_hooks`): each sync records the source schema with Delta's
`delta.columnMapping` ids in the state table, and an id reappearing under a
new name is propagated — RW ALTERs in place, Postgres renames the column and
restarts the sink task (`propagate_drops: true` gates this; ids are how a
rename is told apart from a drop). As of today StarRocks is in the same paths:

- **add** (`before_produce`): `add_missing_columns_to_starrocks` ALTERs the
  column in before the events are produced and rebuilds the Routine Load
  replaying from the topic's beginning — old events map the new jsonpath to
  NULL (which can only overwrite the column's starting NULLs) and the new
  events' values land in the same sync (verified live: `new_col_1` populated).
- **rename/drop** (`after_delivery`): `propagate_schema_changes_to_starrocks`
  native-renames the column (data preserved) and rebuilds the Routine Load
  pinned at the old job's progress so nothing replays (replaying pre-rename
  events would overwrite the preserved values with NULLs — their after-images
  carry the old name).

Rows not touched since a rename still hold their pre-rename wire state until
the next data change re-emits them; a reset+setup+sync re-baselines all rows.

Three more SR 4.1.7 quirks the asset encodes:

- `ALTER ROUTINE LOAD ... kafka_offsets` **only works on PAUSED jobs**
  ("Only supports modification of PAUSED jobs"). The asset pauses first,
  alters, then resumes — replaying a few tail events is safe (at-least-once
  + PK dedup).
- A fresh CREATE starts at the topic END. That was harmless when the serving
  step ran before any sync had produced (the "empty topic on the reset→setup
  shape" assumption), but since the rebuild fold (2026-12-13) the rebuild's
  **sync delivers the seed events before this step runs** — a fresh load at the
  topic END silently skipped them and the serving table stayed empty forever.
  Fix: when no old job exists, the asset reads the topic's partition list live
  from Kafka and pins `kafka_offsets = "0,0,…,0"` explicitly in the CREATE
  ("from the beginning of partitions 0…14"). `kafka_default_offsets =
  OFFSET_BEGINNING` itself is rejected in FROM KAFKA (invalid custom property)
  *and* in PROPERTIES (invalid property), so explicit per-partition offsets are
  the only working form.
- **The FE routine-load scheduler can wedge globally**: every task fails with
  `task has been abandoned when scheduling task`, jobs show RUNNING with
  `committedTaskNum: 0` forever, and pause/resume does not clear it (even a
  trivial PLAINTEXT job on a local topic stops consuming). The scheduler
  drops a dequeued task that is no longer in the job's task list and never
  re-queues it — an abandoned task strands the job in STABLE permanently. A
  FE container restart fixes it — jobs and offsets survive (verified live
  twice). If a Routine Load is RUNNING but `committedTaskNum` stays 0 across
  several task intervals, restart the FE before touching the job. This is
  also why the asset pins start offsets in the CREATE instead of via the
  pause/ALTER/resume churn, whose state transitions can orphan queued tasks.

### Transparent query rewrite on the synced table (2026-11-09)

The demo page's **"StarRocks & MV rewrite"** button
(`/api/check/<sync>/starrocks` in `scripts/reverse_etl_demo_server.py`) uses the Delta
sync for its optional MV-rewrite demonstration. Company also has a StarRocks serving
target, but no company MV is invented: this particular rollup assumes Delta's
`description` and `updated_at` columns. The Delta check demonstrates SR's transparent
query rewrite on the serving layer:
an async rollup MV (`mv_<sync>_target_rollup`, `COUNT` + `MAX(updated_at)` per
`description`, `REFRESH ASYNC EVERY (INTERVAL 10 SECOND)`) over the synced
Primary Key table. The check runs a plain `GROUP BY` **against the base
table** and returns the plan's scanned relation — `TABLE: mv_...` with
`MaterializedView: true`, i.e. the planner substituted the MV with no change
to the query. The MV is demo-owned in the check, not in the target asset:
setup drops and recreates the target table (dropping a base table is allowed
with a dependent MV — verified live — and turns the MV `INVALID`), and the
check recreates the MV whenever `information_schema.materialized_views.
QUERY_REWRITE_STATUS` is not `VALID`, then `REFRESH ... WITH SYNC MODE` so
what it reports is current. Eligibility shape confirmed on 4.1.7: a plain
SPJG rollup over one internal table rewrites; volatile predicates and
cross-catalog unions do not (see the skill notes).

## 13. Delta catalog federation — read the Databricks source in place (2026-11-09; RETIRED 2026-12-12)

> **Retired 2026-12-12.** Every demo source is a UniForm table now, and
> StarRocks reads them through the `databricks_uc` catalog (UC's Iceberg REST,
> vending credentials — §14): UC's own metadata is always fresh, so the HMS
> shim, its registrations and the `delta_federation` catalog they served are
> gone, along with `setup_delta_federation.py`, its bin runner and the tests.
> The section below is kept as the record of how the in-place read worked and
> what it taught (the SR quirks, the freshness contract); the demo page's
> "StarRocks reads Databricks" button now walks only the
> `databricks_uc` + vending path — no self-healing, nothing to heal.

A second, compute-free read path alongside §12's Kafka pipeline: StarRocks
queries the Databricks Delta source **directly on ADLS** through an external
Delta catalog. No pipeline, no consumer group, no replay — the query engine
reads `_delta_log` + Parquet where UC put it. What it buys over the sync:

- **Zero-DBU ad-hoc access** — queries never touch a warehouse or cluster; the
  only credentials used are the sync's existing service principal.
- **Near-current** — no CDF lag, no replay; each query reads the source's
  latest Delta version, within the FE's metadata refresh interval (5s in this
  demo, see Freshness below). The sync path remains the right one for *serving*
  (PK upserts, deletes, MV rewrite); federation is the *analyst* path.

### The chain

```
StarRocks 4.1.7 (delta catalog)
  → HMS thrift (thrift://host.docker.internal:9083)
  → table registered as a Delta-provider table pointing at abfss://...
  → delta-kernel reads _delta_log + Parquet on ADLS Gen2
    (azure.adls2.oauth2_* with the sync's service principal)
```

The HMS hop is only a name → location mapping — one per demo sync source
(`reverse_etl_{avro,cdf,orders,delta,company}_source`), registered by the setup
script: schema comes from `_delta_log`
at query time, so there is nothing to keep in sync with UC's schema (verified
live: a fresh registration with deliberately bogus columns still `DESC`s with
the real schema — the registration's column list is decorative, so it is left
empty and can never go stale). The
`apache/hive:4.0.1` image lacks the hadoop-azure jars, so `hms/` (Dockerfile +
`abfs-shim.jar` + `core-site.xml`) bakes in a pass-through filesystem shim
(`shim.AbfsPassthroughFs extends RawLocalFileSystem`) that keeps the `abfss`
scheme and authority intact instead of requalifying paths to `file:/` —
HMS only ever lists the table location; no real I/O happens through it.

### Setup (idempotent)

`./bin/3_setup_delta_federation.sh` → `scripts/setup_delta_federation.py`,
for **every demo sync's source** (`reverse_etl_{avro,cdf,orders,delta,company}_source`):

1. discover each table's abfss location from UC (`databricks --profile
   personal tables get`; a table UC does not know is skipped with a warning),
2. register the HMS database + one table per source (thrift via `hmsclient`,
   drop + create),
3. drop + create the SR catalog, verify each table with `SELECT COUNT(*)`.

**Re-run after every reset/rebuild**: UC mints a new UUID storage path for
each managed table every time, so stale HMS registrations would point at gone
locations. The drop+create re-points them. Prereqs: `docker compose up -d
hms` and StarRocks up.

Verified live: `delta_federation.delta_fed.reverse_etl_delta_source` →
COUNT 260,002 (2026-11-09; all five demo sources register and verify the same
way — avro 3, cdf 2, orders 2, delta 300,002, company 32 on the multi-table
day), seed rows and bulk `GROUP BY` all correct, `EXPLAIN` shows
`DeltaLakeScanNode`. Column mapping (the source's protocol has
`readerVersion=2` / `columnMapping`) works — supported since SR 3.3.6.

### SR 4.1.7 quirks the script bakes in (all found live)

- The catalog type string is **`"deltalake"`**, not the documented `"delta"`
  (`[type : delta] is not supported` — the FE enum maps `deltalake` → its
  DeltaLakeConnector).
- The metastore URI must be **`thrift://host.docker.internal:9083`** (port
  published on the host), not the docker DNS name `hms`: the FE appends the
  compose network's search domain (`risingwave-test_iceberg_net`), and the
  underscore is an illegal Java hostname character → `URISyntaxException`.
- SR reads a Delta-provider table's location from
  **`SerDeInfo.parameters["path"]`**, not from `sd.location` (the Databricks
  HMS convention — decompiled `HiveMetastoreApiConverter.toTableLocation`).
  With only `sd.location` set, every scan dies with "Can not create a Path
  from a null string" in delta-kernel's `resolvePath`. The registration sets
  both, the serde `path` is the one that matters.
- The table must carry `parameters["spark.sql.sources.provider"] = "delta"`
  for the FE to route it to the Delta connector.
- Query one column and the read is genuinely columnar (Parquet projection);
  the `_delta_log` JSON is fetched per query (cheap, metadata only).

### Cold vs warm query cost (measured 2026-11-09)

The **first** query through a freshly created catalog (or the first after an
FE restart) takes ~2.2s; every query after that is ~0.3s (the source: 6 Parquet
files, ~534 KB, 260k rows — the scan itself is nothing). The cold query pays,
in order: the OAuth2 client-credentials token fetch to Microsoft, the HMS
metadata round-trip, delta-kernel replaying `_delta_log` (one JSON per commit —
trivial here), the ADLS directory listing + file opens, and the BE scanner's
JNI initialization. All of it is StarRocks-side warm-up; none of it touches
Databricks compute, so the zero-DBU claim is unaffected. With the VPN on every
round-trip multiplies — the cold query can reach "many seconds". Good demo
framing: the first query pays the cloud auth once, warm queries are
sub-second, and the demo page's federation button hides it (its `EXPLAIN` +
`COUNT` + `SELECT` sequence absorbs the cold cost inside the first click).

### Freshness: the metadata refresh interval (2026-11-09)

"Reads the latest Delta version" is approximate: the FE caches external-table
metadata (including the Delta file list) and refreshes it in the background
every `hive_meta_cache_refresh_interval_s`. Default 60s — observed live: a
`DELETE` on the source stayed invisible through the catalog for ~a minute,
then appeared on its own (`hive_meta_cache_ttl_s` = 86400 is the unused-entry
lifetime, not a freshness bound). Since that day the demo's FE entrypoint
(`starrocks/fe-entrypoint.sh`) sets both refresh intervals to **5s**
(`hive_meta_cache_refresh_interval_s` + `remote_file_cache_refresh_interval_s`
— runtime-immutable keys, hence fe.conf + restart), so any client sees Delta
commits within ~5s; the polling cost over five small demo sources is
negligible. `REFRESH EXTERNAL TABLE <catalog>.<db>.<table>` still forces
immediate pickup (~0.25s), and the demo button runs it for every registered
source before querying. This is a different freshness contract from the
serving path: the Routine Load target moves only when a sync runs, but is
then exact; the federation table is near-current within the refresh interval.

### In the demo UI (2026-11-09, later)

The demo page's **"StarRocks reads Databricks"** button
(`/api/check/<sync>/federation` in `scripts/reverse_etl_demo_server.py`,
delta sync only) walks this chain live and self-heals every registration: it
reads each source's current path from UC (cached for 30s — the five `databricks
tables get` calls cost ~0.7s even in parallel; a COUNT failure busts the cache
and re-runs once, which is how a rebuild surfaces), compares against the HMS
registration (`registered_location()` in the setup script) and re-registers
when UC has re-minted — so after a rebuild the button fixes what
`3_setup_delta_federation.sh` would have. Each source's `REFRESH EXTERNAL
TABLE` + `COUNT` runs on its own connection in parallel; the delta source's
detail queries (`EXPLAIN` → `DeltaLakeScanNode`, latest five rows read
straight from Databricks storage) follow. Measured: **~1.0s warm**, ~2.8s on
the first click (cold UC cache).

### Files (as they were; deleted with the retirement)

- `hms/Dockerfile`, `hms/core-site.xml`, `hms/shim/shim/AbfsPassthroughFs.java`
  + `hms/abfs-shim.jar` (source of record + committed artifact — rebuild
  procedure in the Dockerfile header),
- `scripts/setup_delta_federation.py` + `bin/3_setup_delta_federation.sh`,
- `tests/test_delta_federation.py` (shapes + quirks),
- compose: the `hms` service (built from `./hms/`, port 9083 published).
