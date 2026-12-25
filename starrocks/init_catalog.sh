#!/bin/sh
set -e

: "${DATABRICKS_AZURE_CLIENT_ID:?DATABRICKS_AZURE_CLIENT_ID must be set}"
: "${DATABRICKS_AZURE_TENANT_ID:?DATABRICKS_AZURE_TENANT_ID must be set}"
: "${DATABRICKS_AZURE_CLIENT_SECRET:?DATABRICKS_AZURE_CLIENT_SECRET must be set}"
# POSTGRES_PASSWORD may legitimately be empty (the devbox Postgres trusts local
# connections), so unlike the Databricks secrets it only needs to be present
# ($VAR?msg fails on unset only; $VAR:?msg would also fail on empty).
: "${POSTGRES_PASSWORD?POSTGRES_PASSWORD must be set}"

# mysql-client is baked into the image (Dockerfile.starrocks-init) — no per-start
# download, so a flaky network cannot hang the init here.

# Unset any injected proxy so requests to Databricks go direct
unset http_proxy https_proxy HTTP_PROXY HTTPS_PROXY all_proxy ALL_PROXY
export NO_PROXY='*' no_proxy='*'

echo "Waiting for StarRocks MySQL port (starrocks:9030)..."
for i in $(seq 1 30); do
  if mysql -h starrocks -P 9030 -u root --connect-timeout=3 -e "SELECT 1" >/dev/null 2>&1; then
    echo "StarRocks is ready."
    break
  fi
  [ "$i" -eq 30 ] && echo "StarRocks never became ready after 30 attempts." >&2 && exit 1
  sleep 5
done

echo "Creating default storage volume (shared-data, backed by MinIO)..."
mysql -h starrocks -P 9030 -u root <<SQL
CREATE STORAGE VOLUME IF NOT EXISTS minio_default
    TYPE = S3
    LOCATIONS = ('s3://starrocks/')
    PROPERTIES (
        "aws.s3.endpoint" = "http://minio-0:9301",
        "aws.s3.region" = "us-east-1",
        "aws.s3.access_key" = "hummockadmin",
        "aws.s3.secret_key" = "hummockadmin",
        "aws.s3.enable_path_style_access" = "true",
        "aws.s3.use_aws_sdk_default_behavior" = "false",
        "enabled" = "true"
    );
SET minio_default AS DEFAULT STORAGE VOLUME;
SQL

if [ "${SKIP_LAKEKEEPER_CATALOG:-0}" = "1" ]; then
  echo "Tuning Routine Load scheduling for the reverse-ETL demo..."
  # Defaults (10s scheduler + 15s consume) delayed Delta readiness. The 12s
  # Kafka timeout was also tried and did not improve startup, so it stays at
  # its default. Keep full-demo initialization unchanged; this branch runs
  # only in starrocks-reverse-etl-init.
  mysql -h starrocks -P 9030 -u root <<SQL
ADMIN SET FRONTEND CONFIG ("routine_load_scheduler_interval_millisecond" = "1000");
ADMIN SET FRONTEND CONFIG ("routine_load_task_consume_second" = "1");
SQL
fi

echo "Creating external catalog databricks_uc..."
# The heredoc is unquoted (<<SQL) so ${VAR} expands from the container environment.
mysql -h starrocks -P 9030 -u root <<SQL
DROP CATALOG IF EXISTS databricks_uc;
CREATE EXTERNAL CATALOG databricks_uc
COMMENT "Databricks Unity Catalog de_dev via Iceberg REST"
PROPERTIES (
    "type"                          = "iceberg",
    "iceberg.catalog.type"          = "rest",
    "iceberg.catalog.uri"           = "https://adb-1608121643336927.7.azuredatabricks.net/api/2.1/unity-catalog/iceberg-rest",
    "iceberg.catalog.warehouse"     = "de_dev",
    "iceberg.catalog.credential"    = "${DATABRICKS_AZURE_CLIENT_ID}:${DATABRICKS_AZURE_CLIENT_SECRET}",
    "iceberg.catalog.oauth2-server-uri" = "https://login.microsoftonline.com/${DATABRICKS_AZURE_TENANT_ID}/oauth2/v2.0/token",
    "iceberg.catalog.scope"         = "2ff814a6-3304-4ab8-85cb-cd0e6f879c1d/.default",
    -- 300s (was 0 = never cache): with ttl=0 every MV refresh re-walks the
    -- whole UC/REST table metadata before it can sync partitions, which made
    -- each scheduled refresh take minutes and choke the task pool
    -- (retry-storm). 300s matches the MV's own 5-minute refresh cadence.
    "iceberg_meta_cache_ttl_sec"    = "300"
);
SQL

echo "Creating external catalog databricks_share (Delta Sharing)..."
# The share recipient's bearer token arrives via DATABRICKS_SHARING_TOKEN (see .env).
# It expires with the recipient (~30 days): rotate via a fresh activation link and
# update .env — the catalog points at the share's Iceberg endpoint, whose server-side
# version handling reads the shared schema with zero UC-side config (no vending, no
# EXTERNAL USE SCHEMA, no storage credentials; verified 2026-12-18).
if [ -n "${DATABRICKS_SHARING_TOKEN:-}" ]; then
# The mysql client echoes the full failed statement on error — which would
# print the bearer token into the logs (it did, 2026-12-20). Capture, redact,
# and never fail the whole init on it: the Superset dashboards do not need
# this catalog; only the share consumers do. Known failure cause (2026-12-20):
# the share endpoint's Databricks IP access list rejecting the corporate
# egress (194.154.40.58 not in the list) — Infra-side fix via APR-351.
SHARE_STATUS=0
# 2>&1 is essential: the statement echo (with the token) lands on stderr.
SHARE_OUT=$(mysql -h starrocks -P 9030 -u root 2>&1 <<SQL
DROP CATALOG IF EXISTS databricks_share;
CREATE EXTERNAL CATALOG databricks_share
COMMENT "Databricks Delta Sharing (open_sharing_test) via its Iceberg endpoint"
PROPERTIES (
    "type"                       = "iceberg",
    "iceberg.catalog.type"       = "rest",
    "iceberg.catalog.uri"        = "${DATABRICKS_SHARING_ICEBERG_URI}",
    "iceberg.catalog.warehouse"  = "open_sharing_test",
    "iceberg.catalog.token"      = "${DATABRICKS_SHARING_TOKEN}",
    "iceberg_meta_cache_ttl_sec" = "300"
);
SQL
) || SHARE_STATUS=$?
# POSIX sh has no ${var//pat/repl}; sed the token out. printf, not echo,
# in case the output starts with a dash.
printf '%s\n' "$SHARE_OUT" | sed "s#${DATABRICKS_SHARING_TOKEN}#***REDACTED***#g"
if [ "$SHARE_STATUS" -ne 0 ]; then
  echo "⚠️  databricks_share catalog creation failed — the Superset dashboards do not need it; the share consumers (the syncs, Trino) do. Usual causes: the share endpoint's IP access list rejecting the corporate egress, or a rotated token." >&2
fi
else
  echo "DATABRICKS_SHARING_TOKEN not set — skipping the databricks_share catalog"
fi

if [ "${SKIP_LAKEKEEPER_CATALOG:-0}" != "1" ]; then
  echo "Creating local Lakekeeper catalog (lakekeeper_local)..."
  mysql -h starrocks -P 9030 -u root <<SQL
DROP CATALOG IF EXISTS lakekeeper_local;
CREATE EXTERNAL CATALOG lakekeeper_local
COMMENT "Local Lakekeeper REST catalog backed by MinIO"
PROPERTIES (
    "type"                      = "iceberg",
    "iceberg.catalog.type"      = "rest",
    "iceberg.catalog.uri"       = "http://lakekeeper:8181/catalog/",
    "iceberg.catalog.warehouse" = "risingwave-warehouse",
    "aws.s3.endpoint"           = "http://minio-0:9301",
    "aws.s3.access_key"         = "hummockadmin",
    "aws.s3.secret_key"         = "hummockadmin",
    "aws.s3.enable_path_style_access" = "true",
    "aws.s3.region"             = "us-east-1"
);
SQL
else
  echo "Skipping local Lakekeeper catalog (not used by reverse ETL)."
fi

echo "Creating RisingWave JDBC catalog (risingwave)..."
mysql -h starrocks -P 9030 -u root <<SQL
DROP CATALOG IF EXISTS risingwave;
CREATE EXTERNAL CATALOG risingwave
COMMENT "RisingWave PostgreSQL JDBC federation"
PROPERTIES (
  "type"            = "jdbc",
  "user"            = "root",
  "password"        = "root",
  # binaryTransfer=false forces the Postgres JDBC driver to use text protocol
  # instead of binary. Without it, StarRocks CN's native JDBC scanner
  # intermittently misdecodes RisingWave's binary-protocol timestamps as
  # 2000-01-01 00:00:00 (Postgres's own internal epoch -- i.e. zeroed/stale
  # buffer memory, not a StarRocks default) after a small, fixed number of
  # queries per CN process lifetime; row counts through the catalog also
  # fluctuated. Confirmed via 100+ repeated queries with this flag: zero
  # corruption, vs. reliably reproducing within ~6 calls without it. See
  # docs/SR_POC_ICEBERG_COUNTRIES_MIGRATION.md.
  #
  # connectTimeout/loginTimeout=2 (PG driver params, seconds): make each
  # connection ATTEMPT to a down RisingWave fail instantly instead of hanging.
  # This alone does NOT bound the total error latency -- the FE's HikariCP
  # metadata pool retries until its own connectionTimeout (see
  # jdbc_connection_timeout_ms in starrocks/fe-entrypoint.sh, which is what
  # actually bounds the 10-30s RW-down error lag seen live 2026-11-14).
  "jdbc_uri"        = "jdbc:postgresql://frontend-node-0:4566/dev?binaryTransfer=false&connectTimeout=2&loginTimeout=2",
  # VENDORED driver (compose mounts it into FE + CN from ./drivers/):
  # pgjdbc 42.7.15+ qualify their metadata SQL as OPERATOR(pg_catalog.!~),
  # which RisingWave can't execute (risingwave#112), so SR 4.2.1's
  # getSchemas()-based database validation fails with "Unknown database
  # 'public'" (seen live 2026-12-25). 42.7.14 is the last plain-SQL
  # release; file:// also removes the Maven-Central download dependency,
  # whose failure behind a VPN silently fell back to the bundled 42.7.15.
  "driver_url"      = "file:///opt/starrocks/jdbc_drivers/postgresql-42.7.14.jar",
  "driver_class"    = "org.postgresql.Driver",
  "schema_resolver" = "postgresql"
);
SQL

echo "Creating demo Postgres JDBC catalog (postgres_local)..."
mysql -h starrocks -P 9030 -u root <<SQL
DROP CATALOG IF EXISTS postgres_local;
CREATE EXTERNAL CATALOG postgres_local
COMMENT "Demo Postgres target (Debezium JDBC sink) via JDBC federation"
PROPERTIES (
  "type"            = "jdbc",
  "user"            = "postgres",
  "password"        = "${POSTGRES_PASSWORD}",
  # binaryTransfer=false for the same reason as the risingwave catalog above:
  # the Postgres JDBC driver's binary protocol misdecodes timestamps in the
  # CN's native scanner.
  "jdbc_uri"        = "jdbc:postgresql://0.250.250.254:5432/postgres?binaryTransfer=false",
  # VENDORED driver (compose mounts it into FE + CN from ./drivers/):
  # pgjdbc 42.7.15+ qualify their metadata SQL as OPERATOR(pg_catalog.!~),
  # which RisingWave can't execute (risingwave#112), so SR 4.2.1's
  # getSchemas()-based database validation fails with "Unknown database
  # 'public'" (seen live 2026-12-25). 42.7.14 is the last plain-SQL
  # release; file:// also removes the Maven-Central download dependency,
  # whose failure behind a VPN silently fell back to the bundled 42.7.15.
  "driver_url"      = "file:///opt/starrocks/jdbc_drivers/postgresql-42.7.14.jar",
  "driver_class"    = "org.postgresql.Driver",
  "schema_resolver" = "postgresql"
);
SQL

# NOTE: this project tried three different mechanisms to get "hot" RisingWave
# data into StarRocks without a live per-query JDBC touch: a 10s-refresh
# local MV mirror, a StarRocks Routine Load job off RisingWave's `funnel`
# Kafka topic (hard 5s minimum batch interval, StarRocks-enforced), and a
# native RisingWave StarRocks sink (Stream Load-based, no floor, but
# every-checkpoint flushing overloaded compaction on the receiving table and
# made query latency worse). All were reverted 2026-09-07 in favor of the
# original live JDBC SELECT (see dbt_starrocks/models/dashboard_funnel_serving.sql
# and docs/SR_POC_ICEBERG_COUNTRIES_MIGRATION.md for the full history) --
# do not re-add a hot_funnel_kafka table/Routine Load job/native sink here
# without reading that history first.

echo "Raising planner optimize timeout for external-catalog queries..."
# Default new_planner_optimize_timeout (3000ms) is too tight for queries
# against databricks_uc: evaluating MV rewrite eligibility against an
# Iceberg external catalog requires fetching Hive/Iceberg metadata during
# planning, which alone can take ~3.1-3.6s here -- right at the default
# timeout boundary, causing intermittent "StarRocks planner use long time"
# 1064 errors even though the query itself (and the eventual MV-rewritten
# plan) runs in ~1-3s. Confirmed 2026-09-14 investigating a Superset error
# on the Query Rewrite Demo dashboard: EXPLAIN on the exact
# Superset-wrapped query (subquery + ORDER BY + LIMIT, as Superset issues
# it) reproduced the failure directly against StarRocks, with no
# correlating FE GC pause -- ruling out JVM heap pressure as the cause
# despite the error message's own "1. FE Full GC" framing. Set as a GLOBAL
# session variable (not just fe.conf) so it applies to every connection,
# including Superset's, without per-connection init_command changes.
mysql -h starrocks -P 9030 -u root -e "SET GLOBAL new_planner_optimize_timeout = 15000;"

# Benchmark catalog (SR 4.2, demo addition 2026-12-25): a built-in catalog
# that GENERATES TPC-H / TPC-DS / SSB data at query time — no loading, no
# storage. The demo UI's benchmark page runs real analytics over it
# (TPC-H SF1 = 6M lineitem rows, sub-second aggregations). Idempotent:
# skipped if it already exists (the FE persists catalogs across restarts).
mysql -h starrocks -P 9030 -u root -e "CREATE EXTERNAL CATALOG sr_benchmark PROPERTIES('type'='benchmark', 'scale'='1');" 2>/dev/null || true

echo "Verifying catalogs..."
mysql -h starrocks -P 9030 -u root -e "SHOW CATALOGS LIKE 'databricks_uc'; SHOW CATALOGS LIKE 'risingwave'; SHOW CATALOGS LIKE 'postgres_local';"
if [ "${SKIP_LAKEKEEPER_CATALOG:-0}" != "1" ]; then
  mysql -h starrocks -P 9030 -u root -e "SHOW CATALOGS LIKE 'lakekeeper_local';"
fi
echo "StarRocks init complete."
