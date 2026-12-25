#!/bin/bash
set -e

# Shared-data FE entrypoint (starrocks/fe-ubuntu image). Adapted from the old
# allin1-ubuntu docker-entrypoint.sh (starrocks/docker-entrypoint.sh, kept for
# reference next to the commented-out shared-nothing service in
# docker-compose.yml) -- same ADLS credential + tuning logic, different conf
# paths (/opt/starrocks/fe/conf instead of /data/deploy/starrocks/fe/conf) and
# no BE-side steps (those now live in cn-entrypoint.sh).

# --- ABFS authentication, so StarRocks can read the actual Databricks Unity
# Catalog table data files (physically stored in ADLS Gen2) -- separate from
# and in addition to the OAuth credential the databricks_uc REST catalog uses
# for metadata (see starrocks/init_catalog.sh). Without this, queries against
# databricks_uc fail with "Failed to get file system for path: abfss://...".
# Only the storage-auth modes need the account name; "none" (UC credential
# vending) never builds an ADLS path from it.
if [ "${STARROCKS_ADLS_AUTH_MODE:-oauth}" != "none" ]; then
  : "${ADLS_ACCOUNT_NAME:?ADLS_ACCOUNT_NAME must be set}"
fi

ADLS_AUTH_MODE="${STARROCKS_ADLS_AUTH_MODE:-oauth}"

if [ "$ADLS_AUTH_MODE" = "sas" ]; then
  : "${ADLS_PROTO_SAS_TOKEN:?ADLS_PROTO_SAS_TOKEN must be set for SAS authentication}"
  ADLS_HOST="${ADLS_ACCOUNT_NAME}.dfs.core.windows.net"
  SAS_TOKEN_XML="$(printf '%s' "$ADLS_PROTO_SAS_TOKEN" | sed 's/&/\&amp;/g; s/</\&lt;/g; s/>/\&gt;/g; s/"/\&quot;/g')"
  AZURE_XML="
<configuration>
  <property>
    <name>fs.azure.account.auth.type.${ADLS_HOST}</name>
    <value>SAS</value>
  </property>
  <property>
    <name>fs.azure.sas.token.provider.type.${ADLS_HOST}</name>
    <value>com.risingwave.starrocks.FixedSASTokenProvider</value>
  </property>
  <property>
    <name>fs.azure.sas.fixed.token.${ADLS_HOST}</name>
    <value>${SAS_TOKEN_XML}</value>
  </property>
</configuration>"
elif [ "$ADLS_AUTH_MODE" = "oauth" ]; then
  : "${ADLS_CLIENT_ID:?ADLS_CLIENT_ID must be set for ADLS OAuth}"
  : "${ADLS_CLIENT_SECRET:?ADLS_CLIENT_SECRET must be set for ADLS OAuth}"
  : "${ADLS_TENANT_ID:?ADLS_TENANT_ID must be set for ADLS OAuth}"
  ADLS_HOST="${ADLS_ACCOUNT_NAME}.dfs.core.windows.net"
  AZURE_XML="
<configuration>
  <property>
    <name>fs.azure.account.auth.type.${ADLS_HOST}</name>
    <value>OAuth</value>
  </property>
  <property>
    <name>fs.azure.account.oauth.provider.type.${ADLS_HOST}</name>
    <value>org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider</value>
  </property>
  <property>
    <name>fs.azure.account.oauth2.client.id.${ADLS_HOST}</name>
    <value>${ADLS_CLIENT_ID}</value>
  </property>
  <property>
    <name>fs.azure.account.oauth2.client.secret.${ADLS_HOST}</name>
    <value>${ADLS_CLIENT_SECRET}</value>
  </property>
  <property>
    <name>fs.azure.account.oauth2.client.endpoint.${ADLS_HOST}</name>
    <value>https://login.microsoftonline.com/${ADLS_TENANT_ID}/oauth2/token</value>
  </property>
</configuration>"
elif [ "$ADLS_AUTH_MODE" = "account_key" ]; then
  : "${ADLS_ACCOUNT_KEY:?ADLS_ACCOUNT_KEY must be set for account-key authentication}"
  AZURE_XML="
<configuration>
  <property>
    <name>fs.azure.account.key.${ADLS_ACCOUNT_NAME}.dfs.core.windows.net</name>
    <value>${ADLS_ACCOUNT_KEY}</value>
  </property>
</configuration>"
elif [ "$ADLS_AUTH_MODE" = "none" ]; then
  # No storage credentials: every Iceberg read goes through UC credential vending
  # (the databricks_uc catalog's own OAuth identity), so the FE never touches
  # ADLS directly. The empty core-site.xml keeps the write below well-formed.
  AZURE_XML="
<configuration>
</configuration>"
else
  echo "Unsupported STARROCKS_ADLS_AUTH_MODE: ${STARROCKS_ADLS_AUTH_MODE}" >&2
  exit 1
fi

echo "$AZURE_XML" > /opt/starrocks/fe/conf/core-site.xml

# --- shared-data mode, storage on MinIO (see docs/SR_POC_STARROCKS_SHARED_DATA_MINIO.md) ---
grep -q '^run_mode' /opt/starrocks/fe/conf/fe.conf || echo "run_mode = shared_data" >> /opt/starrocks/fe/conf/fe.conf
grep -q '^cloud_native_storage_type' /opt/starrocks/fe/conf/fe.conf || echo "cloud_native_storage_type = S3" >> /opt/starrocks/fe/conf/fe.conf

# --- Iceberg metadata cache + background refresh (see old docker-entrypoint.sh for full rationale) ---
grep -q 'iceberg_metadata_memory_cache_capacity' /opt/starrocks/fe/conf/fe.conf || cat >> /opt/starrocks/fe/conf/fe.conf <<'EOF'

iceberg_metadata_memory_cache_capacity = 268435456
background_refresh_metadata_interval_millis = 300000
EOF

# --- reduce JVM heap ceiling from the image's default (was -Xmx8192m on allin1;
# fe-ubuntu's own default may differ, force a fixed ceiling either way).
# Raised 3072m -> 4096m on 2026-09-14: FE GC log showed a 3.5s "Humongous
# Allocation" pause under real query load (Query Rewrite Demo dashboard),
# which is long enough to blow the planner's optimize timeout and surface
# as an "Unexpected error" in Superset. Container has a 5G memory limit /
# 3G reservation (docker-compose.yml), so 4096m heap still leaves headroom
# for metaspace + native memory (Iceberg metadata cache, ADLS/Hadoop libs). ---
if grep -q -- '-Xmx' /opt/starrocks/fe/conf/fe.conf; then
  sed -i -E 's/-Xmx[0-9]+[mMgG]/-Xmx4096m/' /opt/starrocks/fe/conf/fe.conf
else
  echo 'JAVA_OPTS="-Xmx4096m"' >> /opt/starrocks/fe/conf/fe.conf
fi

# --- disable query-triggered connector-table analyze concurrency (avoids the
# known stats-cache-refresher IllegalStateException tax on JDBC/Iceberg catalog
# queries, see docs/SR_POC_ICEBERG_COUNTRIES_MIGRATION.md) ---
grep -q 'connector_table_query_trigger_analyze_max_running_task_num' /opt/starrocks/fe/conf/fe.conf || cat >> /opt/starrocks/fe/conf/fe.conf <<'EOF'

connector_table_query_trigger_analyze_max_running_task_num = 0
EOF

# --- lower the async MV minimum refresh interval (default 60s -> 10s) ---
grep -q 'materialized_view_min_refresh_interval' /opt/starrocks/fe/conf/fe.conf || cat >> /opt/starrocks/fe/conf/fe.conf <<'EOF'

materialized_view_min_refresh_interval = 10
EOF

# --- near-real-time Delta federation freshness (serving-layer doc §13): the
# FE refreshes external-catalog metadata (incl. the Delta file list) in the
# background every hive_meta_cache_refresh_interval_s — default 60s, so a
# Delta commit could stay invisible for up to a minute. 5s bounds that lag;
# with five small demo sources the polling cost is negligible. Both keys are
# runtime-immutable (IsMutable=false in ADMIN SHOW FRONTEND CONFIG), hence
# fe.conf + restart rather than ADMIN SET. ---
grep -q 'hive_meta_cache_refresh_interval_s' /opt/starrocks/fe/conf/fe.conf || cat >> /opt/starrocks/fe/conf/fe.conf <<'EOF'

hive_meta_cache_refresh_interval_s = 5
remote_file_cache_refresh_interval_s = 5
EOF

# --- flexible partial update (SR 4.2, demo addition 2026-12-25): lets
# partial_update_mode=flexible_row Stream Loads merge supplied columns with
# the stored row without reading it first. Off by default in 4.2.1; the
# stream-load demo's fourth load uses the mode, so persist it here (and on
# the CN — see cn-entrypoint.sh). Runtime-immutable on this build, hence
# fe.conf + restart rather than ADMIN SET. ---
grep -q 'enable_flexible_partial_update' /opt/starrocks/fe/conf/fe.conf || cat >> /opt/starrocks/fe/conf/fe.conf <<'EOF'

enable_flexible_partial_update = true
EOF

# --- Python UDFs (SR 4.2, demo addition 2026-12-25): the AI Risk demo's SR
# twin (sql/ai_risk_sr_demo.sql) runs its adjudication UDF as type='Python'.
# Not runtime-mutable (ADMIN SET rejected), hence fe.conf + restart. The UDF
# runtime itself lives in the derived CN image (starrocks/cn-Dockerfile).
grep -q 'enable_udf' /opt/starrocks/fe/conf/fe.conf || cat >> /opt/starrocks/fe/conf/fe.conf <<'EOF'

enable_udf = true
EOF

# --- Arrow Flight SQL serving (spike 2026-11-10): columnar result delivery for
# Python/DuckDB/BI clients over gRPC, instead of the MySQL wire protocol. The
# Flight jars ship in the image but the port is disabled by default
# (arrow_flight_port = -1), and the key is runtime-immutable
# (IsMutable=false), hence fe.conf + restart. ---
grep -q 'arrow_flight_port' /opt/starrocks/fe/conf/fe.conf || cat >> /opt/starrocks/fe/conf/fe.conf <<'EOF'

arrow_flight_port = 8010
EOF

# --- fast-fail JDBC catalog queries when a federated source (RisingWave) is
# down. The FE's metadata pool is HikariCP: each connection ATTEMPT to the
# dead host fails instantly (UnknownHostException), but Hikari keeps retrying
# until its connectionTimeout -- default 10s -- so every RW-backed chart
# burned 10-30s before erroring (seen live 2026-11-14, fe.log: "HikariPool-N
# - Connection is not available, request timed out after 10002ms"). 1s bounds
# it (views resolving through the catalog borrow from the pool up to 3 times,
# so 2s still meant ~6s for dashboard_funnel_serving). Runtime-immutable,
# hence fe.conf + restart. Pairs with the PG driver's connectTimeout/
# loginTimeout on the catalog URI (starrocks/init_catalog.sh) and the
# "RisingWave not available" error rewrite (superset/superset_config.py). ---
if ! grep -q 'jdbc_connection_timeout_ms' /opt/starrocks/fe/conf/fe.conf; then
  echo "" >> /opt/starrocks/fe/conf/fe.conf
  echo "jdbc_connection_timeout_ms = 1000" >> /opt/starrocks/fe/conf/fe.conf
elif ! grep -q 'jdbc_connection_timeout_ms = 1000' /opt/starrocks/fe/conf/fe.conf; then
  sed -i 's/^jdbc_connection_timeout_ms.*/jdbc_connection_timeout_ms = 1000/' /opt/starrocks/fe/conf/fe.conf
fi

# Arrow Flight's direct-memory access needs this Java 17+ add-opens in the FE
# JVM; without it every query fails in the FE's BE proxy with
# "Failed to initialize MemoryUtil" (found 2026-11-10).
if ! grep -q 'add-opens=java.base/java.nio' /opt/starrocks/fe/conf/fe.conf; then
  sed -i 's/^JAVA_OPTS="\([^"]*\)"/JAVA_OPTS="\1 --add-opens=java.base\/java.nio=org.apache.arrow.memory.core,ALL-UNNAMED"/' /opt/starrocks/fe/conf/fe.conf
fi

# --- group-level query queueing: NOT available on 4.1.7, and do NOT try to
# "fix" it by disabling v2 (probed exhaustively 2026-11-17). The docs say
# group-level queuing via concurrency_limit is a v1-only feature and v2
# (default from v4.1) replaced it -- but on this build the v1 path is inert:
# with enable_query_queue_v2=false + enable_group_level_query_queue=true +
# enable_query_queue_select=true, SHOW USAGE RESOURCE GROUPS showed 3
# concurrent queries running in a concurrency_limit=2 group, no queue, no
# error. StarRocks PR #78425 (unmerged) confirms from maintainer words: v2
# has no resource-group logic, and with enable_group_level_query_queue=true
# the FE tells the BE to skip its check, so the limit is enforced NOWHERE.
# With v2 ON (default) + enable_group_level_query_queue=false (default),
# the BE-side check DOES enforce: over-limit queries fail fast with
# "Exceed concurrency limit". That fail-fast admission control is what the
# starrocks_feature_demo_setup asset arms on rg_superset_demo
# (concurrency_limit=10). Keep v2 at its default: strip any
# enable_query_queue_v2=false line an older entrypoint appended. ---
sed -i '/^enable_query_queue_v2/d' /opt/starrocks/fe/conf/fe.conf

exec /opt/starrocks/fe/bin/start_fe.sh --host_type FQDN
