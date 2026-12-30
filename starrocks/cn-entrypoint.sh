#!/bin/bash
set -e

# Shared-data CN entrypoint (starrocks/cn-ubuntu image). CN replaces BE in
# shared-data clusters and does the actual data scanning, so it needs the
# same ADLS credentials as the FE (see fe-entrypoint.sh) plus the data-cache
# tuning the old allin1 setup applied to its BE conf.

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
  # (the databricks_uc catalog's own OAuth identity), so the FE/BE never touches
  # ADLS directly. The empty core-site.xml keeps the write below well-formed.
  AZURE_XML="
<configuration>
</configuration>"
else
  echo "Unsupported STARROCKS_ADLS_AUTH_MODE: ${STARROCKS_ADLS_AUTH_MODE}" >&2
  exit 1
fi

echo "$AZURE_XML" > /opt/starrocks/cn/conf/core-site.xml

# --- data cache (Parquet block cache), same values as the old BE conf ---
grep -q 'datacache_enable' /opt/starrocks/cn/conf/cn.conf || cat >> /opt/starrocks/cn/conf/cn.conf <<'EOF'

datacache_enable = true
datacache_mem_size = 671088640
EOF

# The rejection ledger (SR 4.2, demo addition 2026-12-25): keep every
# FILTERED row in _statistics_.rejected_records (raw record + reason).
# Without this the stream-load page's malformed load would filter silently.
# Guarded on ITS OWN key — piggybacking on the datacache guard above would
# never append to a container whose cn.conf predates this addition.
grep -q 'enable_rejected_record_sync' /opt/starrocks/cn/conf/cn.conf || cat >> /opt/starrocks/cn/conf/cn.conf <<'EOF'

enable_rejected_record_sync = true
EOF

# Flexible partial update (SR 4.2, demo addition 2026-12-25): required on
# the CN alongside the FE's flag for partial_update_mode=flexible_row
# Stream Loads (the stream-load page's fourth load). Mirrors the FE flag
# in fe-entrypoint.sh. Written to BOTH conf files — the CN is documented
# to read be.conf for some keys (see the arrow_flight block below).
for _conf in /opt/starrocks/cn/conf/be.conf /opt/starrocks/cn/conf/cn.conf; do
  grep -q 'enable_flexible_partial_update' "$_conf" || cat >> "$_conf" <<'EOF'

enable_flexible_partial_update = true
EOF
done

# Python UDF runtime location (SR 4.2, demo addition 2026-12-25): points at
# the interpreter prefix baked into the derived CN image
# (starrocks/cn-Dockerfile). The CN validates this AT STARTUP and exits
# cleanly (silent crash loop) if <env>/bin/python3 is missing — the guard
# here is on its own key so existing containers pick it up on restart.
for _conf in /opt/starrocks/cn/conf/be.conf /opt/starrocks/cn/conf/cn.conf; do
  grep -q 'python_envs' "$_conf" || cat >> "$_conf" <<'EOF'

python_envs = /opt/pyenv
EOF
done

# Python worker creation timeout (demo addition 2026-12-30): the first UDF
# call after ~5 idle minutes occasionally failed with "create worker
# timeout, cost 1000ms: BE:10001" — Python workers are forked child
# processes that expire after python_worker_expire_time_sec (300s default),
# and a cold fork under a loaded Docker VM can exceed the 1s default of
# create_child_worker_timeout_ms (SR 4.2.1 source: "create time worker
# timeout"). 10s trades one slower first call for no hard failure; warm
# calls reuse a worker in ~600-800ms. The key is CONF_mInt32, so the live
# CN also got this via update_config — no restart needed (2026-12-30).
for _conf in /opt/starrocks/cn/conf/be.conf /opt/starrocks/cn/conf/cn.conf; do
  grep -q 'create_child_worker_timeout_ms' "$_conf" || cat >> "$_conf" <<'EOF'

create_child_worker_timeout_ms = 10000
EOF
done

# Load-process memory headroom (demo addition 2026-12-27): the rewrite-join
# page's dim_users model inserts 100M generated rows in ONE statement, and on
# the 12GB VM the default load budget (30% of mem_limit, soft ~3.2GB) killed
# the load in ~5s ("memory limit exceeded ... load_process_max_memory_hard_
# limit_ratio"). 45% widens the soft limit so flush keeps up with the burst.
# Runtime ADMIN SET/HTTP update_config don't exist on the 4.2.1 CN, so this
# is the only lever — restart the CN to apply.
for _conf in /opt/starrocks/cn/conf/be.conf /opt/starrocks/cn/conf/cn.conf; do
  grep -q 'load_process_max_memory_limit_percent' "$_conf" || cat >> "$_conf" <<'EOF'

load_process_max_memory_limit_percent = 45
EOF
done

# --- Arrow Flight SQL (spike 2026-11-10, mirrors fe-entrypoint.sh): the FE
# proxies DoGet result batches to the CN's own Flight service. Without this
# port the proxy fails with "port out of range:-1". Only reachable inside the
# docker network (FE -> CN), so no host port publishing. NOTE: the CN process
# reads be.conf for this key — its startup log says so explicitly; appending
# to cn.conf alone is ignored (found 2026-11-10). ---
for _conf in /opt/starrocks/cn/conf/be.conf /opt/starrocks/cn/conf/cn.conf; do
  grep -q 'arrow_flight_port' "$_conf" || cat >> "$_conf" <<'EOF'

arrow_flight_port = 8010
EOF
done

sleep 15
ulimit -u 65535 || true
ulimit -n 65535 || true
mysql --connect-timeout 2 -h starrocks -P9030 -uroot -e "ALTER SYSTEM ADD COMPUTE NODE \"starrocks-cn:9050\";" || true
exec /opt/starrocks/cn/bin/start_cn.sh
