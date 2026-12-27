#!/bin/bash
# Start the DuckDB bridge (Postgres wire on :5433), supervised.
#
# One host DuckDB process that is BOTH a Delta Sharing client (the OSS
# client StarRocks lacks — it reads the pure-Delta tables no SR catalog can
# see) and a Postgres-wire SERVER (duckflight). SR's duckdb_bridge JDBC
# catalog queries it like Postgres, so SR joins SR-hot data with the
# Databricks share in plain SQL. See scripts/starrocks_duckbridge.py.
#
# Requires: the .venv (duckdb + extensions), the share profile at
# ~/.databricks/shares/open_sharing_test.share, StarRocks up (for the
# catalog push — retried from the heartbeat if it isn't yet).
set -e

cd "$(dirname "$0")/.."

if lsof -ti :5433 -sTCP:LISTEN >/dev/null 2>&1; then
    echo "✅ duckdb-bridge already running on :5433"
    exit 0
fi

echo "=== Starting duckdb-bridge on :5433 (supervised) ==="
while true; do
    .venv/bin/python scripts/starrocks_duckbridge.py
    rc=$?
    echo "⚠️  duckdb-bridge exited (rc=$rc) — restarting in 2s" >&2
    sleep 2
done
