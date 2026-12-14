#!/bin/bash
set -e

# Use the user's home directory for dbt config (works for both root and dagster user)
DBT_HOME="${HOME}/.dbt"

# Generate dbt manifest only for the full code location. The lean reverse-ETL
# location deliberately excludes dbt and must not pay its startup cost.
if [ "$DAGSTER_CODE_LOCATION" != "orchestration.reverse_etl_definitions" ] && [ ! -f "/workspace/dbt/target/manifest.json" ]; then
    echo "Generating dbt manifest..."
    cd /workspace/dbt
    # Create minimal profiles.yml if it doesn't exist
    mkdir -p "$DBT_HOME"
    if [ ! -f "$DBT_HOME/profiles.yml" ]; then
        cat > "$DBT_HOME/profiles.yml" << 'EOF'
funnel_profile:
  target: dev
  outputs:
    dev:
      type: risingwave
      host: frontend-node-0
      port: 4566
      user: root
      database: dev
      schema: public
EOF
    fi
    dbt parse || echo "dbt parse completed with warnings"
    cd /workspace
fi

# Ensure dagster_storage directory exists
mkdir -p /workspace/dagster_storage/logs

# A fresh SQLite volume permits only one migrator. The webserver, its warm
# worker, the code server, and the daemon otherwise race their initial
# DagsterInstance construction and can stamp duplicate Alembic heads. Every
# container takes the same volume-backed lock; later constructors only verify
# the already-current schema. Keep this ahead of every requested command.
/opt/dagster-venv/bin/python - <<'PY'
import fcntl
from pathlib import Path

from dagster import DagsterInstance

lock_path = Path("/workspace/dagster_storage/instance-init.lock")
with lock_path.open("a+") as lock_file:
    fcntl.flock(lock_file, fcntl.LOCK_EX)
    with DagsterInstance.get():
        pass
PY

# Resolve HOST_POSTGRES_URL for RisingWave JDBC sink
# RisingWave's embedded connector doesn't read /etc/hosts, so host.docker.internal
# won't resolve. We resolve the IP here and pass it as an env var for dbt.
if [ -z "$HOST_POSTGRES_URL" ]; then
    HOST_IP=$(getent hosts host.docker.internal | awk '{print $1}')
    if [ -n "$HOST_IP" ]; then
        export HOST_POSTGRES_URL="jdbc:postgresql://${HOST_IP}:5432/postgres"
        echo "Resolved HOST_POSTGRES_URL=${HOST_POSTGRES_URL}"
    else
        echo "WARNING: Could not resolve host.docker.internal, using default"
        export HOST_POSTGRES_URL="jdbc:postgresql://host.docker.internal:5432/postgres"
    fi
fi

# The lean demo keeps one preloaded run worker beside the webserver. It has its
# own process group so Dagster step children cannot outlive a crashed worker and
# race the next worker's conservative recovery. Other modes keep the plain exec.
if [ "$DAGSTER_CODE_LOCATION" = "orchestration.reverse_etl_definitions" ] \
    && [ "${REVERSE_ETL_WARM_ENABLED:-0}" = "1" ] \
    && [ "$1" = "dagster-webserver" ]; then
    setsid /opt/dagster-venv/bin/python -m orchestration.reverse_etl_warm_worker &
    worker_pid=$!
    "$@" &
    webserver_pid=$!

    shutdown_pair() {
        trap - TERM INT
        kill -TERM "$webserver_pid" 2>/dev/null || true
        kill -TERM -- "-$worker_pid" 2>/dev/null || true
    }
    trap shutdown_pair TERM INT

    set +e
    wait -n "$webserver_pid" "$worker_pid"
    status=$?
    if kill -0 "$worker_pid" 2>/dev/null; then
        kill -TERM -- "-$worker_pid" 2>/dev/null || true
    else
        # The worker died: kill its whole group BEFORE Docker can restart us.
        kill -KILL -- "-$worker_pid" 2>/dev/null || true
    fi
    kill -TERM "$webserver_pid" 2>/dev/null || true
    wait "$worker_pid" 2>/dev/null
    wait "$webserver_pid" 2>/dev/null
    exit "$status"
fi

# Start the requested command
exec "$@"
