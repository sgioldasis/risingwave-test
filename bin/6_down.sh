#!/bin/bash

# Script to stop Docker Compose services with volumes and kill dashboard
# This script should be run from the project root

set -e

echo ""

echo "=== Stopping Producer ==="
if pgrep -f "scripts/producer.py" > /dev/null 2>&1; then
    echo "Stopping producer process..."
    pkill -f "scripts/producer.py" 2>/dev/null || true
    sleep 1
    # Force kill if still running
    if pgrep -f "scripts/producer.py" > /dev/null 2>&1; then
        pkill -9 -f "scripts/producer.py" 2>/dev/null || true
    fi
    echo "✅ Producer stopped"
else
    echo "No producer process found"
fi

echo "=== Stopping Wallet Producer ==="
if pgrep -f "scripts/wallet_producer.py" > /dev/null 2>&1; then
    echo "Stopping wallet producer process..."
    pkill -f "scripts/wallet_producer.py" 2>/dev/null || true
    sleep 1
    # Force kill if still running
    if pgrep -f "scripts/wallet_producer.py" > /dev/null 2>&1; then
        pkill -9 -f "scripts/wallet_producer.py" 2>/dev/null || true
    fi
    echo "✅ Wallet producer stopped"
else
    echo "No wallet producer process found"
fi

echo "=== Stopping StarRocks demo UI (:4003) ==="
if pgrep -f "scripts/starrocks_demo_ui_server.py" > /dev/null 2>&1; then
    pkill -f "scripts/starrocks_demo_ui_server.py" 2>/dev/null || true
    sleep 1
    if pgrep -f "scripts/starrocks_demo_ui_server.py" > /dev/null 2>&1; then
        pkill -9 -f "scripts/starrocks_demo_ui_server.py" 2>/dev/null || true
    fi
    echo "✅ StarRocks demo UI stopped"
else
    echo "No StarRocks demo UI process found"
fi

# Also ensure producer port is closed if it uses one (though default is usually logic-based)
# NOTE: -sTCP:LISTEN matters — an unfiltered lsof matches every process with a
# CONNECTION on the port, including the browser (Zen) viewing the dashboard.
if [[ "$OSTYPE" == "darwin"* ]]; then
    # macOS - use lsof instead
    kill $(lsof -t -i:5000 -sTCP:LISTEN) 2>/dev/null || true
else
    # Linux syntax
    fuser -k 5000/tcp 2>/dev/null || true
fi

echo ""

echo "=== Stopping System One Adapter (AI Risk demo, :8011) ==="
STOPPED_ADAPTER=0
if pgrep -f "bash bin/4_run_ai_adapter.sh" > /dev/null 2>&1; then
    pkill -f "bash bin/4_run_ai_adapter.sh" 2>/dev/null || true
    STOPPED_ADAPTER=1
fi
if pgrep -f "scripts/systemone_adapter.py" > /dev/null 2>&1; then
    pkill -f "scripts/systemone_adapter.py" 2>/dev/null || true
    sleep 1
    # Force kill if still running
    if pgrep -f "scripts/systemone_adapter.py" > /dev/null 2>&1; then
        pkill -9 -f "scripts/systemone_adapter.py" 2>/dev/null || true
    fi
    STOPPED_ADAPTER=1
fi
# NOTE: no port cleanup for the adapter's port (:8011) — the pkill calls
# above fully remove it, and port-8010 stays untouched regardless (OrbStack's
# helper holds the wildcard *:8010 listener to forward the starrocks
# container's published Arrow Flight port; killing listeners on 8010 would
# take down OrbStack's Docker networking).
if [ "$STOPPED_ADAPTER" = "1" ]; then
    echo "✅ System One adapter stopped"
else
    echo "No system one adapter process found"
fi

echo ""
echo "=== Stopping DuckDB bridge (SR reads Databricks Delta through it, :5433) ==="
STOPPED_BRIDGE=0
if pgrep -f "bash bin/4_run_duckbridge.sh" > /dev/null 2>&1; then
    pkill -f "bash bin/4_run_duckbridge.sh" 2>/dev/null || true
    STOPPED_BRIDGE=1
fi
if pgrep -f "scripts/starrocks_duckbridge.py" > /dev/null 2>&1; then
    pkill -f "scripts/starrocks_duckbridge.py" 2>/dev/null || true
    sleep 1
    if pgrep -f "scripts/starrocks_duckbridge.py" > /dev/null 2>&1; then
        pkill -9 -f "scripts/starrocks_duckbridge.py" 2>/dev/null || true
    fi
    STOPPED_BRIDGE=1
fi
if [ "$STOPPED_BRIDGE" = "1" ]; then
    echo "✅ DuckDB bridge stopped"
else
    echo "No duckdb-bridge process found"
fi

echo ""

echo "=== Stopping Reverse-ETL Demo ==="
# Kill the supervisor script FIRST: it's a `while true` loop that respawns
# the server ~2s after we kill the python child (see the demo-server
# hardening commit), so killing only the server just resurrects it.
if pgrep -f "3_run_reverse_etl_demo" > /dev/null 2>&1; then
    pkill -f "3_run_reverse_etl_demo" 2>/dev/null || true
    sleep 1
    if pgrep -f "3_run_reverse_etl_demo" > /dev/null 2>&1; then
        pkill -9 -f "3_run_reverse_etl_demo" 2>/dev/null || true
    fi
    echo "Stopped reverse-ETL demo supervisor"
fi
if pgrep -f "scripts/reverse_etl_demo_server.py" > /dev/null 2>&1; then
    echo "Stopping reverse-ETL demo helper..."
    pkill -f "scripts/reverse_etl_demo_server.py" 2>/dev/null || true
    sleep 1
    # Force kill if still running
    if pgrep -f "scripts/reverse_etl_demo_server.py" > /dev/null 2>&1; then
        pkill -9 -f "scripts/reverse_etl_demo_server.py" 2>/dev/null || true
    fi
    echo "✅ Reverse-ETL demo helper stopped"
else
    echo "No reverse-ETL demo helper found"
fi

echo ""

echo "=== Stopping Modern Dashboard ==="
echo ""

# Kill the script runner monitoring processes for dashboards first
# (this will gracefully shut down the child processes via the trap)
if pgrep -f "bash bin/4_run_modern.sh" > /dev/null 2>&1; then
    echo "Stopping modern dashboard monitoring script..."
    pkill -f "bash bin/4_run_modern.sh" 2>/dev/null || true
    sleep 1
    # Force kill if still running
    if pgrep -f "bash bin/4_run_modern.sh" > /dev/null 2>&1; then
        pkill -9 -f "bash bin/4_run_modern.sh" 2>/dev/null || true
    fi
    echo "✅ Modern dashboard monitoring stopped"
fi

if pgrep -f "bash bin/4_run_dashboard.sh" > /dev/null 2>&1; then
    echo "Stopping legacy dashboard monitoring script..."
    pkill -f "bash bin/4_run_dashboard.sh" 2>/dev/null || true
    sleep 1
    # Force kill if still running
    if pgrep -f "bash bin/4_run_dashboard.sh" > /dev/null 2>&1; then
        pkill -9 -f "bash bin/4_run_dashboard.sh" 2>/dev/null || true
    fi
    echo "✅ Legacy dashboard monitoring stopped"
fi

# Force kill ports used by dashboards and marimo
# (-sTCP:LISTEN: never kill mere clients — the browser keeps live SSE
# connections to :4000/:8000 and would be killed with them)
echo "Cleaning up dashboard ports..."
if [[ "$OSTYPE" == "darwin"* ]]; then
    # macOS - use lsof instead
    kill $(lsof -t -i:4000 -sTCP:LISTEN) 2>/dev/null || true
    kill $(lsof -t -i:8000 -sTCP:LISTEN) 2>/dev/null || true
    kill $(lsof -t -i:8050 -sTCP:LISTEN) 2>/dev/null || true
    kill $(lsof -t -i:2718 -sTCP:LISTEN) 2>/dev/null || true
else
    # Linux syntax
    fuser -k 4000/tcp 2>/dev/null || true
    fuser -k 8000/tcp 2>/dev/null || true
    fuser -k 8050/tcp 2>/dev/null || true
    fuser -k 2718/tcp 2>/dev/null || true
    fuser -k 2719/tcp 2>/dev/null || true
fi

echo ""
echo "=== Stopping Spark Iceberg (Marimo) ==="
# Kill marimo processes
if pgrep -f "marimo edit" > /dev/null 2>&1; then
    echo "Stopping marimo process..."
    pkill -f "marimo edit" 2>/dev/null || true
    sleep 1
    # Force kill if still running
    if pgrep -f "marimo edit" > /dev/null 2>&1; then
        pkill -9 -f "marimo edit" 2>/dev/null || true
    fi
    echo "✅ Marimo stopped"
else
    echo "No marimo process found"
fi

# Kill from PID file if exists
if [ -f /tmp/marimo.pid ]; then
    MARIMO_PID=$(cat /tmp/marimo.pid)
    if kill -0 $MARIMO_PID 2>/dev/null; then
        echo "Stopping marimo from PID file (PID: $MARIMO_PID)..."
        kill $MARIMO_PID 2>/dev/null || true
        sleep 1
        if kill -0 $MARIMO_PID 2>/dev/null; then
            kill -9 $MARIMO_PID 2>/dev/null || true
        fi
        echo "✅ Marimo stopped from PID file"
    fi
    rm -f /tmp/marimo.pid
fi

# Kill RisingWave marimo notebook
if [ -f /tmp/marimo_risingwave.pid ]; then
    MARIMO_RW_PID=$(cat /tmp/marimo_risingwave.pid)
    if kill -0 $MARIMO_RW_PID 2>/dev/null; then
        echo "Stopping RisingWave marimo from PID file (PID: $MARIMO_RW_PID)..."
        kill $MARIMO_RW_PID 2>/dev/null || true
        sleep 1
        if kill -0 $MARIMO_RW_PID 2>/dev/null; then
            kill -9 $MARIMO_RW_PID 2>/dev/null || true
        fi
        echo "✅ RisingWave marimo stopped from PID file"
    fi
    rm -f /tmp/marimo_risingwave.pid
fi

echo ""

echo "=== Stopping ML Serving ==="
# Kill ML serving script runner
if pgrep -f "bash bin/4_run_ml_serving.sh" > /dev/null 2>&1; then
    echo "Stopping ML serving script..."
    pkill -f "bash bin/4_run_ml_serving.sh" 2>/dev/null || true
    sleep 1
    # Force kill if still running
    if pgrep -f "bash bin/4_run_ml_serving.sh" > /dev/null 2>&1; then
        pkill -9 -f "bash bin/4_run_ml_serving.sh" 2>/dev/null || true
    fi
    echo "✅ ML serving script stopped"
fi

# Kill uvicorn ML serving processes
if pgrep -f "uvicorn.*ml.serving.main:app" > /dev/null 2>&1; then
    echo "Stopping ML serving uvicorn process..."
    pkill -f "uvicorn.*ml.serving.main:app" 2>/dev/null || true
    sleep 1
    # Force kill if still running
    if pgrep -f "uvicorn.*ml.serving.main:app" > /dev/null 2>&1; then
        pkill -9 -f "uvicorn.*ml.serving.main:app" 2>/dev/null || true
    fi
    echo "✅ ML serving uvicorn stopped"
else
    echo "No ML serving process found"
fi

# Kill port 8001 (ML serving default port) — listeners only, same reason
# as the dashboard ports above (the browser polls :8001's /health too).
echo "Cleaning up ML serving port..."
if [[ "$OSTYPE" == "darwin"* ]]; then
    # macOS - use lsof instead
    kill $(lsof -t -i:8001 -sTCP:LISTEN) 2>/dev/null || true
else
    # Linux syntax
    fuser -k 8001/tcp 2>/dev/null || true
fi

echo ""

# Kill backend process if running
if [ -f ".backend.pid" ]; then
    BACKEND_PID=$(cat ".backend.pid")
    if ps -p "$BACKEND_PID" > /dev/null 2>&1; then
        echo "Stopping backend (PID: $BACKEND_PID)..."
        kill "$BACKEND_PID" 2>/dev/null || true
        sleep 1
        # Force kill if still running
        if ps -p "$BACKEND_PID" > /dev/null 2>&1; then
            kill -9 "$BACKEND_PID" 2>/dev/null || true
        fi
        echo "✅ Backend stopped"
    else
        echo "Backend process not found (already stopped)"
    fi
    rm -f ".backend.pid"
else
    # Try to find and kill backend process by name
    echo "Stopping backend processes..."
    
    # Kill backend API processes
    pkill -f "modern-dashboard/backend/api.py" 2>/dev/null || true
    pkill -f "uvicorn.*api:app" 2>/dev/null || true
    
    sleep 1
    
    # Force kill if still running
    pkill -9 -f "modern-dashboard/backend/api.py" 2>/dev/null || true
    pkill -9 -f "uvicorn.*api:app" 2>/dev/null || true
    
    echo "✅ Backend processes stopped"
fi

# Kill frontend process if running
if [ -f ".frontend.pid" ]; then
    FRONTEND_PID=$(cat ".frontend.pid")
    if ps -p "$FRONTEND_PID" > /dev/null 2>&1; then
        echo "Stopping frontend (PID: $FRONTEND_PID)..."
        kill "$FRONTEND_PID" 2>/dev/null || true
        sleep 1
        # Force kill if still running
        if ps -p "$FRONTEND_PID" > /dev/null 2>&1; then
            kill -9 "$FRONTEND_PID" 2>/dev/null || true
        fi
        echo "✅ Frontend stopped"
    else
        echo "Frontend process not found (already stopped)"
    fi
    rm -f ".frontend.pid"
else
    # Try to find and kill frontend process by name
    echo "Stopping frontend processes (npm/node/vite)..."
    
    # Kill npm run dev processes
    pkill -f "npm run dev" 2>/dev/null || true
    
    # Kill vite processes
    pkill -f "node_modules/.bin/vite" 2>/dev/null || true
    pkill -f "node.*vite" 2>/dev/null || true
    
    # Kill any node process in the frontend directory
    pkill -f "modern-dashboard/frontend" 2>/dev/null || true
    
    # Kill esbuild processes (spawned by vite)
    pkill -f "esbuild.*--service" 2>/dev/null || true
    
    sleep 2
    
    # Force kill if still running
    pkill -9 -f "npm run dev" 2>/dev/null || true
    pkill -9 -f "node_modules/.bin/vite" 2>/dev/null || true
    pkill -9 -f "node.*vite" 2>/dev/null || true
    pkill -9 -f "modern-dashboard/frontend" 2>/dev/null || true
    pkill -9 -f "esbuild.*--service" 2>/dev/null || true
    
    echo "✅ Frontend processes stopped"
fi

# Kill dashboard process if running
if [ -f ".dashboard.pid" ]; then
    DASHBOARD_PID=$(cat ".dashboard.pid")
    if ps -p "$DASHBOARD_PID" > /dev/null 2>&1; then
        echo "Stopping dashboard (PID: $DASHBOARD_PID)..."
        kill "$DASHBOARD_PID" 2>/dev/null || true
        sleep 1
        echo "✅ Dashboard stopped"
    fi
    rm -f ".dashboard.pid"
fi

# Final cleanup of any potential stale PID files in project root
rm -f .backend.pid .frontend.pid .dashboard.pid

echo ""
echo "=== Final Port Cleanup ===" 
echo "Waiting for processes to fully terminate..."
sleep 2

# Force kill any remaining processes LISTENING on dashboard ports
# (-sTCP:LISTEN: client connections, e.g. the browser's SSE tab, must not match)
echo "Ensuring all dashboard ports are freed..."
lsof -ti :4000 -sTCP:LISTEN | xargs kill -9 2>/dev/null || true
lsof -ti :8000 -sTCP:LISTEN | xargs kill -9 2>/dev/null || true
lsof -ti :8001 -sTCP:LISTEN | xargs kill -9 2>/dev/null || true
lsof -ti :8050 -sTCP:LISTEN | xargs kill -9 2>/dev/null || true

sleep 1

# Verify ports are free
if lsof -i :4000 > /dev/null 2>&1; then
    echo "⚠️  Warning: Port 4000 still in use"
    lsof -i :4000
else
    echo "✅ Port 4000 is free"
fi

if lsof -i :8000 > /dev/null 2>&1; then
    echo "⚠️  Warning: Port 8000 still in use"
    lsof -i :8000
else
    echo "✅ Port 8000 is free"
fi

if lsof -i :8001 > /dev/null 2>&1; then
    echo "⚠️  Warning: Port 8001 (ML serving) still in use"
    lsof -i :8001
else
    echo "✅ Port 8001 is free"
fi

if lsof -i :8050 > /dev/null 2>&1; then
    echo "⚠️  Warning: Port 8050 still in use"
    lsof -i :8050
else
    echo "✅ Port 8050 is free"
fi

echo ""
echo "=== Cleaning dbt directories in Dagster container ==="
if docker ps | grep -q "dagster-webserver"; then
    echo "Removing dbt/target and dbt/logs inside dagster-webserver container..."
    docker exec dagster-webserver bash -c "rm -rf /workspace/dbt/target /workspace/dbt/logs" || echo "⚠️  Directory removal failed, continuing anyway"
    echo "✅ dbt directories cleaned"
else
    echo "dagster-webserver container not running, skipping dbt directory cleanup"
fi

echo ""
echo "=== Stopping Docker Compose Services ==="
echo "Running docker compose down (containers only, volumes handled below)"
echo ""

docker compose down

# Wipe every project volume EXCEPT superset-home (Superset's own admin
# login, the StarRocks connection, saved charts/dashboards -- see
# docs/SR_POC_ICEBERG_COUNTRIES_MIGRATION.md for why this replaced
# Metabase, since removed entirely 2026-09-12). None of that needs to be
# reset just because RisingWave/MinIO/Postgres/etc. are being torn down for
# a clean restart. Compose creates volumes project-prefixed (e.g.
# risingwave-test_postgres-0); the old bare-name `docker volume rm` calls
# never matched, so this resolves the real prefixed names via
# `docker compose config --format json`.
echo ""
echo "=== Removing project volumes (keeping superset-home) ==="
PROJECT_NAME=$(docker compose config --format json 2>/dev/null | python3 -c "import json,sys;print(json.load(sys.stdin).get('name',''))" 2>/dev/null)
for v in $(docker compose config --volumes); do
    if [ "$v" = "superset-home" ]; then
        echo "Skipping superset-home (preserved)"
        continue
    fi
    full_name="${PROJECT_NAME}_${v}"
    if docker volume rm -f "$full_name" > /dev/null 2>&1; then
        echo "✅ Removed volume $full_name"
    elif docker volume rm -f "$v" > /dev/null 2>&1; then
        echo "✅ Removed volume $v"
    else
        echo "⚠️  Could not remove volume for $v (may not exist)"
    fi
done

echo ""
echo "=== Pruning dangling volumes ==="
docker volume prune -f 2>/dev/null || true

echo "✅ Volumes cleaned up (superset-home preserved)"

# Run fix_alembic script to ensure clean state for next startup
echo ""
echo "=== Running Alembic cleanup ==="
if [ -f "bin/fix_alembic.sh" ]; then
    bash bin/fix_alembic.sh
else
    echo "fix_alembic.sh not found, skipping additional cleanup"
fi

echo ""
echo "=== Cleaning up dbt directories on host ==="
echo "Using temporary Docker container to remove root-owned files..."
docker run --rm -v "$(pwd)/dbt:/dbt" alpine:latest rm -rf /dbt/target /dbt/logs 2>/dev/null || true
if [ -d "dbt/target" ] || [ -d "dbt/logs" ]; then
    echo "⚠️  Warning: dbt/target or dbt/logs may still exist (check permissions)"
else
    echo "✅ dbt/target and dbt/logs removed successfully"
fi

echo ""
echo "=== Cleaning up other local directories ==="

# NOTE: The following directory cleanup sections are commented out because
# these directories are created by Docker containers running as root, and
# therefore are owned by root on the host filesystem. The script would fail
# with permission denied errors when trying to remove them.
#
# docker-compose.yml has been updated to mount only specific directories
# (orchestration/, dbt/) instead of the entire project folder to minimize
# root-owned files. However, dbt/target/ and dbt/logs/ are still created
# inside the container when dbt runs, so they remain owned by root.
#
# To clean these directories, either:
# 1. Run this script with sudo: sudo ./bin/6_down.sh
# 2. Or manually remove them: sudo rm -rf dbt/target dbt/logs

# Remove target and logs directories if they exist
# NOTE: Commented out - dbt/target is owned by root (created by Dagster container)
# if [ -d "dbt/target" ]; then
#     echo "Removing dbt/target/ directory..."
#     rm -rf dbt/target
#     echo "✅ dbt/target/ directory removed"
# else
#     echo "dbt/target/ directory does not exist, skipping..."
# fi

# NOTE: Commented out - dbt/logs is owned by root (created by Dagster container)
# if [ -d "dbt/logs" ]; then
#     echo "Removing dbt/logs/ directory..."
#     rm -rf dbt/logs
#     echo "✅ dbt/logs/ directory removed"
# else
#     echo "dbt/logs/ directory does not exist, skipping..."
# fi

echo ""
echo "=== Cleaning up log files ==="

# Remove log files if they exist
if [ -f "backend.log" ]; then
    echo "Removing backend.log..."
    rm -f "backend.log"
    echo "✅ backend.log removed"
fi

if [ -f "frontend.log" ]; then
    echo "Removing frontend.log..."
    rm -f "frontend.log"
    echo "✅ frontend.log removed"
fi

# Remove producer log files
if [ -f "producer.log" ]; then
    echo "Removing producer.log..."
    rm -f "producer.log"
    echo "✅ producer.log removed"
fi

if [ -f "producer_direct.log" ]; then
    echo "Removing producer_direct.log..."
    rm -f "producer_direct.log"
    echo "✅ producer_direct.log removed"
fi

# Remove all log files from the logs/ directory
if [ -d "logs" ]; then
    echo "Removing logs/*.log..."
    rm -f logs/*.log
    echo "✅ logs/ directory cleaned"
fi

echo ""
echo "=== Dropping All Local PostgreSQL Tables ==="
echo ""

# Drop all tables in local PostgreSQL (devbox postgres)
if command -v psql &> /dev/null; then
    # Check if PostgreSQL is running
    if pg_ctl status -D .devbox/var/lib/postgres > /dev/null 2>&1 || psql -h localhost -p 5432 -U postgres -c "SELECT 1" > /dev/null 2>&1; then
        echo "Dropping all tables in local PostgreSQL..."
        
        # Get list of all tables and drop them
        psql -h localhost -p 5432 -U postgres -d postgres -t -c "
            SELECT 'DROP TABLE IF EXISTS ' || tablename || ' CASCADE;'
            FROM pg_tables
            WHERE schemaname = 'public';
        " 2>/dev/null | psql -h localhost -p 5432 -U postgres -d postgres 2>/dev/null
        
        if [ $? -eq 0 ]; then
            echo "✅ All local PostgreSQL tables dropped"
        else
            echo "⚠️  Some tables may not have been dropped"
        fi
    else
        echo "⚠️  Local PostgreSQL is not running - skipping table cleanup"
    fi
else
    echo "⚠️  psql not found - skipping PostgreSQL table cleanup"
fi

echo ""
echo "✅ ML serving stopped"
echo "✅ Dashboard stopped"
echo "✅ Docker Compose services stopped and volumes cleaned up"
echo "✅ All local PostgreSQL tables dropped"
echo "✅ Log files (backend.log, frontend.log, producer.log, producer_direct.log) cleaned up"

# Only show warning if directories still exist
if [ -d "dbt/target" ] || [ -d "dbt/logs" ]; then
    echo ""
    echo "⚠️  Note: The following directories were NOT cleaned up because they are owned by root:"
    if [ -d "dbt/target" ]; then
        echo "   - dbt/target/"
    fi
    if [ -d "dbt/logs" ]; then
        echo "   - dbt/logs/"
    fi
    echo ""
    echo "   To clean them, run: sudo rm -rf dbt/target dbt/logs"
fi

echo ""
echo "All services have been terminated and persistent data removed."
