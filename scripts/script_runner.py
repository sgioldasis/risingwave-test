#!/usr/bin/env python3
"""
Script Runner Web Application

A web-based GUI for running bash scripts with a tabbed interface supporting concurrent execution.
Left side: script buttons, Right side: tabbed terminal outputs
"""

import asyncio
import json
import os
import psutil
import re
import subprocess
import sys
import time
import threading
import webbrowser
from datetime import datetime
from pathlib import Path

from aiohttp import web
import aiohttp


def strip_ansi_codes(text):
    """Remove ANSI escape codes from text."""
    ansi_escape = re.compile(r'\x1B(?:[@-Z\\-_]|\[[0-?]*[ -/]*[@-~])')
    return ansi_escape.sub('', text)


# Get project paths
SCRIPT_DIR = Path(__file__).parent.absolute()
PROJECT_ROOT = SCRIPT_DIR.parent
BIN_DIR = PROJECT_ROOT / "bin"

# Scripts configuration (in order)
SCRIPTS = [
    # --- Start first (natural top-down order: start, then the demos, stop last)
    ("1_up.sh", "🚀 Start all services", "Start Docker Compose services and install dependencies", None,
     [{"label": "Offline (skip Dagster build, reuse cached image)", "flag": "--offline"}]),
    ("6_down.sh", "⛔ Stop Everything", "Stop all services and cleanup"),
    ("3_run_reverse_etl_demo.sh", "🔁 Reverse-ETL Demo", "Serve the reverse-ETL animation with buttons that launch each step (port 4002). Starts the StarRocks serving stack too", None,
     [{"label": "Start Jobotron too (runs the cy warm-up cycle so the panel comes up green)", "flag": "--jobotron"}]),
    ("3_run_starrocks_superset_demo.sh", "📊 StarRocks Demo", "SR-only by default: starts the StarRocks/Superset containers, builds the SR-side objects (Dagster), starts both producers (1 TPS) and the demo UI (port 4003). Probe-first: warm re-clicks ~20s. RisingWave is NOT started — demo-UI page 9, AI Risk and the modern dashboard stay down until you add it: tick 'Start RisingWave too' here, or click ⏯️ Pause/Resume (its resume builds anything missing automatically)", None,
     [{"label": "Start RisingWave too (full demo: page 9, AI Risk, modern dashboard)", "flag": "--with-rw"}]),
    ("3_toggle_risingwave.sh", "⏯️ Pause/Resume RisingWave", "Non-destructive toggle of the 5 RisingWave containers (docker compose stop/start): click once to pause for the RW-free demo moment, click again to resume — sources replay from their offsets and catch up. State preserved in MinIO; producers keep buffering into Redpanda; never down/-v. After a resume following an SR-only start, the resume itself builds any missing RW-dependent objects (probe-driven setup pass; producers paused for the job) — no extra click needed"),
    ("5_starrocks_flight_benchmark.sh", "🚀 StarRocks Flight Benchmark", "Benchmark Arrow Flight SQL vs MySQL protocol on StarRocks (runs in dagster-webserver, ~40s)"),
    ("3_starrocks_stream_load_demo.sh", "📦 StarRocks Stream Load Demo", "POST a JSON batch to the FE's _stream_load endpoint with an idempotent label; shows landed rows + the 'Label Already Exists' rejection (curl runs inside the superset container — the 100-continue handshake hangs through host port-forward)"),
    ("3_starrocks_delete_via_load_demo.sh", "🗑️ StarRocks Delete-via-Load Demo", "How corrections/tombstones flow into a PK table: plain upsert, __op=0 whole-row replace, __op=1 loaded tombstone, then the SQL-side DELETE WHERE (note: __op values are the reverse of what you'd guess — 0 upserts, 1 deletes)"),
    ("5_starrocks_lake_cache_benchmark.sh", "🌡️ StarRocks Lake Cache Benchmark", "Cold vs warm Iceberg scan times: REFRESH EXTERNAL TABLE drops the UC metadata cache, then the Rewrite-OFF query runs twice (EXPLAIN ANALYZE) — reference: 732ms cold → 186ms warm"),
    ("5_starrocks_tiered_storage_demo.sh", "🪜 StarRocks Tiered Storage Demo", "What tiered storage means here: the cluster IS shared-data on MinIO (run_mode=shared_data) — every table's files live in the MinIO bucket (cold tier), the CN's datacache serves hot reads (hot tier). Shows the storage volume, physical MinIO files, cache metrics, and a warm EXPLAIN ANALYZE"),
    ("5_starrocks_bloom_filter_benchmark.sh", "🔍 StarRocks Bloom Filter Benchmark", "Point lookup on twin tables with/without bloom_filter_columns (10M rows each, built live). Negative-result demo: no meaningful warm-scan difference at this scale — columnar scans already fast; PK index covers the real point-lookup case"),
    ("5_starrocks_duckdb.sh", "🦆 DuckDB over StarRocks", "Query StarRocks from DuckDB over Arrow Flight SQL — zero-copy Arrow (host venv; needs '127.0.0.1 starrocks' in /etc/hosts). Prints live-session instructions: python scripts/duckdb_live.py (devbox shell; .venv/bin/python from a plain host shell) gives star()/duck()/tables() helpers for driving the demo from a prompt"),
    ("5_starrocks_table_schemas.sh", "📋 StarRocks SQL Walkthrough", "Where every StarRocks DDL lives: prints all 22 sql/starrocks/ files (asset-managed, one per object, each with a WHAT/FEATURE/WHY/WHERE narrative header), lists the dbt-managed models with their materializations, then proves the cluster matches with live SHOW CREATE TABLE + Routine Load states"),
    ("show_links.sh", "🔗 Links", "Display all available tool links (dashboards, consoles, etc.)"),
    ("3_run_producer.sh", "🚀 Start Funnel Producer", "Run the funnel event producer (page_views/cart_events/purchases) with configurable TPS", True),
    ("3_run_wallet_producer.sh", "💳 Start Wallet Producer", "Run the synthetic wallet transaction producer (StarRocks upsert demo)", True),
    ("4_run_ml_serving.sh", "🤖 ML Serving", "Start ML serving with River online learning (port 8001)"),
    ("4_run_modern.sh", "✨ Run Modern Dashboard", "Start the modern dashboard"),
    ("5_duckdb_iceberg.sh", "🦆 DuckDB Iceberg", "Query Iceberg tables with DuckDB"),
    ("5_spark_iceberg.sh", "🔥 Spark Iceberg", "Query Iceberg tables with Spark SQL"),
    ("5_marimo_risingwave.sh", "🧊 Trino Iceberg", "Query Iceberg tables with Trino"),
    ("3_run_dbt.sh", "📊 Run dbt", "Execute dbt models in dagster container"),
    ("4_run_dashboard.sh", "📈 Run Simple Dashboard", "Start the analytics dashboard"),
    # --- Protobuf & Avro demos (moved to the bottom) ----------------------
    ("3_run_protobuf_demo.sh", "🧬 Protobuf Demo", "Produce nested protobuf orders and create RisingWave source + MV"),
    ("3_run_protobuf_demo_filedesc.sh", "🧬 Protobuf Demo (FileDescriptorSet)", "Same demo but via schema.location=file:///proto/events.pb (no Schema Registry)"),
    ("3_run_protobuf_casino_demo.sh", "🎰 Casino Protobuf Demo", "Produce Cronus CasinoRoundInfoDto protobuf rounds, create RisingWave source + MVs, and sink into managed Iceberg tables"),
    ("3_run_avro_demo.sh", "🪶 Avro Demo", "Produce nested Avro orders, create RisingWave source + MV, and sink into managed Iceberg tables"),
    # --- Casino Production Demo (moved to the very bottom) ----------------
    ("3_run_casino_prd_demo.sh", "🏭 Casino Production Demo", "Wire RisingWave to prd2 Kafka (cronus.casino.out.gh), create MVs + Iceberg sinks via Lakekeeper"),
    # --- Set Brazil source rate limit (live, no teardown) ----------------
    ("set_source_rate_limit.sh", "🎚️ Set Source Rate Limit",
     "Set source_rate_limit on both Casino sources (0=pause, -1=unlimited)",
     "Rate limit (0=pause, -1=unlimited, default 1)"),
]

# Global state - track per-script
running_processes = {}  # script_file -> process
running_background_services = set()  # script_file -> set (detected as running by ports/pattern)
tailing_tasks = {} # script_file -> asyncio task
last_stop_time = {}  # script_file -> timestamp of last stop/failure
completed_guard = set() # script_file -> set of scripts currently handling completion
output_histories = {}   # script_file -> [output lines]
output_lock = threading.Lock()
connected_websockets = set()
completion_seq = 0 # To track completion messages
manually_stopped_services = set()  # script_file -> set of services explicitly stopped by user

# Scripts that should never show "running" indicator (fire-and-forget scripts)
NO_RUNNING_INDICATOR_SCRIPTS = {'show_links.sh'}

# Background services with their ports for the external services checker
BACKGROUND_SERVICES_CONFIG = [
    {"script": "4_run_dashboard.sh", "port": 8050},
    {"script": "4_run_modern.sh", "port": 4000},
    {"script": "4_run_ml_serving.sh", "port": 8001},
    {"script": "3_run_reverse_etl_demo.sh", "port": 4002},
    {"script": "3_run_producer.sh", "pattern": "scripts/producer.py"},
    {"script": "3_run_wallet_producer.sh", "pattern": "scripts/wallet_producer.py"},
    {"script": "5_spark_iceberg.sh", "port": 2718},
    {"script": "5_marimo_risingwave.sh", "port": 2719},
]

# HTML Template
HTML_TEMPLATE = '''<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Kaizen Demo Runner</title>
    <link rel="icon" href="data:image/svg+xml,<svg xmlns=%22http://www.w3.org/2000/svg%22 viewBox=%220 0 100 100%22><text y=%22.9em%22 font-size=%2290%22>🏃</text></svg>">
    <style>
        * {
            margin: 0;
            padding: 0;
            box-sizing: border-box;
        }
        
        :root {
            --bg-primary: #1e1e2e;
            --bg-secondary: #313244;
            --bg-tertiary: #45475a;
            --fg-primary: #cdd6f4;
            --fg-secondary: #a6adc8;
            --accent: #89b4fa;
            --accent-hover: #b4befe;
            --success: #a6e3a1;
            --error: #f38ba8;
            --warning: #fab387;
            --info: #89dceb;
        }
        
        body {
            font-family: 'Segoe UI', system-ui, -apple-system, sans-serif;
            background: var(--bg-primary);
            color: var(--fg-primary);
            height: 100vh;
            display: flex;
            flex-direction: column;
            overflow: hidden;
        }
        
        .header {
            background: var(--bg-secondary);
            padding: 15px 20px;
            border-bottom: 1px solid var(--bg-tertiary);
            display: flex;
            justify-content: space-between;
            align-items: center;
        }
        
        .header h1 {
            font-size: 1.5rem;
            font-weight: 600;
            display: flex;
            align-items: center;
            gap: 15px;
        }

        .header-logo {
            height: 40px;
            width: auto;
        }
        
        .status {
            display: flex;
            align-items: center;
            gap: 10px;
            font-size: 0.9rem;
            color: var(--fg-secondary);
        }

        .status-toast {
            display: none;
            padding: 4px 10px;
            border-radius: 999px;
            font-size: 0.8rem;
            font-weight: 600;
            background: rgba(166, 227, 161, 0.2);
            color: var(--success);
            border: 1px solid rgba(166, 227, 161, 0.45);
            animation: toast-pop 0.2s ease;
        }

        .status-toast.warning {
            background: rgba(250, 179, 135, 0.2);
            color: var(--warning);
            border-color: rgba(250, 179, 135, 0.45);
        }

        @keyframes toast-pop {
            from { transform: translateY(-2px); opacity: 0; }
            to { transform: translateY(0); opacity: 1; }
        }
        
        .running-count {
            background: var(--warning);
            color: var(--bg-primary);
            padding: 2px 8px;
            border-radius: 12px;
            font-size: 0.8rem;
            font-weight: 600;
        }
        
        .main-container {
            display: flex;
            flex: 1;
            overflow: hidden;
        }
        
        .sidebar {
            width: 320px;
            background: var(--bg-secondary);
            border-right: 1px solid var(--bg-tertiary);
            display: flex;
            flex-direction: column;
        }
        
        .sidebar-header {
            padding: 15px;
            border-bottom: 1px solid var(--bg-tertiary);
        }
        
        .sidebar-header h2 {
            font-size: 1rem;
            font-weight: 600;
            color: var(--fg-primary);
        }
        
        .script-list {
            flex: 1;
            overflow-y: auto;
            padding: 10px;
        }
        
        .script-item {
            margin-bottom: 10px;
            padding: 12px;
            background: var(--bg-tertiary);
            border-radius: 8px;
            cursor: pointer;
            transition: all 0.2s ease;
            border: 1px solid transparent;
            position: relative;
        }
        
        .script-item:hover {
            background: var(--accent);
            color: var(--bg-primary);
        }
        
        .script-item.running {
            border-color: var(--warning);
            background: rgba(250, 179, 135, 0.15);
        }
        
        .script-item.running:hover {
            background: rgba(250, 179, 135, 0.25);
        }
        
        .script-item.has-tab {
            border-left: 3px solid var(--accent);
        }
        
        .script-name {
            font-weight: 600;
            font-size: 0.95rem;
            margin-bottom: 4px;
            display: flex;
            align-items: center;
            gap: 6px;
        }
        
        .script-desc {
            font-size: 0.8rem;
            color: var(--fg-secondary);
        }
        
        .script-item:hover .script-desc {
            color: var(--bg-primary);
            opacity: 0.8;
        }
        
        .running-indicator {
            display: inline-block;
            width: 8px;
            height: 8px;
            background: var(--warning);
            border-radius: 50%;
            animation: pulse 1s infinite;
        }
        
        @keyframes pulse {
            0%, 100% { opacity: 1; }
            50% { opacity: 0.5; }
        }
        
        .terminal-container {
            flex: 1;
            display: flex;
            flex-direction: column;
            background: var(--bg-primary);
            overflow: hidden;
        }
        
        .tabs-bar {
            display: flex;
            background: var(--bg-secondary);
            border-bottom: 1px solid var(--bg-tertiary);
            overflow-x: auto;
            min-height: 40px;
        }
        
        .tab {
            display: flex;
            align-items: center;
            gap: 8px;
            padding: 10px 15px;
            background: var(--bg-secondary);
            border-right: 1px solid var(--bg-tertiary);
            cursor: pointer;
            font-size: 0.85rem;
            white-space: nowrap;
            transition: all 0.2s ease;
            user-select: none;
        }
        
        .tab:hover {
            background: var(--bg-tertiary);
        }
        
        .tab.active {
            background: var(--bg-primary);
            border-bottom: 2px solid var(--accent);
        }
        
        .tab.running {
            border-bottom: 2px solid var(--warning);
        }
        
        .tab-running-indicator {
            width: 6px;
            height: 6px;
            background: var(--warning);
            border-radius: 50%;
            animation: pulse 1s infinite;
        }
        
        .tab-close {
            margin-left: 5px;
            width: 16px;
            height: 16px;
            display: flex;
            align-items: center;
            justify-content: center;
            border-radius: 3px;
            font-size: 0.75rem;
            opacity: 0.6;
            transition: all 0.2s;
        }
        
        .tab-close:hover {
            opacity: 1;
            background: var(--error);
            color: white;
        }
        
        .tab-content {
            flex: 1;
            position: relative;
            overflow: hidden;
        }
        
        .terminal-panel {
            position: absolute;
            top: 0;
            left: 0;
            right: 0;
            bottom: 0;
            display: none;
            flex-direction: column;
        }
        
        .terminal-panel.active {
            display: flex;
        }
        
        .terminal-header {
            padding: 10px 15px;
            background: var(--bg-secondary);
            border-bottom: 1px solid var(--bg-tertiary);
            display: flex;
            justify-content: space-between;
            align-items: center;
        }
        
        .terminal-header h3 {
            font-size: 0.9rem;
            font-weight: 600;
            display: flex;
            align-items: center;
            gap: 8px;
        }
        
        .terminal-actions {
            display: flex;
            gap: 10px;
        }
        
        .terminal-actions button {
            padding: 6px 12px;
            background: var(--bg-tertiary);
            color: var(--fg-primary);
            border: none;
            border-radius: 4px;
            cursor: pointer;
            font-size: 0.85rem;
            transition: all 0.2s;
        }
        
        .terminal-actions button:hover {
            background: var(--accent);
            color: var(--bg-primary);
        }
        
        .terminal-actions button.stop-btn {
            background: var(--error);
            color: var(--bg-primary);
        }
        
        .terminal-actions button.stop-btn:hover {
            opacity: 0.9;
        }
        
        .terminal-actions button.stop-btn:disabled {
            opacity: 0.5;
            cursor: not-allowed;
        }
        
        .terminal-output {
            flex: 1;
            padding: 15px;
            overflow-y: auto;
            overflow-x: auto;
            font-family: 'JetBrains Mono', 'Fira Code', 'Consolas', monospace;
            font-size: 0.85rem;
            line-height: 1.5;
            word-break: normal;
        }
        
        .output-line {
            margin: 0;
            padding: 0;
            min-height: 1.5em;
            white-space: pre;
            font-variant-numeric: tabular-nums;
        }
        
        .terminal-output .timestamp {
            color: var(--fg-secondary);
        }
        
        .terminal-output .command {
            color: var(--accent);
            font-weight: 600;
        }
        
        .terminal-output .success {
            color: var(--success);
        }
        
        .terminal-output .error {
            color: var(--error);
        }
        
        .terminal-output .warning {
            color: var(--warning);
        }
        
        .terminal-output .info {
            color: var(--info);
        }

        .terminal-output a {
            color: var(--accent);
            text-decoration: underline;
            text-decoration-thickness: 1px;
            text-underline-offset: 3px;
            transition: all 0.2s;
        }

        .terminal-output a:hover {
            color: var(--accent-hover);
            text-decoration-thickness: 2px;
        }
        
        .empty-state {
            display: flex;
            flex-direction: column;
            align-items: center;
            justify-content: center;
            height: 100%;
            color: var(--fg-secondary);
            text-align: center;
            padding: 40px;
        }
        
        .empty-state-icon {
            font-size: 4rem;
            margin-bottom: 20px;
            opacity: 0.5;
        }
        
        .empty-state h3 {
            font-size: 1.2rem;
            margin-bottom: 10px;
            color: var(--fg-primary);
        }
        
        .empty-state p {
            font-size: 0.9rem;
            max-width: 400px;
        }
        
        .footer {
            background: var(--bg-tertiary);
            padding: 8px 15px;
            font-size: 0.8rem;
            color: var(--fg-secondary);
            display: flex;
            justify-content: space-between;
        }
        
        /* Scrollbar styling */
        ::-webkit-scrollbar {
            width: 10px;
            height: 10px;
        }
        
        ::-webkit-scrollbar-track {
            background: var(--bg-primary);
        }
        
        ::-webkit-scrollbar-thumb {
            background: var(--bg-tertiary);
            border-radius: 5px;
        }
        
        ::-webkit-scrollbar-thumb:hover {
            background: var(--fg-secondary);
        }
        
        .tabs-bar::-webkit-scrollbar {
            height: 6px;
        }
        
        .tabs-bar::-webkit-scrollbar-track {
            background: var(--bg-secondary);
        }
    </style>
</head>
<body>
    <div class="header">
        <h1>
            <img src="/logo.png" alt="Logo" class="header-logo">
            Kaizen Demo Runner
        </h1>
        <div class="status">
            <span id="runningCount"></span>
            <span id="statusText">Ready</span>
            <span id="statusToast" class="status-toast"></span>
        </div>
    </div>
    
    <div class="main-container">
        <div class="sidebar">
            <div class="sidebar-header">
                <h2>Available Scripts</h2>
            </div>
            <div class="script-list" id="scriptList">
                <!-- Scripts will be inserted here -->
            </div>
        </div>
        
        <div class="terminal-container">
            <div class="tabs-bar" id="tabsBar">
                <!-- Tabs will be inserted here -->
            </div>
            <div class="tab-content" id="tabContent">
                <div class="empty-state" id="emptyState">
                    <div class="empty-state-icon">📜</div>
                    <h3>No Scripts Running</h3>
                    <p>Click on a script from the sidebar to start execution. Multiple scripts can run simultaneously in separate tabs.</p>
                </div>
                <!-- Terminal panels will be inserted here -->
            </div>
        </div>
    </div>
    
    <div class="footer">
        <span id="cwd">📁 {{ cwd }}</span>
        <span id="connectionStatus">⚡ Connected</span>
    </div>
    
    <script>
        const scripts = {{ scripts|tojson }};
        const scriptMap = Object.fromEntries(scripts.map(s => [s[0], { file: s[0], name: s[1], desc: s[2] }]));
        const BACKGROUND_SCRIPTS = ['4_run_dashboard.sh', '4_run_modern.sh', '3_run_producer.sh', '5_spark_iceberg.sh', '5_marimo_risingwave.sh'];
        const NO_RUNNING_INDICATOR_SCRIPTS = new Set(['show_links.sh']);
        let ws;
        let reconnectInterval;
        let toastTimeout = null;
        let activeTabs = new Map(); // scriptFile -> { element, outputElement, running }
        let currentTab = null;

        function showStatusToast(message, level = 'success') {
            const toastEl = document.getElementById('statusToast');
            if (!toastEl) return;

            toastEl.textContent = message;
            toastEl.className = `status-toast${level === 'warning' ? ' warning' : ''}`;
            toastEl.style.display = 'inline-block';

            if (toastTimeout) {
                clearTimeout(toastTimeout);
            }

            toastTimeout = setTimeout(() => {
                toastEl.style.display = 'none';
            }, 3500);
        }
        
        function initScripts() {
            const container = document.getElementById('scriptList');
            scripts.forEach(([file, name, desc, hasParams, checkboxes]) => {
                const div = document.createElement('div');
                div.className = 'script-item';
                div.id = `script-${file}`;
                div.onclick = (e) => {
                    // Don't trigger if clicking inside an input (text or checkbox) or its label
                    if (e.target.tagName !== 'INPUT' && e.target.tagName !== 'LABEL') {
                        runScript(file);
                    }
                };
                
                let paramHtml = '';
                if (hasParams) {
                    paramHtml = `
                        <div class="param-container" style="margin-top: 8px;" onclick="e => e.stopPropagation()">
                            <input type="text" id="param-${file}" placeholder="${typeof hasParams === 'string' ? hasParams : 'TPS (default 1)'}"
                                   style="width: 100%; padding: 4px 8px; border-radius: 4px; border: 1px solid var(--bg-tertiary); background: var(--bg-primary); color: var(--fg-primary); font-size: 0.8rem;"
                                   value="1">
                        </div>
                    `;
                }

                let checkboxHtml = '';
                if (checkboxes && checkboxes.length) {
                    const items = checkboxes.map((cb, idx) => `
                        <label style="display: flex; align-items: center; gap: 6px; font-size: 0.8rem; color: var(--fg-secondary); cursor: pointer;"
                               onclick="event.stopPropagation()">
                            <input type="checkbox" id="flag-${file}-${idx}" data-flag="${cb.flag}"
                                   onclick="event.stopPropagation()">
                            ${cb.label}
                        </label>
                    `).join('');
                    checkboxHtml = `<div class="flag-container" style="margin-top: 8px; display: flex; flex-direction: column; gap: 4px;">${items}</div>`;
                }

                div.innerHTML = `
                    <div class="script-name">
                        <span class="running-indicator" id="indicator-${file}" style="display: none;"></span>
                        ${name}
                    </div>
                    <div class="script-desc">${desc}</div>
                    ${paramHtml}
                    ${checkboxHtml}
                `;
                container.appendChild(div);
            });
        }
        
        function connectWebSocket() {
            // Close any superseded socket first: leftover half-open sockets from server
            // restarts otherwise accumulate, and every broadcast then renders once per
            // socket (the "multiple outputs" of one script run).
            if (ws) {
                ws.onclose = null;
                ws.onerror = null;
                ws.onmessage = null;
                try { ws.close(); } catch (e) { /* already closing */ }
            }
            const socket = new WebSocket(`ws://${window.location.host}/ws`);
            ws = socket;
            
            socket.onopen = () => {
                console.log('WebSocket connected');
                document.getElementById('connectionStatus').textContent = '⚡ Connected';
                if (reconnectInterval) {
                    clearInterval(reconnectInterval);
                    reconnectInterval = null;
                }
            };
            
            socket.onmessage = (event) => {
                const data = JSON.parse(event.data);
                handleMessage(data);
            };
            
            socket.onclose = () => {
                // Only the current socket schedules a reconnect — a superseded one
                // closing must not spawn duplicate connections.
                if (socket !== ws) return;
                console.log('WebSocket disconnected');
                document.getElementById('connectionStatus').textContent = '🔌 Disconnected';
                if (!reconnectInterval) {
                    reconnectInterval = setInterval(connectWebSocket, 3000);
                }
            };
            
            socket.onerror = (error) => {
                console.error('WebSocket error:', error);
            };
        }
        
        // Track background scripts that should stay "running" after script exits
        let backgroundScriptRunning = new Set();
        
        function handleMessage(data) {
            if (data.type === 'output') {
                appendOutput(data.script, data.text, data.tag);
            } else if (data.type === 'status') {
                // For background scripts, don't mark as not-running when script completes
                // The actual processes (dashboards) are still running
                // Handle both 'ready' (script finished starting service) and 'stopped' (explicitly stopped)
                if (BACKGROUND_SCRIPTS.includes(data.script) && (data.status === 'ready' || data.status === 'stopped')) {
                    if (data.status === 'ready') {
                        // Script finished starting the service - keep as running
                        updateBackgroundScriptStatus(data.script);
                    } else {
                        // Script was explicitly stopped - clear the running status
                        backgroundScriptRunning.delete(data.script);
                        updateStatus(data.script, 'stopped');
                    }
                } else {
                    updateStatus(data.script, data.status);
                }
            } else if (data.type === 'history') {
                // Store history as pending output for when tab is created
                if (!activeTabs.has(data.script)) {
                    // Convert history lines to pending output format
                    if (!pendingOutput.has(data.script)) {
                        pendingOutput.set(data.script, []);
                    }
                    data.lines.forEach(line => {
                        pendingOutput.get(data.script).push({text: line.text, tag: line.tag});
                    });
                } else {
                    const tab = activeTabs.get(data.script);
                    if (tab.outputElement) {
                        tab.outputElement.innerHTML = '';
                        data.lines.forEach(line => appendOutputLine(tab.outputElement, line.text, line.tag));
                    }
                }
            } else if (data.type === 'cleared') {
                // Tab was cleared, reset output
                if (activeTabs.has(data.script)) {
                    const tab = activeTabs.get(data.script);
                    if (tab.outputElement) {
                        tab.outputElement.innerHTML = '';
                    }
                }
                // Also clear pending output
                pendingOutput.delete(data.script);
            } else if (data.type === 'toast') {
                showStatusToast(data.message || 'Done', data.level || 'success');
            }
        }
        
        function updateBackgroundScriptStatus(scriptFile) {
            // For background scripts, show as running but with different indicator
            backgroundScriptRunning.add(scriptFile);
            const tab = activeTabs.get(scriptFile);
            const scriptItem = document.getElementById(`script-${scriptFile}`);
            
            // Update tab - keep running indicator
            if (tab) {
                tab.running = true;
                tab.tabElement.classList.add('running');
                document.getElementById(`tab-indicator-${scriptFile}`).style.display = 'inline-block';
                document.getElementById(`panel-indicator-${scriptFile}`).style.display = 'inline';
                // Show stop button for background scripts too
                document.getElementById(`stop-btn-${scriptFile}`).style.display = 'inline-block';
            }
            
            // Update sidebar
            if (scriptItem) {
                scriptItem.classList.add('running');
                document.getElementById(`indicator-${scriptFile}`).style.display = 'inline-block';
            }
            
            updateRunningCount();
        }
        
        function createTab(scriptFile, autoSwitch = true) {
            // Hide empty state
            document.getElementById('emptyState').style.display = 'none';
            
            // Check if tab already exists
            if (activeTabs.has(scriptFile)) {
                if (autoSwitch) {
                    switchToTab(scriptFile);
                }
                return activeTabs.get(scriptFile);
            }
            
            const script = scriptMap[scriptFile];
            if (!script) return null;
            
            // Create tab button
            const tabsBar = document.getElementById('tabsBar');
            const tab = document.createElement('div');
            tab.className = 'tab';
            tab.id = `tab-${scriptFile}`;
            tab.onclick = (e) => {
                if (!e.target.classList.contains('tab-close')) {
                    userSelectedTab = scriptFile;
                    switchToTab(scriptFile);
                }
            };
            tab.innerHTML = `
                <span class="tab-running-indicator" id="tab-indicator-${scriptFile}" style="display: none;"></span>
                <span>${script.name}</span>
                <span class="tab-close" onclick="closeTab('${scriptFile}')">✕</span>
            `;
            tabsBar.appendChild(tab);
            
            // Create terminal panel
            const tabContent = document.getElementById('tabContent');
            const panel = document.createElement('div');
            panel.className = 'terminal-panel';
            panel.id = `panel-${scriptFile}`;
            panel.innerHTML = `
                <div class="terminal-header">
                    <h3>
                        <span id="panel-indicator-${scriptFile}" style="display: none;">⏳</span>
                        ${script.name}
                    </h3>
                    <div class="terminal-actions">
                        <button onclick="copyOutput('${scriptFile}')">Copy</button>
                        <button onclick="clearTabOutput('${scriptFile}')">Clear</button>
                        <button onclick="restartScript('${scriptFile}')">🔄 Restart</button>
                        <button class="stop-btn" id="stop-btn-${scriptFile}" onclick="stopScript('${scriptFile}')" style="display: none;">⏹ Stop</button>
                    </div>
                </div>
                <div class="terminal-output" id="output-${scriptFile}"></div>
            `;
            tabContent.appendChild(panel);
            
            const tabData = {
                scriptFile,
                tabElement: tab,
                panelElement: panel,
                outputElement: document.getElementById(`output-${scriptFile}`),
                running: false
            };
            activeTabs.set(scriptFile, tabData);
            
            // Update sidebar indicator
            const scriptItem = document.getElementById(`script-${scriptFile}`);
            if (scriptItem) {
                scriptItem.classList.add('has-tab');
            }
            
            if (autoSwitch) {
                switchToTab(scriptFile);
            }
            return tabData;
        }
        
        function switchToTab(scriptFile) {
            // Deactivate current
            document.querySelectorAll('.tab').forEach(t => t.classList.remove('active'));
            document.querySelectorAll('.terminal-panel').forEach(p => p.classList.remove('active'));
            
            // Activate new
            const tab = activeTabs.get(scriptFile);
            if (tab) {
                tab.tabElement.classList.add('active');
                tab.panelElement.classList.add('active');
                currentTab = scriptFile;
            }
        }
        
        function closeTab(scriptFile) {
            const tab = activeTabs.get(scriptFile);
            if (!tab) return;
            
            // Stop script if running
            if (tab.running) {
                stopScript(scriptFile);
            }
            
            // Clear background script status if closing
            if (BACKGROUND_SCRIPTS.includes(scriptFile)) {
                backgroundScriptRunning.delete(scriptFile);
            }
            
            // Remove elements
            tab.tabElement.remove();
            tab.panelElement.remove();
            activeTabs.delete(scriptFile);
            
            // Update sidebar
            const scriptItem = document.getElementById(`script-${scriptFile}`);
            if (scriptItem) {
                scriptItem.classList.remove('has-tab');
            }
            
            // Show empty state if no tabs
            if (activeTabs.size === 0) {
                document.getElementById('emptyState').style.display = 'flex';
                currentTab = null;
                userSelectedTab = null;
            } else if (!userSelectedTab || !activeTabs.has(userSelectedTab)) {
                // Only auto-switch if user hasn't manually selected a tab
                const firstTab = activeTabs.keys().next().value;
                switchToTab(firstTab);
            }
            
            // Notify server to clean up
            if (ws && ws.readyState === WebSocket.OPEN) {
                ws.send(JSON.stringify({ action: 'close', script: scriptFile }));
            }
        }
        
        // Queue for messages arriving before tab is ready
        const pendingOutput = new Map(); // scriptFile -> [{text, tag}]
        
        function appendOutput(scriptFile, text, tag = null) {
            let tab = activeTabs.get(scriptFile);
            if (!tab) {
                // Queue the message for when tab is created
                if (!pendingOutput.has(scriptFile)) {
                    pendingOutput.set(scriptFile, []);
                }
                pendingOutput.get(scriptFile).push({text, tag});
                // Create tab without auto-switching (user is viewing another tab)
                tab = createTab(scriptFile, false);
            }
            if (tab && tab.outputElement) {
                // Flush any pending messages first
                if (pendingOutput.has(scriptFile)) {
                    const pending = pendingOutput.get(scriptFile);
                    pending.forEach(msg => appendOutputLine(tab.outputElement, msg.text, msg.tag));
                    pendingOutput.delete(scriptFile);
                }
                appendOutputLine(tab.outputElement, text, tag);
            }
        }
        
        function appendOutputLine(outputElement, text, tag = null) {
            const line = document.createElement('div');
            line.className = 'output-line';
            if (tag) line.classList.add(tag);
            // Enforce preformatted rendering at element level so spacing survives
            // any stale CSS cache or downstream style override.
            line.style.whiteSpace = 'pre';
            line.style.fontFamily = "'JetBrains Mono', 'Fira Code', 'Consolas', monospace";
            line.innerHTML = ansiToHtml(text);
            outputElement.appendChild(line);
            outputElement.scrollTop = outputElement.scrollHeight;
        }
        
        function ansiToHtml(text) {
            const colors = {
                '30': '#000000', '31': '#f38ba8', '32': '#a6e3a1', '33': '#f9e2af',
                '34': '#89b4fa', '35': '#f5c2e7', '36': '#94e2d5', '37': '#cdd6f4',
                '90': '#45475a', '91': '#f38ba8', '92': '#a6e3a1', '93': '#f9e2af',
                '94': '#89b4fa', '95': '#f5c2e7', '96': '#94e2d5', '97': '#cdd6f4'
            };
            
            let html = '';
            let currentColor = null;
            let currentBg = null;
            let bold = false;
            
            const parts = text.split(/(\x1B\\[[0-9;]*m)/g);
            
            for (const part of parts) {
                if (part.startsWith('\x1B[') && part.endsWith('m')) {
                    const codes = part.slice(2, -1).split(';');
                    
                    for (const code of codes) {
                        const num = parseInt(code, 10);
                        if (num === 0) {
                            currentColor = null;
                            currentBg = null;
                            bold = false;
                        } else if (num === 1) {
                            bold = true;
                        } else if (num >= 30 && num <= 37) {
                            currentColor = colors[code];
                        } else if (num >= 90 && num <= 97) {
                            currentColor = colors[code];
                        } else if (num >= 40 && num <= 47) {
                            currentBg = colors[(num - 10).toString()];
                        }
                    }
                } else if (part) {
                    let style = '';
                    if (currentColor) style += `color: ${currentColor};`;
                    if (currentBg) style += `background-color: ${currentBg};`;
                    if (bold) style += 'font-weight: bold;';
                    
                    if (style) {
                        html += `<span style="${style}">${linkify(escapeHtml(part))}</span>`;
                    } else {
                        html += linkify(escapeHtml(part));
                    }
                }
            }
            
            return html || linkify(escapeHtml(text));
        }
        
        function escapeHtml(text) {
            const div = document.createElement('div');
            div.textContent = text;
            return div.innerHTML;
        }

        function linkify(text) {
            const urlRegex = /((?:https?|file):\\/\\/[^\\s$.?#].[^\\s]*)/gi;
            return text.replace(urlRegex, (url) => {
                let displayUrl = url;
                // Basic cleanup for trailing punctuation
                if (url.endsWith('.') || url.endsWith(',') || url.endsWith(')') || url.endsWith('!')) {
                    const lastChar = url.slice(-1);
                    url = url.slice(0, -1);
                    return `<a href="${url}" target="_blank">${url}</a>${lastChar}`;
                }
                return `<a href="${url}" target="_blank">${url}</a>`;
            });
        }
        
        function updateStatus(scriptFile, status) {
            // Skip scripts that should never show running indicator
            if (NO_RUNNING_INDICATOR_SCRIPTS.has(scriptFile)) {
                return;
            }
            
            const tab = activeTabs.get(scriptFile);
            const scriptItem = document.getElementById(`script-${scriptFile}`);
            
            if (status === 'running') {
                // Update tab
                if (tab) {
                    tab.running = true;
                    tab.tabElement.classList.add('running');
                    document.getElementById(`tab-indicator-${scriptFile}`).style.display = 'inline-block';
                    document.getElementById(`panel-indicator-${scriptFile}`).style.display = 'inline';
                    document.getElementById(`stop-btn-${scriptFile}`).style.display = 'inline-block';
                }
                // Update sidebar
                if (scriptItem) {
                    scriptItem.classList.add('running');
                    document.getElementById(`indicator-${scriptFile}`).style.display = 'inline-block';
                }
            } else {
                // Update tab
                if (tab) {
                    tab.running = false;
                    tab.tabElement.classList.remove('running');
                    document.getElementById(`tab-indicator-${scriptFile}`).style.display = 'none';
                    document.getElementById(`panel-indicator-${scriptFile}`).style.display = 'none';
                    document.getElementById(`stop-btn-${scriptFile}`).style.display = 'none';
                }
                // Update sidebar
                if (scriptItem) {
                    scriptItem.classList.remove('running');
                    document.getElementById(`indicator-${scriptFile}`).style.display = 'none';
                }
                
                // CRITICAL: For background scripts, clear the tracking set when they stop
                if (BACKGROUND_SCRIPTS.includes(scriptFile)) {
                    backgroundScriptRunning.delete(scriptFile);
                }
            }
            
            updateRunningCount();
        }
        
        function updateRunningCount() {
            const tabRunningCount = Array.from(activeTabs.values()).filter(t => t.running).length;
            // Also count background scripts that are running but may not have tabs
            const bgRunningCount = Array.from(backgroundScriptRunning).filter(
                s => !Array.from(activeTabs.values()).some(t => t.scriptFile === s && t.running)
            ).length;
            const runningCount = tabRunningCount + bgRunningCount;
            
            const countEl = document.getElementById('runningCount');
            const statusText = document.getElementById('statusText');
            
            if (runningCount > 0) {
                countEl.textContent = `${runningCount} running`;
                countEl.className = 'running-count';
                statusText.textContent = runningCount === 1 ? 'Script executing' : 'Scripts executing';
            } else {
                countEl.textContent = '';
                countEl.className = '';
                statusText.textContent = 'Ready';
            }
        }
        
        // Track which tab was manually selected to prevent auto-switching
        let userSelectedTab = null;
        
        // Scripts that spawn background processes (dashboards)
        // BACKGROUND_SCRIPTS is already defined at start of script
        
        function isScriptRunning(scriptFile) {
            const tab = activeTabs.get(scriptFile);
            if (tab && tab.running) {
                return true;
            }
            // For background scripts, check our tracking set
            if (BACKGROUND_SCRIPTS.includes(scriptFile)) {
                return backgroundScriptRunning.has(scriptFile);
            }
            return false;
        }
        
        function createTabForRunningBackground(scriptFile) {
            // Create a tab for a background script that's already running
            const tab = createTab(scriptFile);
            if (tab) {
                // Mark as running
                tab.running = true;
                tab.tabElement.classList.add('running');
                document.getElementById(`tab-indicator-${scriptFile}`).style.display = 'inline-block';
                document.getElementById(`panel-indicator-${scriptFile}`).style.display = 'inline';
                document.getElementById(`stop-btn-${scriptFile}`).style.display = 'inline-block';
                
                // Add message that it was already running
                const outputEl = tab.outputElement;
                const line = document.createElement('div');
                line.className = 'output-line info';
                line.textContent = `ℹ️ ${scriptMap[scriptFile]?.name || scriptFile} was already running (started before script runner)`;
                outputEl.appendChild(line);
                
                // Show running count
                updateRunningCount();
            }
            return tab;
        }
        
        function runScript(scriptFile) {
            if (ws && ws.readyState === WebSocket.OPEN) {
                // Mark this as user-selected to prevent auto-switching away
                userSelectedTab = scriptFile;
                
                // Get parameters if any
                const paramInput = document.getElementById(`param-${scriptFile}`);
                let params = paramInput ? paramInput.value : '';

                // Append any checked flag-style checkboxes.
                // NOTE: script filenames contain '.', so we can't use `#script-${scriptFile}`
                // in a CSS selector (the '.' would be parsed as a class). Use an attribute
                // selector instead so getElementById-style matching works.
                const flagInputs = document.querySelectorAll(`[id="script-${scriptFile}"] input[type=checkbox][data-flag]`);
                flagInputs.forEach(cb => {
                    if (cb.checked) {
                        params = (params ? params + ' ' : '') + cb.dataset.flag;
                    }
                });

                // Check if script is already running
                let tab = activeTabs.get(scriptFile);
                if (isScriptRunning(scriptFile)) {
                    // For background scripts (like producer), clicking should restart with new params
                    if (BACKGROUND_SCRIPTS.includes(scriptFile)) {
                        // Show immediate feedback
                        const scriptItem = document.getElementById(`script-${scriptFile}`);
                        if (scriptItem) {
                            scriptItem.style.opacity = '0.7';
                        }
                        
                        // Clear the running status so it can be restarted
                        backgroundScriptRunning.delete(scriptFile);
                        
                        // Remove running class from script item immediately
                        if (scriptItem) {
                            scriptItem.classList.remove('running');
                            document.getElementById(`indicator-${scriptFile}`).style.display = 'none';
                        }
                        
                        // Clear the tab output
                        if (tab) {
                            tab.outputElement.innerHTML = '<div style="color: var(--warning)">🔄 Restarting...</div>';
                        }
                        
                        // Switch to tab and send run command (server will handle killing existing)
                        if (!tab) {
                            createTabForRunningBackground(scriptFile);
                        } else {
                            switchToTab(scriptFile);
                        }
                        ws.send(JSON.stringify({ action: 'run', script: scriptFile, params: params }));
                        
                        // Restore opacity after a moment
                        setTimeout(() => {
                            if (scriptItem) scriptItem.style.opacity = '';
                        }, 300);
                        return;
                    }
                    // For non-background scripts, just switch to the tab
                    if (!tab) {
                        createTabForRunningBackground(scriptFile);
                    } else {
                        switchToTab(scriptFile);
                    }
                    return;
                }
                
                // Create or get tab (always auto-switch when user clicks run)
                if (!tab) {
                    // Create new tab - don't auto-switch, we'll do it explicitly
                    createTab(scriptFile, false);
                } else {
                    // Tab exists, clear it first (will be cleared on server too)
                    tab.outputElement.innerHTML = '';
                }
                // Always switch to the script's tab when run is clicked
                switchToTab(scriptFile);
                ws.send(JSON.stringify({ action: 'run', script: scriptFile, params: params }));
            }
        }
        
        function restartScript(scriptFile) {
            if (ws && ws.readyState === WebSocket.OPEN) {
                // Mark this as user-selected
                userSelectedTab = scriptFile;
                
                // Clear background script running status so it can be restarted
                if (BACKGROUND_SCRIPTS.includes(scriptFile)) {
                    backgroundScriptRunning.delete(scriptFile);
                }
                
                const tab = activeTabs.get(scriptFile);
                if (tab) {
                    // Clear the output
                    tab.outputElement.innerHTML = '';
                } else {
                    // Create tab if it doesn't exist
                    createTab(scriptFile, false);
                }
                
                // Always switch to the script's tab
                switchToTab(scriptFile);
                
                // Stop if running, then run again
                ws.send(JSON.stringify({ action: 'stop', script: scriptFile }));
                
                // Small delay to ensure stop is processed before run
                setTimeout(() => {
                    const paramInput = document.getElementById(`param-${scriptFile}`);
                    const params = paramInput ? paramInput.value : '';
                    ws.send(JSON.stringify({ action: 'run', script: scriptFile, params: params }));
                }, 200);
            }
        }
        
        function stopScript(scriptFile) {
            if (ws && ws.readyState === WebSocket.OPEN) {
                ws.send(JSON.stringify({ action: 'stop', script: scriptFile }));
            }
        }
        
        function clearTabOutput(scriptFile) {
            const tab = activeTabs.get(scriptFile);
            if (tab && tab.outputElement) {
                tab.outputElement.innerHTML = '';
            }
            if (ws && ws.readyState === WebSocket.OPEN) {
                ws.send(JSON.stringify({ action: 'clear', script: scriptFile }));
            }
        }
        
        function copyOutput(scriptFile) {
            const tab = activeTabs.get(scriptFile);
            if (tab && tab.outputElement) {
                const text = tab.outputElement.innerText;
                navigator.clipboard.writeText(text);
            }
        }
        
        // Initialize
        initScripts();
        connectWebSocket();
    </script>
</body>
</html>
'''


async def index(request):
    """Serve the main page."""
    html = HTML_TEMPLATE.replace('{{ cwd }}', str(PROJECT_ROOT))
    html = html.replace('{{ scripts|tojson }}', json.dumps(SCRIPTS))
    return web.Response(text=html, content_type='text/html')


async def websocket_handler(request):
    """Handle WebSocket connections."""
    global running_processes, output_histories
    
    ws = web.WebSocketResponse()
    await ws.prepare(request)
    connected_websockets.add(ws)
    
    # Send all existing output histories to new connection
    for script_file, history in output_histories.items():
        if history:
            await ws.send_json({
                'type': 'history',
                'script': script_file,
                'lines': history
            })
    
    # Send current status for all running scripts
    for script_file in running_processes:
        await ws.send_json({
            'type': 'status',
            'status': 'running',
            'script': script_file
        })
    
    # Also send status for background services that might not have a process reference but are running
    # Filter out any that have been stopped recently (within last 5 seconds) or are manually stopped
    for script_file in list(running_background_services):
        if script_file not in running_processes:
            # Check if it was recently stopped or manually stopped - don't report as running
            if time.time() - last_stop_time.get(script_file, 0) < 5:
                continue
            if script_file in manually_stopped_services:
                continue
            await ws.send_json({
                'type': 'status',
                'status': 'running',
                'script': script_file
            })
    
    try:
        async for msg in ws:
            if msg.type == aiohttp.WSMsgType.TEXT:
                data = msg.json()
                
                if data.get('action') == 'run':
                    script_file = data.get('script')
                    params = data.get('params', '')
                    if script_file:
                        await run_script_in_background(script_file, ws, params)
                        
                elif data.get('action') == 'stop':
                    script_file = data.get('script')
                    if script_file:
                        await stop_script(script_file)
                        
                elif data.get('action') == 'clear':
                    script_file = data.get('script')
                    if script_file:
                        with output_lock:
                            if script_file in output_histories:
                                output_histories[script_file] = []
                        await broadcast({
                            'type': 'cleared',
                            'script': script_file
                        })
                        
                elif data.get('action') == 'close':
                    script_file = data.get('script')
                    if script_file:
                        # Clean up output history for closed tab
                        with output_lock:
                            if script_file in output_histories:
                                del output_histories[script_file]
                        
            elif msg.type == aiohttp.WSMsgType.ERROR:
                print(f'WebSocket error: {ws.exception()}')
    finally:
        connected_websockets.discard(ws)
    
    return ws


async def broadcast(data):
    """Broadcast a message to all connected WebSocket clients."""
    disconnected = set()
    for ws in connected_websockets:
        try:
            await ws.send_json(data)
        except Exception:
            disconnected.add(ws)
    
    # Remove disconnected clients
    for ws in disconnected:
        connected_websockets.discard(ws)


async def append_output(script_file, text, tag=None):
    """Append output to history and broadcast to all clients."""
    global output_histories
    
    with output_lock:
        if script_file not in output_histories:
            output_histories[script_file] = []
        output_histories[script_file].append({'text': text, 'tag': tag})
        # Keep only last 5000 lines per script
        if len(output_histories[script_file]) > 5000:
            output_histories[script_file] = output_histories[script_file][-5000:]
    
    await broadcast({
        'type': 'output',
        'script': script_file,
        'text': text,
        'tag': tag
    })


async def run_script_in_background(script_file, ws, params=''):
    """Run a script in a background thread."""
    global running_processes
    
    script_path = BIN_DIR / script_file
    
    if not script_path.exists():
        await append_output(script_file, f"Error: Script not found: {script_path}", 'error')
        return
    
    # If script is already running, stop it first
    if script_file in running_processes:
        await stop_script(script_file)
        # Wait a moment for cleanup
        await asyncio.sleep(0.5)
    
    # Handle background services that are running externally (e.g., producer detected by pattern)
    # This allows restarting them by clicking the button
    bg_service = None
    for service in BACKGROUND_SERVICES_CONFIG:
        if service["script"] == script_file:
            bg_service = service
            break
    
    # Always check if the service is running (even if not in running_background_services)
    # This handles the case where the service was started externally
    if bg_service:
        # Check if it's actually running (could be detected by port or pattern)
        is_running = False
        if "port" in bg_service:
            is_running = await check_port_open(bg_service["port"])
        elif "pattern" in bg_service:
            is_running = check_process_running(bg_service["pattern"])
        
        await append_output(script_file, f"🔍 Checking if service is running: {is_running}", 'debug')
        
        if is_running:
            await append_output(script_file, "🛑 Stopping running service for restart...", 'warning')
            # Handle different service types
            if script_file == "3_run_producer.sh":
                killed = await kill_all_producer_processes()
                await append_output(script_file, f"   Killed {killed} producer process(es)", 'info')
            elif "port" in bg_service:
                # For port-based services (dashboard, ML serving, etc.)
                killed = await kill_process_on_port(bg_service["port"])
                if killed:
                    await append_output(script_file, f"   Stopped service on port {bg_service['port']}", 'info')
            elif "pattern" in bg_service:
                # For pattern-based services
                killed = await kill_process_by_pattern(bg_service["pattern"])
                await append_output(script_file, f"   Killed {killed} process(es)", 'info')
            
            # Remove from tracking
            if script_file in running_background_services:
                running_background_services.remove(script_file)
            # Mark as manually stopped to prevent immediate re-detection
            manually_stopped_services.add(script_file)
            
            # Wait for process to actually terminate with timeout
            wait_start = asyncio.get_event_loop().time()
            timeout = 10.0  # 10 second timeout
            while True:
                # Check if still running (port or pattern based)
                if "port" in bg_service:
                    still_running = await check_port_open(bg_service["port"])
                elif "pattern" in bg_service:
                    still_running = check_process_running(bg_service["pattern"])
                else:
                    break  # No way to check, assume stopped
                    
                if not still_running:
                    await append_output(script_file, "✅ Service stopped successfully", 'info')
                    break
                if asyncio.get_event_loop().time() - wait_start > timeout:
                    await append_output(script_file, "⚠️ Timeout waiting for service to stop, proceeding anyway", 'warning')
                    break
                await append_output(script_file, "   Still waiting for process to terminate...", 'info')
                await asyncio.sleep(0.5)
    
    # Clear previous output for this script
    with output_lock:
        output_histories[script_file] = []
    
    # Clear from manually stopped set when user explicitly runs the script
    manually_stopped_services.discard(script_file)
    
    await broadcast({'type': 'status', 'status': 'running', 'script': script_file})
    
    # Check if we're already inside devbox shell
    in_devbox = os.environ.get('DEVBOX_SHELL_ENABLED') == '1'
    
    # Add header
    await append_output(script_file, "=" * 60, 'info')
    await append_output(script_file, f"Running: {script_file} {params}", 'command')
    await append_output(script_file, f"Working directory: {PROJECT_ROOT}", 'info')
    if not in_devbox:
        await append_output(script_file, "Environment: devbox (using 'devbox run')", 'info')
    else:
        await append_output(script_file, "Environment: devbox (already inside shell)", 'info')
    await append_output(script_file, "=" * 60, 'info')
    await append_output(script_file, "", 'info')
    
    # Get the main event loop before starting the thread
    main_loop = asyncio.get_event_loop()
    
    # Run script in a thread
    def run_script_thread():
        try:
            # Prepare arguments
            cmd_args = ['bash', str(script_path)]
            if params:
                # Basic space-splitting for params, could be improved if needed
                cmd_args.extend(params.split())

            if in_devbox:
                # Already in devbox, run script directly
                process = subprocess.Popen(
                    cmd_args,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    cwd=str(PROJECT_ROOT),
                    text=True,
                    bufsize=1,
                    universal_newlines=True,
                    start_new_session=True
                )
            else:
                # Not in devbox, use devbox run to execute script
                process = subprocess.Popen(
                    ['devbox', 'run', '--'] + cmd_args,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    cwd=str(PROJECT_ROOT),
                    text=True,
                    bufsize=1,
                    universal_newlines=True,
                    start_new_session=True
                )
            
            # Store process reference
            running_processes[script_file] = process
            
            # Read output line by line
            for line in process.stdout:
                line = line.rstrip('\n')
                asyncio.run_coroutine_threadsafe(
                    append_output(script_file, line),
                    loop=main_loop
                )
            
            # Wait for completion
            return_code = process.wait()
            
            # Explicitly clear from running processes
            if script_file in running_processes:
                del running_processes[script_file]
                
            # Trigger completion if not already handled
            asyncio.run_coroutine_threadsafe(
                script_completed(script_file, return_code),
                loop=main_loop
            )
            
        except Exception as e:
            if script_file in running_processes:
                del running_processes[script_file]
            asyncio.run_coroutine_threadsafe(
                script_error(script_file, str(e)),
                loop=main_loop
            )
    
    thread = threading.Thread(target=run_script_thread, daemon=True)
    thread.start()


async def script_completed(script_file, return_code):
    """Handle script completion with guard to prevent duplicates."""
    global completion_seq
    
    # Simple guard to prevent immediate double-calls
    # We check if this script has been marked as 'stopped' or 'ready' in the last 500ms
    now = time.time()
    if now - last_stop_time.get(script_file, 0) < 0.5:
        return

    # Update stop time first to lock out other callers
    last_stop_time[script_file] = now
    completion_seq += 1
    
    # Clean up state - remove from running processes
    if script_file in running_processes:
        del running_processes[script_file]
    # Note: Don't remove from running_background_services here for background scripts
    # The external services checker will handle that when the port/process actually stops
    
    # Append completion message
    await append_output(script_file, "", None)
    await append_output(script_file, "=" * 60, 'info')
    
    msg = f"✅ Script completed successfully (exit code: {return_code}) [seq:{completion_seq}]"
    if return_code != 0:
        msg = f"❌ Script failed (exit code: {return_code}) [seq:{completion_seq}]"
    
    await append_output(script_file, msg, 'success' if return_code == 0 else 'error')
    await append_output(script_file, "=" * 60, 'info')
    
    # Determine new status
    # For background services, 'ready' means the service is running (script completed successfully)
    # 'stopped' is only used when user explicitly stops the service
    status = 'ready'
    bg_script_names = [s["script"] for s in BACKGROUND_SERVICES_CONFIG]
    if script_file in bg_script_names:
        # Background services that exit successfully should show as 'ready'
        # (the external services checker will detect the actual running service)
        # Only mark as 'stopped' if the script failed
        if return_code != 0:
            status = 'stopped'
    
    print(f"[{datetime.now().strftime('%H:%M:%S')}] Broadcasting completion for {script_file}: {status} (seq:{completion_seq})")
    await broadcast({'type': 'status', 'status': status, 'script': script_file})
    
    # Special handling for "Stop Everything" script - mark all background services as manually stopped
    if script_file == "6_down.sh" and return_code == 0:
        print(f"[{datetime.now().strftime('%H:%M:%S')}] Stop Everything completed - marking all background services as manually stopped")
        for bg_script in [s["script"] for s in BACKGROUND_SERVICES_CONFIG]:
            manually_stopped_services.add(bg_script)
            # Only broadcast if it was previously tracked as running
            if bg_script in running_background_services:
                running_background_services.remove(bg_script)
            # Also clear any tailing tasks
            if bg_script in tailing_tasks:
                tailing_tasks[bg_script].cancel()
                del tailing_tasks[bg_script]
            # Broadcast stopped status
            await broadcast({'type': 'status', 'status': 'stopped', 'script': bg_script})


async def script_error(script_file, error_msg):
    """Handle script error."""
    await append_output(script_file, f"❌ Error running script: {error_msg}", 'error')
    await broadcast({'type': 'status', 'status': 'error', 'script': script_file})


async def stop_script(script_file):
    """Stop a running script and any externally running background service for that script."""
    process = running_processes.get(script_file)
    terminated_tracked = False
    killed_external = 0

    if process is not None:
        try:
            parent = psutil.Process(process.pid)
            children = parent.children(recursive=True)

            # Terminate children first.
            for child in children:
                try:
                    child.terminate()
                except psutil.NoSuchProcess:
                    pass

            # Terminate parent.
            try:
                parent.terminate()
            except psutil.NoSuchProcess:
                pass

            # Wait briefly for graceful termination.
            for _ in range(5):
                if process.poll() is not None:
                    break
                time.sleep(0.1)

            # Force kill if still alive.
            if process.poll() is None:
                for child in children:
                    try:
                        if child.is_running():
                            child.kill()
                    except psutil.NoSuchProcess:
                        pass
                try:
                    if parent.is_running():
                        parent.kill()
                except psutil.NoSuchProcess:
                    pass

            terminated_tracked = True
        except (psutil.NoSuchProcess, ProcessLookupError):
            terminated_tracked = True
        except Exception as e:
            print(f"Error stopping tracked process for {script_file}: {e}")

    # Always attempt background-service cleanup as a fallback.
    bg_service = next((s for s in BACKGROUND_SERVICES_CONFIG if s["script"] == script_file), None)
    if bg_service:
        try:
            if script_file == "3_run_producer.sh":
                killed_external = await kill_all_producer_processes()
            elif "port" in bg_service:
                killed_external = 1 if await kill_process_on_port(bg_service["port"]) else 0
            elif "pattern" in bg_service:
                killed_external = await kill_process_by_pattern(bg_service["pattern"])
        except Exception as e:
            print(f"Error stopping external service for {script_file}: {e}")

    running_processes.pop(script_file, None)
    running_background_services.discard(script_file)
    manually_stopped_services.add(script_file)

    status = 'ready'
    bg_script_names = [s["script"] for s in BACKGROUND_SERVICES_CONFIG]
    if script_file in bg_script_names:
        status = 'stopped'
        last_stop_time[script_file] = time.time()

    if terminated_tracked or killed_external > 0:
        extra = f" + stopped {killed_external} external process(es)" if killed_external > 0 else ""
        await append_output(script_file, f"\n⚠️ Script terminated by user{extra}\n", 'warning')
    else:
        await append_output(script_file, "\nℹ️ No active process was found to stop\n", 'info')

    if script_file == "3_run_producer.sh":
        level = 'success' if killed_external > 0 else 'warning'
        noun = "process" if killed_external == 1 else "processes"
        await broadcast({
            'type': 'toast',
            'level': level,
            'message': f'Killed {killed_external} producer {noun}'
        })

    await broadcast({'type': 'status', 'status': status, 'script': script_file})


async def check_running_processes():
    """Background task to check if running processes are still alive."""
    while True:
        await asyncio.sleep(2)  # Check every 2 seconds
        
        processes_to_remove = []
        for script_file, process in list(running_processes.items()):
            if process.poll() is not None:
                processes_to_remove.append((script_file, process.returncode))
        
        for script_file, return_code in processes_to_remove:
            await script_completed(script_file, return_code)


async def check_port_open(port):
    """Check if a local port is open using TCP."""
    try:
        reader, writer = await asyncio.open_connection('127.0.0.1', port)
        writer.close()
        await writer.wait_closed()
        return True
    except:
        return False


async def kill_process_on_port(port):
    """Kill any process listening on the given port."""
    try:
        # Find PID using the port
        result = subprocess.run(
            ['lsof', '-ti', f':{port}'],
            capture_output=True,
            text=True
        )
        if result.returncode == 0 and result.stdout.strip():
            pids = result.stdout.strip().split('\n')
            for pid in pids:
                if pid:
                    try:
                        proc = psutil.Process(int(pid))
                        proc.terminate()
                        # Wait briefly for graceful termination
                        try:
                            proc.wait(timeout=2)
                        except psutil.TimeoutExpired:
                            proc.kill()
                    except (psutil.NoSuchProcess, ValueError):
                        pass
            return True
    except Exception:
        pass
    return False


async def kill_process_by_pattern(pattern):
    """Kill any process matching the given command line pattern and its children."""
    import signal
    try:
        killed_pids = set()
        
        # Helper to check if process matches pattern
        def matches_pattern(cmdline, pattern):
            if not cmdline:
                return False
            cmd_str = ' '.join(cmdline)
            # Check individual args and full command string
            if pattern in cmd_str:
                return True
            for arg in cmdline:
                if pattern in arg and not arg.endswith('.pyc'):
                    return True
            return False
        
        # First pass: collect all matching PIDs and their children
        for proc in psutil.process_iter(['cmdline', 'pid']):
            try:
                if proc.pid == os.getpid():
                    continue
                cmdline = proc.info.get('cmdline')
                if matches_pattern(cmdline, pattern):
                    # Skip grep/ps commands
                    if cmdline and ("grep" in cmdline[0] or "ps" in cmdline[0]):
                        continue
                    killed_pids.add(proc.pid)
                    # Also add all children recursively
                    try:
                        for child in proc.children(recursive=True):
                            killed_pids.add(child.pid)
                    except psutil.NoSuchProcess:
                        pass
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                continue
        
        # Special handling for producer - also look for uv, bash with 3_run_producer.sh
        if "producer" in pattern.lower():
            # Be more specific: match "uv run python scripts/producer.py" not just "uv run"
            extra_patterns = ["3_run_producer.sh", "uv run python scripts/producer"]
            for extra_pattern in extra_patterns:
                for proc in psutil.process_iter(['cmdline', 'pid']):
                    try:
                        if proc.pid == os.getpid():
                            continue
                        cmdline = proc.info.get('cmdline')
                        if matches_pattern(cmdline, extra_pattern):
                            if cmdline and ("grep" in cmdline[0] or "ps" in cmdline[0]):
                                continue
                            killed_pids.add(proc.pid)
                            try:
                                for child in proc.children(recursive=True):
                                    killed_pids.add(child.pid)
                            except psutil.NoSuchProcess:
                                pass
                    except (psutil.NoSuchProcess, psutil.AccessDenied):
                        continue
        
        print(f"Found {len(killed_pids)} processes to kill: {killed_pids}")
        
        # Kill all collected PIDs with SIGTERM first
        for pid in list(killed_pids):
            try:
                proc = psutil.Process(pid)
                proc.send_signal(signal.SIGTERM)
                print(f"Sent SIGTERM to process {pid}")
            except psutil.NoSuchProcess:
                killed_pids.discard(pid)
        
        if killed_pids:
            await asyncio.sleep(0.5)
            # Force kill any remaining processes
            for pid in list(killed_pids):
                try:
                    proc = psutil.Process(pid)
                    if proc.is_running():
                        proc.kill()
                        print(f"Force killed process {pid}")
                except psutil.NoSuchProcess:
                    pass
            
            # Wait a bit longer for processes to fully terminate and be reaped
            await asyncio.sleep(0.5)
        
        return len(killed_pids)
    except Exception as e:
        print(f"Error in kill_process_by_pattern: {e}")
        import traceback
        traceback.print_exc()
        pass
    return 0


def _cmdline_matches_any(proc_cmdline, patterns):
    """Return True when any pattern appears in process command line."""
    if not proc_cmdline:
        return False

    cmd_str = ' '.join(proc_cmdline)
    for pattern in patterns:
        if pattern in cmd_str:
            return True
        for arg in proc_cmdline:
            if pattern in arg and not arg.endswith('.pyc'):
                return True
    return False


async def kill_all_producer_processes():
    """Kill all producer launcher and producer.py processes, including children and process groups."""
    import signal

    producer_patterns = (
        "scripts/producer.py",
        "bin/3_run_producer.sh",
        "3_run_producer.sh",
        "uv run python scripts/producer.py",
    )

    matched_pids = set()
    root_pids = set()

    for proc in psutil.process_iter(['cmdline', 'pid']):
        try:
            if proc.pid == os.getpid():
                continue

            cmdline = proc.info.get('cmdline')
            if not _cmdline_matches_any(cmdline, producer_patterns):
                continue

            if cmdline and ("grep" in cmdline[0] or "ps" in cmdline[0] or "rg" in cmdline[0]):
                continue

            root_pids.add(proc.pid)
            matched_pids.add(proc.pid)

            try:
                for child in proc.children(recursive=True):
                    matched_pids.add(child.pid)
            except psutil.NoSuchProcess:
                pass
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            continue

    # First terminate process groups for root launchers to catch detached descendants.
    for pid in list(root_pids):
        try:
            os.killpg(os.getpgid(pid), signal.SIGTERM)
        except (ProcessLookupError, PermissionError, OSError):
            pass

    # Then terminate matched pids directly.
    for pid in list(matched_pids):
        try:
            psutil.Process(pid).send_signal(signal.SIGTERM)
        except psutil.NoSuchProcess:
            matched_pids.discard(pid)
        except psutil.AccessDenied:
            pass

    if matched_pids:
        await asyncio.sleep(0.6)

        for pid in list(root_pids):
            try:
                os.killpg(os.getpgid(pid), signal.SIGKILL)
            except (ProcessLookupError, PermissionError, OSError):
                pass

        for pid in list(matched_pids):
            try:
                proc = psutil.Process(pid)
                if proc.is_running():
                    proc.kill()
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                pass

        await asyncio.sleep(0.5)

    return len(matched_pids)


async def tail_log_file(script_file, log_path):
    """Tail a log file and broadcast new lines to clients."""
    print(f"Starting to tail log: {log_path} for {script_file}")
    
    try:
        # Initial read of last few lines if exists
        if os.path.exists(log_path):
            with open(log_path, 'r') as f:
                f.seek(0, os.SEEK_END)
                # Just start from the end
                
        while True:
            if os.path.exists(log_path):
                with open(log_path, 'r') as f:
                    f.seek(0, os.SEEK_END)
                    while script_file in running_background_services and script_file not in running_processes:
                        line = f.readline()
                        if line:
                            await append_output(script_file, line.rstrip('\n'))
                        else:
                            await asyncio.sleep(0.5)
            else:
                await asyncio.sleep(1)
                
            if script_file not in running_background_services or script_file in running_processes:
                break
    except asyncio.CancelledError:
        print(f"Tailing task for {script_file} cancelled")
    except Exception as e:
        print(f"Error tailing {log_path}: {e}")
    finally:
        print(f"Stopped tailing log: {log_path}")


def check_process_running(pattern):
    """Check if any process specifically matches the given pattern in its command line."""
    for proc in psutil.process_iter(['cmdline', 'pid']):
        try:
            if proc.pid == os.getpid():
                continue
                
            cmdline = proc.info.get('cmdline')
            if not cmdline:
                continue
            
            # More specific matching - look for the exact script path or name
            for arg in cmdline:
                if pattern in arg and not arg.endswith('.pyc'):
                    # Ensure it's not a grep or other accidental match
                    if "grep" not in cmdline[0]:
                        return True
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            continue
    return False


async def check_external_services():
    """Periodically check if external services (dashboards) are running."""
    # Use the configured services list for all background services
    services = BACKGROUND_SERVICES_CONFIG
    
    # Track consecutive positive checks to prevent false positives during startup
    consecutive_checks = {}  # script_name -> count
    
    while True:
        try:
            for service in services:
                if "port" in service:
                    is_running = await check_port_open(service["port"])
                else:
                    is_running = check_process_running(service["pattern"])
                
                script_name = service["script"]
                
                if is_running:
                    # Increment consecutive check counter
                    consecutive_checks[script_name] = consecutive_checks.get(script_name, 0) + 1
                    
                    # Skip if this service was manually stopped by user (until they explicitly run it again)
                    if script_name in manually_stopped_services:
                        continue
                    
                    # Handle cooldown to prevent flapping back to 'running' after an explicit stop
                    cooldown_active = time.time() - last_stop_time.get(script_name, 0) < 5
                    
                    # Require 2 consecutive positive checks to prevent false positives
                    is_confirmed = consecutive_checks[script_name] >= 2
                    
                    if script_name not in running_background_services:
                        if not cooldown_active and is_confirmed:
                            print(f"Service {script_name} is now RUNNING (confirmed after {consecutive_checks[script_name]} checks)")
                            running_background_services.add(script_name)
                            
                            await broadcast({
                                "type": "status",
                                "script": script_name,
                                "status": "running"
                            })
                else:
                    # Service is NOT running - reset consecutive check counter
                    consecutive_checks[script_name] = 0
                    if script_name in running_background_services:
                        print(f"Service {script_name} has STOPPED")
                        running_background_services.remove(script_name)

                        # Explicitly notify clients it has stopped
                        # AND set a cooldown even for spontaneous stops to prevent flappy re-discovery
                        last_stop_time[script_name] = time.time()
                        
                        await broadcast({
                            "type": "status",
                            "script": script_name,
                            "status": "stopped"
                        })
            
            await asyncio.sleep(2)  # Check every 2 seconds
        except Exception as e:
            print(f"Error checking external services: {e}")
            await asyncio.sleep(5)


async def serve_logo(request):
    """Serve the logo image."""
    logo_path = PROJECT_ROOT / "modern-dashboard" / "frontend" / "public" / "kaizengaming-logo.png"
    if logo_path.exists():
        return web.FileResponse(logo_path)
    return web.Response(text="Logo not found", status=404)


async def serve_docs(request):
    """Serve static files from the docs directory."""
    file_path = request.match_info.get('path', '')
    docs_dir = PROJECT_ROOT / 'docs'
    full_path = docs_dir / file_path
    
    # Security check: ensure path is within docs directory
    try:
        full_path.resolve().relative_to(docs_dir.resolve())
    except ValueError:
        return web.Response(status=403, text="Access denied")
    
    if not full_path.exists() or not full_path.is_file():
        return web.Response(status=404, text="File not found")
    
    content_type = 'text/html' if full_path.suffix == '.html' else 'text/plain'
    return web.FileResponse(full_path, headers={'Content-Type': content_type})


async def main():
    """Start the web server."""
    app = web.Application()
    app.router.add_get('/', index)
    app.router.add_get('/ws', websocket_handler)
    app.router.add_get('/logo.png', serve_logo)
    app.router.add_get('/docs/{path}', serve_docs)
    
    # Start background process checker
    asyncio.create_task(check_running_processes())
    # Start external services checker
    asyncio.create_task(check_external_services())
    
    runner = web.AppRunner(app)
    await runner.setup()
    
    # Use port 4001 to avoid conflicts
    try:
        site = web.TCPSite(runner, '0.0.0.0', 4001)
        await site.start()
        
        print("=" * 60)
        print("🚀 Script Runner Web Application")
        print("=" * 60)
        print("Open your browser at: http://localhost:4001")
        print("Press Ctrl+C to stop the server")
        print("=" * 60)
        
        # Open the browser only when asked (--open): default is silent, the
        # URL is bookmarked. Note: with Zen as default browser the open lands
        # in a new window (upstream zen-browser/desktop#10409), another reason
        # not to open by default.
        if '--open' in sys.argv or os.environ.get('SCRIPT_RUNNER_OPEN') == '1':
            webbrowser.open('http://localhost:4001')
        else:
            print("(pass --open to auto-open the browser)")
        
        # Keep alive
        while True:
            await asyncio.sleep(3600)
    except asyncio.CancelledError:
        pass
    except OSError as e:
        if e.errno == 48:
            print("❌ Port 4001 is already in use!")
        raise
    finally:
        await runner.cleanup()


if __name__ == '__main__':
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n👋 Goodbye!")
        sys.exit(0)
