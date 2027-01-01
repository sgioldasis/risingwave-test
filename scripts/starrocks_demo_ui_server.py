#!/usr/bin/env python3
"""StarRocks demo feature UI — API + static server (port 4003).

One page per StarRocks feature (docs/poc/starrocks_demo_ui.html): each page
explains a feature, charts it live from StarRocks, and links to the Superset
dashboard that first showcased it. This server mirrors the structure of
scripts/reverse_etl_demo_server.py (stdlib http.server, no framework):

  - GET  /                      → the SPA (docs/poc/starrocks_demo_ui.html)
  - GET  /js/echarts.min.js     → vendored ECharts (no CDN, offline-capable)
  - GET  /api/<endpoint>        → cached feature payloads (pymysql → SR :9030)
  - POST /api/action/<name>     → allowlisted, safe/idempotent demo actions

Read-only by design, with two exceptions, both on UI-owned demo tables
(stream_load_demo, delete_via_load_demo — created IF NOT EXISTS, never
TRUNCATEd; the CLI demos in bin/3_starrocks_*.sh own their resets), plus
REFRESH MATERIALIZED VIEW on an allowlist of two MVs.

Error philosophy (same as the reference server): a failed query is NOT a 500 —
it returns 200 with {"error": "<human message>"} so the page can render an
honest error card. Messages classify the cause (RisingWave down, Databricks/VPN
down, StarRocks down) because the whole point of several feature pages is which
dependency they survive.
"""

import base64
import json
import math
import os
import queue
import random
import re
import socket
import subprocess
import threading
import time
import urllib.parse
import urllib.request
from datetime import date, datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from itertools import count
from decimal import Decimal
from pathlib import Path

import pymysql

HOST = os.environ.get("STARROCKS_HOST", "127.0.0.1")
PORT = int(os.environ.get("STARROCKS_PORT", "9030"))
USER = os.environ.get("STARROCKS_USER", "root")
PASSWORD = os.environ.get("STARROCKS_PASSWORD", "")
PORT_SERVE = int(os.environ.get("PORT", "4003"))

REPO = Path(__file__).resolve().parent.parent
FAVICON_PNG_B64 = "iVBORw0KGgoAAAANSUhEUgAAAEAAAABACAYAAACqaXHeAAAAAXNSR0IArs4c6QAAAERlWElmTU0AKgAAAAgAAYdpAAQAAAABAAAAGgAAAAAAA6ABAAMAAAABAAEAAKACAAQAAAABAAAAQKADAAQAAAABAAAAQAAAAABGUUKwAAALJklEQVR4Ae1aC3BU1Rk+j3t3N0sCAqGTAUpB0SlGZHgGJIEEwRYoSmnB1hGovByhhPAyNJhwgWjMgIk8Mk6YCpaOLcW+LGgAaXkFQSC8dKxQXgM0IDIkGHaze+895/Q/G7bmsUnuze7GmTb/THL33nse//+d/3X+cxFqozYE2hBoQ6ANgTYE/m8RwN+W5PoBd3/V/d2H5PyG99pFx0jvqW+Dl1YHQD+g9ifI+KVAaKqiEFUKbZrcAEa2cq5udKQZp1sTiFYDQJzs3cWsujCTErQcKyjW9CMkAAVJGLhQnHBvoip4lkvcXTfjQeW3a95G93/UARA7BrpZh08nwTqvogrvxQyEOA8tFCEIUdAJbuILQqgrKO/6Z5x2xRe6dWSeRhEAgfVSRxJh5jpK0RC53IZpjWlVgXagFiZDRw1TWeB+Uj8OD+7ri7UxrLaKCgDiAOplIJpHsHiGEu4yYNVbQqpDagvxMo7/olKWhZPR1ZaM01SfiAIgSuPjTH5nGRZiDlVFPNNBgDDXjQCH1AWRwu+8oHafPgg/tOluUwLZfQdWFz5pmkb0/XQqF7cPKirPwkjEG+DkwhVeckalOYDpCMEPoQ/+4Rv+cn7cAK2gtxAiIosX9iDVB5RRKkbLKTZHIRitpepefxkCfgCEZ35UamJ3nmuk98P+2W/0UxT6LhfiQQelRwRjeUe1hXvr97Vz32IAfAecD6vUWCAYnwme2yVXPBIEYRIRCIkg+CWBlLcU1SzCT6DqRG27I4ZfP4hVNYmbBiKgGpwzP8Vks2qIdYdzM861ZH7bAIgdXd1m+4p0LKoXgG0mMAhSkVD1YC4AfqMSE+Vtv64Wup+s/ndQqMHZa5chVc3jZq1QAp2IqiJhGDedDsd6bujFR7RFd4J9rFxtAZBatC/2gz6j891xbK6oBtNkVqZovo309sxEAla1xORmtmMEOlm7V/JrGx/RdaOMCRSLRMMkAkMCQRQV8gfzlCB8elnOok9r92/qt2UnOFQr7Hn5+tW+bsI6IRA8EsIrFKGA8AwfQ5w+TZKNH9UXfk7xDrfP59/EMQkpvBROQGbFdD8CIPqDwywZllvQrSmha7+zDIAh2AvtScU4dA5lMh1flIy3lGRoU2Xqi8gNSIkX084iRUljO0MlO6du/OsXWHWMFKAizVHANzgc3XRdzGiubfC9NQAmb6fA7XinE2c+drVoOPWJEYyh3RIEabt2KNCHYi/TyVuEdBqkjkIFOBFBxtCQhq4u6gMJZF27b9iszhOIDMCqmIAmTwb9ap4sAfD4EJ8L9KsjJKNqjMN4t2/phjmn7w6cBOpWrAAIModvjmRYUx2Q3hp4l+lXhympfC5Ovl3eWL+BxcWqYfjXYKq0D2X3jfWTeoUxjklMTIwcAMxTBbmNgASPS3vDMYpYMefEtC2TDm9cjvwoQ6btikxYQhDsA5DqggYCn9GZ+tMz5wY87Rytnw3RtM4j5y3/LPDw46Va2yZQAat9LKxdvaFAJyVTVCFTrhm8JH7n73YTH3oGQuGt+n5BhRQWkqMvOWxo7rHvpTpH6H8a9GJZsxKlvLb+UYMzzYrd1+PO9q19AO5PATEXrAIN7hl3q+T7pb+pphVoDChImRpT00B6eG7Stw3TmUxTjPUd065UWuIONM2vmysgrn1HevdoU4sBkIxxyHvB3nrG0TvvP15WnIK/QuOQTrapcYEw+XeSnD3Hlea/YEeIwSsLX+KYTpEAtwY1YrnWp5ZqCvE3zkl9Gwec2dC999eXZmyfWPg1WMpdjDVbS9hveUE3MKVMHJ2tf0ihwtKA4IhSVQVnCBzhsksdev5xwL7fr3QItEumzcE2Vq6UiDSqOnvIUNZaFBEAAsxK5whqSygZR9HNvb32binHE8q9dgRRqXqSm3olhD473cJqGzkA7rMRsF2M+8Q7K48krXzzJ3a4+0RL/5xw9jNg6orM7VuDIg6AZPq+Cj8ADuAPQ1YVvjx5+3bLifOxVUt2KwSPxpyXkvpxNQqIRAWAAAjgFzjnVGAl/8rn5VueWrOmnVX+P85Ov+hG6ljBjC1yu2s737Y6EbSLGgABHu77BciVn6vwqB8Og1KWVd72a/Pu9Xq0+2w4LPgVxoTDn9WuttpFZ9R6LATSWUpHGAKV9Nc2dK33utHb96ZMYcdzFr2OER8PGeXdaDjHVgFAShiIEKqzN2FGaqMSh3jx1Jqt7WAjckklNA0Lfj7SfqHVAICMETHDXwlHP3WqPSFkrvNoz9JpXibwC8zUkxNi3cOJ4O8TBxQT7O7D64z6zU3rAQDODLaTRWXa/C++md7SL0gweG/hcK7/0uObZ3qqpwvT2CDLYPIvXGqVjEPGdChc7te9PM8Ow6laUaypsAyfaU6U+w5Qf426nYlugeZ4hTjLES7ElMaGkzmGD2EzEknVhyX0OKmSc3btUk8zzYOv8dCVhWPvIX2PX+DVsMtU5Nkih7qfoMrkewjvUkxjnxOxZzHC18NJmqKuAVDPg62hUXBYSz8UlK6pa1L22oGM0qUM4WelndffFXId0m1FTdIVRynm7Pl2hKV5BN4G+cJAqSV2KaoAyLAFq3aKEVLQHGOpa4vjq6o8ixkmGWDbrqYqQfIdJjRBUFriETzD6XSO8fn9m8FEJtbUEKwfm1kCwFWu+FGCqLLleQNeGr78UMj80zkLGy2GTNCK3Tdw9VSPpzqLUNqDy6KmhZq73H2CealwmFDk8/n6dHV3mHazumoZojRLMGR2gcjbHOjyvaXC4Y2ynbxr6g/7EEVJsupwiANUn7H8E9qidxpjZFDO2jH3MHsPlnMm2HgHq2PXHQ+K61QZUqVXD/PibrOoqOwBTufykZVZO+q2C31nSQNkVwUrxcwwZ4HXdTfHKLRBQjfOdXA5Qqr+EO2NRwimuSbnPwbhlbBqf9I5yhqlw5nqNK+/HkPVd1SXqAgtbsOntqr6Sdq6cQzzrWDbnQMOByZvQKD6hBDDhWnaoZz5h2u/h71AJxORbCjaTgWQOgfO+UKNUbuTld8wJ3W5EPdV/61TrHv2nqUv3bLSTbaxBYDskLxqfT9diIVc8OfBWdE6h5VyQIj5lLMiOLaeD4MHEJI1ftct/ww/Y/OwovQV8K2MLLFHggI5BjABsP8WKWzF8VcWX7Mzrm0AgoOnvLrhB36TZQpM0gLnBeC8QDgIeeblWEIG7NdqHN+w1YUTuSDpkLT8t11wjHCu0sykU4a6wd4YStcczE7f05LxWgyAnCxR0xxxtOOLjIv5YBYPc2ZWwjHvcydWLSkZtqqgr8mx/B5wNngpDOlrS/hr0CeQAtcAfR6S4XUxqHLTfk1r/uCwwUg1D8ICIDgmHGR08Ro8FZn8ixOrF32WlFOwhGGcQxQaG0k7hygE1SbzNkXk17rfW3AqL+urIA8tvUYEgNqT5+3c2XFH2YXzBlXiZeoaCQqYFoevBxEqoSbKPJq78J+RGFeOEXEA5JiDc99MIQznM8GHyklaesIT3O2BqR+H0LscTOsjOV4kKRqbIXH8lYyDY0VFCufynB6XBzYrIIVlgrb3+9yQPqR/gnt4NISX/NjgyjL7dRrKrzUMk8yFmRZAXa9dUzm+7BgIa4J7oHawkSC6EUrl1+sMGOGbqAMQ5PcJbd1jOoJvCAn5ucx96md/cuMklQRUfZsD01c/1hZ8FuwbzWurAVAjhMDJuUUTfaaRCTlUkpDfygBhOBBknH0Cn7zlH1uR/ld4EkigavpE938rA1AjzEBNc3dslzCmssr7oHzyQJz7UoXn5kdlmmbrKC260LSN3oZAGwJtCLQh0IbA/zwC/wGrHZOqxd6XtAAAAABJRU5ErkJggg=="

HTML_PATH = REPO / "docs" / "poc" / "starrocks_demo_ui.html"
JS_DIR = REPO / "docs" / "poc" / "js"

# sql/starrocks files are str.format TEMPLATES (orchestration/assets/
# sql_loader.py fills {placeholders} for the owning Dagster asset). The
# lineage modal shows what actually runs, so serve them rendered —
# replicating the assets' parameter values exactly (funnel_direct_kafka_
# setup._TABLES, funnel_agg_key_setup._LOAD_JOBS). _RENDERED_JOBS is keyed
# by Routine-Load job name = the UI's LINEAGE node labels; plain files get
# only their {schema} placeholder filled. dbt models serve pre-compilation
# (jinja and all) — the modal captions say which is which.
_SR_SCHEMA = "sr_local_db"

# lineage node label -> sql/starrocks file (the file is named for its
# TABLE, the node label for the JOB defined inside it)
_MODEL_ALIASES = {
    "wallet_log_kafka_load": "wallet_transactions_log_load",
}

_RENDERED_JOBS = {
    # funnel_events_direct_kafka asset (orchestration/assets/funnel_direct_
    # kafka_setup.py _TABLES): cols = fields + event_time_raw, jsonpaths =
    # fields + event_time, escaped-quote spelling per the wallet loaders
    "page_views_direct_load": (
        "funnel_events_routine_load",
        {"table": "page_views_direct",
         "cols": "user_id BIGINT, page_id VARCHAR(32), event_time_raw",
         "jsonpaths": '[\\"$.user_id\\",\\"$.page_id\\",\\"$.event_time\\"]',
         "topic": "page_views"},
    ),
    "cart_events_direct_load": (
        "funnel_events_routine_load",
        {"table": "cart_events_direct",
         "cols": "user_id BIGINT, item_id VARCHAR(32), event_time_raw",
         "jsonpaths": '[\\"$.user_id\\",\\"$.item_id\\",\\"$.event_time\\"]',
         "topic": "cart_events"},
    ),
    "purchases_direct_load": (
        "funnel_events_routine_load",
        {"table": "purchases_direct",
         "cols": "user_id BIGINT, amount DECIMAL(38,9), event_time_raw",
         "jsonpaths": '[\\"$.user_id\\",\\"$.amount\\",\\"$.event_time\\"]',
         "topic": "purchases"},
    ),
    # funnel_daily_totals_agg asset (orchestration/assets/funnel_agg_key_
    # setup.py _LOAD_JOBS): each job sets ALL three counter columns, 1 for
    # its own and 0 literals for the rest
    "funnel_viewers_agg_load": (
        "funnel_daily_totals_agg_load",
        {"job_name": "funnel_viewers_agg_load",
         "columns": ("event_time_raw, "
                     "day = str_to_date(left(event_time_raw, 10), '%Y-%m-%d'), "
                     "country = 'GR', viewers = 1, carters = 0, purchasers = 0"),
         "jsonpaths": '\\"$.event_time\\"',
         "topic": "page_views"},
    ),
    "funnel_carters_agg_load": (
        "funnel_daily_totals_agg_load",
        {"job_name": "funnel_carters_agg_load",
         "columns": ("event_time_raw, "
                     "day = str_to_date(left(event_time_raw, 10), '%Y-%m-%d'), "
                     "country = 'GR', viewers = 0, carters = 1, purchasers = 0"),
         "jsonpaths": '\\"$.event_time\\"',
         "topic": "cart_events"},
    ),
    "funnel_purchasers_agg_load": (
        "funnel_daily_totals_agg_load",
        {"job_name": "funnel_purchasers_agg_load",
         "columns": ("event_time_raw, "
                     "day = str_to_date(left(event_time_raw, 10), '%Y-%m-%d'), "
                     "country = 'GR', viewers = 0, carters = 0, purchasers = 1"),
         "jsonpaths": '\\"$.event_time\\"',
         "topic": "purchases"},
    ),
}


def _model_sql(name):
    """Lineage-modal source for a job/model name -> (sql text, citation)
    or (None, None). Renders sql/starrocks templates the same way the
    owning assets render them."""
    if name in _RENDERED_JOBS:
        template, params = _RENDERED_JOBS[name]
        f = REPO / "sql" / "starrocks" / f"{template}.sql"
        if f.exists():
            return (f.read_text().format(schema=_SR_SCHEMA, **params),
                    f"sql/starrocks/{template}.sql (rendered for {name})")
        return None, None
    for d in ("dbt_starrocks/models", "sql/starrocks"):
        f = REPO / d / f"{_MODEL_ALIASES.get(name, name)}.sql"
        if f.exists():
            txt = f.read_text()
            if d == "sql/starrocks":
                # the sql_loader convention: {placeholders} only, never
                # literal braces — a plain replace can't misfire
                txt = txt.replace("{schema}", _SR_SCHEMA)
            return txt, f"{d}/{f.name}"
    return None, None


# Lake read path: databricks_uc (vended UC IRC, default) or databricks_share
# (the open Delta Sharing share) — mirrors dbt_starrocks' lake_read_catalog
# var so the rewrite demos run against whatever the setup job built the MVs on
_UC = os.environ.get("DATABRICKS_READ_CATALOG", "databricks_uc")
REWRITE_OFF_INIT = "SET SESSION enable_materialized_view_rewrite=0"
REFRESHABLE_MVS = ("mv_unified_funnel_summary", "mv_funnel_country_daily")
EXPLAINABLE_QUERIES = ("rollup", "join")

# The rewrite demo's chart SQL, verbatim from the Superset virtual datasets
# (superset/assets/export/datasets/). Kept in one place: the same text runs
# twice per rewrite payload (default session = rewrite ON, init_command
# session = rewrite OFF), and the EXPLAIN action explains exactly this.
SQL_REWRITE_ROLLUP = (
    f"SELECT DATE(window_start) AS day, country, SUM(viewers) AS viewers "
    f"FROM {_UC}.sr_poc_vented_test2.funnel_summary_historical "
    "GROUP BY day, country"
)
SQL_REWRITE_JOIN = (
    "SELECT DATE(p.event_time) AS day, u.country, COUNT(*) AS page_views "
    "FROM sr_local_db.page_views_direct p "
    "JOIN sr_local_db.dim_users u ON p.user_id = u.user_id "
    "GROUP BY day, country"
)
SQL_ASOF = (
    "SELECT DATE(e.event_time) AS day, e.country, COUNT(*) AS page_views, "
    "round(AVG(c.risk_score), 4) AS avg_risk_score, "
    "round(MAX(c.risk_score), 4) AS max_risk_score "
    "FROM (SELECT p.event_time, u.country FROM sr_local_db.page_views_direct p "
    "JOIN sr_local_db.dim_users u ON p.user_id = u.user_id) e "
    "ASOF JOIN sr_local_db.country_scores c "
    "ON e.country = c.country AND e.event_time >= c.ts "
    "GROUP BY DATE(e.event_time), e.country"
)
# The versions the ASOF picks from: each country_scores row is a published
# version that holds until the next ts lands (the demo republishes hourly;
# all six countries share each hour's score, so GROUP BY dedupes the copies).
# The risk chart plots these as the real attach points — the old series
# re-plotted the day-avg line's own values, which meant nothing (user catch:
# "what is attach points?")
SQL_ASOF_VERSIONS = (
    "SELECT ts, round(risk_score, 4) AS risk_score "
    "FROM sr_local_db.country_scores "
    "GROUP BY ts, risk_score ORDER BY ts"
)
SQL_GROUPING_SETS = (
    "SELECT COALESCE(u.country, '(all countries)') AS country, "
    "COALESCE(CAST(DATE(p.event_time) AS VARCHAR), '(all days)') AS day, "
    "COUNT(*) AS page_views, "
    "GROUPING(u.country) AS g_country, GROUPING(DATE(p.event_time)) AS g_day "
    "FROM sr_local_db.page_views_direct p "
    "JOIN sr_local_db.dim_users u ON p.user_id = u.user_id "
    "GROUP BY GROUPING SETS ((u.country), (DATE(p.event_time)), "
    "(u.country, DATE(p.event_time)), ())"
)

# ---------------------------------------------------------------- helpers


def _json_safe(v):
    if isinstance(v, Decimal):
        return str(v)
    if isinstance(v, datetime):
        return v.isoformat(sep=" ")
    if isinstance(v, date):
        return v.isoformat()
    if isinstance(v, bytes):
        return v.decode("utf-8", "replace")
    return v


def _connect(rewrite_off=False, read_timeout=None, db=None):
    kwargs = dict(
        host=HOST, port=PORT, user=USER, password=PASSWORD,
        connect_timeout=3, charset="utf8mb4",
    )
    if rewrite_off:
        kwargs["init_command"] = REWRITE_OFF_INIT
    if read_timeout:
        kwargs["read_timeout"] = read_timeout
    if db:
        # a session current-database: CREATE DICTIONARY resolves its USING
        # table against the CONNECTION's database and rejects a qualified
        # name — a plain _query connection has none (probed 2026-12-30)
        kwargs["db"] = db
    return pymysql.connect(**kwargs)


def _query(sql, rewrite_off=False, read_timeout=None, db=None):
    """Run one statement; return {"columns", "rows", "took_ms"}."""
    t0 = time.monotonic()
    conn = _connect(rewrite_off=rewrite_off, read_timeout=read_timeout, db=db)
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
            columns = [d[0] for d in cur.description] if cur.description else []
            raw = cur.fetchall() if cur.description else []
            rows = [[_json_safe(v) for v in row] for row in raw]
    finally:
        conn.close()
    return {"columns": columns, "rows": rows,
            "took_ms": int((time.monotonic() - t0) * 1000)}


_CACHE: dict = {}
_CACHE_LOCK = threading.Lock()


def _cached(key, ttl, build, force=False):
    """TTL cache for successes only — a failed build is retried next call.
    force=True (the UI's ↻ refresh button) skips the hit and rebuilds, so a
    manual refresh can never return the same bytes as the previous poll."""
    now = time.monotonic()
    if not force:
        with _CACHE_LOCK:
            hit = _CACHE.get(key)
            if hit and now - hit[0] < ttl:
                payload = dict(hit[1])
                payload["cached"] = True
                return payload
    payload = build()
    payload["cached"] = False
    if not payload.get("error"):
        with _CACHE_LOCK:
            _CACHE[key] = (now, payload)
    return payload


def _classify_error(exc):
    """Map a pymysql failure to a message that names the likely cause."""
    text = str(exc)
    lowered = text.lower()
    if "public" in lowered and "unknown database" in lowered:
        return ("RisingWave is down or unreachable — the federated view can't "
                "resolve its hot branch. See the 'Live vs cached' feature, "
                "which keeps serving without RW (that's its point).")
    if "4566" in lowered or "failed to initialize pool" in lowered:
        return ("RisingWave is down or unreachable — this view federates to it "
                "live. See the 'Live vs cached' feature.")
    if "databricks" in lowered and ("failed to connect" in lowered
                                    or "timed out" in lowered
                                    or "connection refused" in lowered
                                    or "name or service not known" in lowered):
        return ("Databricks UC catalog unreachable — is the VPN on? The "
                "Databricks-cold branch of this view needs it.")
    if ("python exception" in lowered or "flight_server.py" in lowered
            or "pyworker" in lowered):
        # the SR Python UDF worker surfaced an in-UDF failure — in practice
        # the adapter (:8011) the UDF calls was unreachable (seen live when
        # the adapter's supervisor was stopped)
        return ("The Python UDF failed inside the CN's worker — almost always "
                "the System One adapter (:8011) it calls being down. Start it "
                "with bin/4_run_ai_adapter.sh and retry.")
    if "duckdb_bridge" in lowered:
        return ("SR lost the duckdb_bridge catalog — the bridge pushes it "
                "at startup and re-pushes every 2 minutes. Restart the "
                "bridge with bin/4_run_duckbridge.sh and retry.")
    if "de_dev__reverse_etl" in lowered or "delta_share" in lowered:
        return ("The Databricks share rejected the read through the bridge "
                "— the share profile's bearer token may be stale "
                "(~/.databricks/shares/) or the share endpoint unreachable "
                "(IP allowlist). The Iceberg-face pages keep working. "
                "Raw: " + text[:200])
    if ("unknown table" in lowered or "unknown view" in lowered
            or "5502" in lowered):
        # seen live 2026-12-20: pages visited during the post-restart window,
        # while the Dagster setup job rebuilds the SR objects. But on an
        # SR-only start the RW-dependent views are NOT rebuilt by anything —
        # the SR-only setup job deliberately skips them — so probe RW
        # (federated, through SR) and tell the truth about which case this
        # is. Probe errors mean RW is down; an unknown-table error on RW's
        # own funnel_summary means RW is up but its setup hasn't landed yet
        # (still the rebuild case).
        try:
            _query("SELECT 1 FROM risingwave.public.funnel_summary LIMIT 1",
                   read_timeout=8)
        except Exception as rw_exc:
            rw_lowered = str(rw_exc).lower()
            if ("unknown database" in rw_lowered or "4566" in rw_lowered
                    or "failed to initialize pool" in rw_lowered
                    or "can't connect" in rw_lowered
                    or "connection refused" in rw_lowered
                    or "timed out" in rw_lowered):
                return ("RisingWave isn't running — this page's serving views "
                        "are built by the RW-dependent setup pass and don't "
                        "exist until it's up. Start it via ⏯️ Pause/Resume "
                        "RisingWave in the script runner. Pages whose data "
                        "lives entirely in StarRocks keep working without it.")
        return ("One of this page's tables/views doesn't exist right now — "
                "after a stack (re)start the Dagster setup job rebuilds the "
                "demo objects. The page polls and fills in on its own (or "
                "hit ↻ refresh in a moment).")
    if ("2003" in lowered or "can't connect" in lowered
            or "connection refused" in lowered):
        return (f"StarRocks isn't reachable on {HOST}:{PORT} — is the demo "
                "stack up? (./bin/3_run_starrocks_superset_demo.sh)")
    return text[:300]


def _payload(build):
    try:
        result = build()
        result.setdefault("meta", {})
        result.setdefault("error", None)
        return result
    except Exception as exc:  # noqa: BLE001 — the page renders the message
        return {"columns": [], "rows": [], "meta": {},
                "error": _classify_error(exc), "cached": False}


def _rows(sql, rewrite_off=False, read_timeout=None):
    r = _query(sql, rewrite_off=rewrite_off, read_timeout=read_timeout)
    return r


# ------------------------------------------------------------ GET payloads


def _probe(name, fn):
    try:
        fn()
        return {"ok": True, "error": None}
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "error": _classify_error(exc)}


def _build_health():
    parts = {}

    def sr():
        _query("SELECT 1")
    parts["starrocks"] = _probe("starrocks", sr)

    def rw():
        _query("SELECT 1 FROM risingwave.public.funnel_summary LIMIT 1")
    parts["risingwave"] = _probe("risingwave", rw)

    def uc():
        _query(f"SELECT 1 FROM {_UC}.sr_poc_vented_test2."
               "funnel_summary_historical LIMIT 1")
    parts["databricks"] = _probe("databricks", uc)

    def superset():
        with urllib.request.urlopen("http://localhost:3002/health",
                                    timeout=3) as resp:
            resp.read(64)
    parts["superset"] = _probe("superset", superset)
    return {"columns": ["service", "ok", "error"],
            "rows": [[k, v["ok"], v["error"]] for k, v in parts.items()],
            "meta": {"parts": parts}}


def _mv_states():
    r = _query("SHOW MATERIALIZED VIEWS IN sr_local_db")
    cols = r["columns"]
    idx = {c: i for i, c in enumerate(cols)}
    wanted = ("name", "refresh_type", "last_refresh_finished_time",
              "last_refresh_state", "rows", "query_rewrite_status")
    out = []
    for row in r["rows"]:
        out.append({w: row[idx[w]] for w in wanted if w in idx})
    return out


def _build_overview():
    counts = {}
    for table in ("page_views_direct", "wallet_transactions",
                  "wallet_transactions_direct_kafka", "wallet_transactions_log",
                  "funnel_window_stats"):
        r = _query(f"SELECT COUNT(*) FROM sr_local_db.{table}")
        counts[table] = r["rows"][0][0]
    r = _query("SELECT MAX(window_start) FROM sr_local_db.funnel_summary_direct")
    counts["funnel_summary_direct.max_window_start"] = r["rows"][0][0]
    return {"columns": ["object", "value"],
            "rows": [[k, v] for k, v in counts.items()],
            "meta": {"mvs": _mv_states()}}


def _build_funnel_serving():
    daily = _query(
        "SELECT DATE(window_start) AS day, SUM(viewers) AS viewers, "
        "SUM(carters) AS carters, SUM(purchasers) AS purchasers "
        "FROM sr_local_db.dashboard_funnel_serving "
        "GROUP BY day ORDER BY day DESC LIMIT 30")
    hour = _query(
        "SELECT window_start, viewers, carters, purchasers "
        "FROM sr_local_db.dashboard_funnel_serving "
        "WHERE window_start >= DATE_SUB(NOW(), INTERVAL 1 HOUR) "
        "ORDER BY window_start")
    # the SEAM (the page's whole thesis): RisingWave's earliest window —
    # left of it the view reads the lake (cold), at/right of it it reads
    # RW (hot). The chart marks the boundary as an annotation.
    seam = _query(
        "SELECT MIN(window_start) AS rw_earliest FROM ("
        "  SELECT window_start FROM sr_local_db.dashboard_funnel_serving "
        "  WHERE window_start >= ("
        "    SELECT MIN(window_start) FROM risingwave.public.funnel_summary)) t")
    seam_day = (seam["rows"][0][0] if seam["rows"] and seam["rows"][0][0] else None)
    return {"columns": daily["columns"], "rows": daily["rows"],
            "meta": {"hour": hour, "took_ms": daily["took_ms"],
                     "rw_earliest": seam_day}}


def _build_cached_vs_live():
    daily = _query(
        "SELECT DATE(window_start) AS day, SUM(viewers) AS viewers, "
        "SUM(carters) AS carters, SUM(purchasers) AS purchasers "
        "FROM sr_local_db.dashboard_funnel_serving_cached_direct "
        "GROUP BY day ORDER BY day DESC LIMIT 30")
    mv_max = _query("SELECT MAX(window_start) FROM sr_local_db."
                    "mv_unified_funnel_summary")["rows"][0][0]
    direct_max = _query("SELECT MAX(window_start) FROM sr_local_db."
                        "funnel_summary_direct")["rows"][0][0]
    # the newest EVENT timestamp across the raw tables — sub-minute, so it
    # visibly advances on every poll (the window_start truncates to :00 and
    # read as stale data)
    direct_max_event = _query(
        "SELECT MAX(t) FROM ("
        "SELECT MAX(event_time) AS t FROM sr_local_db.page_views_direct "
        "UNION ALL "
        "SELECT MAX(event_time) FROM sr_local_db.cart_events_direct "
        "UNION ALL "
        "SELECT MAX(event_time) FROM sr_local_db.purchases_direct) x"
    )["rows"][0][0]
    # the incremental checkpoint's edge — the 1-minute task's progress
    cp_max = _query("SELECT MAX(window_start) FROM sr_local_db."
                    "funnel_serving_checkpoint")["rows"][0][0]
    # the lake table's own edge — the watermark task's progress
    lake_max = _query(f"SELECT MAX(window_start) FROM {_UC}."
                      "sr_poc_vented_test2.funnel_summary_historical"
                      )["rows"][0][0]
    mv_state = next((m for m in _mv_states()
                     if m.get("name") == "mv_unified_funnel_summary"), {})
    return {"columns": daily["columns"], "rows": daily["rows"],
            "meta": {"mv_max_window_start": mv_max,
                     "direct_max_window_start": direct_max,
                     "direct_max_event_ts": direct_max_event,
                     "checkpoint_max_window_start": cp_max,
                     "lake_max_window_start": lake_max,
                     "mv": mv_state}}


def _build_agg_vs_direct():
    """Twin funnels: the day's funnel computed two ways — identical at all
    times BY CONSTRUCTION. Both sides read ONE consumer's data: the
    ingest-maintained side is served by the day-grain sync rollups over the
    raw tables (engine-maintained in the raw load's own transaction), the
    query-time side recomputes the same event counts from the raw tables
    (DATE()-shaped, so the rollups do not serve it) — and the chart's
    numbers come from ONE statement, so both sides share a query snapshot. The old comparison read the AGGREGATE KEY table
    (funnel_daily_totals_agg), whose three INDEPENDENT Kafka consumers
    carry an offset gap: a snapshot caught 3,082 vs 3,086, then 3,136 vs
    3,134 — the drift flipped direction. Comparing two live consumers
    compares offsets, not data."""
    # the two cost chips time each side separately, best of 3 (a single
    # shot at demo scale is mostly scheduler noise — the _rewrite_pair
    # convention); the CHART's numbers come from the aligned single
    # statement below
    ingest_sql = (
        "SELECT COALESCE(v.day, c.day, p.day) AS day, "
        "v.views AS viewers, c.carts AS carters, p.purchases AS purchasers "
        "FROM (SELECT date_trunc('day', event_time) AS day, "
        "  COUNT(event_time) AS views FROM sr_local_db.page_views_direct "
        "  GROUP BY date_trunc('day', event_time)) v "
        "LEFT JOIN (SELECT date_trunc('day', event_time) AS day, "
        "  COUNT(event_time) AS carts FROM sr_local_db.cart_events_direct "
        "  GROUP BY date_trunc('day', event_time)) c ON v.day = c.day "
        "LEFT JOIN (SELECT date_trunc('day', event_time) AS day, "
        "  COUNT(event_time) AS purchases FROM sr_local_db.purchases_direct "
        "  GROUP BY date_trunc('day', event_time)) p ON v.day = p.day "
        "ORDER BY day DESC LIMIT 30")
    # the TIMED read = the serving view's recompute — what a dashboard
    # without the rollup actually runs (the per-minute-window funnel). The
    # chart's IDENTITY construction below keeps the raw event counts (same
    # measure as the rollup cells; the view's per-window DISTINCT undercounts
    # on within-minute repeats — seen live, carters 1246 vs 1244).
    direct_sql = (
        "SELECT DATE(window_start) AS day, SUM(viewers) AS viewers, "
        "SUM(carters) AS carters, SUM(purchasers) AS purchasers "
        "FROM sr_local_db.funnel_summary_direct "
        "GROUP BY day ORDER BY day DESC LIMIT 30")
    agg = min((_query(ingest_sql) for _ in range(3)),
              key=lambda r: r["took_ms"])
    direct = min((_query(direct_sql) for _ in range(3)),
                 key=lambda r: r["took_ms"])
    aligned = _query(
        "SELECT COALESCE(v.day, d.day) AS day, "
        "v.views AS viewers, v.carts AS carters, v.purchases AS purchasers, "
        "d.viewers AS viewers_direct, d.carters AS carters_direct, "
        "d.purchasers AS purchasers_direct "
        "FROM (SELECT COALESCE(v.day, c.day, p.day) AS day, "
        "  v.views AS views, c.carts AS carts, p.purchases AS purchases "
        "  FROM (SELECT date_trunc('day', event_time) AS day, "
        "    COUNT(event_time) AS views FROM sr_local_db.page_views_direct "
        "    GROUP BY date_trunc('day', event_time)) v "
        "  LEFT JOIN (SELECT date_trunc('day', event_time) AS day, "
        "    COUNT(event_time) AS carts FROM sr_local_db.cart_events_direct "
        "    GROUP BY date_trunc('day', event_time)) c ON v.day = c.day "
        "  LEFT JOIN (SELECT date_trunc('day', event_time) AS day, "
        "    COUNT(event_time) AS purchases FROM sr_local_db.purchases_direct "
        "    GROUP BY date_trunc('day', event_time)) p ON v.day = p.day) v "
        "FULL OUTER JOIN (SELECT COALESCE(pv.day, ce.day, pu.day) AS day, "
        "  pv.views AS viewers, ce.carts AS carters, "
        "  pu.purchases AS purchasers "
        "  FROM (SELECT DATE(event_time) AS day, COUNT(event_time) AS views "
        "    FROM sr_local_db.page_views_direct GROUP BY DATE(event_time)) pv "
        "  LEFT JOIN (SELECT DATE(event_time) AS day, "
        "    COUNT(event_time) AS carts "
        "    FROM sr_local_db.cart_events_direct "
        "    GROUP BY DATE(event_time)) ce ON pv.day = ce.day "
        "  LEFT JOIN (SELECT DATE(event_time) AS day, "
        "    COUNT(event_time) AS purchases "
        "    FROM sr_local_db.purchases_direct "
        "    GROUP BY DATE(event_time)) pu ON pv.day = pu.day) d "
        "ON v.day = d.day "
        "ORDER BY day DESC LIMIT 30")
    if aligned.get("error"):
        # the aligned read is the chart's source of truth — surface its
        # failure instead of silently falling back to sk_elapsed sides
        return {"columns": ["day", "viewers", "carters", "purchasers"],
                "rows": [], "error": aligned["error"],
                "meta": {"agg_took_ms": agg["took_ms"], "direct": direct}}
    rows = [[r[0], r[1], r[2], r[3]] for r in aligned["rows"]]
    drows = [[r[0], r[4], r[5], r[6]] for r in aligned["rows"]]
    # the ms ratio flips at demo scale (planning overhead dominates both
    # reads — 2.3x one payload, 0.5x the next); the STABLE quantification
    # of the rollup's advantage is scan size: cells vs every event, and
    # the contrast grows with history
    cells = len(rows) * 3
    events = sum(int(r[1]) + int(r[2]) + int(r[3]) for r in drows)
    return {"columns": ["day", "viewers", "carters", "purchasers"],
            "rows": rows,
            "meta": {"agg_took_ms": agg["took_ms"],
                     "cells_scanned": cells, "events_scanned": events,
                     "identity": "one consumer, one snapshot — identical "
                                 "by construction",
                     "direct": {"columns": ["day", "viewers", "carters",
                                            "purchasers"],
                                "rows": drows,
                                "took_ms": direct["took_ms"]}}}


def _build_distincts():
    totals = _query(
        "SELECT viewers_exact, viewers_bitmap, viewers_hll, hll_error_pct "
        "FROM sr_local_db.funnel_distinct_comparison")
    exact = _query(
        "SELECT DATE(event_time) AS day, COUNT(DISTINCT user_id) AS viewers "
        "FROM sr_local_db.page_views_direct "
        "GROUP BY day ORDER BY day DESC LIMIT 7")
    sketches = _query(
        "SELECT day, BITMAP_UNION_COUNT(viewers_bitmap) AS viewers_bitmap, "
        "HLL_UNION_AGG(viewers_hll) AS viewers_hll "
        "FROM sr_local_db.mv_funnel_distinct_daily "
        "GROUP BY day ORDER BY day DESC LIMIT 7")
    # the THETA story (SR 4.2's DataSketches theta, demo addition
    # 2026-12-25): the funnel overlap "viewed AND bought" — per-day viewer
    # and purchaser sketches are STORED in MVs and intersected at query
    # time with ds_theta_intersect (HLL cannot intersect; bitmap would be
    # exact but its memory grows with cardinality). Exact ground truth via
    # an INTERSECT of the two distinct sets.
    overlap = _query(
        "SELECT v.day, "
        "  ds_theta_estimate(ds_theta_intersect(v.viewers_theta, p.purchasers_theta)) AS overlap_theta, "
        "  e.overlap_exact "
        "FROM (SELECT day, viewers_theta FROM sr_local_db.mv_funnel_theta_viewers_daily) v "
        "JOIN (SELECT day, purchasers_theta FROM sr_local_db.mv_funnel_theta_purchasers_daily) p "
        "  ON v.day = p.day "
        "JOIN (SELECT a.day, COUNT(*) AS overlap_exact FROM ("
        "    SELECT DISTINCT DATE(event_time) AS day, user_id FROM sr_local_db.page_views_direct WHERE user_id IS NOT NULL "
        "    INTERSECT "
        "    SELECT DISTINCT DATE(event_time), user_id FROM sr_local_db.purchases_direct WHERE user_id IS NOT NULL"
        ") a GROUP BY a.day) e ON v.day = e.day "
        "ORDER BY v.day DESC LIMIT 7")
    return {"columns": totals["columns"], "rows": totals["rows"],
            "meta": {"exact_by_day": exact, "sketches_by_day": sketches,
                     "overlap": overlap}}


def _build_wallet_upserts():
    """Page 2 is StarRocks-only (user review 2026-12-20: the RW sink is
    RisingWave SQL, not an SR feature). Same Kafka topic, two SR table
    models: the DUPLICATE KEY log keeps EVERY event; the PRIMARY KEY
    table collapses re-sent keys (status flips, corrections) into
    current state. The gap between them IS the upsert semantics."""
    pk_latest = _query(
        "SELECT transaction_id, account_id, type, amount, status, event_time "
        "FROM sr_local_db.wallet_transactions_direct_kafka "
        "ORDER BY event_time DESC LIMIT 10")
    log_latest = _query(
        "SELECT transaction_id, account_id, type, amount, status, event_time "
        "FROM sr_local_db.wallet_transactions_log "
        "ORDER BY event_time DESC LIMIT 10")
    log_by_type = _query(
        "SELECT type, COUNT(*) AS cnt, SUM(amount) AS total_amount "
        "FROM sr_local_db.wallet_transactions_log GROUP BY type ORDER BY type")
    pk_by_type = _query(
        "SELECT type, COUNT(*) AS cnt, SUM(amount) AS total_amount "
        "FROM sr_local_db.wallet_transactions_direct_kafka "
        "GROUP BY type ORDER BY type")
    # the PARTIAL-UPDATE PROOF: these rows were last written by a writer
    # that knew ONLY (transaction_id, status) — yet amount/type/account_id
    # are intact. That is what "partial_update" buys: the second writer
    # could not have clobbered the columns it never sent
    flagged = _query(
        "SELECT transaction_id, type, amount, status, event_time "
        "FROM sr_local_db.wallet_transactions_direct_kafka "
        "WHERE status = 'flagged' ORDER BY event_time DESC LIMIT 10")
    return {"columns": log_by_type["columns"], "rows": log_by_type["rows"],
            "meta": {"pk_latest": pk_latest, "log_latest": log_latest,
                     "log_by_type": log_by_type, "pk_by_type": pk_by_type,
                     "flagged": flagged}}


def _build_wallet_sync_mv():
    # A synchronous (rollup) MV is NOT a standalone table — querying it by
    # name fails with "Unknown table" (seen live 2026-12-20). You query the
    # BASE table and the optimizer serves the aggregate from the MV — that
    # transparency is the feature. (The Superset chart reads the base table
    # too; only SHOW MATERIALIZED VIEWS sees the MV object itself.)
    #
    # The chart's two sides read ONE consumer's data in ONE statement
    # (page 2's construction): the MV side groups by the bare column —
    # EXPLAIN: rollup: mv_wallet_type_rollup — and the recompute side sums
    # the expression amount + 0, a different aggregate input the rollup
    # cannot serve — EXPLAIN: rollup: wallet_transactions_log. The old
    # comparison (the AGGREGATE KEY twin) is fed by its OWN Routine Load
    # consumer, so any snapshot of the two tables catches their offset gap
    # — a rolling few-seconds drift (page 2's lesson: comparing two live
    # consumers compares offsets, not data). Identical by construction
    # needs one consumer, one snapshot, one measure.
    aligned = _query(
        "SELECT COALESCE(m.type, r.type) AS type, "
        "m.total AS mv_total, r.total AS raw_total, "
        "m.cnt AS event_count, m.last AS last_event_time "
        "FROM (SELECT type, SUM(amount) AS total, "
        "COUNT(transaction_id) AS cnt, MAX(event_time) AS last "
        "FROM sr_local_db.wallet_transactions_log GROUP BY type) m "
        "FULL OUTER JOIN "
        "(SELECT type, SUM(amount + 0) AS total "
        "FROM sr_local_db.wallet_transactions_log GROUP BY type) r "
        "ON m.type = r.type ORDER BY type")
    return {"columns": aligned["columns"], "rows": aligned["rows"],
            "meta": {"identity": "one consumer, one snapshot — identical "
                                 "by construction"}}


def _rewrite_pair(sql):
    """Run the same chart SQL on both sessions; report elapsed per side.

    Best-of-3 per side: a single shot at demo scale (~30-50 ms, nearly all
    planning overhead) is mostly scheduler noise, and the whipsawing
    speed-up gauge was measuring jitter, not the engine (user catches,
    2026-12-26). The minimum is the benchmarking convention — closest to
    the true cost; the MV's real win shows against expensive reads (the
    6M-row rollup), not this page's tiny join.
    """
    def best(rewrite_off):
        runs = [_query(sql, rewrite_off=rewrite_off) for _ in range(3)]
        return min(runs, key=lambda r: r["took_ms"])
    return {"on": best(False), "off": best(True)}


def _daily_totals(result):
    """Fold a (day, country, metric) result into per-day totals."""
    by_day = {}
    idx_day = result["columns"].index("day")
    metric_cols = [c for c in result["columns"]
                   if c not in ("day", "country")]
    for row in result["rows"]:
        day = row[idx_day]
        acc = by_day.setdefault(day, {c: 0 for c in metric_cols})
        for c in metric_cols:
            v = row[result["columns"].index(c)]
            try:
                acc[c] += float(v)
            except (TypeError, ValueError):
                pass
    days = sorted(by_day)
    return {"columns": ["day", *metric_cols],
            "rows": [[d, *[by_day[d][c] for c in metric_cols]] for d in days]}


def _build_rewrite_rollup():
    pair = _rewrite_pair(SQL_REWRITE_ROLLUP)
    return {"columns": pair["on"]["columns"], "rows": pair["on"]["rows"],
            "meta": {"on": pair["on"], "off": pair["off"],
                     "on_daily": _daily_totals(pair["on"]),
                     "off_daily": _daily_totals(pair["off"]),
                     "sql": SQL_REWRITE_ROLLUP}}


def _build_rewrite_join():
    pair = _rewrite_pair(SQL_REWRITE_JOIN)
    return {"columns": pair["on"]["columns"], "rows": pair["on"]["rows"],
            "meta": {"on": pair["on"], "off": pair["off"],
                     "on_daily": _daily_totals(pair["on"]),
                     "off_daily": _daily_totals(pair["off"]),
                     "sql": SQL_REWRITE_JOIN}}


def _build_computed_columns():
    r = _query(
        "SELECT window_start, viewers, carters, purchasers, "
        "view_to_cart_rate, cart_to_buy_rate "
        "FROM sr_local_db.funnel_window_stats "
        "ORDER BY window_start DESC LIMIT 60")
    return {"columns": r["columns"], "rows": r["rows"],
            "meta": {"note": "rows newest-first; rates were derived at write "
                             "time by the table's computed columns"}}


def _build_asof():
    r = _query(SQL_ASOF)
    rows = sorted(r["rows"], key=lambda x: (x[0], x[1]))
    v = _query(SQL_ASOF_VERSIONS)
    return {"columns": r["columns"], "rows": rows,
            "versions": v["rows"], "versions_sql": SQL_ASOF_VERSIONS,
            "meta": {"sql": SQL_ASOF}}


def _grouping_sets_sort_key(row):
    """Report order for GROUPING SETS output — subtotal-led blocks: each
    country's "(all days)" total heads its own block, followed by that
    country's days (newest first, via the stable day-DESC pre-sort); then
    the "(all countries)" per-day totals; the grand total closes the table.
    (User review 2026-12-20: "the country total for all days should be on
    top of each country".)"""
    (country, _day, _views, g_country, g_day) = row
    gc, gd = int(g_country), int(g_day)
    # country is the BLOCK prefix; the rank inside it puts the subtotal on top
    if gc == 0 and gd == 1:          # country subtotal — tops its block
        return (0, country, 0)
    if gc == 0 and gd == 0:          # that country's detail days
        return (0, country, 1)
    if gc == 1 and gd == 0:          # "(all countries)" per day
        return (1, "", 0)
    return (2, "", 0)                # the grand total


def _build_grouping_sets():
    r = _query(SQL_GROUPING_SETS)
    # pass 1: day descending everywhere (stable); pass 2: level+country —
    # stability keeps day-desc inside each (level, country) block
    rows = sorted(r["rows"], key=lambda x: x[1] or "", reverse=True)
    rows = sorted(rows, key=_grouping_sets_sort_key)
    return {"columns": r["columns"], "rows": rows,
            "meta": {"sql": SQL_GROUPING_SETS}}


def _build_unique_key():
    table = _query(
        "SELECT type, total, updated_at FROM sr_local_db.wallet_type_totals_unique "
        "ORDER BY total DESC")
    tasks = _query(
        "SELECT TASK_NAME, SCHEDULE, CREATOR FROM information_schema.tasks "
        "WHERE `DATABASE` = 'sr_local_db'")
    return {"columns": table["columns"], "rows": table["rows"],
            "meta": {"tasks": tasks}}


_TOMBSTONE_LEDGER: list = []  # [tx_id, note, amount, vanished_at], newest last


def _build_delete_history():
    return {"columns": ["tx_id", "note", "amount", "tombstoned_at"],
            "rows": list(reversed(_TOMBSTONE_LEDGER)),
            "meta": {"note": "this ledger lives in the UI server's memory "
                             "(resets when it restarts) — the deleted rows "
                             "are gone from StarRocks; this is their "
                             "tombstone record"}}


def _demo_table_rows(table, sql, empty_hint):
    """Rows of a UI-owned demo table; it only exists after its action ran,
    so a missing table gets an inviting message instead of a SQL error."""
    try:
        r = _query(sql)
    except Exception as exc:  # noqa: BLE001
        if "unknown table" in str(exc).lower() or "5502" in str(exc):
            return {"columns": [], "rows": [], "error": empty_hint}
        raise
    return {"columns": r["columns"], "rows": r["rows"], "meta": {}}


def _build_stream_load_rows():
    return _demo_table_rows(
        "stream_load_demo",
        "SELECT label, item_id, qty, price, loaded_at FROM sr_local_db."
        "stream_load_demo ORDER BY loaded_at DESC, item_id LIMIT 10",
        "The stream_load_demo table appears once you press 'Stream Load a "
        "batch' above.")


def _delete_rows_age_key(row):
    """Newest-first across BOTH tx_id eras: the legacy ms-era keys are
    5-6 digit numbers (83881), the epoch-era ones are 10 digits
    (1797751617) — raw string order interleaves them wrong in BOTH
    directions, so rank by era (epoch > legacy) then number desc. The
    row suffix breaks ties WITHIN a run: all three batch rows share the
    run number, and without it the engine's arbitrary order leaks
    through the stable sort as -1, -3, -2 (seen live 2026-12-20)."""
    parts = row[0].split("-")
    num, n = int(parts[2]), int(parts[3])
    return (0, -num, n) if num > 10**9 else (1, -num, n)


def _build_delete_rows():
    r = _demo_table_rows(
        "delete_via_load_demo",
        "SELECT tx_id, note, amount FROM sr_local_db.delete_via_load_demo",
        "The delete_via_load_demo table appears once you press 'Fire a CDC "
        "tombstone' above.")
    if not r.get("error") and r.get("rows"):
        r["rows"] = sorted(r["rows"], key=_delete_rows_age_key)[:20]
    return r


def _build_workload_groups():
    snapshot = _query(
        "SELECT group_name, cpu_weight, mem_limit, updated_at "
        "FROM sr_local_db.resource_group_snapshot ORDER BY group_name")
    live = _query("SHOW RESOURCE GROUPS ALL")
    return {"columns": snapshot["columns"], "rows": snapshot["rows"],
            "meta": {"live": live}}


# ------------------------------------------------------------- POST actions


_LABEL_SEQ = count()


def _next_label(prefix):
    # millisecond timestamp + a monotonic counter: two calls in the same
    # millisecond must still produce distinct labels (labels are global).
    return f"{prefix}_{int(time.time() * 1000)}{next(_LABEL_SEQ)}"


def _stream_load(table, label, payload, columns_header, extra_headers=""):
    """POST a JSON batch to the FE's HTTP endpoint.

    The curl runs INSIDE the superset container: the FE requires the
    'Expect: 100-continue' handshake, which hangs through Docker's host
    port-forward (verified in bin/3_starrocks_stream_load_demo.sh).
    """
    cmd = (
        "curl -sS --location-trusted -m 30 -u root: "
        "-H 'Expect: 100-continue' "
        f"-H 'label: {label}' "
        f"-H 'columns: {columns_header}' "
        f"{extra_headers}"
        "-H 'format: json' "
        "-H 'strip_outer_array: true' "
        "-T - "
        f"'http://starrocks:8030/api/sr_local_db/{table}/_stream_load'"
    )
    proc = subprocess.run(
        ["docker", "exec", "-i", "superset", "sh", "-c", cmd],
        input=payload,  # text=True: subprocess encodes str input itself
        capture_output=True, text=True, timeout=45,
    )
    out = proc.stdout.strip()
    try:
        receipt = json.loads(out)
    except json.JSONDecodeError:
        receipt = {"Status": "UNPARSEABLE", "Message": out[:400]
                   or proc.stderr[:400]}
    return receipt


STREAM_LOAD_DDL = (
    "CREATE TABLE IF NOT EXISTS sr_local_db.stream_load_demo ("
    "label VARCHAR(64) NOT NULL, item_id VARCHAR(32) NOT NULL, "
    "qty INT, price DECIMAL(38, 9), loaded_at DATETIME) "
    "PRIMARY KEY (label, item_id) DISTRIBUTED BY HASH(item_id)"
)
DELETE_LOAD_DDL = (
    "CREATE TABLE IF NOT EXISTS sr_local_db.delete_via_load_demo ("
    "tx_id VARCHAR(64) NOT NULL, note VARCHAR(64), amount DECIMAL(38,9)) "
    "PRIMARY KEY (tx_id) DISTRIBUTED BY HASH(tx_id)"
)
FILES_LOAD_DDL = (
    "CREATE TABLE IF NOT EXISTS sr_local_db.file_load_demo ("
    "label VARCHAR(64), item_id VARCHAR(32), qty INT, "
    "price DECIMAL(38, 9), event_time DATETIME, "
    "loaded_at DATETIME DEFAULT now()) "
    "DUPLICATE KEY (label) DISTRIBUTED BY HASH(label)"
)

# The file-drop demo's object storage: the stack's own MinIO. The SERVER
# reaches it via the host-published port (9301); the SQL statements SR
# executes name the docker-internal endpoint (minio-0:9301) — both are in
# the compose network. Credentials are the sandbox's root pair.
_MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT", "http://localhost:9301")
_MINIO_ACCESS_KEY = os.environ.get("MINIO_ACCESS_KEY", "hummockadmin")
_MINIO_SECRET_KEY = os.environ.get("MINIO_SECRET_KEY", "hummockadmin")
_MINIO_BUCKET = os.environ.get("MINIO_BUCKET", "sr-file-drops")
# The endpoint SR itself connects to (inside the docker network) — what the
# generated SQL must say, regardless of where the server runs.
_MINIO_SR_ENDPOINT = "http://minio-0:9301"


def _s3_client():
    import boto3  # a declared dependency (pyproject) — lazily imported:
    #                none of the other demo-UI builders touch object storage
    return boto3.client(
        "s3", endpoint_url=_MINIO_ENDPOINT,
        aws_access_key_id=_MINIO_ACCESS_KEY,
        aws_secret_access_key=_MINIO_SECRET_KEY, region_name="us-east-1")


def _ensure_bucket(s3=None):
    s3 = s3 or _s3_client()
    from botocore.exceptions import ClientError
    try:
        s3.head_bucket(Bucket=_MINIO_BUCKET)
    except ClientError:
        try:
            s3.create_bucket(Bucket=_MINIO_BUCKET)
        except ClientError as exc:
            # a concurrent create or an ownership race is fine — anything
            # else is a real storage problem the page should surface
            if "BucketAlready" not in str(exc):
                raise


def _broker_load_sql(label, key):
    """The working LOAD LABEL form on this build (4.2.1, probed live
    2026-12-29): INTO TABLE takes the UNQUALIFIED name (the label's db
    prefix sets the database), and BOTH `FORMAT AS CSV` and
    `SKIP HEADER n` are REJECTED — CSV is the default and the file is
    deliberately headerless, because a header row would land as data.
    The S3 credentials ride in the statement, scoped to this load."""
    return (
        f"LOAD LABEL sr_local_db.{label}\n"
        f'(DATA INFILE("s3://{_MINIO_BUCKET}/{key}")\n'
        f"INTO TABLE file_load_demo\n"
        f'COLUMNS TERMINATED BY ","\n'
        f"(label, item_id, qty, price, event_time))\n"
        f"WITH BROKER (\n"
        f'  "aws.s3.access_key" = "{_MINIO_ACCESS_KEY}",\n'
        f'  "aws.s3.secret_key" = "{_MINIO_SECRET_KEY}",\n'
        f'  "aws.s3.endpoint" = "{_MINIO_SR_ENDPOINT}",\n'
        f'  "aws.s3.enable_path_style_access" = "true",\n'
        f'  "aws.s3.region" = "us-east-1"\n'
        f")")


def _pipe_files_loaded():
    p = _query("SELECT LOAD_STATUS FROM information_schema.pipes "
               "WHERE PIPE_NAME = 'file_drops_pipe'")
    if not p["rows"]:
        return None
    try:
        return json.loads(p["rows"][0][0]).get("loadedFiles")
    except Exception:
        return None


def _ensure_pipe():
    """The arrival-trigger watcher over inbox/. Created lazily, and only
    AFTER the first inbox upload: CREATE PIPE validates the path AT
    CREATION — the pattern must match at least one existing file
    (probed live 2026-12-29: an empty path fails the CREATE outright)."""
    p = _query("SELECT PIPE_NAME FROM information_schema.pipes "
               "WHERE PIPE_NAME = 'file_drops_pipe'")
    if p["rows"]:
        return
    _query(
        "CREATE PIPE sr_local_db.file_drops_pipe\n"
        'PROPERTIES ("AUTO_INGEST" = "TRUE", "POLL_INTERVAL" = "5")\n'
        "AS INSERT INTO sr_local_db.file_load_demo\n"
        "SELECT *, now() FROM FILES(\n"
        f'  "path" = "s3://{_MINIO_BUCKET}/inbox/*.csv",\n'
        '  "format" = "csv",\n'
        '  "csv.column_separator" = ",",\n'
        f'  "aws.s3.access_key" = "{_MINIO_ACCESS_KEY}",\n'
        f'  "aws.s3.secret_key" = "{_MINIO_SECRET_KEY}",\n'
        f'  "aws.s3.endpoint" = "{_MINIO_SR_ENDPOINT}",\n'
        '  "aws.s3.enable_path_style_access" = "true",\n'
        '  "aws.s3.region" = "us-east-1")')


def _action_file_drop(_body):
    """One click = both trigger models on the same batch size: the PULL
    (a labeled Broker Load the click submits — PENDING → LOADING →
    FINISHED) and the WATCH (the file also lands in inbox/, where the
    pipe polls every 5s and loads each new file on arrival, no
    submission at all). The inbox copy's rows carry a -pipe label suffix
    so the two triggers are distinguishable per row."""
    _query(FILES_LOAD_DDL)
    s3 = _s3_client()
    _ensure_bucket(s3)
    label = _next_label("sr_demo_ui_files")
    n_items = random.randint(8, 12)
    # UTC — the demo's convention (the producers emit UTC ISO stamps); a
    # host-local now() read ~2h ahead of every other page's times
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    lines = [f"{label},SKU-{i:03d},{random.randint(1, 15)},"
             f"{round(random.uniform(0.5, 300), 2)},{now}"
             for i in range(1, n_items + 1)]
    body = ("\n".join(lines) + "\n").encode()
    t0 = time.time()
    # the pipe's inbox copy: same rows, -pipe label suffix
    pipe_lines = [f"{label}-pipe,{l.split(',', 1)[1]}" for l in lines]
    pipe_body = ("\n".join(pipe_lines) + "\n").encode()
    pipe_key = f"inbox/{label}.csv"
    baseline = _pipe_files_loaded()
    s3.put_object(Bucket=_MINIO_BUCKET, Key=f"demo/{label}.csv", Body=body)
    s3.put_object(Bucket=_MINIO_BUCKET, Key=pipe_key, Body=pipe_body)
    _ensure_pipe()
    # the PULL: submit the labeled load, poll its lifecycle. A submission's
    # registration can be silently lost under load (seen live 2026-12-29:
    # the ledger never showed the label, and re-submitting it was NOT
    # rejected) — the label contract makes the identical retry safe: the
    # FE rejects a duplicate with "Label Already Exists", so retrying can
    # never double-load. Same bounded-retry shape as the shared loader.
    state, progress, sink, filtered = "PENDING", "", None, None
    pull_sql = _broker_load_sql(label, f"demo/{label}.csv")
    for attempt in range(2):
        try:
            _query(pull_sql)
        except Exception as exc:
            # a duplicate label means the job IS registered — just slow;
            # anything else on the second attempt is a real failure
            if attempt > 0 and "already exists" not in str(exc).lower():
                raise
        for _ in range(8):
            time.sleep(1)
            p = _query("SELECT STATE, PROGRESS, SINK_ROWS, FILTERED_ROWS "
                       "FROM information_schema.loads "
                       f"WHERE LABEL = '{label}'")
            if p["rows"]:
                state, progress, sink, filtered = p["rows"][0]
                if state in ("FINISHED", "CANCELLED", "FAILED"):
                    break
        if state in ("FINISHED", "CANCELLED", "FAILED") or sink is not None:
            break
    # the WATCH: wait for the pipe's loadedFiles counter to move past the
    # baseline — the arrival trigger, no submission involved
    arrival = "pending (the pipe polls every 5s)"
    pipe_files = baseline
    for _ in range(12):
        time.sleep(1)
        pipe_files = _pipe_files_loaded()
        if pipe_files is not None and (baseline is None
                                       or pipe_files > baseline):
            arrival = "landed"
            break
    # the receipt's "rows landed" is THIS batch's SINK_ROWS — the table
    # accumulates every click's batch (DUPLICATE KEY appends), so also
    # report the table total or the number reads as the table's count
    total = None
    c = _query("SELECT COUNT(*) FROM sr_local_db.file_load_demo")
    if c["rows"]:
        total = c["rows"][0][0]
    return {"columns": ["field", "value"],
            "rows": [["file (pulled)", f"s3://{_MINIO_BUCKET}/demo/{label}.csv"],
                     ["file (watched)", f"s3://{_MINIO_BUCKET}/{pipe_key}"],
                     ["file bytes (each)", len(body)],
                     ["label", label],
                     ["rows in file", n_items],
                     ["job state (pull)", state],
                     ["progress", progress or "—"],
                     ["rows landed (this batch, pulled)", sink if sink is not None else "—"],
                     ["rows filtered (this batch)", filtered if filtered is not None else "—"],
                     ["pipe files loaded (total)", pipe_files if pipe_files is not None else "—"],
                     ["pipe arrival this click", arrival],
                     ["table now holds", total if total is not None else "—"],
                     ["submit + poll", f"{round(time.time() - t0, 1)} s"]],
            "meta": {"label": label}}


def _build_file_load():
    """The batch-load jobs the engine tracked for this demo table, plus
    the landed rows. information_schema.loads is the lifecycle ledger:
    STATE, PROGRESS, SINK_ROWS/FILTERED_ROWS and the per-time
    CREATE/START/COMMIT/FINISH columns — the batch cousin of the Kafka
    page's Routine Load health panel. The pipe's ledger
    (information_schema.pipes) rides along as the arrival trigger's
    counter: loadedFiles moves without any submission."""
    # BOTH trigger models' ledger rows: the labeled pulls AND the pipe's
    # own arrival inserts (labels like pipe-file_drops_pipe-task-*) —
    # a user's manual upload never appears in the pull filter alone
    # (user catch: savas_file_c loaded by the pipe was invisible here)
    jobs = _query(
        "SELECT LABEL, STATE, PROGRESS, SINK_ROWS, FILTERED_ROWS, "
        "CREATE_TIME FROM information_schema.loads "
        "WHERE LABEL LIKE 'sr_demo_ui_files%' "
        "OR (DB_NAME = 'sr_local_db' AND TABLE_NAME = 'file_load_demo') "
        "ORDER BY CREATE_TIME DESC LIMIT 8")
    pipe = _query(
        "SELECT STATE, LOAD_STATUS FROM information_schema.pipes "
        "WHERE PIPE_NAME = 'file_drops_pipe'")
    pipe_meta = None
    if pipe["rows"]:
        state, status = pipe["rows"][0]
        try:
            st = json.loads(status)
            pipe_meta = {"state": state,
                         "loaded_files": st.get("loadedFiles"),
                         "loaded_bytes": st.get("loadedBytes"),
                         "last_loaded_time": st.get("lastLoadedTime")}
        except Exception:
            pipe_meta = {"state": state}
    landed = _demo_table_rows(
        "file_load_demo",
        "SELECT label, item_id, qty, price, event_time, loaded_at "
        "FROM sr_local_db.file_load_demo "
        # "latest landed" = the LANDING order, not the file's event time —
        # a stale-stamped file loaded now must top the list (user catch:
        # 07:36 pipe rows invisible under an event_time sort)
        "ORDER BY loaded_at DESC, item_id LIMIT 10",
        "The file_load_demo table appears once you press 'Drop a file "
        "and load it' above.")
    return {"columns": jobs["columns"], "rows": jobs["rows"],
            "meta": {"landed": {"columns": landed["columns"],
                                "rows": landed["rows"],
                                "error": landed.get("error")},
                     "pipe": pipe_meta,
                     "bucket": f"s3://{_MINIO_BUCKET}",
                     "endpoint": _MINIO_SR_ENDPOINT}}


GIN_DDL = (
    "CREATE TABLE IF NOT EXISTS sr_local_db.path_log ("
    "k BIGINT, path STRING, event_time DATETIME, "
    "INDEX path_gin (path) USING GIN(\"parser\" = \"english\")) "
    "DUPLICATE KEY (k) DISTRIBUTED BY HASH(k)"
)
# the failure-mode twins: identical 100 rows, two DDL decisions
GIN_TWIN_PLAIN_DDL = (
    "CREATE TABLE IF NOT EXISTS sr_local_db.path_log_plain ("
    "k BIGINT, path STRING, event_time DATETIME) "
    "DUPLICATE KEY (k) DISTRIBUTED BY HASH(k)"
)
GIN_TWIN_BARE_DDL = (
    "CREATE TABLE IF NOT EXISTS sr_local_db.path_log_bare ("
    "k BIGINT, path STRING, event_time DATETIME, "
    "INDEX path_bare_gin (path) USING GIN) "
    "DUPLICATE KEY (k) DISTRIBUTED BY HASH(k)"
)
GIN_TWIN_SEED_SQL = (
    "INSERT INTO sr_local_db.{t} (k, path, event_time) "
    + " UNION ALL ".join(
        f"SELECT {i}, '"
        + ("/checkout/step-1?error=card_declined&ref=" if i % 2 == 0
           else "/home?id=") + str(i) + "', now()"
        for i in range(100))
)
GIN_SEED_SQL = (
    "INSERT INTO sr_local_db.path_log (k, path, event_time) "
    "SELECT rn, concat("
    "CASE rn % 8 "
    "WHEN 0 THEN concat('/casino/slots/', CASE rn % 5 WHEN 0 THEN "
    "'bonus-spin' WHEN 1 THEN 'mega-reel' ELSE 'spin' END) "
    "WHEN 1 THEN concat('/casino/live/', CASE rn % 4 WHEN 0 THEN "
    "'roulette' WHEN 1 THEN 'blackjack' ELSE 'baccarat' END) "
    "WHEN 2 THEN concat('/sports/live/football/match-', rn % 500) "
    "WHEN 3 THEN concat('/sports/prematch/tennis/match-', rn % 300) "
    "WHEN 4 THEN concat('/checkout/step-', 1 + rn % 3) "
    "WHEN 5 THEN concat('/cart/item-', rn % 200) "
    "WHEN 6 THEN '/home' "
    "ELSE concat('/promotions/', CASE rn % 3 WHEN 0 THEN 'welcome-offer' "
    "WHEN 1 THEN 'free-bet' ELSE 'cashback' END) END, "
    "CASE "
    "WHEN rn % 17 = 0 THEN concat('?error=timeout&step=', rn % 5) "
    "WHEN rn % 23 = 0 THEN concat('?error=card_declined&amount=', rn % 900) "
    "WHEN rn % 31 = 0 THEN concat('?error=page_not_found&from=', rn % 40) "
    "WHEN rn % 13 = 0 THEN concat('?ref=goal-replay-', rn % 90) "
    "ELSE '' END, "
    "'&utm_source=', CASE rn % 6 WHEN 0 THEN 'google' WHEN 1 THEN "
    "'newsletter' WHEN 2 THEN 'affiliate-live-score' ELSE 'direct' END, "
    "'&utm_campaign=', CASE rn % 5 WHEN 0 THEN 'champions-league-week-' "
    "ELSE 'daily-casino-' END, rn % 30, "
    "'&session_id=se-', lpad(CAST(rn % 10000000 AS STRING), 8, '0f1e2d'), "
    "'&device=', CASE rn % 3 WHEN 0 THEN 'ios-webview-17' WHEN 1 THEN "
    "'android-chrome-121' ELSE 'desktop-firefox-122' END), now() "
    "FROM (SELECT (row_number() OVER ()) AS rn FROM sr_local_db.dim_users "
    "LIMIT 2000000) d"
)
# best-of-3 per predicate: min is the least-noise estimator for a timing
# bench (a median over 3 busy-engine samples still eats one outlier)
_GIN_PREDICATES = [
    ("LIKE '%error%' (the scan)",
     "SELECT COUNT(*) FROM sr_local_db.path_log WHERE path LIKE '%error%'"),
    ("MATCH_ANY 'error' (the OR)",
     "SELECT COUNT(*) FROM sr_local_db.path_log WHERE path MATCH_ANY 'error'"),
    ("MATCH_ALL 'checkout error' (the AND)",
     "SELECT COUNT(*) FROM sr_local_db.path_log "
     "WHERE path MATCH_ALL 'checkout error'"),
]



def _clean_match_error(exc):
    """pymysql wraps the SR error as (1064, 'sentence.: BE:10001') — the
    sentence IS the teaching (the loud failure's text), so unwrap it."""
    txt = str(exc)
    if "'" in txt:
        txt = txt.split("'")[1]
    return txt[:160]

def _action_gin_seed(_body):
    """Creates the path_log table WITH its GIN index declared in the DDL
    (on this build you cannot retrofit one — the post-hoc CREATE INDEX
    path succeeds but the index is never served, and no BUILD INDEX
    exists), loads 2M funnel URLs in ONE server-side INSERT…SELECT, and
    seeds two 100-row twins that demonstrate the failure modes live:
    the plain twin (no index — MATCH fails loudly) and the bare-GIN twin
    (parser defaults to none — MATCH answers 0 with no error)."""
    t0 = time.time()
    _query(GIN_DDL)
    seeded = "no (already populated)"
    c = _query("SELECT COUNT(*) FROM sr_local_db.path_log")
    if not c["rows"] or c["rows"][0][0] < 2000000:
        st = time.time()
        _query(GIN_SEED_SQL)
        seeded = f"yes ({round(time.time() - st, 1)} s)"
    total = _query("SELECT COUNT(*) FROM sr_local_db.path_log")["rows"][0][0]
    # the twins: identical data, two DDL decisions
    for ddl, table in ((GIN_TWIN_PLAIN_DDL, "path_log_plain"),
                       (GIN_TWIN_BARE_DDL, "path_log_bare")):
        _query(ddl)
        c = _query(f"SELECT COUNT(*) FROM sr_local_db.{table}")
        if not c["rows"] or c["rows"][0][0] == 0:
            _query(GIN_TWIN_SEED_SQL.format(t=table))
    # spot checks the receipt can show honestly
    like_n = _query("SELECT COUNT(*) FROM sr_local_db.path_log "
                    "WHERE path LIKE '%error%'")["rows"][0][0]
    match_n = _query("SELECT COUNT(*) FROM sr_local_db.path_log "
                     "WHERE path MATCH_ANY 'error'")["rows"][0][0]
    try:
        _query("SELECT COUNT(*) FROM sr_local_db.path_log_plain "
               "WHERE path MATCH_ANY 'error'")
        plain = "no error?!"
    except Exception as exc:
        plain = _clean_match_error(exc)
    bare_match = _query("SELECT COUNT(*) FROM sr_local_db.path_log_bare "
                        "WHERE path MATCH_ANY 'error'")["rows"][0][0]
    bare_like = _query("SELECT COUNT(*) FROM sr_local_db.path_log_bare "
                       "WHERE path LIKE '%error%'")["rows"][0][0]
    return {"columns": ["field", "value"],
            "rows": [["table", "sr_local_db.path_log"],
                     ["index", "path_gin — USING GIN(\"parser\"=\"english\")"],
                     ["rows", total],
                     ["seed this click", seeded],
                     ["scan agrees with the index",
                      f"LIKE {like_n} = MATCH_ANY {match_n}"
                      if like_n == match_n else
                      f"MISMATCH: LIKE {like_n} vs MATCH_ANY {match_n}"],
                     ["plain twin (no index): MATCH_ANY 'error'",
                      f"fails loudly — {plain}"],
                     ["bare twin (parser=none): MATCH_ANY 'error'",
                      f"{bare_match} while LIKE '%error%' = {bare_like} — "
                      "the index answers, the parser never splits"],
                     ["action took", f"{round(time.time() - t0, 1)} s"]],
            "meta": {"rows": total}}


def _build_gin():
    """The text-search bench: the same predicate over 2M paths, three
    ways — the LIKE scan vs the index-served MATCH family — plus the
    twins' live failure modes. The EXPLAIN on this build never names the
    index reader, so the proof is behavioral: the predicate that errors
    on the plain twin works here, and best-of-3 timings do the rest."""
    exists = _query("SELECT COUNT(*) FROM information_schema.tables "
                    "WHERE table_schema = 'sr_local_db' "
                    "AND table_name = 'path_log'")
    if not exists["rows"] or not exists["rows"][0][0]:
        return {"columns": [], "rows": [],
                "error": "The search bench appears once you press 'Seed "
                         "the path log' — the action creates the table "
                         "WITH its GIN index and loads 2M funnel URLs in "
                         "one statement.",
                "meta": {}}
    total = _query("SELECT COUNT(*) FROM sr_local_db.path_log")["rows"][0][0]
    if not total:
        return {"columns": [], "rows": [],
                "error": "The table exists but is empty — press 'Seed the "
                         "path log' to load the 2M paths.",
                "meta": {}}
    preds = []
    for label, sql in _GIN_PREDICATES:
        best, count = None, None
        for _ in range(3):
            t0 = time.perf_counter()
            count = _query(sql)["rows"][0][0]
            dt = (time.perf_counter() - t0) * 1000
            best = dt if best is None else min(best, dt)
        preds.append([label, count, round(best, 1)])
    # the twins, live: the loud error and the silent zero
    try:
        _query("SELECT COUNT(*) FROM sr_local_db.path_log_plain "
               "WHERE path MATCH_ANY 'error'")
        plain = "no error (unexpected)"
    except Exception as exc:
        plain = _clean_match_error(exc)
    bare_match = _query("SELECT COUNT(*) FROM sr_local_db.path_log_bare "
                        "WHERE path MATCH_ANY 'error'")["rows"][0][0]
    bare_like = _query("SELECT COUNT(*) FROM sr_local_db.path_log_bare "
                       "WHERE path LIKE '%error%'")["rows"][0][0]
    twins = [[
        "plain twin — no index",
        f"MATCH_ANY 'error' → fails loudly: {plain}"],
        ["bare twin — USING GIN, parser defaults to none",
         f"MATCH_ANY 'error' → {bare_match} rows, while LIKE '%error%' → "
         f"{bare_like} rows on identical data — the silent zero"]]
    return {"columns": ["predicate", "count", "best of 3 (ms)"],
            "rows": preds,
            "meta": {"total_rows": total,
                     "twins": {"columns": ["mode", "live result"],
                               "rows": twins}}}



JSON_DDL = (
    "CREATE TABLE IF NOT EXISTS sr_local_db.payload_log ("
    "k BIGINT, attrs JSON, event_time DATETIME) "
    "DUPLICATE KEY (k) DISTRIBUTED BY HASH(k)"
)
# 100k realistic funnel-event envelopes in one server-side expansion
JSON_SEED_SQL = (
    "INSERT INTO sr_local_db.payload_log (k, attrs, event_time) "
    "SELECT rn, json_object('type', CASE rn % 3 WHEN 0 THEN 'view' "
    "WHEN 1 THEN 'cart' ELSE 'purchase' END, 'user', 1000 + rn % 50, "
    "'amount', CASE rn % 3 WHEN 2 THEN 10 + rn % 90 ELSE NULL END, "
    "'step', json_object('path', '/casino/slots/bonus-spin', "
    "'n', rn % 5)), now() "
    "FROM (SELECT (row_number() OVER ()) AS rn FROM sr_local_db.dim_users "
    "LIMIT 100000) d"
)
# ONE row, EVERY extractor — the function matrix the page's table reads
_JSON_MATRIX = [
    ("attrs->'type'  (returns JSON)",
     "SELECT attrs->'type' FROM sr_local_db.payload_log LIMIT 1"),
    ("json_string(attrs->'type')",
     "SELECT json_string(attrs->'type') FROM sr_local_db.payload_log LIMIT 1"),
    ("CAST(attrs->'type' AS STRING)",
     "SELECT CAST(attrs->'type' AS STRING) FROM sr_local_db.payload_log LIMIT 1"),
    ("get_json_string(attrs, '$.type')",
     "SELECT get_json_string(attrs, '$.type') FROM sr_local_db.payload_log LIMIT 1"),
    ("get_json_int(attrs, '$.user')",
     "SELECT get_json_int(attrs, '$.user') FROM sr_local_db.payload_log LIMIT 1"),
    ("attrs->'step'->'path'  (nested)",
     "SELECT attrs->'step'->'path' FROM sr_local_db.payload_log LIMIT 1"),
    ("json_query(attrs, '$.step.path')",
     "SELECT json_query(attrs, '$.step.path') FROM sr_local_db.payload_log LIMIT 1"),
]


def _action_json_seed(_body):
    """Creates payload_log (a JSON column, not text with braces in it) and
    expands 100k funnel-event envelopes in one server-side INSERT…SELECT."""
    t0 = time.time()
    _query(JSON_DDL)
    seeded = "no (already populated)"
    c = _query("SELECT COUNT(*) FROM sr_local_db.payload_log")
    if not c["rows"] or c["rows"][0][0] < 100000:
        st = time.time()
        _query(JSON_SEED_SQL)
        seeded = f"yes ({round(time.time() - st, 1)} s)"
    total = _query("SELECT COUNT(*) FROM sr_local_db.payload_log")["rows"][0][0]
    return {"columns": ["field", "value"],
            "rows": [["table", "sr_local_db.payload_log (attrs JSON)"],
                     ["rows", total],
                     ["seed this click", seeded],
                     ["schema note", "the schema lives IN the data — "
                      "new keys need no ALTER"]],
            "meta": {"rows": total}}


def _build_json():
    """The JSON bench: one row through every extractor (the function
    matrix), the group-by-over-extracted-fields aggregation, and the two
    quoting/truthiness traps — all probed live on this build."""
    exists = _query("SELECT COUNT(*) FROM information_schema.tables "
                    "WHERE table_schema = 'sr_local_db' "
                    "AND table_name = 'payload_log'")
    if not exists["rows"] or not exists["rows"][0][0]:
        return {"columns": [], "rows": [],
                "error": "The JSON bench appears once you press 'Seed the "
                         "payload log' — the action creates the table with "
                         "a JSON column and loads 100k event envelopes.",
                "meta": {}}
    total = _query("SELECT COUNT(*) FROM sr_local_db.payload_log")["rows"][0][0]
    if not total:
        return {"columns": [], "rows": [],
                "error": "The table exists but is empty — press 'Seed the "
                         "payload log'.",
                "meta": {}}
    matrix = []
    for label, sql in _JSON_MATRIX:
        r = _query(sql)
        matrix.append([label, str(r["rows"][0][0]) if r["rows"] else "—"])
    # the quoting trap: the JSON-encoded form never equals the bare text
    q_json = _query("SELECT COUNT(*) FROM sr_local_db.payload_log "
                    "WHERE attrs->'type' = 'cart'")["rows"][0][0]
    q_cast = _query("SELECT COUNT(*) FROM sr_local_db.payload_log "
                    "WHERE CAST(attrs->'type' AS STRING) = 'cart'")["rows"][0][0]
    trap = [["the quoting trap: attrs->'type' = 'cart'",
             f"{q_json} rows — NEVER matches: the arrow returns the "
             "JSON-ENCODED form (the value WITH quotes), not cart"],
            ["the fixed form: CAST(attrs->'type' AS STRING) = 'cart'",
             f"{q_cast} rows — extract as text first, then compare"]]
    # the three nothings: JSON null, missing key, SQL NULL
    r = _query("SELECT attrs->'amount' IS NULL, attrs->'nope' IS NULL, "
               "get_json_string(attrs, '$.amount') IS NULL "
               "FROM sr_local_db.payload_log "
               "WHERE get_json_string(attrs, '$.type') = 'view' LIMIT 1")
    nulls = r["rows"][0] if r["rows"] else (None, None, None)
    fmt = lambda v: "1 (yes)" if v is not None and int(v) == 1 else (
        "0 (no)" if v is not None else "—")
    three = [["JSON null (amount on a view event)",
              f"attrs->'amount' IS NULL → {fmt(nulls[0])}"],
             ["missing key ($.nope)",
              f"attrs->'nope' IS NULL → {fmt(nulls[1])}"],
             ["through get_json_string",
              f"get_json_string(attrs, '$.amount') IS NULL → {fmt(nulls[2])} "
              "— the extractors COLLAPSE the three nothings into SQL NULL"]]
    # the aggregation the chart reads: per-type counts + purchase sums
    by_type = _query("SELECT get_json_string(attrs, '$.type') AS t, COUNT(*), "
                     "SUM(CAST(attrs->'amount' AS DOUBLE)) "
                     "FROM sr_local_db.payload_log GROUP BY 1 ORDER BY 2 DESC")
    return {"columns": ["extractor", "on one row"],
            "rows": matrix,
            "meta": {"total_rows": total,
                     "trap": {"columns": ["predicate", "rows"], "rows": trap},
                     "three_nullocks": {"columns": ["case", "result"],
                                        "rows": three},
                     "by_type": {"columns": ["type (extracted)", "events",
                                             "sum(amount)"],
                                 "rows": by_type["rows"]}}}



RBAC_ROLE = "sr_demo_reader"
RBAC_USER = "sr_demo_limited"
RBAC_TABLE = "sr_local_db.payload_log"  # the one table the role can read
_RBAC_PW = None  # generated once per server process, never echoed


def _denial_text(exc):
    """SR's denial messages carry the teaching in their first sentence —
    the exact missing privilege — then a 'Please ask the admin...' tail;
    pymysql wraps it all as (5203, '...'). Unwrap, keep the sentence."""
    txt = str(exc)
    if txt.startswith("(") and "'" in txt:
        txt = txt.split("'", 1)[1]
    head = txt.split("Please ask")[0].strip().rstrip(").")
    return (head or str(exc))[:150]


def _rbac_ensure():
    """Idempotent: role + table grant + user + role activation are DDL the
    action re-runs every click; the password is generated ONCE per process
    and never echoed. If a stack reset orphans the user under an unknown
    password, the limited connection fails and the user is recreated."""
    global _RBAC_PW
    import secrets as _secrets
    if _RBAC_PW is None:
        _RBAC_PW = _secrets.token_urlsafe(12)
    # payload_log is created here, not just on the JSON page's seed action:
    # a cold start wipes it, and the GRANT below needs the table to exist —
    # without this the whole bench (action AND the page's poll) failed
    # 'cannot find table payload_log' until page 10's seed was clicked
    # (seen live 2027-01-01, first cold start after the probe-first skip)
    _query(JSON_DDL)
    _query(f"CREATE ROLE IF NOT EXISTS {RBAC_ROLE}")
    _query(f"GRANT SELECT ON {RBAC_TABLE} TO ROLE {RBAC_ROLE}")
    try:
        _query(f"CREATE USER IF NOT EXISTS {RBAC_USER} "
               f"IDENTIFIED BY '{_RBAC_PW}'")
    except Exception:
        pass  # user exists under another process's password — verify below
    # CREATE USER IF NOT EXISTS silently keeps an EXISTING user's password
    # (a stack reset or a prior process's user) — verify the login and
    # recreate under this process's password when it fails
    def _pw_ok():
        try:
            c = pymysql.connect(host=HOST, port=int(PORT),
                                user=RBAC_USER, password=_RBAC_PW)
            c.close()
            return True
        except Exception:
            return False
    if not _pw_ok():
        _query(f"DROP USER IF EXISTS {RBAC_USER}")
        _query(f"CREATE USER {RBAC_USER} IDENTIFIED BY '{_RBAC_PW}'")
    _query(f"GRANT {RBAC_ROLE} TO USER {RBAC_USER}")


def _rbac_limited_query(sql):
    """Run one statement AS the limited user (no default database: the
    db-level ANY check fires at connect time — gotcha #1), activating the
    role first (granted != active — gotcha #2)."""
    conn = pymysql.connect(host=HOST, port=int(PORT),
                           user=RBAC_USER, password=_RBAC_PW)
    try:
        with conn.cursor() as cur:
            cur.execute(f"SET ROLE {RBAC_ROLE}")
            cur.execute(sql)
            cols = [d[0] for d in cur.description] if cur.description else []
            return {"columns": cols, "rows": cur.fetchall()}
    finally:
        conn.close()


def _action_rbac_probe(_body):
    """Ensures the role/user, then runs the privilege matrix live as the
    limited user: the allowed read, the denied cross-table read (the error
    names the exact missing privilege), and the denied INSERT on the
    GRANTED table (SELECT-only denies writes too)."""
    t0 = time.time()
    _rbac_ensure()
    allowed = _rbac_limited_query(
        f"SELECT COUNT(*) FROM {RBAC_TABLE}")["rows"][0][0]
    try:
        _rbac_limited_query("SELECT COUNT(*) FROM "
                            "sr_local_db.wallet_transactions")
        denied_read = "no error?! (unexpected)"
    except Exception as exc:
        denied_read = _denial_text(exc)
    try:
        _rbac_limited_query(f"INSERT INTO {RBAC_TABLE} "
                            "(k, attrs, event_time) VALUES (1, NULL, now())")
        denied_write = "no error?! (unexpected)"
    except Exception as exc:
        denied_write = _denial_text(exc)
    grants = _query(f"SHOW GRANTS FOR ROLE {RBAC_ROLE}")["rows"]
    return {"columns": ["field", "value"],
            "rows": [["role", f"{RBAC_ROLE} — SELECT on {RBAC_TABLE} only"],
                     ["user", f"{RBAC_USER} (password generated server-side, never echoed)"],
                     ["allowed: SELECT on the granted table",
                      f"payload_log COUNT = {allowed}"],
                     ["denied: SELECT on another table", denied_read],
                     ["denied: INSERT on the granted table", denied_write],
                     ["role grants (SHOW GRANTS FOR ROLE)",
                      "; ".join(str(g[2]) for g in grants) or "—"],
                     ["action took", f"{round(time.time() - t0, 1)} s"]],
            "meta": {"grants": {"columns": ["role", "catalog", "grant"],
                                "rows": [list(map(str, g)) for g in grants]}}}


def _build_rbac():
    """The RBAC surface: the role's grants (admin side) + the live
    privilege matrix as the limited user — every probe re-run per
    payload, the denied errors kept verbatim (they name the exact
    missing privilege — the engine teaches its own model)."""
    try:
        grants = _query(f"SHOW GRANTS FOR ROLE {RBAC_ROLE}")["rows"]
    except Exception:
        return {"columns": [], "rows": [],
                "error": "The RBAC bench appears once you press 'Probe the "
                         "privilege wall' — the action creates the role, "
                         "grants one table and runs the matrix as a limited "
                         "user.",
                "meta": {}}
    try:
        allowed = _rbac_limited_query(
            f"SELECT COUNT(*) FROM {RBAC_TABLE}")["rows"][0][0]
    except Exception:
        # the user's password changed out from under us (stack reset while
        # this process stayed up): recreate and retry once
        _rbac_ensure()
        allowed = _rbac_limited_query(
            f"SELECT COUNT(*) FROM {RBAC_TABLE}")["rows"][0][0]
    try:
        _rbac_limited_query("SELECT COUNT(*) FROM "
                            "sr_local_db.wallet_transactions")
        denied_read = "no error?! (unexpected)"
    except Exception as exc:
        denied_read = _denial_text(exc)
    try:
        _rbac_limited_query(f"INSERT INTO {RBAC_TABLE} "
                            "(k, attrs, event_time) VALUES (1, NULL, now())")
        denied_write = "no error?! (unexpected)"
    except Exception as exc:
        denied_write = _denial_text(exc)
    matrix = [[f"SELECT on {RBAC_TABLE}", "ALLOWED",
               f"COUNT = {allowed} (the granted table)"],
              ["SELECT on wallet_transactions", "DENIED", denied_read],
              [f"INSERT on {RBAC_TABLE}", "DENIED", denied_write]]
    return {"columns": ["privilege", "verdict", "evidence"],
            "rows": matrix,
            "meta": {"grants": {"columns": ["role", "catalog", "grant"],
                                "rows": [list(map(str, g)) for g in grants]}}}



WIN_DDL = (
    "CREATE TABLE IF NOT EXISTS sr_local_db.session_log ("
    "k BIGINT, user_id INT, path STRING, event_time DATETIME) "
    "DUPLICATE KEY (k) DISTRIBUTED BY HASH(k)"
)
# 5k users x 24 events; within-burst gaps 20-59s, a ~4h pause before
# every ~5th event boundary -> sessions of varying length per user
# the seed is generated IN PYTHON (random.Random(7): deterministic, so
# the page's numbers hold across restarts) — every modulo-arithmetic
# attempt in SQL produced visible artifacts: constant per-user jitter,
# periodic pause gates, tied durations. Random gaps need no structure.

# the two-step sessionization, verbatim — the nesting prohibition makes
# the CTE mandatory (gotcha #1), so the page's SQL IS the pattern
_WIN_W = (
    "WITH w AS ("
    "SELECT user_id, path, event_time, "
    "TIMESTAMPDIFF(SECOND, LAG(event_time) OVER "
    "(PARTITION BY user_id ORDER BY event_time), event_time) AS gap_s "
    "FROM sr_local_db.session_log)"
)
_WIN_S = (
    ", s AS ("
    "SELECT user_id, path, event_time, gap_s, "
    "SUM(CASE WHEN gap_s IS NULL OR gap_s > 1800 THEN 1 ELSE 0 END) "
    "OVER (PARTITION BY user_id ORDER BY event_time) AS session_no FROM w)"
)


def _action_window_seed(_body):
    """Creates session_log and expands 120k clickstream events (5k users
    x 24 events, bursts + multi-hour pauses) in one server-side
    INSERT…SELECT — sessions of varying length land in the data, so the
    sessionization read has something real to find."""
    t0 = time.time()
    _query(WIN_DDL)
    seeded = "no (already populated)"
    c = _query("SELECT COUNT(*) FROM sr_local_db.session_log")
    if not c["rows"] or c["rows"][0][0] < 120000:
        st = time.time()
        # python randomness, deterministic via the fixed seed: per event,
        # a gap of 20-59s inside a burst or 4-4.25h at a pause boundary
        # (~1 in 5 non-first events); each user's timeline is the running
        # sum — no modulo structure, so no visible artifacts
        rng = random.Random(7)
        base = datetime(2026, 12, 29, 5, 0, 0)
        paths = ("bonus-spin", "mega-reel", "spin", "live-roulette")
        rows = []
        k = 0
        for u in range(5000):
            t = base
            for idx in range(24):
                if idx == 0:
                    gap = 0
                elif rng.random() < 0.2:
                    gap = rng.randint(14400, 15300)
                else:
                    gap = rng.randint(20, 59)
                t += timedelta(seconds=gap)
                rows.append((k, u, f"/casino/slots/{paths[k % 4]}",
                             t.strftime("%Y-%m-%d %H:%M:%S")))
                k += 1
        for j in range(0, len(rows), 10000):
            chunk = rows[j:j + 10000]
            vals = ",".join(
                f"({a}, {b}, '{p}', '{t}')"
                for a, b, p, t in chunk)
            _query("INSERT INTO sr_local_db.session_log "
                   f"(k, user_id, path, event_time) VALUES {vals}")
        seeded = f"yes ({round(time.time() - st, 1)} s)"
    total = _query("SELECT COUNT(*) FROM sr_local_db.session_log")["rows"][0][0]
    return {"columns": ["field", "value"],
            "rows": [["table", "sr_local_db.session_log"],
                     ["rows", total],
                     ["seed this click", seeded],
                     ["shape", "5,000 users x 24 events — bursts of "
                      "20-59s gaps, ~4h pauses at random boundaries "
                      "(~1 in 5 events)"]],
            "meta": {"rows": total}}


def _build_window():
    """The window bench: the two-step sessionization over 120k events —
    the per-event matrix (LAG gap + running session number), the session
    rollup, and the events-per-session histogram. The nesting
    prohibition that forces the CTE is probed live and taught verbatim."""
    exists = _query("SELECT COUNT(*) FROM information_schema.tables "
                    "WHERE table_schema = 'sr_local_db' "
                    "AND table_name = 'session_log'")
    if not exists["rows"] or not exists["rows"][0][0]:
        return {"columns": [], "rows": [],
                "error": "The session bench appears once you press 'Seed "
                         "the session log' — the action loads 120k "
                         "clickstream events with real gaps.",
                "meta": {}}
    total = _query("SELECT COUNT(*) FROM sr_local_db.session_log")["rows"][0][0]
    if not total:
        return {"columns": [], "rows": [],
                "error": "The table exists but is empty — press 'Seed the "
                         "session log'.",
                "meta": {}}
    # the per-event matrix for ONE user, WINDOWED AROUND A PAUSE: the
    # seed's pauses land at different indexes per user and every user's
    # first ~19 events are one session — starting at ev 1 shows no flip
    # at all (user catch: "why is session no 1 in the table?"). Pick the
    # first pause in the data and show the rows around it: the flip lands
    # mid-table, the 3 rows before it same-session, the 30-minute rule
    # visibly doing its one job.
    pick = _query(_WIN_W +
        " SELECT user_id, ev_no FROM (SELECT user_id, "
        "ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY event_time) "
        "AS ev_no, gap_s FROM w) t WHERE gap_s > 1800 "
        "ORDER BY user_id LIMIT 1")
    uid, flip_at = pick["rows"][0]
    lo = max(1, int(flip_at) - 3)
    matrix = _query(_WIN_W + _WIN_S +
        ", m AS (SELECT ROW_NUMBER() OVER (PARTITION BY user_id "
        "ORDER BY event_time) AS ev_no, user_id, path, event_time, gap_s, "
        "LEAD(event_time) OVER (PARTITION BY user_id ORDER BY event_time) "
        "AS next_ev, session_no FROM s) "
        "SELECT user_id, ev_no, event_time, gap_s, session_no, next_ev, path "
        f"FROM m WHERE user_id = {int(uid)} AND ev_no >= {lo} "
        "ORDER BY ev_no LIMIT 12")
    # the session rollup + the histogram, stacked from the same CTEs
    rollup = _query(_WIN_W + _WIN_S +
        " SELECT user_id, session_no, COUNT(*) AS events, "
        "MIN(event_time) AS started, MAX(event_time) AS last_seen, "
        "TIMESTAMPDIFF(SECOND, MIN(event_time), MAX(event_time)) AS dur_s "
        "FROM s GROUP BY user_id, session_no "
        "ORDER BY events DESC, dur_s DESC LIMIT 8")
    # the gap distribution: two clusters (bursts vs pauses) with the
    # 30-minute threshold falling in the valley — the mechanism chart
    gaps = _query(_WIN_W +
        " SELECT CASE WHEN gap_s < 60 THEN '0-1 min' "
        "WHEN gap_s < 300 THEN '1-5 min' WHEN gap_s < 1800 THEN '5-30 min' "
        "WHEN gap_s < 7200 THEN '30 min-2 h' ELSE '2 h+' END AS bucket, "
        "COUNT(*) FROM w WHERE gap_s IS NOT NULL GROUP BY 1")
    # ALL five buckets, zeros included — the valley (three empty buckets
    # between the clusters) IS the chart's point; grouped-out zeros would
    # hide it and the two bars would read as adjacent, not separated
    # (user catch: "I still don't understand the chart" — the valley was
    # invisible because zero buckets never rendered)
    buckets = ["0-1 min", "1-5 min", "5-30 min", "30 min-2 h", "2 h+"]
    counts = {r[0]: r[1] for r in gaps["rows"]}
    gap_rows = [[b, counts.get(b, 0)] for b in buckets]
    totals = _query(_WIN_W + _WIN_S +
        " SELECT COUNT(*) FROM (SELECT user_id, session_no FROM s "
        "GROUP BY user_id, session_no) t")["rows"][0][0]
    users = _query("SELECT COUNT(DISTINCT user_id) "
                   "FROM sr_local_db.session_log")["rows"][0][0]
    pauses = sum(r[1] for r in gap_rows if r[0] in ("30 min-2 h", "2 h+"))
    return {"columns": ["user", "ev_no", "event_time",
                        "gap_s (LAG)", "session_no", "next event (LEAD)",
                        "path"],
            "rows": [list(r) for r in matrix["rows"]],
            "meta": {"total_rows": total,
                     "sessions": totals,
                     "picked": {"user": int(uid),
                                "flip_at": int(flip_at)},
                     "rollup": {"columns": ["user", "session", "events",
                                            "started", "last_seen",
                                            "duration (s)"],
                                "rows": [list(r) for r in rollup["rows"]]},
                     "gaps": {"columns": ["gap bucket", "events"],
                              "rows": gap_rows},
                     "users": users,
                     "pauses": pauses}}



_PROFILE_ANSI = re.compile(r"\x1b\[[0-9;]*m")


def _ms(token):
    """'489.832us' / '105.752ms' / '275ms' / '1.2s' / '0ns' → milliseconds."""
    token = token.strip().rstrip(",")
    if token.endswith("ns"):
        return float(token[:-2]) / 1e6
    if token.endswith("us"):
        return float(token[:-2]) / 1000
    if token.endswith("ms"):
        return float(token[:-2])
    if token.endswith("s"):
        return float(token[:-1]) * 1000
    return 0.0


_PROFILE_QUERIES = [
    ("The funnel join",
     "SELECT v.user_id, COUNT(*) FROM sr_local_db.page_views_direct v\n"
     "JOIN sr_local_db.dim_users d ON v.user_id = d.user_id "
     "GROUP BY v.user_id"),
    ("The sessionization",
     "WITH w AS (SELECT user_id, event_time, TIMESTAMPDIFF(SECOND, "
     "LAG(event_time) OVER (PARTITION BY user_id ORDER BY event_time), "
     "event_time) AS gap_s FROM sr_local_db.session_log),\n"
     "s AS (SELECT user_id, event_time, gap_s, SUM(CASE WHEN gap_s IS NULL "
     "OR gap_s > 1800 THEN 1 ELSE 0 END) OVER (PARTITION BY user_id "
     "ORDER BY event_time) AS session_no FROM w)\n"
     "SELECT user_id, session_no, COUNT(*) FROM s GROUP BY user_id, session_no"),
]
_NODE_RE = re.compile(r"^\d+\.\s*(.+?):\s*([\d.]+\w*)\s*\((\d+\.\d+)%\)")
_HDR_RE = re.compile(r"(?:[│└─]+)\s*([A-Z_][A-Z_ ]*) \(id=(\d+)\)(?:\s*\[([^\]]*)\])?")


def _parse_profile(raw):
    """EXPLAIN ANALYZE's text → {summary lines, ranked top nodes, per-
    operator blocks (est rows vs actual rows, time, pct)}. The output
    rides ANSI color codes — stripped first."""
    lines = [_PROFILE_ANSI.sub("", str(x)) for x in raw]
    summary, top, ops = [], [], []
    in_top = False
    cur = None
    for ln in lines:
        if "TotalTime:" in ln and "QueryId" not in ln and cur is None and not top:
            # the summary's own TotalTime line (before any operator block)
            m = re.search(r"TotalTime:\s*([\d.]+\w*)", ln)
            if m and len(summary) < 6 and "Top Most" not in ln:
                summary.append(("query total", _ms(m.group(1)), None))
        if "Top Most Time-consuming Nodes:" in ln:
            in_top = True
            continue
        if in_top:
            m = _NODE_RE.match(ln.strip())
            if m:
                top.append([m.group(1).strip(), _ms(m.group(2)),
                            float(m.group(3))])
                continue
            if ln.strip() and not m:
                in_top = False
        hdr = _HDR_RE.search(ln)
        if hdr:
            cur = {"name": hdr.group(1).strip(), "id": int(hdr.group(2)),
                   "hints": (hdr.group(3) or "").strip(), "est": None,
                   "actual": None, "ms": None, "pct": None}
            ops.append(cur)
            continue
        if cur is not None:
            m = re.search(r"Estimates:\s*\[row:\s*([\d.KM.]+)", ln)
            if m:
                tok = m.group(1).replace("K", "000").replace("M", "000000")
                cur["est"] = int(float(tok)) if "." in tok else int(tok)
                continue
            m = re.search(r"OutputRows:\s*([\d.KM.]+)", ln)
            if m:
                tok = m.group(1).replace("K", "000").replace("M", "000000")
                cur["actual"] = int(float(tok)) if "." in tok else int(tok)
                continue
            m = re.search(r"TotalTime:\s*([\d.]+\w*)\s*\((\d+\.\d+)%\)", ln)
            if m and cur["ms"] is None:
                cur["ms"] = _ms(m.group(1))
                cur["pct"] = float(m.group(2))
    # the summary's leading block (ExecutionTime breakdown)
    breakdown = []
    for ln in lines:
        m = re.search(r"ExecutionTime:\s*([\d.]+\w*)\s*\[(.*)\]", ln)
        if m:
            total = _ms(m.group(1))
            for part in m.group(2).split(","):
                pm = re.match(r"\s*([A-Za-z]+[A-Za-z ]*?):\s*([\d.]+\w*)\s*\((\d+\.\d+)%\)", part)
                if pm:
                    breakdown.append([pm.group(1), _ms(pm.group(2)),
                                       float(pm.group(3))])
            break
    return {"summary": summary, "breakdown": breakdown, "top": top,
            "ops": ops}


def _build_profile():
    """EXPLAIN ANALYZE, parsed: for each curated query — the time
    breakdown, the ranked time leaderboard, and the per-operator table
    with ESTIMATED vs ACTUAL rows (the optimizer's accuracy, in data)."""
    out = []
    for label, sql in _PROFILE_QUERIES:
        raw = _query("EXPLAIN ANALYZE " + sql)
        parsed = _parse_profile(raw["rows"] and
                                [r[0] for r in raw["rows"]] or [])
        out.append({"label": label, "sql": sql, **parsed})
    return {"columns": ["operator", "est rows", "actual rows",
                        "time (ms)", "% of query"],
            "rows": [[op["name"] +
                      (f" [{op['hints']}]" if op["hints"] else ""),
                      op["est"] if op["est"] is not None else "—",
                      op["actual"] if op["actual"] is not None else "—",
                      round(op["ms"], 2) if op["ms"] is not None else "—",
                      op["pct"] if op["pct"] is not None else "—"]
                     for op in out[0]["ops"]],
            "meta": {"queries": out}}


def _action_stream_load(_body):
    """A fixed payload landed the same SKU-001..004 rows on every click,
    so the table never visibly changed (user review 2026-12-20) — each
    batch is now randomized: 3-5 SKUs, varied qtys and prices."""
    _query(STREAM_LOAD_DDL)
    label = _next_label("sr_demo_ui")
    n_items = random.randint(3, 5)
    rows = [{"label": label, "item_id": f"SKU-{i:03d}",
             "qty": random.randint(1, 15),
             "price": round(random.uniform(0.5, 300), 2)}
            for i in range(1, n_items + 1)]
    batch = json.dumps(rows)
    header = "label, item_id, qty, price, loaded_at=now()"
    receipt1 = _stream_load("stream_load_demo", label, batch, header)
    # Exactly-once proof: the identical POST + label is rejected server-side.
    receipt2 = _stream_load("stream_load_demo", label, batch, header)
    # THE REJECTION LEDGER (SR 4.2's rejected-record capture): the third
    # load carries one UNRECOVERABLE row (missing the NOT NULL label) among
    # good ones — with a non-zero max_filter_ratio the load SUCCEEDS while
    # the bad row is FILTERED, and with enable_rejected_record_sync on the
    # CN + log_rejected_record_num=-1, SR keeps the rejected row in
    # _statistics_.rejected_records. NOTE the capture flushes lazily (seen
    # live: the row surfaced seconds-to-tens-of-seconds later) — the page's
    # ledger table may lag one refresh behind this action.
    rej_label = label + "-rej"
    rej_rows = [{"label": rej_label, "item_id": f"SKU-{i:03d}",
                 "qty": random.randint(1, 15),
                 "price": round(random.uniform(0.5, 300), 2)}
                for i in range(1, 5)]
    rej_rows.append({"item_id": f"SKU-{n_items + 1:03d}",
                     "qty": random.randint(1, 15),
                     "price": round(random.uniform(0.5, 300), 2)})
    receipt3 = _stream_load(
        "stream_load_demo", rej_label, json.dumps(rej_rows), header,
        extra_headers=("-H 'max_filter_ratio: 0.2' "
                       "-H 'log_rejected_record_num: -1' "))
    # FLEXIBLE PARTIAL UPDATE (SR 4.2's new loading mode): the fourth load
    # re-sends ONE existing key with a single column changed. The payload's
    # label column points at the main batch's key; the LOAD's own label
    # header must be fresh — a reused label is rejected as Already Exists.
    # partial_update_mode=flexible_row merges the supplied columns into the
    # stored row WITHOUT reading it first (the older row mode reads+rewrites
    # the whole row); untouched columns (price, loaded_at) survive. Requires
    # enable_flexible_partial_update on the FE AND the CN (persisted in
    # starrocks/fe-entrypoint.sh + cn-entrypoint.sh).
    pu_qty = random.randint(16, 40)
    pu_rows = [{"label": label, "item_id": rows[0]["item_id"],
                "qty": pu_qty}]
    receipt4 = _stream_load(
        "stream_load_demo", label + "-pu", json.dumps(pu_rows),
        "label, item_id, qty",
        extra_headers=("-H 'partial_update_mode: flexible_row' "
                       "-H 'partial_update: true' "))
    # no row payload: the page's own "latest landed rows" table refreshes
    # after the action — two near-identical tables read as a bug (user review)
    # the exact POSTs this click sent (labels + headers), for the receipt
    ep = "POST /api/sr_local_db/stream_load_demo/_stream_load"
    posts = [
        f"{ep}  label: {label}  columns: {header}\n  body: {batch}",
        f"{ep}  label: {label}  (the identical retry)\n  body: {batch}",
        f"{ep}  label: {rej_label}  max_filter_ratio: 0.2  "
        f"log_rejected_record_num: -1\n  body: {json.dumps(rej_rows)}  "
        "← the row WITHOUT a label is the one SR will keep-reject",
        f"{ep}  label: {label}-pu  columns: label, item_id, qty  "
        f"partial_update_mode: flexible_row  partial_update: true\n"
        f"  body: {json.dumps(pu_rows)}  ← only qty moves; price + "
        "loaded_at keep their first-write values",
    ]
    return {"columns": [], "rows": [],
            "meta": {"label": label, "receipt_first": receipt1,
                     "receipt_retry": receipt2, "receipt_reject": receipt3,
                     "receipt_partial": receipt4, "posts": posts,
                     "rej_label": rej_label,
                     "pu_key": f"{label} / {rows[0]['item_id']}",
                     "pu_qty": pu_qty,
                     "summary": f"{n_items} rows landed under "
                                f"{label}; the third load carried one bad row "
                                f"({rej_label}) for the rejection ledger; the "
                                f"fourth re-sent {rows[0]['item_id']} with "
                                f"only qty={pu_qty} — price and loaded_at "
                                "kept their first-write values"}}


def _build_load_contract():
    """The exactly-once contract per load ACTION (a click sends a clean
    label + a -rej malformed twin): clean rows landed, the malformed
    twin's good rows landed, and the row SR kept-rejected. Grouped by the
    BASE label server-side so same-second ties can't split a pair."""
    # the demo table is created lazily by the stream-load ACTION (CREATE IF
    # NOT EXISTS on first click) — before that it doesn't exist, and letting
    # "unknown table" reach _classify_error made it probe RW and blame RW's
    # setup pass on a page whose data is pure StarRocks (live: RW paused →
    # "RisingWave isn't running" on this card)
    try:
        landed = _query(
            "SELECT CASE WHEN label LIKE '%-rej' "
            "THEN SUBSTR(label, 1, LENGTH(label) - 4) ELSE label END AS base, "
            "SUM(CASE WHEN label LIKE '%-rej' THEN 0 ELSE 1 END) AS clean, "
            "SUM(CASE WHEN label LIKE '%-rej' THEN 1 ELSE 0 END) AS mal, "
            "MIN(loaded_at) AS at "
            "FROM sr_local_db.stream_load_demo GROUP BY base ORDER BY MIN(loaded_at)")
    except Exception as exc:  # noqa: BLE001
        if "unknown table" in str(exc).lower() or "5502" in str(exc):
            return {"labels": [], "error": "The contract chart appears once you "
                    "press 'Stream load two batches' above — each click lands a "
                    "labeled batch and this card reads its receipts."}
        raise
    try:
        rej = _query(
            "SELECT CASE WHEN load_label LIKE '%-rej' "
            "THEN SUBSTR(load_label, 1, LENGTH(load_label) - 4) ELSE load_label END AS base, "
            "COUNT(*) AS n FROM _statistics_.rejected_records "
            "WHERE target_database = 'sr_local_db' GROUP BY base")
    except Exception:
        rej = {"rows": []}
    rej_map = {r[0]: r[1] for r in rej["rows"]}
    return {"labels": [{"label": r[0], "clean": r[1], "mal": r[2],
                        "rejected": rej_map.get(r[0], 0), "at": str(r[3])}
                       for r in landed["rows"]]}


def _build_kafka_ingestion():
    """The Routine Load health panel (Kafka ingestion page): every load
    the demo runs with live STATE, topic, progress and lag. SHOW ROUTINE
    LOAD's column set varies across versions -- project by header name
    and degrade gracefully: a missing column becomes an empty cell; the
    page's error card only fires on connection failures."""
    # FROM is required: unqualified SHOW ROUTINE LOAD fails with
    # "No database selected" (the server connection has no default db)
    p = _query("SHOW ROUTINE LOAD FROM sr_local_db", read_timeout=15)
    cols = p["columns"]

    def idx(*names):
        for n in names:
            if n in cols:
                return cols.index(n)
        return None

    i_name, i_state = idx("Name"), idx("State")
    i_props, i_prog = idx("DataSourceProperties"), idx("Progress")
    # SR 4.2: OffsetLag = rows behind the topic's high watermark (the real
    # lag; older versions had a "Lag" column that Kafka sources left empty)
    i_lag = idx("OffsetLag", "Lag")
    i_db = idx("DbName", "DatabaseName")
    i_tbl = idx("TableName")
    rows = []
    for r in p["rows"]:
        if i_db is not None and r[i_db] != "sr_local_db":
            continue
        topic = ""
        if i_props is not None and i_props < len(r):
            try:
                topic = json.loads(r[i_props]).get("topic", "")
            except Exception:
                topic = str(r[i_props])[:60]
        prog = ""
        if i_prog is not None and i_prog < len(r):
            try:
                prog = ", ".join(f"p{k}:{v}" for k, v in
                                 json.loads(r[i_prog]).items())
            except Exception:
                prog = str(r[i_prog])[:40]
        lag = ""
        if i_lag is not None and i_lag < len(r):
            try:
                lag = str(sum(int(v) for v in
                              json.loads(r[i_lag]).values()))
            except Exception:
                lag = str(r[i_lag])[:20]
        rows.append([r[i_name] if i_name is not None else "",
                     topic,
                     r[i_tbl] if i_tbl is not None else "",
                     r[i_state] if i_state is not None else "",
                     prog, lag])
    return {"columns": ["job", "topic", "target", "state", "progress", "lag"],
            "rows": rows,
            "meta": {"note": "RUNNING = healthy; PAUSED is auto-resumed by "
                             "the start script (CN-outage self-heal); the "
                             "cold-start NEEDS_SCHEDULE failure is the "
                             "CN-settling race (bounded retry in the loader)"}}


BRIDGE_HOPS = (
    ["SR FE (:9030)", "databricks_share (the open share, Iceberg face)",
     "share token (zero-DBU)", "ADLS data files"]
    if _UC == "databricks_share" else
    ["SR FE (:9030)", "databricks_uc (UC Iceberg REST)",
     "vended credentials", "ADLS data files"])


def _build_duckdb_bridge():
    """Page 24's live join. Since 2026-12-30 the join runs on SR's NATIVE
    vended path — databricks_uc.sr_poc_vented_test2.reverse_etl_avro_source
    (the table has an Iceberg face; UC vends for it) — so the chart needs
    NO bridge and works whenever SR + the lake endpoint do. The bridge
    (scripts/starrocks_duckbridge.py) is OPT-IN: only started when .env
    sets DATABRICKS_READ_CATALOG=databricks_share, and then it
    teaches/serves the Delta Sharing wire (the pure-Delta class). The page
    keeps teaching that pattern; the join below is the always-on native
    one. The SR-hot twin is created by the startup applier
    (starrocks/apply_sr_ai_demo.sh); ensured here as a fallback so the
    page also works before that ran."""
    meta = {"hops": BRIDGE_HOPS, "lake_catalog": _UC,
            "lake_auth": ("vended credentials" if _UC == "databricks_uc"
                          else "the share's Iceberg face (zero-DBU)")}
    # hop 0 (SR) is implicit: a dead FE raises into _payload's classifier.
    # ensure the SR-hot twin (idempotent; survives 6_down's volume wipe)
    conn = _connect(read_timeout=15)
    try:
        cur = conn.cursor()
        cur.execute(
            "CREATE TABLE IF NOT EXISTS sr_local_db.bridge_demo_hot "
            "(id INT NOT NULL, item VARCHAR(32) NOT NULL, qty INT, "
            "price DOUBLE) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) "
            "BUCKETS 3 PROPERTIES('replicated_storage'='true')")
        cur.execute("SELECT COUNT(*) FROM sr_local_db.bridge_demo_hot")
        if cur.fetchall()[0][0] == 0:
            cur.execute(
                "INSERT INTO sr_local_db.bridge_demo_hot VALUES "
                "(1,'widget',5,9.99),(2,'gadget',2,24.5),"
                "(3,'doohickey',7,3.75)")
            conn.commit()
    finally:
        conn.close()
    # the native join: SR-hot ⋈ the lake through SR's own catalog — one
    # statement, one engine, no bridge in the path; the catalog follows
    # DATABRICKS_READ_CATALOG (vended UC by default, the share on share config)
    t0 = time.monotonic()
    payload = _query(
        "SELECT s.id, s.item, s.qty, s.price, s.qty * s.price AS total, "
        "d.value AS delta_value, d.updated_at "
        "FROM sr_local_db.bridge_demo_hot s "
        f"JOIN {_UC}.sr_poc_vented_test2.reverse_etl_avro_source d "
        "ON s.id = d.id "
        "ORDER BY s.id", read_timeout=25)
    meta["took_ms"] = int((time.monotonic() - t0) * 1000)
    payload["meta"] = meta
    return payload


def _build_load_rejections():
    """The rejection ledger (SR 4.2, demo addition 2026-12-25): the rows
    SR FILTERED during loads, kept in the _statistics_ system table with
    the raw record and the reason. Capture requires
    enable_rejected_record_sync=true on the CN (persisted in
    starrocks/cn-entrypoint.sh) and a non-zero max_filter_ratio +
    log_rejected_record_num on the load. The sync is LAZY — a freshly
    rejected row can surface a beat later, on the next refresh."""
    return _demo_table_rows(
        "rejected_records",
        "SELECT load_label, load_type, error_message, raw_record, created_at "
        "FROM _statistics_.rejected_records "
        "WHERE target_database = 'sr_local_db' "
        "AND target_table = 'stream_load_demo' "
        "ORDER BY created_at DESC LIMIT 10",
        "Empty until an action click fires the malformed load — and the "
        "capture syncs lazily, so the newest row may need one more ↻.")


def _action_delete_via_load(_body):
    """Each click must VISIBLY change the table (user review 2026-12-20:
    fixed keys were idempotent, so repeat clicks looked like no-ops). So:
    fresh keys per run, the __op=0 correction rewrites a PREVIOUS run's row
    (the value flips where the user can see it), and the __op=1 tombstone
    removes the oldest visible row."""
    _query(DELETE_LOAD_DDL)
    existing = _query("SELECT tx_id FROM sr_local_db.delete_via_load_demo "
                      "WHERE tx_id LIKE 'TX-UI-%' ORDER BY tx_id")
    # epoch seconds: monotonic AND fixed-width, so lexicographic tx_id
    # order = age order (ms % 100000 wrapped every 100s and broke both)
    run = int(time.time())
    keys = [f"TX-UI-{run}-{n}" for n in (1, 2, 3)]
    receipts = []
    # varied amounts: fixed 10/20/30 made every click look identical
    amounts = [round(random.uniform(5, 60), 2) for _ in range(3)]
    # 1. plain upsert — new keys = INSERT
    receipts.append((f"upsert (no __op) — {keys[0]}…{keys[2]} = INSERT",
                     _stream_load(
        "delete_via_load_demo", _next_label("sr_demo_ui_del"),
        json.dumps([{"tx_id": keys[0], "note": "charge", "amount": amounts[0]},
                    {"tx_id": keys[1], "note": "charge", "amount": amounts[1]},
                    {"tx_id": keys[2], "note": "charge", "amount": amounts[2]}]),
        "tx_id, note, amount")))
    # 2. __op=0 — whole-row replace. First run: correct the row we just
    # upserted; later runs: flip a PREVIOUS run's row so the change shows.
    if existing["rows"] and len(existing["rows"]) >= 2:
        correct_key = existing["rows"][1][0]
    else:
        correct_key = keys[0]
    # the corrected amount sits in a visibly different band than the fresh
    # rows (5-60), so the whole-row replace is unmistakable in the table
    correct_note = "charge (corrected)"
    correct_amount = round(random.uniform(80, 300), 2)
    receipts.append((f"__op=0 correction — {correct_key} whole-row replace",
                     _stream_load(
        "delete_via_load_demo", _next_label("sr_demo_ui_del"),
        json.dumps([{"tx_id": correct_key, "note": correct_note,
                     "amount": correct_amount, "__op": 0}]),
        "tx_id, note, amount, __op")))
    # 3. __op=1 — tombstone the OLDEST visible row, so its disappearance is
    # something the user was looking at; first run falls back to our own
    victim = (existing["rows"][0][0] if existing["rows"] else keys[1])
    # capture what the tombstone is about to destroy — the ledger + the
    # page's ghost row are what make the DELETE visible (a vanishing row
    # otherwise leaves no trace at all)
    victim_row = _query(
        f"SELECT tx_id, note, amount FROM sr_local_db.delete_via_load_demo "
        f"WHERE tx_id = '{victim}'")["rows"]
    receipts.append((f"__op=1 tombstone — {victim} vanishes", _stream_load(
        "delete_via_load_demo", _next_label("sr_demo_ui_del"),
        json.dumps([{"tx_id": victim, "note": "ignored", "amount": 0,
                     "__op": 1}]),
        "tx_id, note, amount, __op")))
    if victim_row:
        _TOMBSTONE_LEDGER.append(
            [victim_row[0][0], victim_row[0][1], victim_row[0][2],
             datetime.now(timezone.utc).isoformat(sep=" ")[:19]])
        del _TOMBSTONE_LEDGER[:-12]  # keep the last 12
    # everything this run touched, minus the tombstoned key (absent rows
    # can't be highlighted): the whole fresh batch + the corrected row
    touched = [k for k in (keys[0], keys[1], keys[2], correct_key)
               if k != victim]
    victim_meta = ({"tx_id": victim_row[0][0], "note": victim_row[0][1],
                    "amount": victim_row[0][2]} if victim_row else None)
    return {"columns": [], "rows": [],
            "meta": {"receipts": receipts, "touched": touched,
                     "victim": victim_meta,
                     "summary": (f"upserted {keys[0]}…{keys[2]}, corrected "
                                 f"{correct_key} (__op=0), tombstoned {victim} "
                                 "(__op=1) — the table below is the live "
                                 "state")}}


def _action_refresh_mv(body):
    mv = (body or {}).get("mv")
    if mv not in REFRESHABLE_MVS:
        raise ValueError(f"mv must be one of {list(REFRESHABLE_MVS)}")
    t0 = time.monotonic()
    # the MV's cold branch reads an EXTERNAL Iceberg table — SR's change
    # detection doesn't see the catalog's new snapshots, so a bare MV
    # refresh reports SKIPPED while the MV falls behind (seen live
    # 2026-12-30: state SKIPPED, max frozen a day back). Refresh the
    # external table's metadata FIRST, then the MV.
    _query("REFRESH EXTERNAL TABLE "
           "databricks_uc.sr_poc_vented_test2.funnel_summary_historical",
           read_timeout=60)
    _query(f"REFRESH MATERIALIZED VIEW sr_local_db.{mv} WITH SYNC MODE",
           read_timeout=180)
    elapsed = int(time.monotonic() - t0)
    state = _query("SELECT last_refresh_state FROM "
                   "information_schema.materialized_views "
                   "WHERE table_name = 'mv_unified_funnel_summary'")
    probe = _query(f"SELECT MAX(window_start) FROM sr_local_db.{mv}")
    return {"columns": probe["columns"], "rows": probe["rows"],
            "meta": {"mv": mv, "elapsed_s": elapsed,
                     "state": (state["rows"] or [["?"]])[0][0]}}


def _seed_producer():
    """Kafka producer for the history seeder — its own function so tests
    (and the UI server) never need a broker to construct the payloads."""
    from confluent_kafka import Producer
    return Producer({"bootstrap.servers": "localhost:19092",
                     "client.id": "sr_demo_ui_seed"})


def _action_seed_history(body):
    """Seed synthetic BACK-DATED funnel events through the real pipeline.

    Emits the exact wire contract of scripts/producer.py (same keys, same
    ISO-with-microseconds UTC timestamps, same funnel ratios, the 2%
    suspicious amounts included) to the same Redpanda topics — so BOTH
    consumers pick them up: the SR Routine Loads (direct tables) and the
    RisingWave sources (funnel MVs). NOT idempotent: every click appends.
    """
    try:
        days = int((body or {}).get("days", 3))
    except (TypeError, ValueError):
        raise ValueError("days must be an integer between 1 and 30")
    if not 1 <= days <= 30:
        raise ValueError("days must be between 1 and 30")
    prod = _seed_producer()
    now = datetime.now(timezone.utc)
    counts = {"page_views": 0, "cart_events": 0, "purchases": 0}

    def send(topic, obj):
        # the producer's contract: ISO 8601 UTC with microseconds; the
        # routine load slices substr(event_time, 1, 26) for str_to_date
        prod.produce(topic, value=json.dumps(obj).encode("utf-8"))
        counts[topic] += 1

    for age in range(days, 0, -1):
        base = now - timedelta(days=age)
        for hour in range(24):
            # afternoon peak, same idea as the seeder script's hour_factor
            weight = 1.0 + 0.5 * math.sin((hour - 14) / 24 * 2 * math.pi)
            for _ in range(int(18 * weight)):
                ts = base.replace(
                    hour=hour, minute=random.randint(0, 59),
                    second=random.randint(0, 59),
                    microsecond=random.randint(0, 999_999)).isoformat()
                uid = random.randint(1, 1_000_000)
                send("page_views", {
                    "user_id": uid,
                    "page_id": f"page_{random.randint(1, 100)}",
                    "event_time": ts, "produced_at": now.isoformat(),
                })
                if random.random() < 0.3:
                    send("cart_events", {
                        "user_id": uid,
                        "item_id": f"item_{random.randint(100, 1000)}",
                        "event_time": ts, "produced_at": now.isoformat(),
                    })
                    if random.random() < 0.33:
                        # ~2% suspicious round amounts, like the live producer
                        amount = (random.choice([99.0, 100.0, 499.0, 999.0,
                                                 1000.0])
                                  if random.random() < 0.02
                                  else round(random.uniform(10, 500), 2))
                        send("purchases", {
                            "user_id": uid, "amount": amount,
                            "event_time": ts, "produced_at": now.isoformat(),
                        })
    leftover = prod.flush(10)
    if leftover:
        raise RuntimeError(f"{leftover} seed events were not delivered to "
                           "Redpanda (localhost:19092) — is the stack up?")
    oldest = (now - timedelta(days=days)).strftime("%Y-%m-%d")
    return {
        "columns": ["topic", "events seeded"],
        "rows": [[t, c] for t, c in counts.items()],
        "meta": {"days": days, "summary":
                 f"seeded {sum(counts.values())} synthetic events back to "
                 f"{oldest} (synthetic event_time, produced_at = now) — "
                 "pages 3, 8, 10 and 11 pick them up on their next poll"},
    }


def _plan_head(result):
    if not result["rows"]:
        return ""
    lines = [str(r[0]) for r in result["rows"]]
    return "\n".join(lines[:15])


def _action_rewrite_explain(body):
    which = (body or {}).get("query")
    if which not in EXPLAINABLE_QUERIES:
        raise ValueError(f"query must be one of {list(EXPLAINABLE_QUERIES)}")
    sql = SQL_REWRITE_ROLLUP if which == "rollup" else SQL_REWRITE_JOIN
    out = {}
    for side, off in (("on", False), ("off", True)):
        t0 = time.monotonic()
        plan = _query(f"EXPLAIN {sql}", rewrite_off=off)
        out[side] = {"elapsed_ms": int((time.monotonic() - t0) * 1000),
                     "plan_head": _plan_head(plan)}
    return {"columns": ["side", "elapsed_ms", "plan_head"],
            "rows": [[s, out[s]["elapsed_ms"], out[s]["plan_head"]]
                     for s in ("on", "off")],
            "meta": out}


def _action_explain_refresh(body):
    """EXPLAIN REFRESH (SR 4.2): the plan the refresh job WOULD run,
    without running it. For the unified MV that means the PCT partition
    selection and the predicates pushed into the Iceberg scan — visible
    before committing to a 13-117s rebuild. EXPLAIN REFRESH returns the
    whole plan as ONE row with embedded newlines, so this joins rows and
    hands the full text to the UI (it renders pre-wrapped)."""
    mv = (body or {}).get("mv")
    if mv not in REFRESHABLE_MVS:
        raise ValueError(f"mv must be one of {list(REFRESHABLE_MVS)}")
    plan = _query(f"EXPLAIN REFRESH MATERIALIZED VIEW sr_local_db.{mv}")
    plan_text = "\n".join(str(r[0]) for r in plan["rows"])
    return {"columns": [], "rows": [],
            "meta": {"mv": mv, "plan_head": plan_text}}


# The typed question set — byte-identical to RisingWave's ai_risk questions
# (sql/ai_decide_demo.sql) and to the SUBMIT TASK's constant in
# sql/ai_risk_sr_demo.sql: one contract, two engines.
SR_AI_QUESTIONS = (
    '{"high_risk": {"type": "noul", "instructions": "Does this purchase look '
    'like bot or fraud activity? Consider whether the amount is unusual (very '
    'high or suspiciously round like 99.00/100.00) for an e-commerce funnel '
    'event."}, "team": {"type": "choice", "instructions": "Which team should '
    'review this purchase?", "options": ["payments", "fraud", "none"]}, '
    '"urgency": {"type": "score", "instructions": "How urgently should this '
    'purchase be reviewed?", "levels": ["routine", "today", "immediate"]}}'
)


def _action_udf_probe(_body):
    """Call the ai_risk Python UDF directly — the Python-UDF page's live
    proof. Pure mechanism probe: a fixed synthetic state, NO writes, the
    raw verdict JSON plus the worker round-trip time. This is the same
    function the next page's task drives; here it runs bare so the page
    can show the UDF contract (state + questions -> schema-valid answers)
    and its latency."""
    t0 = time.monotonic()
    out = _query(
        "SELECT sr_local_db.ai_risk("
        "CAST(json_object('user_id', 1, 'amount', 999.0, "
        "'minute_of_day', 30) AS STRING), "
        f"'{SR_AI_QUESTIONS}')")
    elapsed = int((time.monotonic() - t0) * 1000)
    verdict = str(out["rows"][0][0]) if out["rows"] else ""
    return {"columns": [], "rows": [],
            "meta": {"verdict": verdict, "elapsed_ms": elapsed,
                     "summary": f"ai_risk answered in {elapsed} ms — the CN "
                                "spawned its Python worker, the worker called "
                                "the adapter, the adapter called the gateway "
                                "and the schema-valid answers came back as a "
                                "queryable value"}}


def _action_adjudicate_now(_body):
    """What the SUBMIT TASK does, once, on demand: the newest purchase the
    verdict table has not seen goes through ai_risk NOW and lands in
    sr_purchase_risk_raw (the PK table upserts, so a re-run re-scores the
    same key in place). If every purchase is already adjudicated, the
    newest one is re-scored for the demo."""
    unseen = _query(
        "SELECT p.user_id, p.event_time, p.amount "
        "FROM sr_local_db.purchases_direct p "
        "LEFT JOIN sr_local_db.sr_purchase_risk_raw r "
        "       ON p.user_id = r.user_id AND p.event_time = r.event_time "
        "WHERE r.user_id IS NULL ORDER BY p.event_time DESC LIMIT 1")
    if unseen["rows"]:
        uid, ets, amt = unseen["rows"][0]
        reused = False
    else:
        newest = _query("SELECT user_id, event_time, amount "
                        "FROM sr_local_db.purchases_direct "
                        "ORDER BY event_time DESC LIMIT 1")
        uid, ets, amt = newest["rows"][0]
        reused = True
    # _query renders DATETIME as 'YYYY-MM-DD HH:MM:SS.f' (space-separated
    # isoformat) — already a valid SQL literal, and the minute-of-day
    # context the RW state carries parses straight out of it
    ets_sql = ets
    minute_of_day = int(ets[11:13]) * 60 + int(ets[14:16])
    t0 = time.monotonic()
    _query(
        "INSERT INTO sr_local_db.sr_purchase_risk_raw "
        f"SELECT {int(uid)}, '{ets_sql}', {float(amt)}, "
        "sr_local_db.ai_risk("
        f"json_object('user_id', {int(uid)}, 'amount', {float(amt)}, "
        f"'minute_of_day', {minute_of_day}), "
        f"'{SR_AI_QUESTIONS}'), now()")
    elapsed = int((time.monotonic() - t0) * 1000)
    read = _query(
        "SELECT user_id, amount, team, high_risk, urgency, decided_at "
        f"FROM sr_local_db.sr_purchase_risk "
        f"WHERE user_id = {int(uid)} AND event_time = '{ets_sql}'")
    return {"columns": read["columns"], "rows": read["rows"],
            "meta": {"elapsed_ms": elapsed, "reused": reused,
                     "verdict": _query(
                         "SELECT verdict FROM sr_local_db.sr_purchase_risk_raw "
                         f"WHERE user_id = {int(uid)} "
                         f"AND event_time = '{ets_sql}'")["rows"][0][0],
                     "summary": (f"purchase #{uid} (${float(amt):.2f}) "
                                 f"adjudicated in {elapsed} ms"
                                 + (" — every purchase was already scored, "
                                    "so the newest one was re-scored in place"
                                    " (the PK table upserts)"
                                    if reused else ""))}}


def _build_dbt_models():
    """The dbt integration from the project's own manifest: every model
    (name, materialization, dependencies) joined with live SR state --
    does the object exist, what kind, how many rows. dbt owns the DDL;
    this is the proof the DAG and the database agree."""
    import json as _json
    mf = REPO / "dbt_starrocks" / "target" / "manifest.json"
    models = []
    if mf.exists():
        man = _json.loads(mf.read_text())
        id2name = {uid: n["name"] for uid, n in man["nodes"].items()
                   if n.get("resource_type") == "model"}
        for uid, node in sorted(man["nodes"].items(),
                                key=lambda kv: kv[1]["name"]):
            if node.get("resource_type") != "model":
                continue
            models.append({"name": node["name"],
                           "materialized": node["config"].get("materialized"),
                           "deps": [id2name.get(d, d) for d in
                                    node["depends_on"]["nodes"]],
                           "path": node.get("path")})
    t = _query("SELECT table_name, table_type FROM information_schema.tables "
               "WHERE table_schema = 'sr_local_db'")
    sr = {r[0]: r[1] for r in t["rows"]}
    try:
        mv = _query("SELECT name FROM information_schema.materialized_views")
        mv_names = {r[0] for r in mv["rows"]}
    except Exception:
        mv_names = set()
    out = []
    for m in models:
        kind = ("MATERIALIZED VIEW" if m["name"] in mv_names
                else sr.get(m["name"]))
        rows = None
        if kind and m["materialized"] in ("table", "materialized_view"):
            try:
                rows = _query(f"SELECT COUNT(*) FROM sr_local_db."
                              f"`{m['name']}`")["rows"][0][0]
            except Exception:
                rows = None
        out.append({**m, "sr_kind": kind, "rows": rows})
    return {"models": out}


def _build_ai_verdicts():
    """The SR AI twin's verdict stream (sql/ai_risk_sr_demo.sql): every
    purchase the SUBMIT TASK has scored, with the verdict unpacked into the
    same three columns the dashboard's RW tab renders. The view excludes
    the sentinel backfill rows, so this is adjudicated purchases only.
    meta.ticks: purchases scored per 10-second task tick over the last
    ~4 minutes — the page's batching rhythm made visible (distinct bars
    landing every tick, vs RW's per-event continuous flow)."""
    ticks = _query(
        "SELECT FROM_UNIXTIME(FLOOR(UNIX_TIMESTAMP(decided_at) / 10) * 10) "
        "AS tick, COUNT(*) AS scored FROM sr_local_db.sr_purchase_risk_raw "
        "WHERE decided_at >= DATE_SUB(NOW(), INTERVAL 4 MINUTE) "
        "GROUP BY tick ORDER BY tick")
    base = _query(
        "SELECT user_id, amount, team, high_risk, urgency, event_time, "
        "decided_at FROM sr_local_db.sr_purchase_risk "
        "ORDER BY event_time DESC LIMIT 200")
    base["meta"] = {"ticks": ticks}
    return base


def _build_benchmark_overview():
    """The benchmark catalog (SR 4.2): TPC-H/TPC-DS/SSB data GENERATED at
    query time — no loading, no storage. Returns the generated table sizes
    and the classic Q1-shape aggregation (revenue by returnflag) so the
    page can show real analytics over data that doesn't exist. Counts are
    deterministic, hence the long TTL."""
    t0 = time.monotonic()
    counts = {}
    for tbl in ("lineitem", "orders", "customer", "part", "partsupp",
                "supplier"):
        r = _query(f"SELECT COUNT(*) FROM sr_benchmark.tpch.{tbl}")
        counts[tbl] = r["rows"][0][0]
    q1 = _query(
        "SELECT l_returnflag, COUNT(*) AS cnt, "
        "SUM(l_extendedprice * (1 - l_discount)) AS revenue "
        "FROM sr_benchmark.tpch.lineitem "
        "GROUP BY l_returnflag ORDER BY l_returnflag")
    elapsed = int(time.monotonic() - t0)
    return {"columns": q1["columns"], "rows": q1["rows"],
            "meta": {"counts": counts, "elapsed_s": elapsed}}


def _build_lake_write_state():
    """The lake-write demo table (lakekeeper_local.public.sr_lake_write_demo,
    created by SR itself) plus its own commit history via SR 4.2's
    $snapshots metadata table — the lake's commit log, queryable from SQL:
    appends for INSERT, overwrites for UPDATE/MERGE (copy-on-write). Also
    reads the Databricks scratch table (read-only) so the UC append path is
    visible without writing externally on poll; its failure is per-card
    (the VPN note) rather than page-wide."""
    rows = _query(
        "SELECT id, country, revenue FROM lakekeeper_local.public."
        "sr_lake_write_demo ORDER BY id")
    snaps = _query(
        "SELECT committed_at, operation, summary FROM "
        "lakekeeper_local.public.sr_lake_write_demo$snapshots "
        "ORDER BY committed_at DESC LIMIT 8")
    snap_count = _query(
        "SELECT COUNT(*) FROM "
        "lakekeeper_local.public.sr_lake_write_demo$snapshots")
    try:
        uc = _query(
            "SELECT id, val FROM databricks_uc.sr_poc_vented_test2."
            "iceberg_write_test ORDER BY id DESC LIMIT 5")
        uc_count = _query("SELECT COUNT(*) FROM databricks_uc."
                          "sr_poc_vented_test2.iceberg_write_test")
        databricks = {"columns": uc["columns"], "rows": uc["rows"],
                      "error": None}
        databricks_rows = uc_count["rows"][0][0]
    except Exception as exc:  # noqa: BLE001
        databricks = {"columns": [], "rows": [],
                      "error": _classify_error(exc)}
        databricks_rows = None
    return {"columns": rows["columns"], "rows": rows["rows"],
            "meta": {"snapshots": snaps, "databricks": databricks,
                     "databricks_rows": databricks_rows,
                     "snapshot_count": snap_count["rows"][0][0]}}


def _action_bench_query(_body):
    """TPC-H Q1, verbatim, over generated data — the benchmark page's
    'run it yourself' action. Timed end-to-end."""
    t0 = time.monotonic()
    out = _query(
        "SELECT l_returnflag, l_linestatus, "
        "SUM(l_quantity) AS sum_qty, SUM(l_extendedprice) AS sum_base_price, "
        "SUM(l_extendedprice * (1 - l_discount)) AS sum_disc_price, "
        "SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS sum_charge, "
        "AVG(l_quantity) AS avg_qty, AVG(l_extendedprice) AS avg_price, "
        "AVG(l_discount) AS avg_disc, COUNT(*) AS cnt_order "
        "FROM sr_benchmark.tpch.lineitem "
        "WHERE l_shipdate <= DATE '1998-09-02' "
        "GROUP BY l_returnflag, l_linestatus "
        "ORDER BY l_returnflag, l_linestatus")
    elapsed = int((time.monotonic() - t0) * 1000)
    return {"columns": out["columns"], "rows": out["rows"],
            "meta": {"elapsed_ms": elapsed,
                     "summary": f"TPC-H Q1 over the generated lineitem "
                                f"finished in {elapsed} ms"}}


def _action_lake_merge(_body):
    """The lake-write page's action: one MERGE INTO against the Iceberg
    table SR created — upserts the demo key (id=2) with a fresh revenue
    and inserts a new rotating key, so every click is visible both in the
    rows and in the $snapshots commit log. This is the same statement the
    page's SQL block teaches; SR drives the whole commit."""
    import random
    new_id = int(time.time()) % 100000
    rev = round(random.uniform(20, 600), 2)
    t0 = time.monotonic()
    _query(
        "MERGE INTO lakekeeper_local.public.sr_lake_write_demo t "
        "USING (SELECT 2 AS id, 'BR' AS country, "
        f"{round(random.uniform(300, 900), 2)} AS revenue "
        f"UNION ALL SELECT {new_id}, 'DE', {rev}) s ON t.id = s.id "
        "WHEN MATCHED THEN UPDATE SET revenue = s.revenue "
        "WHEN NOT MATCHED THEN INSERT (id, country, revenue) "
        "VALUES (s.id, s.country, s.revenue)")
    elapsed = int((time.monotonic() - t0) * 1000)
    # SR's external-table metadata cache can serve the PRE-write snapshot
    # for minutes after its own commit (seen live 2026-12-30: the action's
    # read-back returned the empty table; the memory's swap lesson again) —
    # force the metadata reload so the read-back and the next polls are fresh
    _query("REFRESH EXTERNAL TABLE lakekeeper_local.public.sr_lake_write_demo")
    rows = _query(
        "SELECT id, country, revenue FROM lakekeeper_local.public."
        "sr_lake_write_demo ORDER BY id")
    snaps = _query(
        "SELECT COUNT(*) FROM lakekeeper_local.public."
        "sr_lake_write_demo$snapshots")
    return {"columns": rows["columns"], "rows": rows["rows"],
            "meta": {"elapsed_ms": elapsed, "new_id": new_id,
                     "snapshots": snaps["rows"][0][0],
                     "summary": f"MERGE committed in {elapsed} ms — upserted "
                                f"id 2, inserted id {new_id} (revenue {rev}); "
                                f"the table now has "
                                f"{snaps['rows'][0][0]} snapshots"}}


def _action_uc_append(_body):
    """One append into the Databricks-side scratch table — the bounded,
    user-driven version of the UC INSERT path (verified 2026-11-15 on 4.1.7
    and again on 4.2.1). One row per click: id = epoch seconds, so repeats
    never collide and every click is a visible, external write the user
    chose to make. UPDATE/MERGE can't run on this catalog (the v2/v3
    pincer — see the page's SQL block)."""
    uid = int(time.time())
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    t0 = time.monotonic()
    _query("INSERT INTO databricks_uc.sr_poc_vented_test2.iceberg_write_test "
           f"VALUES ({uid}, 'SR 4.2.1 append at {ts}')")
    elapsed = int((time.monotonic() - t0) * 1000)
    # same metadata-cache cure as the lake-merge action: reload before reading
    _query("REFRESH EXTERNAL TABLE databricks_uc.sr_poc_vented_test2.iceberg_write_test")
    read = _query("SELECT id, val FROM databricks_uc.sr_poc_vented_test2."
                  "iceberg_write_test ORDER BY id DESC LIMIT 5")
    return {"columns": read["columns"], "rows": read["rows"],
            "meta": {"elapsed_ms": elapsed, "appended_id": uid,
                     "summary": f"row {uid} committed to the Databricks table "
                                f"in {elapsed} ms — the same catalog the "
                                "read pages use; verify from the Databricks "
                                "side anytime (DESCRIBE HISTORY)"}}


# ----------------------------------------------------------- vector search

# The vector/ANN page's catalog: 40 synthetic casino games across 4 genre
# clusters, 8-dim embeddings. DETERMINISTIC (fixed seed) so clusters stay
# stable across seeds and restarts; honestly labeled synthetic — the page
# teaches the SEARCH mechanics, not embedding quality.
_VECTOR_DIM = 8
_VECTOR_CLUSTERS = {
    # the first two dims are the genre's QUADRANT — the page's scatter plots
    # dims 1–2, so each cluster sits as its own visible corner (caught live:
    # the first seed put three clusters in the same corner of dims 1–2 and
    # the map collapsed); the remaining six dims carry more signal so the
    # 8-dim cosine ranking is not decided by the plot dims alone
    "slots":    [0.90, 0.90, 0.10, 0.10, 0.10, 0.10, 0.15, 0.10],
    "poker":    [0.10, 0.90, 0.90, 0.10, 0.10, 0.10, 0.10, 0.10],
    "roulette": [0.90, 0.10, 0.10, 0.10, 0.90, 0.10, 0.10, 0.15],
    "crash":    [0.10, 0.10, 0.10, 0.90, 0.10, 0.90, 0.10, 0.10],
}


def _vector_catalog():
    import random
    rng = random.Random(20261230)
    out = []
    for gi, (genre, center) in enumerate(_VECTOR_CLUSTERS.items()):
        for i in range(10):
            vec = [round(min(0.99, max(0.01, c + rng.uniform(-0.06, 0.06))), 3)
                   for c in center]
            out.append((genre, gi * 10 + i + 1, f"{genre}_{i + 1:02d}", vec))
    return out


def _ensure_vector_games():
    """The vector page's table + index, idempotently. Probed live on
    4.2.1 shared-data (2026-12-30): the column must be NOT NULL, the
    analyzer demands index_type + dim + metric_type, and the index builds
    ASYNC as a schema-change job (shadow tablets) — CREATE returns in ~1s
    and the ANN path goes VECTORINDEX: ON only when the job FINISHES."""
    _query(
        "CREATE TABLE IF NOT EXISTS sr_local_db.vector_games ("
        "id INT, game VARCHAR(64), genre VARCHAR(16), "
        "vec ARRAY<FLOAT> NOT NULL) "
        "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id)")
    idx = _query("SHOW INDEX FROM sr_local_db.vector_games")
    present = any(r[2] == "vidx_games" for r in idx["rows"])
    if present:
        return {"index_created": False}
    _query(
        'CREATE INDEX vidx_games ON sr_local_db.vector_games (vec) '
        'USING VECTOR ("index_type"="hnsw", "dim"="8", '
        '"metric_type"="cosine_similarity")')
    return {"index_created": True}


def _vector_index_state():
    """The vector index's async build state ('FINISHED' = ANN ready) — the
    schema-change job row for the page's table, None before first ensure."""
    jobs = _query("SHOW ALTER TABLE COLUMN FROM sr_local_db")
    for r in jobs["rows"]:
        if r[1] == "vector_games":
            return r[9]
    return None


def _action_vector_seed(_body):
    """One click builds the whole demo: the table, the VECTOR index
    (skipped when SHOW INDEX already lists it), and the 40-game catalog
    once (COUNT=0 guard). Every later click is a no-op that reports state
    — the seed is deterministic, so the clusters never drift."""
    ensure = _ensure_vector_games()
    n = _query("SELECT COUNT(*) FROM sr_local_db.vector_games")
    count = n["rows"][0][0]
    inserted = 0
    if count == 0:
        catalog = _vector_catalog()
        values = ", ".join(
            f"({gid}, '{game}', '{genre}', [{','.join(str(v) for v in vec)}])"
            for genre, gid, game, vec in catalog)
        _query("INSERT INTO sr_local_db.vector_games (id, game, genre, vec) "
               f"VALUES {values}")
        inserted = len(catalog)
        count = inserted
    state = _vector_index_state()
    summary = (f"catalog ready: {count} games" +
               (f" ({inserted} inserted now)" if inserted else " (already seeded)") +
               f"; vector index " +
               ("created — building asynchronously" if ensure["index_created"]
                else f"present (build state: {state or 'unknown'})"))
    return {"columns": [], "rows": [],
            "meta": {"seeded": inserted, "rows": count,
                     "index_created": ensure["index_created"],
                     "index_state": state, "summary": summary}}


def _action_vector_search(_body):
    """One click = one full comparison at the SAME query vector: the exact
    brute-force top-6 (cosine_similarity — works with or without the
    index) vs the ANN path (approx_cosine_similarity + the ann_params
    hint). Probed live 2026-12-30: the approx call MUST sit in the select
    list — an order-by-only shape silently plans VECTORINDEX: OFF. The
    query game rotates per click, so repeated clicks land in different
    clusters."""
    import random
    games = _query("SELECT id, game, vec FROM sr_local_db.vector_games "
                   "ORDER BY id")
    if not games["rows"]:
        raise ValueError("the catalog is empty — press 'Build the catalog' first")
    qid, qgame, qvec = random.choice(games["rows"])
    # the MySQL wire carries ARRAY<FLOAT> as the bracketed text form
    # '[0.928,0.808,...]' — iterate floats, not characters (caught live:
    # a str-join of the wire string built [[,0,.,1,...] and a 1064)
    if isinstance(qvec, str):
        qvec = [float(x) for x in qvec.strip("[]").split(",") if x.strip()]
    qlit = "[" + ",".join(str(v) for v in qvec) + "]"
    t0 = time.monotonic()
    exact = _query(
        "SELECT id, game, genre, cosine_similarity(vec, " + qlit + ") AS score "
        "FROM sr_local_db.vector_games ORDER BY score DESC LIMIT 6")
    ms_exact = int((time.monotonic() - t0) * 1000)
    t1 = time.monotonic()
    ann = _query(
        'SELECT /*+ SET_VAR(ann_params=\'{"efsearch":"64"}\') */ '
        "id, game, genre, approx_cosine_similarity(" + qlit + ", vec) AS score "
        "FROM sr_local_db.vector_games ORDER BY score DESC LIMIT 6")
    ms_ann = int((time.monotonic() - t1) * 1000)
    agree = len({r[0] for r in exact["rows"]} & {r[0] for r in ann["rows"]})
    # the raw result rows are NOT returned — renderActionResult would draw
    # a second, unrounded table ("score": 1) above the page's annotated one
    # (4-decimal cosine + ANN-match marks); the receipt keeps the summary
    return {"columns": [], "rows": [],
            "meta": {"query_id": qid, "query_game": qgame,
                     "query_vector": qvec,
                     "exact_rows": exact["rows"],
                     "ann_columns": ann["columns"], "ann_rows": ann["rows"],
                     "ms_exact": ms_exact, "ms_ann": ms_ann,
                     "agreement": agree, "efsearch": 64,
                     "summary": f"query {qgame}: exact top-6 in {ms_exact} ms, "
                                f"ANN top-6 in {ms_ann} ms — {agree}/6 of the "
                                "ANN hits match the exact result"}}


def _build_vector_state():
    """The vector page's poll: the catalog scatter (dims 0–1, colored by
    genre), row count, index properties, and the index's async build
    state ('FINISHED' = the ANN path is ready)."""
    out = {}
    cnt = _query("SELECT COUNT(*) FROM sr_local_db.vector_games")
    out["rows_n"] = cnt["rows"][0][0]
    if out["rows_n"]:
        cats = _query("SELECT id, game, genre, vec FROM "
                      "sr_local_db.vector_games ORDER BY id")
        # the wire carries ARRAY<FLOAT> as bracketed text — hand the
        # renderer real floats (same parse as the search action)
        def _vec(v):
            if isinstance(v, str):
                return [float(x) for x in v.strip("[]").split(",") if x.strip()]
            return v
        out["catalog"] = {"columns": cats["columns"],
                          "rows": [r[:3] + [_vec(r[3])] for r in cats["rows"]]}
    idx = _query("SHOW INDEX FROM sr_local_db.vector_games")
    out["index"] = idx["rows"][0][10] if idx["rows"] else None
    out["index_state"] = _vector_index_state()
    return {"columns": [], "rows": [], "meta": out}


# ------------------------------------------------------------- dictionary

# The dictionary page's demo: a support-routing lookup (country → team +
# SLA hours), UI-owned like vector_games. Value types are RESTRICTED
# (INT/BIGINT/VARCHAR/DATE/DATETIME/BOOLEAN — no DOUBLE/DECIMAL; probed
# 2026-12-30), which is why the demo's money columns can't ride a
# dictionary — the page says so explicitly.
_DICT_DB = "sr_local_db"
_DICT_TABLE = "dict_support_src"
_DICT_NAME = "dict_support"
_DICT_ROWS = [
    ("GR", "payments-eu", 4), ("ES", "payments-eu", 6),
    ("PT", "payments-eu", 6), ("IT", "payments-south", 8),
    ("RO", "payments-south", 12), ("CY", "payments-eu", 8),
]


def _ensure_dict_demo():
    """The source table + the DICTIONARY, idempotently. Probed 2026-12-30:
    CREATE DICTIONARY resolves USING against the CONNECTION's current
    database (a qualified name is passed through literally and 'does not
    exist'), so the statement runs on a db=sr_local_db connection."""
    _query(f"""CREATE TABLE IF NOT EXISTS {_DICT_DB}.{_DICT_TABLE} (
        country VARCHAR(8), team VARCHAR(24), sla_hours INT)
        DUPLICATE KEY(country) DISTRIBUTED BY HASH(country)""")
    n = _query(f"SELECT COUNT(*) FROM {_DICT_DB}.{_DICT_TABLE}")
    seeded = 0
    if n["rows"][0][0] == 0:
        vals = ", ".join(f"('{c}','{t}',{h})" for c, t, h in _DICT_ROWS)
        _query(f"INSERT INTO {_DICT_DB}.{_DICT_TABLE} VALUES {vals}")
        seeded = len(_DICT_ROWS)
    d = _query("SHOW DICTIONARY")
    if not any(r[1] == _DICT_NAME for r in d["rows"]):
        # the USING table name MUST be unqualified; the current database
        # comes from the connection (db=_DICT_DB), not from the name
        _query(f"CREATE DICTIONARY {_DICT_NAME} USING {_DICT_TABLE} "
               "(country KEY, team VALUE, sla_hours VALUE)", db=_DICT_DB)
        # the value cache loads ASYNC (state REFRESHING → FINISHED; a
        # lookup before FINISHED fails 'no cache for dictionary') — the
        # explicit REFRESH kicks it, matching the page's manual-refresh story
        _query(f"REFRESH DICTIONARY {_DICT_NAME}", db=_DICT_DB)
    return {"seeded": seeded}


def _action_dict_seed(_body):
    ensure = _ensure_dict_demo()
    d = _query("SHOW DICTIONARY")
    row = next((r for r in d["rows"] if r[1] == _DICT_NAME), None)
    state = row[7] if row else "?"
    src = _query(f"SELECT COUNT(*) FROM {_DICT_DB}.{_DICT_TABLE}")
    summary = (f"dictionary {_DICT_NAME} ready: "
               f"{src['rows'][0][0]} support rows" +
               (f" ({ensure['seeded']} inserted now)" if ensure["seeded"]
                else " (already seeded)") +
               f" — build state {state}")
    return {"columns": [], "rows": [], "meta": {
        "seeded": ensure["seeded"], "rows": src["rows"][0][0],
        "state": state, "summary": summary}}


def _action_dict_lookup(_body):
    """One click = one rotating country, looked up THREE ways: the
    dictionary_get cache, the plain JOIN over the source table, and the
    missing-key contrast — a key with no team ERRORS by default (the
    verbatim BE message, captured server-side) and returns NULL with the
    null_if_not_exist flag (the LEFT-JOIN behavior, opt-in)."""
    import random
    d = _query("SHOW DICTIONARY")
    row = next((r for r in d["rows"] if r[1] == _DICT_NAME), None)
    if not row:
        raise ValueError("the dictionary does not exist yet — "
                         "press 'Build the dictionary' first")
    if row[7] != "FINISHED":
        _query(f"REFRESH DICTIONARY {_DICT_NAME}", db=_DICT_DB)
        raise ValueError(f"the dictionary cache is still loading "
                         f"(state {row[7]}) — a lookup now would fail with "
                         "'no cache for dictionary'; press again in a "
                         "few seconds")
    country, team, sla = random.choice(_DICT_ROWS)
    t0 = time.monotonic()
    hit = _query("SELECT dictionary_get('dict_support', '" + country +
                 "') AS got", db=_DICT_DB)
    ms_dict = int((time.monotonic() - t0) * 1000)
    t1 = time.monotonic()
    join = _query(f"SELECT team, sla_hours FROM {_DICT_DB}.{_DICT_TABLE} "
                  f"WHERE country = '{country}'")
    ms_join = int((time.monotonic() - t1) * 1000)
    # the missing-key contrast, both behaviors, captured live
    try:
        _query("SELECT dictionary_get('dict_support', 'XX') AS got",
               db=_DICT_DB)
        missing_error = None
    except Exception as exc:  # noqa: BLE001 — the verbatim message IS the lesson
        missing_error = str(exc)
    miss_null = _query("SELECT dictionary_get('dict_support', 'XX', true) "
                       "AS got", db=_DICT_DB)
    return {"columns": join["columns"], "rows": join["rows"],
            "meta": {"country": country, "team": team, "sla": sla,
                     "got": hit["rows"][0][0],
                     "ms_dict": ms_dict, "ms_join": ms_join,
                     "missing_error": missing_error,
                     "missing_null": miss_null["rows"][0][0],
                     "summary": f"{country} → {team} (SLA {sla}h) via "
                                f"dictionary_get in {ms_dict} ms — the JOIN "
                                f"equivalent took {ms_join} ms; an unknown "
                                "country ERRORS by default and returns NULL "
                                "with null_if_not_exist"}}


def _build_dict_state():
    """The dictionary page's poll: the dictionary's own SHOW row (state,
    keys, values), the source rows, and the SLA bars."""
    out = {}
    d = _query("SHOW DICTIONARY")
    row = next((r for r in d["rows"] if r[1] == _DICT_NAME), None)
    out["dict"] = ({"state": row[7], "source": row[4],
                    "keys": row[5], "values": row[6]} if row else None)
    src = _query(f"SELECT country, team, sla_hours FROM {_DICT_DB}."
                 f"{_DICT_TABLE} ORDER BY sla_hours DESC")
    out["source"] = {"columns": src["columns"], "rows": src["rows"]}
    return {"columns": [], "rows": [], "meta": out}


ACTIONS = {
    "stream-load": _action_stream_load,
    "delete-via-load": _action_delete_via_load,
    "seed-history": _action_seed_history,
    "refresh-mv": _action_refresh_mv,
    "rewrite-explain": _action_rewrite_explain,
    "explain-refresh": _action_explain_refresh,
    "udf-probe": _action_udf_probe,
    "adjudicate-now": _action_adjudicate_now,
    "bench-query": _action_bench_query,
    "lake-merge": _action_lake_merge,
    "uc-append": _action_uc_append,
    "file-drop": _action_file_drop,
    "gin-seed": _action_gin_seed,
    "json-seed": _action_json_seed,
    "rbac-probe": _action_rbac_probe,
    "window-seed": _action_window_seed,
    "vector-seed": _action_vector_seed,
    "vector-search": _action_vector_search,
    "dict-seed": _action_dict_seed,
    "dict-lookup": _action_dict_lookup,
}

# ------------------------------------------------------------- live stream

# The hero and the KPI row must agree BY CONSTRUCTION: both count raw rows
# from the same SR tables (the funnel view's distinct-users-per-window always
# sits below the raw count, and reading the two at different moments on a
# live producer made them disagree — user catches, 2026-12-27). One row of
# raw counts + the last hour of window events for the hero's pulse.
_STAGES_SQL = (
    "SELECT (SELECT COUNT(*) FROM sr_local_db.page_views_direct) AS page, "
    "(SELECT COUNT(*) FROM sr_local_db.cart_events_direct) AS cart, "
    "(SELECT COUNT(*) FROM sr_local_db.purchases_direct) AS purchase")
# the stream's twin-funnel tick reads BOTH paths in ONE aligned statement
# (sync-rollup cells + raw recompute, one snapshot) — reading the AGGREGATE
# KEY table here reintroduced the two-consumer drift the payload fixed
# (its SSE values drifted 3,082-vs-3,086-style live)
_LATEST_ALIGNED_SQL = (
    "SELECT COALESCE(v.day, d.day) AS day, "
    "v.views AS viewers, v.carts AS carters, v.purchases AS purchasers, "
    "d.viewers AS viewers_direct, d.carters AS carters_direct, "
    "d.purchasers AS purchasers_direct "
    "FROM (SELECT COALESCE(v.day, c.day, p.day) AS day, "
    "  v.views AS views, c.carts AS carts, p.purchases AS purchases "
    "  FROM (SELECT date_trunc('day', event_time) AS day, "
    "    COUNT(event_time) AS views FROM sr_local_db.page_views_direct "
    "    GROUP BY date_trunc('day', event_time)) v "
    "  LEFT JOIN (SELECT date_trunc('day', event_time) AS day, "
    "    COUNT(event_time) AS carts FROM sr_local_db.cart_events_direct "
    "    GROUP BY date_trunc('day', event_time)) c ON v.day = c.day "
    "  LEFT JOIN (SELECT date_trunc('day', event_time) AS day, "
    "    COUNT(event_time) AS purchases FROM sr_local_db.purchases_direct "
    "    GROUP BY date_trunc('day', event_time)) p ON v.day = p.day) v "
    "FULL OUTER JOIN (SELECT COALESCE(pv.day, ce.day, pu.day) AS day, "
    "  pv.views AS viewers, ce.carts AS carters, pu.purchases AS purchasers "
    "  FROM (SELECT DATE(event_time) AS day, COUNT(event_time) AS views "
    "    FROM sr_local_db.page_views_direct GROUP BY DATE(event_time)) pv "
    "  LEFT JOIN (SELECT DATE(event_time) AS day, COUNT(event_time) AS carts "
    "    FROM sr_local_db.cart_events_direct GROUP BY DATE(event_time)) ce "
    "    ON pv.day = ce.day "
    "  LEFT JOIN (SELECT DATE(event_time) AS day, "
    "    COUNT(event_time) AS purchases "
    "    FROM sr_local_db.purchases_direct GROUP BY DATE(event_time)) pu "
    "    ON pv.day = pu.day) d ON v.day = d.day "
    "ORDER BY day DESC LIMIT 1")
_KPI_SQL = (
    "SELECT (SELECT COUNT(*) FROM sr_local_db.page_views_direct) AS page_views, "
    "(SELECT COUNT(*) FROM sr_local_db.wallet_transactions) AS wallet, "
    "(SELECT COUNT(*) FROM sr_local_db.wallet_transactions_direct_kafka) "
    "AS wallet_rl, "
    "(SELECT COUNT(*) FROM sr_local_db.funnel_window_stats) AS funnel_windows")
_SERIES_SQL = (
    "SELECT window_start, viewers + carters + purchasers AS events "
    "FROM sr_local_db.funnel_summary_direct "
    "WHERE window_start >= DATE_SUB(NOW(), INTERVAL 1 HOUR) "
    "ORDER BY window_start")


# --------------------------------------------------- badge derivations
# The freshness and 0-DBU claims are DERIVED from engine metadata so they
# cannot silently lie: a changed MV schedule, a paused Routine Load or a
# catalog repointed at a SQL warehouse shows up in the badge instead of a
# hardcoded label (2026-12-27).

# feature -> (kind, engine object) whose cadence defines its freshness claim.
# Features without an SR-metadata cadence (manual HTTP loads, the RW hot
# path, the sync MV's zero-lag) keep their static FEATURE_ORDER claim.
FEATURE_CADENCE = {
    "ingest-aggregates": ("routine_load", "funnel_viewers_agg_load"),
    "upsert-semantics": ("routine_load", "wallet_direct_kafka_load"),
    "unique-key": ("task", "wallet_type_totals_unique_refresh"),
    "rewrite-rollup": ("mv", "mv_unified_funnel_summary"),
    "rewrite-join": ("mv", "mv_funnel_daily_country_rollup"),
    "approximate-distincts": ("mv", "mv_funnel_distinct_daily"),
    "grouping-sets": ("routine_load", "funnel_viewers_agg_load"),
    "computed-columns": ("task", "funnel_window_stats_refresh"),
    "python-udfs": ("task", "sr_purchase_risk_adjudicate"),
    "llm-adjudication": ("task", "sr_purchase_risk_adjudicate"),
    "cached-serving": ("mv", "mv_unified_funnel_summary"),
}

import re as _re


def _cadence_seconds(text):
    """'PERIODICAL START(...) EVERY(1 MINUTES)' -> 60; None when absent."""
    m = _re.search(r"EVERY\s*\(\s*(\d+)\s*(SECOND|MINUTE|HOUR)S?", text or "")
    if not m:
        return None
    n = int(m.group(1))
    return n * {"SECOND": 1, "MINUTE": 60, "HOUR": 3600}[m.group(2)]


_BADGE_LOCK = threading.Lock()
_BADGE_CACHE = None
_BADGE_AT = 0.0


def _badge_freshness():
    """Per-feature freshness from the engine's own schedules. Cached 10s —
    cadences change rarely, and the metadata queries need not run per tick."""
    out = {}
    try:
        tasks = _query("SELECT task_name, schedule FROM information_schema.tasks")
        task_cad = {r[0]: r[1] for r in tasks["rows"]}
        mvs = _query("SELECT mv.table_name, t.schedule, mv.last_refresh_state "
                     "FROM information_schema.materialized_views mv "
                     "JOIN information_schema.tasks t ON mv.task_name = t.task_name")
        mv_cad = {r[0]: (r[1], r[2]) for r in mvs["rows"]}
        rl = _query("SHOW ROUTINE LOAD FROM sr_local_db")
        rl_cols = rl["columns"]
        rl_cad = {}
        for row in rl["rows"]:
            d = dict(zip(rl_cols, row))
            props = {}
            try:
                props = json.loads(d.get("JobProperties") or "{}")
            except Exception:
                pass
            if d.get("Name"):
                rl_cad[d["Name"]] = (props.get("maxBatchIntervalS"), d.get("State"))
        for fid, (kind, obj) in FEATURE_CADENCE.items():
            if kind == "mv":
                sched, state = mv_cad.get(obj, (None, None))
                every = _cadence_seconds(sched)
                if every:
                    out[fid] = {"src": "mv", "every_s": every, "state": state}
            elif kind == "task":
                every = _cadence_seconds(task_cad.get(obj))
                if every:
                    out[fid] = {"src": "task", "every_s": every, "state": None}
            elif kind == "routine_load":
                every_s, state = rl_cad.get(obj, (None, None))
                if every_s:
                    out[fid] = {"src": "routine_load", "every_s": int(every_s),
                                "state": state}
    except Exception:
        pass  # SR unreachable: the client keeps the static FEATURE_ORDER claim
    return out


def _lake_catalog_kind():
    """irc = UC Iceberg REST (storage-only reads, zero DBUs); anything else
    (a JDBC catalog aimed at a warehouse) means the reads burn DBUs."""
    try:
        ddl = _query("SHOW CREATE CATALOG databricks_uc")
        text = ddl["rows"][0][1] if ddl["rows"] else ""
        if _re.search(r'"type"\s*=\s*"iceberg"', text) and \
                _re.search(r'"iceberg\.catalog\.type"\s*=\s*"rest"', text):
            return "irc"
        return "warehouse" if text else "unknown"
    except Exception:
        return "unknown"


def _latest_funnel_day():
    """Page 1's twin funnels tick from the stream: the latest day's stage
    totals from both computation paths, read in ONE aligned statement (the
    sync-rollup cells and the raw recompute share a snapshot) so the live
    tick cannot reintroduce the two-consumer drift the payload fixed."""
    out = {"agg": None, "direct": None}
    try:
        a = _query(_LATEST_ALIGNED_SQL)
        if a["rows"]:
            r = a["rows"][0]
            day = str(r[0])
            out["agg"] = {"day": day, "viewers": r[1],
                          "carters": r[2], "purchasers": r[3]}
            out["direct"] = {"day": day, "viewers": r[4],
                             "carters": r[5], "purchasers": r[6]}
    except Exception:
        pass
    return out


def _per_type(table, value_col="COUNT(*)"):
    """Per-type counts/sums for the wallet-family charts: [{type, cnt, sum}]."""
    q = (f"SELECT type, COUNT(*) AS cnt, SUM(amount) AS total "
         f"FROM sr_local_db.{table} GROUP BY type ORDER BY type")
    try:
        r = _query(q)
        return [{"type": row[0], "cnt": row[1], "sum": str(row[2])}
                for row in r["rows"]]
    except Exception:
        return None


def _live_pages():
    """Per-page headline numbers for the SSE chart ticks (cached 5s — these
    feed the pages whose badges promise liveness; the measured-timing chips
    on pages 7/8 stay on the refresh button by design)."""
    out = {}
    # page 02: PK current state vs the DUPLICATE log
    out["upsert-semantics"] = {"pk": _per_type("wallet_transactions_direct_kafka"),
                               "log": _per_type("wallet_transactions_log")}
    # page 03: UNIQUE table vs its AGGREGATE twin (per-type sums)
    try:
        u = _query("SELECT type, total, updated_at "
                   "FROM sr_local_db.wallet_type_totals_unique ORDER BY type")
        a = _query("SELECT type, total_amount FROM sr_local_db.wallet_type_totals_agg "
                   "ORDER BY type")
        out["unique-key"] = {
            "columns": ["type", "total", "updated_at"],
            "unique": [{"type": r[0], "total": str(r[1]), "updated_at": str(r[2])}
                       for r in u["rows"]],
            "agg": [{"type": r[0], "agg_total": str(r[1])} for r in a["rows"]]}
    except Exception:
        out["unique-key"] = None
    # page 06: the chart's two sides — ONE aligned statement (the
    # rollup-served read vs the +0 recompute the rollup cannot serve),
    # one snapshot, identical by construction (the AGGREGATE KEY twin is
    # not charted: its own consumer would put a rolling offset gap in
    # every snapshot — page 2's lesson)
    try:
        al = _query(
            "SELECT COALESCE(m.type, r.type) AS type, "
            "m.total AS mv_total, r.total AS raw_total, "
            "m.cnt AS event_count, m.last AS last_event_time "
            "FROM (SELECT type, SUM(amount) AS total, "
            "COUNT(transaction_id) AS cnt, MAX(event_time) AS last "
            "FROM sr_local_db.wallet_transactions_log GROUP BY type) m "
            "FULL OUTER JOIN (SELECT type, SUM(amount + 0) AS total "
            "FROM sr_local_db.wallet_transactions_log GROUP BY type) r "
            "ON m.type = r.type ORDER BY type")
        out["sync-rollup-mv"] = {
            "mv": [{"type": r[0], "sum": str(r[1]), "event_count": r[3],
                    "last_event_time": str(r[4])} for r in al["rows"]],
            "raw": [{"type": r[0], "sum": str(r[2])} for r in al["rows"]]}
    except Exception:
        out["sync-rollup-mv"] = None
    # page 12: the grouping-sets rollup, the page's own SQL shape
    try:
        g = _query("SELECT COALESCE(u.country, '(all countries)') AS country, "
                   "COALESCE(CAST(DATE(p.event_time) AS VARCHAR), '(all days)') AS day, "
                   "COUNT(*) AS page_views, GROUPING(u.country) AS g_country, "
                   "GROUPING(DATE(p.event_time)) AS g_day "
                   "FROM sr_local_db.page_views_direct p "
                   "JOIN sr_local_db.dim_users u ON p.user_id = u.user_id "
                   "GROUP BY ROLLUP (country, DATE(p.event_time)) "
                   "ORDER BY g_country, g_day, country LIMIT 24")
        out["grouping-sets"] = {"columns": g["columns"], "rows": g["rows"]}
    except Exception:
        out["grouping-sets"] = None
    # pages 14/15: the newest LLM verdict + the adjudication totals
    try:
        v = _query("SELECT user_id, amount, high_risk, team, urgency, decided_at "
                   "FROM sr_local_db.sr_purchase_risk "
                   "ORDER BY decided_at DESC LIMIT 1")
        n = _query("SELECT COUNT(*) FROM sr_local_db.sr_purchase_risk")
        teams = _query("SELECT team, COUNT(*) AS n FROM sr_local_db.sr_purchase_risk "
                       "GROUP BY team ORDER BY team")
        b = _query("SELECT FLOOR(high_risk * 10) AS band, COUNT(*) AS n "
                   "FROM sr_local_db.sr_purchase_risk "
                   "WHERE high_risk IS NOT NULL GROUP BY band ORDER BY band")
        fl = _query("SELECT COUNT(*) FROM sr_local_db.sr_purchase_risk "
                    "WHERE high_risk >= 0.5")
        av = _query("SELECT AVG(high_risk) FROM sr_local_db.sr_purchase_risk "
                    "WHERE high_risk IS NOT NULL")
        rec = _query("SELECT user_id, amount, team, high_risk, urgency, "
                     "event_time, decided_at FROM sr_local_db.sr_purchase_risk "
                     "ORDER BY event_time DESC LIMIT 12")
        tk = _query(
            "SELECT FROM_UNIXTIME(FLOOR(UNIX_TIMESTAMP(decided_at) / 10) * 10) "
            "AS tick, COUNT(*) AS scored FROM sr_local_db.sr_purchase_risk_raw "
            "WHERE decided_at >= DATE_SUB(NOW(), INTERVAL 4 MINUTE) "
            "GROUP BY tick ORDER BY tick")
        out["verdicts"] = {
            "latest": (dict(zip(v["columns"], v["rows"][0])) if v["rows"] else None),
            "n": n["rows"][0][0] if n["rows"] else 0,
            "teams": [{"team": r[0], "n": r[1]} for r in teams["rows"]],
            "bands": {str(r[0]): r[1] for r in b["rows"]},
            "flagged": fl["rows"][0][0] if fl["rows"] else 0,
            "avg": (float(av["rows"][0][0]) if av["rows"]
                    and av["rows"][0][0] is not None else None),
            "columns": rec["columns"],
            "recent": rec["rows"],
            "ticks": tk["rows"]}
    except Exception:
        out["verdicts"] = None
    return out


def _badge_payload(force=False):
    global _BADGE_CACHE, _BADGE_AT
    now = time.monotonic()
    with _BADGE_LOCK:
        if not force and _BADGE_CACHE is not None and now - _BADGE_AT < 10.0:
            return _BADGE_CACHE
    payload = {"fresh": _badge_freshness(),
               "lake": {"catalog": _lake_catalog_kind()},
               "pages": _live_pages()}
    with _BADGE_LOCK:
        _BADGE_CACHE, _BADGE_AT = payload, now
    return payload


def _build_funnel_stages():
    """The overview hero's data: the three funnel stage counts as raw rows of
    the direct-Kafka tables (the same numbers the KPI row shows), plus the
    last hour of combined events so the hero can pulse when new rows land."""
    totals = _query(_STAGES_SQL)
    series = _query(_SERIES_SQL)
    row = totals["rows"][0] if totals["rows"] else (0, 0, 0)
    return {"columns": ["page", "cart", "purchase"],
            "rows": [list(row)],
            "meta": {"series_columns": series["columns"],
                     "series": series["rows"],
                     "took_ms": totals["took_ms"]}}


_STREAM_LOCK = threading.Lock()
_STREAM_CLIENTS: set = set()      # one queue.Queue per open EventSource
_STREAM_SNAPSHOT: dict = {}
_STREAM_SNAP_AT = 0.0


def _stream_snapshot():
    """Build the SSE payload at most every 2s no matter how many clients
    listen; an SR failure becomes a small error frame, never a 500 — the
    client keeps its last good numbers."""
    global _STREAM_SNAPSHOT, _STREAM_SNAP_AT
    now = time.monotonic()
    with _STREAM_LOCK:
        if now - _STREAM_SNAP_AT < 2.0:
            return _STREAM_SNAPSHOT
    try:
        totals = _query(_STAGES_SQL)
        kpis = _query(_KPI_SQL)
        series = _query(_SERIES_SQL)
        v, c, p = (totals["rows"][0] if totals["rows"] else (0, 0, 0))
        k = kpis["rows"][0] if kpis["rows"] else (0, 0, 0, 0)
        snap = {"ts": int(time.time()),
                "funnel": {"page": v, "cart": c, "purchase": p},
                "kpis": {"page_views": k[0], "wallet": k[1],
                         "wallet_rl": k[2], "funnel_windows": k[3]},
                "series": series["rows"],
                "badges": _badge_payload(),
                "page1": _latest_funnel_day()}
    except Exception as exc:
        snap = {"ts": int(time.time()), "error": str(exc).split(". ")[0][:120]}
    with _STREAM_LOCK:
        _STREAM_SNAPSHOT, _STREAM_SNAP_AT = snap, now
    return snap


def _stream_poller():
    """One query cadence for everyone: while at least one client listens,
    snapshot every 2s and fan out; when nobody listens, do nothing."""
    while True:
        time.sleep(2.0)
        with _STREAM_LOCK:
            clients = list(_STREAM_CLIENTS)
        if not clients:
            continue
        body = json.dumps(_stream_snapshot()).encode()
        for q in clients:
            try:
                q.put_nowait(body)
            except queue.Full:
                pass  # a slow tab drops the tick; the next one supersedes it


def _start_stream_poller():
    threading.Thread(target=_stream_poller, daemon=True,
                     name="demo-ui-sse-poller").start()


ENDPOINTS = {
    "health": (15, _build_health),
    "overview": (15, _build_overview),
    "ai/verdicts": (10, _build_ai_verdicts),
    "dbt/models": (30, _build_dbt_models),
    "benchmark/overview": (600, _build_benchmark_overview),
    "lake-write/state": (10, _build_lake_write_state),
    "funnel/stages": (5, _build_funnel_stages),
    "funnel/serving": (60, _build_funnel_serving),
    "funnel/cached-vs-live": (10, _build_cached_vs_live),
    "funnel/agg-vs-direct": (30, _build_agg_vs_direct),
    "funnel/distincts": (60, _build_distincts),
    "wallet/upserts": (10, _build_wallet_upserts),
    "wallet/sync-mv": (10, _build_wallet_sync_mv),
    "rewrite/rollup": (60, _build_rewrite_rollup),
    "rewrite/join": (60, _build_rewrite_join),
    "computed-columns": (15, _build_computed_columns),
    "asof": (60, _build_asof),
    "grouping-sets": (60, _build_grouping_sets),
    "unique-key": (15, _build_unique_key),
    "workload-groups": (30, _build_workload_groups),
    "demo/stream-load-rows": (10, _build_stream_load_rows),
    "demo/load-rejections": (10, _build_load_rejections),
    "demo/load-contract": (5, _build_load_contract),
    "file-load/jobs": (8, _build_file_load),
    "gin": (10, _build_gin),
    "json": (10, _build_json),
    "rbac": (10, _build_rbac),
    "window": (10, _build_window),
    "demo/duckdb-bridge": (5, _build_duckdb_bridge),
    "demo/kafka-ingestion": (10, _build_kafka_ingestion),
    "demo/delete-rows": (10, _build_delete_rows),
    "demo/delete-history": (5, _build_delete_history),
    "profile": (10, _build_profile),
    "vector/state": (10, _build_vector_state),
    "dict/state": (10, _build_dict_state),
}

FAVICON = ("data:image/svg+xml,<svg xmlns='http://www.w3.org/2000/svg' "
           "viewBox='0 0 16 16'><rect width='16' height='16' rx='3' "
           "fill='%23ef9f27'/></svg>")


# ------------------------------------------------------------ HTTP plumbing


class DemoUIHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def _send(self, code, content_type, body):
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _json(self, payload, code=200):
        self._send(code, "application/json",
                   json.dumps(payload).encode())

    def _serve_stream(self):
        """Server-sent events for the live hero: one thread per open tab,
        snapshots fanned out by the shared poller, a comment ping every 15s
        so nothing in the loopback path closes an idle stream."""
        q = queue.Queue(maxsize=8)
        with _STREAM_LOCK:
            _STREAM_CLIENTS.add(q)
        try:
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Connection", "keep-alive")
            self.end_headers()
            self.wfile.write(b"retry: 3000\n\n")
            self.wfile.flush()
            while True:
                try:
                    body = q.get(timeout=15)
                except queue.Empty:
                    body = b": ping"
                self.wfile.write(b"data: " + body + b"\n\n")
                self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass  # the tab closed; the poller simply forgets this queue
        finally:
            with _STREAM_LOCK:
                _STREAM_CLIENTS.discard(q)

    def do_GET(self):  # noqa: N802 — BaseHTTPRequestHandler API
        path = self.path.split("?", 1)[0]
        if path == "/":
            self._send(200, "text/html; charset=utf-8",
                       HTML_PATH.read_bytes())
        elif path.startswith("/api/model/") and path.endswith(".sql"):
            # a dbt model's own SQL (pre-compilation) or a setup asset's
            # rendered SQL for the lineage modal. Allowlist: flat files
            # from dbt_starrocks/models and sql/starrocks plus the named
            # template renders — strict charset, no traversal.
            name = path[len("/api/model/"):].rsplit(".", 1)[0]
            served = _model_sql(name) if name.replace("_", "").isalnum() else None
            if served:
                body = json.dumps({"sql": served[0], "file": served[1]}).encode()
                self._send(200, "application/json", body)
            else:
                self._send(404, "application/json", b'{"error": "no such dbt model"}')
        elif path == "/favicon.ico":
            # the HTML's <link> is a data URI; direct favicon fetchers
            # (bookmark bars, sidebars) hit this path instead — serve the
            # REAL StarRocks mark (the same 64px asset the 3D page stamps
            # on its nodes) so they don't render a blank square
            self._send(200, "image/png", base64.b64decode(FAVICON_PNG_B64))
        elif path == "/js/highlight.min.js":
            # vendored highlight.js — colors the Example SQL blocks
            return self._send(200, "application/javascript",
                              (JS_DIR / "highlight.min.js").read_bytes())
        elif path == "/js/three.module.js":
            # the same vendored three.js module build the 3D reverse-ETL page
            # uses — the overview hero's particle funnel, offline-capable like
            # every other vendored asset here
            return self._send(200, "application/javascript",
                              (JS_DIR / "three.module.js").read_bytes())
        elif path == "/js/echarts.min.js":
            self._send(200, "application/javascript",
                       (JS_DIR / "echarts.min.js").read_bytes())
        elif path == "/js/europe_demo.json":
            # vendored Europe GeoJSON (35 trimmed Natural Earth features) —
            # the asof page's choropleth geometry, offline-capable like the
            # rest of the page's vendored assets
            return self._send(200, "application/json",
                              (JS_DIR / "europe_demo.json").read_bytes())
        elif path == "/favicon.ico":
            self._send(200, "image/svg+xml", FAVICON.encode())
        elif path == "/api/stream":
            return self._serve_stream()
        elif path.startswith("/api/"):
            name = path[len("/api/"):]
            entry = ENDPOINTS.get(name)
            if not entry:
                self._json({"error": f"no such endpoint: {name}"})
                return
            ttl, build = entry
            force = "force" in urllib.parse.parse_qs(
                urllib.parse.urlparse(self.path).query)
            self._json(_cached(f"GET {name}", ttl,
                               lambda: _payload(build), force=force))
        else:
            self._send(404, "text/plain", b"not found")

    def do_POST(self):  # noqa: N802
        path = self.path.split("?", 1)[0]
        if not path.startswith("/api/action/"):
            self._send(404, "text/plain", b"not found")
            return
        name = path[len("/api/action/"):]
        fn = ACTIONS.get(name)
        if not fn:
            self._json({"error": f"no such action: {name}"})
            return
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length else b""
        try:
            body = json.loads(raw) if raw else {}
        except json.JSONDecodeError:
            self._json({"error": "body must be JSON"})
            return
        t0 = time.monotonic()
        try:
            payload = fn(body)
        except ValueError as exc:
            self._json({"error": str(exc)})
            return
        except Exception as exc:  # noqa: BLE001
            self._json({"error": _classify_error(exc)})
            return
        payload.setdefault("columns", [])
        payload.setdefault("rows", [])
        payload.setdefault("meta", {})
        payload["error"] = None
        payload["took_ms"] = int((time.monotonic() - t0) * 1000)
        self._json(payload)

    def log_message(self, fmt, *args):  # quieter: skip the polling traffic
        if "/api/" in (args[0] if args else ""):
            return
        super().log_message(fmt, *args)


class LoopbackHTTPServer(ThreadingHTTPServer):
    """Prefer IPv6 loopback because browsers resolve `localhost` to ::1 first
    on modern macOS — mirrors scripts/reverse_etl_demo_server.py so both UIs
    behave identically on this host. IPv4-only fallback covers kernels
    without IPv6; neither bind exposes the demo on other interfaces."""

    address_family = socket.AF_INET6

    def server_bind(self):
        try:
            self.socket.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 0)
        except OSError:
            pass  # no dual-stack on this kernel: ::1 still serves IPv6 loopback
        super().server_bind()


def main():
    import socket
    try:
        server = LoopbackHTTPServer(("::1", PORT_SERVE), DemoUIHandler)
    except OSError:
        server = ThreadingHTTPServer(("127.0.0.1", PORT_SERVE), DemoUIHandler)
    server.daemon_threads = True
    _start_stream_poller()
    print(f"StarRocks demo UI: http://localhost:{PORT_SERVE} "
          f"(SR {HOST}:{PORT})", flush=True)
    try:
        server.serve_forever()
    except Exception:
        import sys
        import traceback
        traceback.print_exc()
        sys.exit(1)


if __name__ == "__main__":
    main()
