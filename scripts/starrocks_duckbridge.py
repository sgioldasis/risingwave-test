#!/usr/bin/env python3
"""The DuckDB bridge: StarRocks reads Databricks pure Delta through it.

One host-side DuckDB process that (a) is a Delta Sharing CLIENT — the
duckdb_delta_sharing community extension, the OSS client StarRocks lacks —
and (b) SERVES the same database over the PostgreSQL wire protocol via the
duckflight community extension. A StarRocks JDBC catalog (vendored pgjdbc)
points at the listener, so any SR query can join SR-hot tables with the
Databricks share live:

  SR --pgjdbc--> DuckFlight (:5433) --> DuckDB (delta-sharing ext)
     --> OpenSharing delta face --> ADLS via pre-signed URLs

Why the indirection earns its keep: SR's Databricks catalogs are Iceberg-
shaped (UC's REST door serves Iceberg metadata only), so a pure-Delta table
(columnMapping, identity columns, catalogManaged) is invisible to them —
not a permission, a protocol. SR's JDBC layer also whitelists drivers
(DuckDB's own JDBC driver loads but every query fails "not support yet").
DuckDB speaks Delta Sharing; DuckFlight makes it look like Postgres; SR
already speaks Postgres. One process, zero copies, zero DBU.

Views over delta_share_read() re-execute per query, so SR always sees the
share's LATEST version — this is federation, not a sync.

The share profile (~/.databricks/shares/<share>.share) carries the bearer
token; it is read into the process env and never logged. The generated
DuckFlight password lands in the workdir's auth.json (0600) and is pushed
into SR's duckdb_bridge catalog DDL — never echoed. See
docs/poc/starrocks_demo_ui.html ("The DuckDB bridge" page).
"""

import json
import os
import socket
import sys
import time

WORKDIR = os.path.join("/tmp", "starrocks_duckbridge")
DB_FILE = os.path.join(WORKDIR, "bridge.duckdb")
AUTH_FILE = os.path.join(WORKDIR, "auth.json")
PG_LISTEN = os.environ.get("DUCKBRIDGE_LISTEN", "127.0.0.1:5433")
SR_HOST = os.environ.get("STARROCKS_HOST", "127.0.0.1")
SR_PORT = int(os.environ.get("STARROCKS_PORT", "9030"))
SHARE_PROFILE = os.environ.get(
    "DUCKBRIDGE_SHARE_PROFILE",
    os.path.expanduser("~/.databricks/shares/open_sharing_test.share"))

# share tables -> view names: ENUMERATED, not hand-picked. The share's own
# listing (delta_share_list_all_tables) drives view creation — one view per
# READABLE table, named de_dev__<table> so the real Databricks identity
# travels with it (SR catalogs, CloudBeaver trees, lineage graphs). Tables
# with unsupported Delta features (typewidening on the state/casino/countries
# tables) fail their own CREATE only — DuckDB binds views at CREATE — and
# stay readable on their Iceberg face. New tables added to the share appear
# on the next bridge restart.
SHARE_NAME = "open_sharing_test"
SHARE_SCHEMA = "sr_poc_vented_test2"
CATALOG_NAME = "duckdb_bridge"


def log(msg):
    print(time.strftime("%H:%M:%S "), msg, flush=True)


def ensure_secret(con):
    """Env-provider delta_sharing secret from the share profile. Missing
    profile is survivable: the bridge still serves; share views error at
    query time with an honest message on the page."""
    try:
        profile = json.load(open(SHARE_PROFILE))
        os.environ["DELTA_SHARING_ENDPOINT"] = profile["endpoint"]
        os.environ["DELTA_SHARING_BEARER_TOKEN"] = profile["bearerToken"]
        con.execute("CREATE SECRET IF NOT EXISTS "
                    "(TYPE delta_sharing, PROVIDER env)")
        log(f"share profile loaded: {os.path.basename(SHARE_PROFILE)}")
    except FileNotFoundError:
        log(f"⚠️  no share profile at {SHARE_PROFILE} — share views will "
            "error at query time until it exists")
    except Exception as exc:  # malformed profile etc.
        log(f"⚠️  share profile unreadable ({str(exc)[:120]})")


def ensure_views(con):
    """One view per READABLE table in the share, enumerated from the
    share's own listing — no hand-maintained list. Plus share_inventory:
    the listing itself, queryable like any table."""
    rows = con.execute(
        f"SELECT * FROM delta_share_list_all_tables('{SHARE_NAME}')"
    ).fetchall()
    made, skipped, first_reason = [], [], None
    for name, schema in ((r[0], r[1]) for r in rows):
        view = "de_dev__" + name
        try:
            con.execute(
                f'CREATE OR REPLACE VIEW {view} AS SELECT * FROM '
                f"delta_share_read('{SHARE_NAME}','{schema}','{name}')")
            made.append(view)
        except Exception as exc:
            skipped.append(name)
            if first_reason is None:
                first_reason = str(exc).splitlines()[0][:180]
    try:
        con.execute("CREATE OR REPLACE VIEW share_inventory AS SELECT * "
                    f"FROM delta_share_list_all_tables('{SHARE_NAME}')")
        made.append("share_inventory")
    except Exception:
        pass
    log(f"{len(made)} views live ({len(skipped)} tables skipped — "
        "unsupported Delta features, e.g. typewidening; their Iceberg "
        "face still works)"
        + (": " + ", ".join(skipped[:6])
           + (f" …+{len(skipped) - 6} more" if len(skipped) > 6 else "")
           if skipped else ""))
    if first_reason:
        log(f"first skip reason: {first_reason}")
    log("(views re-execute per query — always the share's latest version)")


def ensure_account(con):
    """The DuckFlight account lives in the workdir's store; the generated
    password is shown once, so it is persisted (0600) for the SR catalog
    push. Wiping WORKDIR regenerates both."""
    if os.path.exists(AUTH_FILE):
        auth = json.load(open(AUTH_FILE))
        log(f"reusing DuckFlight account '{auth['user']}'")
        return auth
    row = con.execute("SELECT * FROM duckflight_init('sr_reader')").fetchone()
    # row shape: (user, password, role) — password is shown exactly once
    auth = {"user": row[0], "password": row[1]}
    with open(AUTH_FILE, "w") as fh:
        json.dump(auth, fh)
    os.chmod(AUTH_FILE, 0o600)
    log(f"DuckFlight account '{auth['user']}' created (password persisted "
        "to auth.json, never logged)")
    return auth


def push_sr_catalog(auth):
    """Create/update SR's duckdb_bridge catalog (best-effort, retried from
    the heartbeat loop — SR may still be booting when the bridge starts)."""
    import pymysql
    ddl = (
        'CREATE EXTERNAL CATALOG ' + CATALOG_NAME + ' PROPERTIES (\n'
        '  "type"="jdbc",\n'
        f'  "user"="{auth["user"]}",\n'
        f'  "password"="{auth["password"]}",\n'
        f'  "jdbc_uri"="jdbc:postgresql://host.docker.internal:'
        f'{PG_LISTEN.split(":")[1]}/bridge",\n'
        '  "driver_url"="file:///opt/starrocks/jdbc_drivers/'
        'postgresql-42.7.14.jar",\n'
        '  "driver_class"="org.postgresql.Driver"\n)')
    for attempt in range(5):
        try:
            conn = pymysql.connect(host=SR_HOST, port=SR_PORT, user="root",
                                   password="", autocommit=True,
                                   connect_timeout=4, read_timeout=15)
            cur = conn.cursor()
            cur.execute(f"DROP CATALOG IF EXISTS {CATALOG_NAME}")
            cur.execute(ddl)
            cur.execute("SELECT 1 FROM " + CATALOG_NAME +
                        ".public.de_dev__reverse_etl_avro_source LIMIT 1")
            cur.fetchall()
            conn.close()
            log(f"SR catalog '{CATALOG_NAME}' live "
                f"(end-to-end probe through the bridge OK)")
            return True
        except Exception as exc:
            if attempt == 4:
                log(f"⚠️  SR catalog push failed after 5 attempts: "
                    f"{str(exc)[:160]} — will retry from the heartbeat")
            else:
                time.sleep(6)
    return False


def catalog_exists():
    import pymysql
    try:
        conn = pymysql.connect(host=SR_HOST, port=SR_PORT, user="root",
                               password="", connect_timeout=3, read_timeout=8)
        cur = conn.cursor()
        cur.execute("SHOW CATALOGS")
        ok = any(CATALOG_NAME == r[0] for r in cur.fetchall())
        conn.close()
        return ok
    except Exception:
        return False


def main():
    os.makedirs(WORKDIR, exist_ok=True)
    import duckdb
    con = duckdb.connect(DB_FILE)
    for ext in ("duckflight", "duckdb_delta_sharing"):
        con.execute(f"INSTALL {ext} FROM community")
        con.execute(f"LOAD {ext}")
    ensure_secret(con)
    auth = ensure_account(con)
    # serve FIRST: the port binds in seconds (the start script's readiness
    # poll passes), share views stream in after — each costs a metadata
    # round-trip and ~10 typewidening tables fail their bind by design
    con.execute("SELECT * FROM duckflight_serve('postgres', "
                f"'{PG_LISTEN}')").fetchall()
    log(f"duckbridge ready: postgres wire on {PG_LISTEN} "
        f"(db 'bridge'; SR connects via host.docker.internal)")
    ensure_views(con)
    push_sr_catalog(auth)
    while True:
        time.sleep(120)
        if not catalog_exists():
            log("SR lost the " + CATALOG_NAME + " catalog — re-pushing")
            push_sr_catalog(auth)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        sys.exit(0)
