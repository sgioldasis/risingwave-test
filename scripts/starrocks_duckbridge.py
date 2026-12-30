#!/usr/bin/env python3
"""The DuckDB bridge: StarRocks reads Databricks PURE Delta through it.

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

OPT-IN (2026-12-30): the stack starts this bridge ONLY when .env sets
DATABRICKS_READ_CATALOG=databricks_share — SR reads the Iceberg-faced
lake tables natively through its own databricks_uc catalog (vended
credentials), and page 24's live join runs on that native path, so the
bridge's only cargo is the Delta Sharing wire: the pure-Delta class no
Iceberg-shaped door serves.

PURE ZERO-COPY: share views re-execute per query — SR always sees the
share's LATEST version, nothing persisted, no heartbeat re-scans (an
optional DUCKBRIDGE_MATERIALIZE allowlist can pin snapshots for
specific tables — default none, rarely wanted).

The share endpoint carries a recipient IP ACL — when the perimeter's
egress IP isn't listed, share reads die while SR's native UC path still
works. The bridge degrades honestly: it still binds and serves, the
share views error (or are absent until the listing succeeds — the
heartbeat retries it, so views self-heal when the ACL clears), and the
start script's warning names the log.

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
# table, named de_dev__<table> so the real Databricks identity travels with
# it (SR catalogs, CloudBeaver trees, lineage graphs). Tables with
# unsupported Delta features (typewidening on the state/casino/countries
# tables) fail their own CREATE only — DuckDB binds views at CREATE — and
# stay readable on their Iceberg face. New tables added to the share appear
# on the next bridge restart.
SHARE_NAME = "open_sharing_test"
SHARE_SCHEMA = "sr_poc_vented_test2"
CATALOG_NAME = "duckdb_bridge"

# the materialization allowlist — "none" (pure zero-copy, the DEFAULT:
# the bridge is opt-in share mode and the share serves everything
# per-query), "all" (every Iceberg-faced table), or a comma-separated
# table list. Page 24's join no longer needs any of it (it runs SR-
# natively through databricks_uc since 2026-12-30).
MATERIALIZE_DEFAULT = "none"
_DATABRICKS_AAD_SCOPE = "2ff814a6-3304-4ab8-85cb-cd0e6f879c1d/.default"


def materialize_set():
    raw = os.environ.get("DUCKBRIDGE_MATERIALIZE", MATERIALIZE_DEFAULT)
    raw = raw.strip().lower()
    if raw in ("", "none"):
        return set()
    if raw == "all":
        return "all"
    return {n.removeprefix("de_dev__").strip()
            for n in raw.split(",") if n.strip()}


def _uc_catalog():
    """The pyiceberg REST catalog over UC with vended credentials — the
    same recipe as the reverse-ETL library (dash-style property keys;
    the Entra token endpoint; the Databricks AAD scope)."""
    from pyiceberg.catalog import load_catalog
    return load_catalog("duckdb_bridge_uc", **{
        "type": "rest",
        "uri": f"{os.environ['DBT_DATABRICKS_HOST'].rstrip('/')}"
               "/api/2.1/unity-catalog/iceberg-rest",
        "credential": f"{os.environ['DATABRICKS_AZURE_CLIENT_ID']}:"
                      f"{os.environ['DATABRICKS_AZURE_CLIENT_SECRET']}",
        "oauth2-server-uri": f"https://login.microsoftonline.com/"
                             f"{os.environ['DATABRICKS_AZURE_TENANT_ID']}"
                             "/oauth2/v2.0/token",
        "scope": _DATABRICKS_AAD_SCOPE,
        "warehouse": "de_dev",
    })


def _materialize(con, name, arrow):
    """Arrow → a persisted bridge table (main schema — the schema the
    Postgres wire serves). A leftover share-mode VIEW with the same name
    is dropped first — CREATE OR REPLACE TABLE cannot replace a view.
    fetchall() drains results (fetchone leaves them open → 'unfinished
    result')."""
    is_view = con.execute("SELECT COUNT(*) FROM duckdb_views() "
                          "WHERE schema_name = 'main' AND view_name = ?",
                          [name]).fetchall()[0][0]
    if is_view:
        con.execute(f"DROP VIEW {name}").fetchall()
    con.register("_vend_incoming", arrow)
    con.execute(f"CREATE OR REPLACE TABLE {name} AS "
                "SELECT * FROM _vend_incoming").fetchall()
    con.unregister("_vend_incoming")


def ensure_materialized(con, names):
    """Materialize ONLY the allowlist (default: page 24's join table).
    Each table is a pyiceberg scan over UC's vended credentials — works
    while the share endpoint is blocked. A table with no Iceberg face
    fails its own entry only (logged, skipped) — like the share mode's
    typewidening skips."""
    made, skipped, first_reason = [], [], None
    cat = _uc_catalog()
    for name in sorted(names):
        try:
            arrow = cat.load_table(f"{SHARE_SCHEMA}.{name}").scan().to_arrow()
            _materialize(con, "de_dev__" + name, arrow)
            made.append("de_dev__" + name)
        except Exception as exc:
            skipped.append(name)
            if first_reason is None:
                first_reason = str(exc).splitlines()[0][:150]
    counts = ", ".join(made) if made else "(none)"
    log(f"materialized allowlist: {len(made)} snapshot table(s) [{counts}]"
        " — heartbeat-refreshed; all other tables stay zero-copy share views")
    if skipped:
        log(f"{len(skipped)} allowlisted table(s) skipped — no Iceberg face: "
            + ", ".join(skipped))
        if first_reason:
            log(f"first skip reason: {first_reason}")
    return made


def refresh_materialized(con, names):
    """Heartbeat refresh of the allowlist only — a failed scan keeps the
    previous snapshot up."""
    try:
        cat = _uc_catalog()
        for name in sorted(names):
            arrow = cat.load_table(f"{SHARE_SCHEMA}.{name}").scan().to_arrow()
            _materialize(con, "de_dev__" + name, arrow)
    except Exception as exc:
        log(f"⚠️  allowlist refresh failed (previous snapshots kept): "
            f"{str(exc)[:140]}")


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


def ensure_views(con, skip=()):
    """One view per table in the share, enumerated from the share's own
    listing — no hand-maintained list. Plus share_inventory: the listing
    itself, queryable like any table. Zero-copy: each view is a
    delta_share_read() call that re-executes per query. `skip` names views
    whose table is served by a materialized snapshot instead."""
    rows = con.execute(
        f"SELECT * FROM delta_share_list_all_tables('{SHARE_NAME}')"
    ).fetchall()
    made, skipped, first_reason = [], [], None
    for name, schema in ((r[0], r[1]) for r in rows):
        view = "de_dev__" + name
        if view in skip:
            continue
        try:
            con.execute(
                f'CREATE OR REPLACE VIEW {view} AS SELECT * FROM '
                f"delta_share_read('{SHARE_NAME}','{schema}','{name}')")
            made.append(view)
        except Exception as exc:
            skipped.append(name)
            if first_reason is None:
                first_reason = str(exc).splitlines()[0][:180]
    log(f"share mode: {len(made)} zero-copy views live "
        f"({len(skipped)} tables skipped — unsupported Delta features, "
        "e.g. typewidening; their Iceberg face still works)"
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


def push_sr_catalog(auth, probe_table=None):
    """Create/update SR's duckdb_bridge catalog (best-effort, retried from
    the heartbeat loop — SR may still be booting when the bridge starts).
    probe_table: a share view — the probe fails honestly while the share
    endpoint's IP ACL blocks the perimeter egress (the catalog itself is
    still created; SR queries error per query until the ACL changes)."""
    import pymysql
    probe_table = probe_table or "de_dev__reverse_etl_avro_source"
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
            cur.execute(f"SELECT 1 FROM {CATALOG_NAME}.public."
                        f"{probe_table} LIMIT 1")
            cur.fetchall()
            conn.close()
            log(f"SR catalog '{CATALOG_NAME}' live "
                f"(end-to-end probe through the bridge OK)")
            return True
        except Exception as exc:
            if attempt == 4:
                log(f"⚠️  SR catalog push probe failed after 5 attempts: "
                    f"{str(exc)[:160]} — the catalog is created either way; "
                    "share queries will error per query until the share "
                    "endpoint is reachable")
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
        con.execute(f"INSTALL {ext} FROM community").fetchall()
        con.execute(f"LOAD {ext}").fetchall()
    ensure_secret(con)
    # the materialization allowlist (default: page 24's join table only)
    mat = materialize_set()
    if mat == "all":
        try:
            cat = _uc_catalog()
            mat = {ident[-1] for ident in cat.list_tables(SHARE_SCHEMA)}
        except Exception as exc:
            log(f"⚠️  'all' enumeration failed ({str(exc)[:140]}) — "
                "materializing nothing this cycle")
            mat = set()
    mat_made = []
    if mat:
        try:
            mat_made = ensure_materialized(con, mat)
        except Exception as exc:
            log(f"⚠️  materialization failed ({str(exc).splitlines()[0][:140]}"
                ") — the allowlisted tables will error until the heartbeat "
                "refresh")
    views_ok = False
    try:
        ensure_views(con, skip=mat_made)
        views_ok = True
    except Exception as exc:
        # a blocked share endpoint (recipient IP ACL) must not kill the
        # bridge — it serves what it can; share views error at query time
        log(f"⚠️  share views unavailable ({str(exc).splitlines()[0][:140]}"
            ") — bridge serves without them; the heartbeat retries the "
            "listing so the views appear when the endpoint unblocks")
    auth = ensure_account(con)
    # serve FIRST: the port binds in seconds (the start script's readiness
    # poll passes), the share views stream in after — each costs a metadata
    # round-trip and ~10 typewidening tables fail their bind by design
    con.execute("SELECT * FROM duckflight_serve('postgres', "
                f"'{PG_LISTEN}')").fetchall()
    log(f"duckbridge ready: postgres wire on {PG_LISTEN} "
        f"(db 'bridge'; SR connects via host.docker.internal)")
    push_sr_catalog(auth)
    while True:
        time.sleep(120)
        if not views_ok:
            # the share endpoint was unreachable at startup (IP ACL) —
            # retry the listing so the views appear when it unblocks
            try:
                ensure_views(con, skip=mat_made)
                views_ok = True
                log("share endpoint reachable again — views live")
            except Exception:
                pass
        if mat_made:
            refresh_materialized(con, mat)
        if not catalog_exists():
            log("SR lost the " + CATALOG_NAME + " catalog — re-pushing")
            push_sr_catalog(auth)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        sys.exit(0)
