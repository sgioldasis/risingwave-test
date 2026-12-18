#!/usr/bin/env python3
"""Bootstrap CloudBeaver (localhost:8978) for the demo stack, idempotently.

CloudBeaver Community 26.3 seeds nothing usable from its config files on its
own (initial-data.conf only seeds teams; initial-data-sources.conf is ignored),
and the first-run wizard creates the admin interactively. This script does the
equivalent over the GraphQL API so a fresh stack needs no manual steps:

  1. If the server is still in configuration mode (fresh workspace DB), finish
     the setup the same way the wizard does: configureServer() creates the
     admin user (admin / Sr_poc_admin_2026). The admin's rights come from the
     seeded "administrators" team (see cloudbeaver/initial-data.conf, mounted
     by docker-compose.yml) — the team's subjectId must NOT be "admin", or the
     setup flow collides with itself ("User or team 'admin' already exists").
  2. Log in (the API expects the client-side password hash: MD5 uppercase hex,
     exactly what the web app sends) and create the demo connections —
     StarRocks and RisingWave always, plus the host machine's devbox Postgres
     when the repo's .env has credentials for it — unless they already exist.

Stdlib only — run with any python3. Non-fatal by design: callers warn and move
on if this fails, the UI stays manually usable either way.
"""

import hashlib
import json
import re
import sys
import time
import urllib.request

GQL_URL = "http://localhost:8978/api/gql/"
ADMIN_USER = "admin"
ADMIN_PASSWORD = "Sr_poc_admin_2026"

# driverId comes from CloudBeaver's own driverList query (the "mysql_mysql8" /
# "postgresql-jdbc" ids from the docs/older versions don't exist in 26.3).
# The host Postgres entry mirrors pgweb's old role (the devbox instance on
# localhost:5432, reached from the container via OrbStack's host alias); it is
# created opportunistically from .env credentials and skipped if they are absent.
CONNECTIONS = [
    # StarRocks over its dedicated driver (bundled-but-unlisted in CloudBeaver;
    # enabled by the jar bind-mounts in docker-compose.yml). Unlike the MySQL
    # driver it is catalog-aware: all external catalogs (databricks_uc,
    # lakekeeper_local, postgres_local, risingwave) show in
    # the tree, matching desktop DBeaver.
    {"name": "StarRocks", "driverId": "starrocks:starrocks",
     "host": "starrocks", "port": "9030",
     "credentials": {"userName": "root", "password": ""}},
    {"name": "RisingWave", "driverId": "postgresql:postgres-jdbc",
     "host": "frontend-node-0", "port": "4566", "databaseName": "dev",
     "credentials": {"userName": "root", "password": ""}},
    # Trino — no authenticator is configured, but Trino still requires a user
    # identity on every request (X-Trino-User) — without one it rejects with
    # "Basic authentication or X-Trino-Original-User or X-Trino-User must be
    # sent" (found live 2026-12-18: metadata calls without credentials failed
    # while the CLI, which auto-sends the OS user, worked). The explicit
    # userName makes the JDBC driver send X-Trino-User; the empty password
    # stays unsent. The databricks_share catalog reads the open Delta Sharing
    # share's Iceberg face (vended SAS, zero DBU); the databricks catalog
    # (UC IRC, the SP's own storage identity) lists the whole de_dev
    # metastore but data reads on managed tables fail — the SP has no RBAC on
    # UC's system-managed __unitystorage paths by design (APR-351) — so the
    # connection description steers browsing to databricks_share.
    {"name": "Trino", "driverId": "generic:trino_jdbc",
     "host": "trino", "port": "8080",
     "credentials": {"userName": "cloudbeaver", "password": ""},
     "description": ("Browse demo tables under databricks_share (working read path: "
                     "server-vended SAS, zero DBU). The databricks catalog lists the whole "
                     "de_dev metastore, but data reads on managed tables fail with "
                     "[84148225] 'Error accessing metadata file' — our SP has no RBAC on "
                     "UC's system-managed storage by design (APR-351). Tables on "
                     "customer-managed storage would read there.")},
]


SESSION_COOKIES = None


def gql(query, variables=None):
    global SESSION_COOKIES
    body = json.dumps({"query": query, "variables": variables or {}}).encode()
    headers = {"Content-Type": "application/json"}
    if SESSION_COOKIES:
        headers["Cookie"] = SESSION_COOKIES
    req = urllib.request.Request(GQL_URL, body, headers)
    resp = urllib.request.urlopen(req, timeout=30)
    set_cookie = resp.headers.get("Set-Cookie")
    if set_cookie:
        SESSION_COOKIES = set_cookie.split(";")[0]
    data = json.loads(resp.read())
    errors = data.get("errors")
    if errors:
        raise RuntimeError(errors[0].get("message", str(errors)))
    return data["data"]


def api_password(password):
    # The web app hashes the login password client-side (MD5 uppercase hex);
    # the API expects the same value, not the plain password.
    return hashlib.md5(password.encode()).hexdigest().upper()


def _read_env():
    """The repo's .env as a dict (KEY=value and KEY: "value" both appear)."""
    env = {}
    try:
        for line in open(".env"):
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            match = re.match(r"^([A-Za-z0-9_]+)[:=]\s*\"?(.*?)\"?$", line)
            if match:
                env[match.group(1)] = match.group(2)
    except OSError:
        pass
    return env


def local_postgres_connection():
    """The devbox Postgres on the host (machine-specific, like pgweb was).

    Read from the repo's .env (POSTGRES_USER/PASSWORD/DB); returns None when
    they are absent so the script just skips this connection.
    """
    env = _read_env()
    if "POSTGRES_PASSWORD" not in env:
        return None
    return {"name": "Local Postgres (host)", "driverId": "postgresql:postgres-jdbc",
            "host": "host.docker.internal", "port": env.get("POSTGRES_PORT", "5432"),
            "databaseName": env.get("POSTGRES_DB", "postgres"),
            "credentials": {"userName": env.get("POSTGRES_USER", "postgres"),
                            "password": env["POSTGRES_PASSWORD"]}}


def databricks_connection():
    """The demo's Databricks workspace through the bundled-but-unlisted OSS JDBC
    driver (enabled by the jar bind-mounts in docker-compose.yml). Auth is the
    AAD service principal's OAuth client credentials as DRIVER PROPERTIES — the
    driver's URL parser drops them (verified live 2026-12-13: only the first
    URL param after the path survives the parse), while properties reach the
    driver: AuthMech=11 + Auth_Flow=1 + the SP credentials + AzureTenantId
    selects the azure-client-secret branch. httpPath is the SQL warehouse from
    DATABRICKS_WAREHOUSE_ID; ConnCatalog opens the tree on the demo's catalog.
    Returns None when the .env lacks any of the pieces."""
    env = _read_env()
    needed = ("DBT_DATABRICKS_HOST", "DATABRICKS_HOST", "DATABRICKS_WAREHOUSE_ID",
              "DATABRICKS_AZURE_CLIENT_ID", "DATABRICKS_AZURE_CLIENT_SECRET",
              "DATABRICKS_AZURE_TENANT_ID")
    if not any(env.get(k) for k in ("DBT_DATABRICKS_HOST", "DATABRICKS_HOST")):
        return None
    if not all(env.get(k) for k in needed[2:]):
        return None
    host = (env.get("DATABRICKS_HOST") or env.get("DBT_DATABRICKS_HOST")).replace("https://", "")
    return {"name": "Databricks (warehouse)", "driverId": "databricks:databricks-oss",
            "host": host, "port": "443",
            "properties": {
                "httpPath": f"/sql/1.0/warehouses/{env['DATABRICKS_WAREHOUSE_ID']}",
                "AuthMech": "11",
                "Auth_Flow": "1",
                "OAuth2ClientId": env["DATABRICKS_AZURE_CLIENT_ID"],
                "OAuth2Secret": env["DATABRICKS_AZURE_CLIENT_SECRET"],
                "AzureTenantId": env["DATABRICKS_AZURE_TENANT_ID"],
                "ConnCatalog": env.get("DATABRICKS_CATALOG", "de_dev"),
            }}


def main():
    # Wait for the server (Java boot takes ~20-30s after container start).
    for attempt in range(45):
        try:
            data = gql("query { serverConfig { configurationMode } }")
            break
        except Exception:
            if attempt == 44:
                print("⚠️  CloudBeaver did not answer on :8978 — check docker logs cloudbeaver")
                return 1
            time.sleep(2)
    else:
        return 1

    if data["serverConfig"]["configurationMode"]:
        print("   fresh workspace: creating admin user via configureServer")
        gql("query($c: ServerConfigInput!) { configureServer(configuration: $c) }",
            {"c": {"serverName": "risingwave-test-demo",
                   "adminName": ADMIN_USER, "adminPassword": ADMIN_PASSWORD}})

    gql("query($creds: Object!) { authLogin(provider: \"local\", credentials: $creds) { userTokens { userId } } }",
        {"creds": {"user": ADMIN_USER, "password": api_password(ADMIN_PASSWORD)}})

    conns = {c["name"]: c["id"] for c in gql("query { userConnections { id name } }")["userConnections"]}
    wanted = CONNECTIONS + [c for c in [local_postgres_connection(), databricks_connection()] if c]
    for conn in wanted:
        if conn["name"] not in conns:
            gql("mutation($c: ConnectionConfig!) { createConnection(config: $c) { id name } }", {"c": conn})
            print(f"   connection created: {conn['name']}")
        else:
            print(f"   connection already present: {conn['name']}")

    # createConnection alone does not reliably persist empty-password
    # credentials (observed on 26.3.0: credentialsSaved stayed false, so the
    # UI kept prompting). Re-save via updateConnection, which does stick.
    state = {c["name"]: c for c in gql(
        "query { userConnections { id name credentialsSaved authNeeded } }")["userConnections"]}
    for conn in wanted:
        s = state.get(conn["name"])
        if not s or s["credentialsSaved"] and not s["authNeeded"]:
            continue
        cfg = {**conn, "saveCredentials": True, "connectionId": s["id"]}
        gql("mutation($c: ConnectionConfig!) { updateConnection(config: $c) { id name } }", {"c": cfg})
        print(f"   credentials saved: {conn['name']}")
    print("✅ CloudBeaver ready")
    return 0


if __name__ == "__main__":
    sys.exit(main())
