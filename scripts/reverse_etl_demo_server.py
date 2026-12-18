"""Helper for the reverse-ETL animation (docs/poc/reverse_etl_data_flow.html) and the
Jobotron producer panel (docs/poc/jobotron_data_flow.html): serves both pages and
lets their buttons launch the Dagster runs behind each step, plus read-only checks
(Kafka Connect and RisingWave, Postgres, the Jobotron topic and mirror, Apicurio
schemas). Standard library plus psycopg2, requests and confluent-kafka. Binds to
localhost only.

  POST /api/launch          {"sync": "avro|cdf|orders|delta", "action": "change|sync|reset|setup", "change": ...}
                            {"sync": "jobotron", "action": "setup|publish|consume", "market": "cy|gr|ro", "dry_run": bool}
  GET  /api/run/<run_id>    status and duration of a launched run
  GET  /api/run/<run_id>?telemetry=1&cursor=...   cursor-based batch/delivery events
  GET  /api/counts/<sync>    current source/target row counts for the table labels
  GET  /api/yaml/<sync>      exact defs.yaml for the selected sync
  GET  /api/check/<sync>/delivery/<target>   independent target delivery evidence
  GET  /api/check/<sync>/readers | postgres | starrocks   (CDF syncs; StarRocks MV demo = delta only)
  GET  /api/check/<sync>/federation   StarRocks reading the sources in place
  GET  /api/check/<sync>/flight       Arrow Flight SQL vs MySQL benchmark
  GET  /api/check/<sync>/duckdb       DuckDB over Flight, zero-copy Arrow
  GET  /api/check/jobotron/topics|postgres?market=<m>   (the instance's topic / mirror)
  GET  /api/schema/<sync>

Needs the stack up (Dagster on DAGSTER_URL). The Postgres check reads POSTGRES_USER and POSTGRES_PASSWORD
from the environment (a devbox shell sets them) and never returns them; the Jobotron
topic check needs the KAFKA_OUTPUT_* credentials from .env (the bin script sources it).

(The Jobotron demo was rebuilt on 2026-10-26 around the team's real contract — three
per-market instances, JSON envelopes, a per-run dry-run switch in the launch config; see
docs/poc/JOBOTRON_CONTRACT_PARITY.md and REVERSE_ETL_JOBOTRON.md §12-§13. The previous
animation page, with its demo tables and change ops, was retired with the routing layer
it demonstrated; this panel drives the new instances directly.)
"""

import ast
import concurrent.futures
import json
from datetime import datetime
import os
import re
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace

import psycopg2
import requests

DAGSTER_URL = os.environ.get("DAGSTER_URL", "http://localhost:3000")
CONNECT_URL = os.environ.get("KAFKA_CONNECT_URL_HOST", "http://localhost:8083")
PORT = int(os.environ.get("PORT", "4002"))
PAGE = Path(__file__).resolve().parent.parent / "docs" / "poc" / "reverse_etl_data_flow.html"
JOBOTRON_PAGE = PAGE.parent / "jobotron_data_flow.html"
PAGE_3D = PAGE.parent / "reverse_etl_3d.html"
SYNCS = ("avro", "cdf", "orders", "delta", "company")
CHANGES = ("insert", "update", "delete", "add_column", "rename_column", "drop_column", "bulk_1m")

# The demo session's Databricks spend, accumulated here (server-side, once per
# finished run) so it survives page reloads -- the page's own total died with
# every hard refresh and the number went backwards mid-demo. A reset launch
# zeroes it: a new demo session starts a new total.
SESSION_COST = {"warehouse": 0.0, "cluster": 0.0}
_COSTED_RUNS: set[str] = set()

# The session's operations history, newest first (capped) -- the page restores
# it on load, so the past-operations stack and the session total always cover
# the same runs. Cleared by a reset launch, with the cost total.
OPS_LOG: list[dict] = []
_RUN_LABELS: dict[str, str] = {}
# Runs launched but not yet seen terminal — the page re-attaches to them on
# load (a hard refresh mid-run must not orphan the live card), and their
# terminal status is reconciled through /api/operations so the cost still
# lands in the session total even if the page that launched them went away.
_ACTIVE_RUNS: dict[str, dict] = {}
MARKETS = ("cy", "gr", "ro")
# The publish asset is ONE partitioned fan-out instance (unverified_customers, the
# three variant-A notebooks as one defs.yaml): a market maps to its company's exact
# comCode, which is the partition key (the instance's include names companies by
# comCode, so the static partitions are the codes).
JOBOTRON_PARTITION = {"cy": "CYSTX", "gr": "GRSTX", "ro": "ROBTN"}
# action -> the instance asset's suffix ("" is the publish asset itself); "reset" is the
# instance's reset JOB, not an asset
# Suffixes of the local demo-plumbing assets per action; "publish" is special (the
# library instance's asset, handled in launch_jobotron) and "reset" is a job.
JOBOTRON_ASSETS = {"setup": "_setup", "publish": None, "consume": "_consume", "reset": None}
SCHEMA_REGISTRY = os.environ.get(
    "SCHEMA_REGISTRY_URL", "http://staging-schema-registry.kaizengaming.net/apis/ccompat/v7"
)


def _dagster_unreachable(text: str | None) -> bool:
    """True when the failure is the dead code server (the Mac slept with the stack
    up: on wake the server's heartbeat watchdog fires -- `heartbeat=True` is
    hardcoded for managed gRPC locations -- and `watch_server=False` means nothing
    respawns it, so every launch/poll fails until the services restart)."""
    t = text or ""
    return (
        "user code server" in t
        or "UserCodeUnreachable" in t
        or "Could not reach user code server" in t
    )


_DAGSTER_RESTART_LOCK = threading.Lock()
_DAGSTER_LAST_RESTART = 0.0
_DAGSTER_RESTART_COOLDOWN = 300  # seconds: one self-heal attempt per window


def _restart_dagster() -> None:
    """Self-heal: restart the dagster services and wait for the code location to
    load. Throttled so a persistently broken stack fails fast instead of
    restarting in a loop; the caller retries the original request exactly once."""
    global _DAGSTER_LAST_RESTART
    with _DAGSTER_RESTART_LOCK:
        if time.time() - _DAGSTER_LAST_RESTART < _DAGSTER_RESTART_COOLDOWN:
            return  # a restart already ran inside the cooldown; let it land
        _DAGSTER_LAST_RESTART = time.time()
    subprocess.run(
        ["docker", "restart", "dagster-webserver", "dagster-daemon"],
        check=False,
        timeout=180,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    deadline = time.time() + 90
    while time.time() < deadline:
        try:
            ws = gql("{ workspaceOrError { ... on Workspace { locationEntries { loadStatus } } } }")
            entries = (ws["workspaceOrError"].get("locationEntries")) or []
            if entries and all(entry.get("loadStatus") == "LOADED" for entry in entries):
                return
        except Exception:
            pass  # the webserver is still coming up
        time.sleep(3)


_UNREACHABLE_HINT = (
    "Dagster's code server is unreachable (this happens after the Mac sleeps with the stack up)."
    " Fix: docker compose restart dagster-webserver dagster-daemon"
)

_CODE_SERVER_PROBE = (
    "import glob, socket\n"
    "alive = 0\n"
    "for p in glob.glob('/tmp/tmp*'):\n"
    "    try:\n"
    "        s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)\n"
    "        s.settimeout(1)\n"
    "        s.connect(p)\n"
    "        s.close()\n"
    "        alive += 1\n"
    "    except OSError:\n"
    "        pass\n"
    "print(alive)\n"
)


def dagster_health() -> str:
    """The launch path's view of Dagster health, for the UI's status pill:
    'unreachable' (webserver down), 'loading' (up, location not ready), 'dead'
    (the location claims LOADED but the code server's unix socket refuses
    connections — the post-sleep state), or 'LOADED'. The socket connect probe
    is the honest check: every read API is served from the webserver's cache,
    which stays green while the code server is dead. Note this rides on gql(),
    so a ping during an unreachable window also triggers the auto-heal."""
    try:
        ws = gql("{ workspaceOrError { ... on Workspace { locationEntries { loadStatus } } } }")
        entries = (ws["workspaceOrError"].get("locationEntries")) or []
        if not entries or any(entry.get("loadStatus") != "LOADED" for entry in entries):
            return "loading"
    except Exception:
        return "unreachable"
    try:
        probe = subprocess.run(
            ["docker", "exec", "dagster-webserver", "python", "-c", _CODE_SERVER_PROBE],
            capture_output=True,
            text=True,
            timeout=15,
        )
        return "LOADED" if probe.stdout.strip() == "1" else "dead"
    except Exception:
        return "unknown"  # probe itself failed — don't cry wolf


def gql(query: str, variables: dict | None = None, _retried: bool = False) -> dict:
    req = urllib.request.Request(
        f"{DAGSTER_URL}/graphql",
        json.dumps({"query": query, "variables": variables or {}}).encode(),
        {"content-type": "application/json"},
    )
    try:
        return json.load(urllib.request.urlopen(req, timeout=60))["data"]
    except urllib.error.HTTPError as e:
        body = e.read().decode(errors="replace")
        if _dagster_unreachable(body):
            if not _retried:
                _restart_dagster()
                return gql(query, variables, _retried=True)
            raise RuntimeError(_UNREACHABLE_HINT + " (auto-restart did not recover it)") from e
        raise RuntimeError(f"Dagster GraphQL {e.code}: {body[:300]}") from e


def _sync_defs_path(sync: str) -> Path:
    if sync not in SYNCS:
        raise ValueError("unknown sync")
    return Path(__file__).resolve().parent.parent / "orchestration" / "defs" / f"reverse_etl_{sync}" / "defs.yaml"


def yaml_info(sync: str) -> dict:
    """The selected sync's exact, reviewed configuration file."""
    path = _sync_defs_path(sync)
    root = Path(__file__).resolve().parent.parent
    return {"sync": sync, "path": path.relative_to(root).as_posix(), "yaml": path.read_text()}


def _configured_targets(sync: str) -> list[str]:
    """The YAML's target selection, with the component's documented default."""
    path = _sync_defs_path(sync)
    import yaml

    document = yaml.safe_load(path.read_text()) or {}
    attributes = document.get("attributes") or {}
    selected = (attributes.get("targets") or {}).get("targets") or ["risingwave", "postgres"]
    return [name for name in selected if name in ("risingwave", "postgres", "starrocks")]


def launch(
    sync: str, action: str, change: str | None, rows: int | None = None,
    market: str | None = None, dry_run: bool | None = None, _retried: bool = False,
) -> dict:
    if sync == "jobotron":
        return launch_jobotron(action, market, dry_run, _retried=_retried)
    if sync not in SYNCS:
        raise ValueError(f"unknown sync {sync!r}")
    repo = gql("{repositoriesOrError{... on RepositoryConnection{nodes{name location{name}}}}}")[
        "repositoriesOrError"
    ]["nodes"][0]
    selector = {"repositoryLocationName": repo["location"]["name"], "repositoryName": repo["name"]}
    job_name = f"reverse_etl_{sync}_{'make_change' if action == 'change' else action}_job"
    params = {"selector": {**selector, "jobName": job_name}}
    if action == "sync":
        # the named in-process sync job (reverse_etl_defs.py): topic-first — staging
        # deleted reverse_etl_delta_topic under us (2026-12-13) and a sync-only
        # selection failed fast with no way to self-heal — and no per-step subprocess
        # re-imports, which cost more than the sync itself on this VM
        params["selector"] = {**selector, "jobName": f"reverse_etl_{sync}_sync_job"}
    elif action == "change":
        if sync == "company":
            # company's source is an existing table (source_columns unset): the component
            # defines no make_change assets or jobs for it — change the table with SQL.
            raise ValueError("company's source is an existing table: change it with SQL in Databricks (no make-change jobs)")
        if change not in CHANGES:
            raise ValueError(f"change for {sync} must be one of {CHANGES}")
        config: dict = {"change": change}
        if change == "bulk_1m":
            # Optional total row count for the bulk generator (default 1,000,000).
            try:
                config["rows"] = int(rows) if rows is not None else 1_000_000
            except (TypeError, ValueError):
                raise ValueError(f"rows must be an integer, got {rows!r}") from None
        params["runConfigData"] = {"ops": {f"reverse_etl_{sync}_make_change": {"config": config}}}
    elif action not in ("setup", "rebuild"):
        raise ValueError(f"unknown action {action!r}")
    if action == "rebuild":
        # a new demo session: the cost total and the history start over with it
        # (the rebuild IS a reset+setup in one run — same session semantics)
        SESSION_COST["warehouse"] = 0.0
        SESSION_COST["cluster"] = 0.0
        _COSTED_RUNS.clear()
        OPS_LOG.clear()
        _ACTIVE_RUNS.clear()
    result = _launch_run(params, _retried)
    if result.get("runId"):
        if action == "sync":
            label = "Sync"
        elif action == "change":
            label = f"Bulk insert ({rows:,} rows)" if change == "bulk_1m" and rows else f"Change ({change})"
        elif action == "rebuild":
            label = "Reset and set up"
        else:
            label = action.capitalize()
        _RUN_LABELS[result["runId"]] = label
        targets = _configured_targets(sync)
        result["targets"] = targets
        # `sync` and the YAML-selected targets ride along for live telemetry and
        # page adoption; no second hard-coded target list in either renderer.
        _ACTIVE_RUNS[result["runId"]] = {"label": label, "url": result.get("url") or f"{DAGSTER_URL}/runs/{result['runId']}", "sync": sync, "targets": targets}
    return result


def _assert_topic_exists(topic: str) -> None:
    """Raise a clear error unless the topic exists (the publish preflight)."""
    from confluent_kafka.admin import AdminClient

    admin = AdminClient(_kafka_inspect_conf())
    if topic not in admin.list_topics(timeout=10).topics:
        raise ValueError(f"topic {topic} does not exist -- run setup first")


def launch_jobotron(action: str, market: str | None, dry_run: bool | None, _retried: bool = False) -> dict:
    """One market's run: the market's setup/publish/consume plumbing, with the per-run mode
    switch in the run config (the checkbox; the YAML value governs when it is not sent).
    Reset is the market's job, not an asset selection. The publish asset is the vendored
    team component's ONE fan-out instance (asset key jobotron/unverified_customers, the
    market's exact comCode as the partition); setup and consume are the local demo plumbing."""
    if market not in MARKETS:
        raise ValueError(f"market must be one of {MARKETS}")
    if action not in JOBOTRON_ASSETS:
        raise ValueError(f"action must be one of {sorted(JOBOTRON_ASSETS)}")
    # An omitted mode is a DRY run, not a real publish: bool(None) is False, so a
    # bare {"action": "publish"} would otherwise publish for real while the
    # docstring promises the YAML default (true). The UI always sends the
    # checkbox; this guards every other caller.
    dry_run = True if dry_run is None else bool(dry_run)
    if action == "publish" and not dry_run:
        # Fail fast on a missing topic: the library's producer would otherwise
        # retry UNKNOWN_TOPIC_OR_PART for 120s before surfacing it. Setup creates
        # the topic; the library deliberately does not.
        _assert_topic_exists(f"jobotron_unverified_customers_{market}")
    repo = gql("{repositoriesOrError{... on RepositoryConnection{nodes{name location{name}}}}}")[
        "repositoriesOrError"
    ]["nodes"][0]
    selector = {"repositoryLocationName": repo["location"]["name"], "repositoryName": repo["name"]}
    if action == "reset":
        return _launch_run({"selector": {**selector, "jobName": f"jobotron_unverified_customers_{market}_reset_job"}}, _retried)
    if action == "publish":
        # The library instance's publish asset: ONE fan-out instance for all three
        # markets, keyed jobotron/unverified_customers; the market selects its
        # comCode partition via the dagster/partition run tag (the same tag a
        # sensor's partitioned run request carries -- context.partition_key reads
        # it). The run-config op key is the FULL op name: the prefix folds in with
        # a double underscore (jobotron__unverified_customers) — keyed by the bare
        # name, Dagster silently ignores the config.
        path = ["jobotron", "unverified_customers"]
        op_name = "__".join(path)
        params: dict = {"selector": {**selector, "jobName": "__ASSET_JOB", "assetSelection": [{"path": path}]}}
        params["runConfigData"] = {"ops": {op_name: {"config": {"dry_run": bool(dry_run)}}}}
        params["executionMetadata"] = {"tags": [{"key": "dagster/partition", "value": JOBOTRON_PARTITION[market]}]}
        return _launch_run(params, _retried)
    asset = f"jobotron_unverified_customers_{market}{JOBOTRON_ASSETS[action]}"
    params = {"selector": {**selector, "jobName": "__ASSET_JOB", "assetSelection": [{"path": [asset]}]}}
    if action != "consume":  # the mode switch exists on setup; consume reads only
        params["runConfigData"] = {"ops": {asset: {"config": {"dry_run": bool(dry_run)}}}}
    return _launch_run(params, _retried)


def _launch_run(params: dict, _retried: bool = False) -> dict:
    # Copy the nested launch metadata: retries reuse the caller's params, and
    # the launcher (not the UI) decides whether this interactive run is warm-eligible.
    params = dict(params)
    metadata = dict(params.get("executionMetadata", {}))
    tags = {tag["key"]: tag["value"] for tag in metadata.get("tags", [])}
    tags["reverse_etl/interactive"] = "true"
    metadata["tags"] = [{"key": key, "value": value} for key, value in tags.items()]
    params["executionMetadata"] = metadata
    result = gql(
        "mutation($p:ExecutionParams!){launchRun(executionParams:$p)"
        "{__typename ... on LaunchRunSuccess{run{runId}} ... on PythonError{message} "
        "... on InvalidSubsetError{message} ... on PipelineNotFoundError{message} "
        "... on RunConflict{message} ... on RunConfigValidationInvalid{errors{message}}}}",
        {"p": params},
    )["launchRun"]
    if result["__typename"] != "LaunchRunSuccess":
        # A dead code server surfaces here as InvalidSubsetError wrapping the
        # UserCodeUnreachable message (the launch needs the live gRPC server, not
        # the webserver's cached snapshot). Self-heal once, then fail loudly.
        message = result.get("message") or json.dumps(result)
        if _dagster_unreachable(message):
            if not _retried:
                _restart_dagster()
                return _launch_run(params, _retried=True)
            raise RuntimeError(_UNREACHABLE_HINT + " (auto-restart did not recover it)")
        raise RuntimeError(message)
    return {"runId": result["run"]["runId"], "url": f"{DAGSTER_URL}/runs/{result['run']['runId']}"}


def _avro_field_type(field_type) -> str:
    """Human-readable type for one Avro field: unwrap null-unions, map Debezium's
    logical timestamp markers to 'timestamp'. The Avro wire's timestamp is epoch
    microseconds declared as timestamp-micros AND io.debezium.time.MicroTimestamp
    (library 0.2.8); the old JSON path still uses ZonedTimestamp."""
    if isinstance(field_type, list):
        field_type = next(t for t in field_type if t != "null")
    if isinstance(field_type, dict):
        if field_type.get("logicalType", "") == "timestamp-micros":
            return "timestamp"
        logical = field_type.get("connect.name", "")
        if "Timestamp" in logical:
            return "timestamp"
        return str(field_type.get("type", "record"))
    return str(field_type)


def _envelope_row_columns(value_schema: dict) -> dict[str, str]:
    """The row columns the envelope's before/after carry (the named Value record)."""
    for field in value_schema.get("fields", []):
        if field.get("name") == "before":
            row = next((t for t in field["type"] if isinstance(t, dict)), None)
            if row:
                return {f["name"]: _avro_field_type(f["type"]) for f in row.get("fields", [])}
    return {}


def schema_info(sync: str) -> dict:
    """The latest registered Avro schemas for the sync's topic, reduced to what a
    demo audience needs: column names and types (+ the envelope field list)."""
    subject_base = f"reverse_etl_{sync}_topic"
    out = {}
    for role in ("key", "value"):
        resp = requests.get(f"{SCHEMA_REGISTRY}/subjects/{subject_base}-{role}/versions/latest", timeout=10)
        if resp.status_code == 404:
            out[role] = None
            continue
        resp.raise_for_status()
        info = resp.json()
        schema = json.loads(info["schema"])
        entry = {"version": info["version"], "id": info["id"]}
        if role == "key":
            entry["columns"] = {f["name"]: _avro_field_type(f["type"]) for f in schema.get("fields", [])}
        else:
            entry["columns"] = _envelope_row_columns(schema)
            entry["envelope"] = [f["name"] for f in schema.get("fields", [])]
        out[role] = entry
    return out


_CHUNK_LOG = re.compile(
    r"^Chunk (?P<index>\d+)/(?P<of>\d+): table versions? "
    r"(?P<start>\d+)(?:-(?P<end>\d+))? of (?P<current>\d+), "
    r"(?P<rows>\d+) rows?, (?P<events>\d+) events? \(total (?P<total>\d+)\)$"
)
_INITIALIZATION_LOG = re.compile(r"^Initialization verified: (?P<counts>\{.*\}), JDBC lag (?P<lag>\d+)$")
_SOURCE_READ_LOG = re.compile(
    r"^Reading table versions? (?P<start>\d+)(?:-(?P<end>\d+))? of (?P<current>\d+) \("
)
_FIRST_SNAPSHOT_LOG = re.compile(r"^First run for .* -- reading .*current snapshot \((?P<current>\d+)\) as inserts;")
_FORCED_SNAPSHOT_LOG = re.compile(r"^Forced fresh-start snapshot for .* -- reading .* at version (?P<current>\d+) as inserts; no historical CDF is replayed$")
_SEED_LOG = re.compile(r"^Ran (?P<statements>\d+) seed statement\(s\) against .+$")


def _animation_event(run_id: str, event: dict) -> dict | None:
    """Only the safe, structured evidence the two animation pages consume.

    Chunk logs are post-read/post-enqueue evidence, not broker acknowledgments.
    The explicit hook log is the run-level post-flush boundary. Raw messages stay
    out of this feed so adding cursor history does not expose arbitrary payloads.
    """
    message = event.get("message") or ""
    step = event.get("stepKey") or ""
    if not step:
        return None
    try:
        recorded_at = float(event["timestamp"]) / 1000
    except (KeyError, TypeError, ValueError):
        return None
    base = {"recorded_at": recorded_at, "step_key": step}
    if match := _SEED_LOG.fullmatch(message):
        return {
            **base,
            "id": f"{run_id}:source-seeded",
            "type": "source_seeded",
            "statements": int(match.group("statements")),
        }
    if message == "Watermark read confirmed: startup state lookup completed":
        return {**base, "id": f"{run_id}:watermark-read", "type": "watermark_read"}
    if match := (_SOURCE_READ_LOG.match(message) or _FIRST_SNAPSHOT_LOG.match(message) or _FORCED_SNAPSHOT_LOG.match(message)):
        values = match.groupdict()
        current = int(values["current"])
        start = int(values.get("start") or current)
        return {
            **base,
            "id": f"{run_id}:source-read",
            "type": "source_read",
            "version_from": start,
            "version_to": int(values.get("end") or start),
            "version_target": current,
        }
    if match := _CHUNK_LOG.fullmatch(message):
        values = {name: int(value) for name, value in match.groupdict(default="0").items()}
        index = values["index"]
        return {
            **base,
            "id": f"{run_id}:batch:{index}",
            "type": "batch",
            "batch": index,
            "batch_count": values["of"],
            "version_from": values["start"],
            "version_to": values["end"] or values["start"],
            "version_target": values["current"],
            "rows": values["rows"],
            "events": values["events"],
            "total_events": values["total"],
        }
    if message == "Kafka delivery confirmed: final producer flush completed":
        return {**base, "id": f"{run_id}:kafka-delivery", "type": "kafka_delivery"}
    if match := _INITIALIZATION_LOG.fullmatch(message):
        try:
            counts = ast.literal_eval(match.group("counts"))
            if not isinstance(counts, dict):
                return None
            target_rows = {str(name): int(count) for name, count in counts.items()}
        except (ValueError, TypeError, SyntaxError):
            return None
        return {
            **base,
            "id": f"{run_id}:initialization-verified",
            "type": "initialization_verified",
            "target_rows": target_rows,
            "jdbc_lag": int(match.group("lag")),
        }
    return None


def _animation_feed(run_id: str, after_cursor: str | None = None, adopt: bool = False) -> dict:
    """Drain Dagster's cursor pages; an adopted run skips historical motion."""
    cursor = after_cursor or None
    events = []
    while True:
        result = gql(
            "query($i:ID!,$c:String){runOrError(runId:$i){... on Run{"
            "eventConnection(afterCursor:$c,limit:200){cursor hasMore events{"
            "... on MessageEvent{message stepKey timestamp}}}}}}",
            {"i": run_id, "c": cursor},
        )["runOrError"]
        connection = (result.get("eventConnection") or {})
        if not adopt:
            events.extend(
                parsed
                for event in connection.get("events") or []
                if event and (parsed := _animation_event(run_id, event)) is not None
            )
        next_cursor = connection.get("cursor") or cursor
        if not connection.get("hasMore"):
            cursor = next_cursor
            break
        if not next_cursor or next_cursor == cursor:
            raise RuntimeError("Dagster event pagination did not advance")
        cursor = next_cursor
    return {"telemetry": events, "telemetry_cursor": cursor}


def run_status(run_id: str, telemetry_cursor: str | None = None, adopt: bool = False, telemetry: bool = False) -> dict:
    if not re.fullmatch(r"[0-9a-f-]{36}", run_id):
        raise ValueError("bad run id")
    info = gql(
        "query($i:ID!){runOrError(runId:$i){... on Run{status startTime endTime "
        "assetMaterializations{metadataEntries{label "
        "... on TextMetadataEntry{text} ... on FloatMetadataEntry{floatValue} ... on IntMetadataEntry{intValue} "
        "... on JsonMetadataEntry{jsonString}}}}}}",
        {"i": run_id},
    )["runOrError"]
    end = info["endTime"] or time.time()
    out = {"status": info["status"], "seconds": round(end - (info["startTime"] or end))}
    if telemetry:
        active = _ACTIVE_RUNS.get(run_id) or {}
        out["sync"] = active.get("sync")
        out["targets"] = active.get("targets") or []
        feed = _animation_feed(run_id, telemetry_cursor, adopt)
        if active.get("sync"):
            for event in feed["telemetry"]:
                if event["type"] != "source_seeded":
                    continue
                try:
                    event["source_rows"] = _source_row_count(_demo_sync_config(active["sync"]))
                except Exception as error:
                    event["source_rows_error"] = type(error).__name__
        out.update(feed)

    # While the run is live, hand the page its step's log lines: the sync's
    # per-chunk heartbeats ("Chunk 2/6: versions 2-2, 2 rows, 1 events (total
    # 4)") let the animation show REAL progress instead of a timed narration.
    # Only for running runs — done runs get their summary from the metadata.
    if info["status"] in ("RUNNING", "STARTED"):
        logs = gql(
            "query($i:ID!){runOrError(runId:$i){... on Run{eventConnection{events{"
            "... on MessageEvent{message stepKey}}}}}}",
            {"i": run_id},
        )["runOrError"]
        events = ((logs.get("eventConnection") or {}).get("events")) or []
        out["log_tail"] = [
            (event or {}).get("message") or ""
            for event in events
            if event and event.get("stepKey")
        ][-10:]

    # Databricks cost, from the meter metadata the assets emit. Two meters feed
    # the same keys: the demo's own (orchestration/assets/databricks_cost_meter.py,
    # the change/setup/notebook SQL) and the vendored library's
    # (core/warehouse_meter.py — the sync's CDF reads run on the SQL warehouse:
    # the version probe, the column reads and the table_changes/snapshot read,
    # change-proportional). The sync asset writes its snapshot after the hooks',
    # so its real numbers are what a run's chip shows.
    warehouse, cluster, compute = 0.0, 0.0, []
    change = None
    for mat in info.get("assetMaterializations") or []:
        for entry in mat.get("metadataEntries") or []:
            if entry["label"] == "databricks_warehouse_seconds" and entry.get("floatValue") is not None:
                warehouse += entry["floatValue"]
            elif entry["label"] == "databricks_cluster_seconds" and entry.get("floatValue") is not None:
                cluster += entry["floatValue"]
            elif entry["label"] == "databricks_compute" and entry.get("text"):
                compute.append(entry["text"])
            elif entry["label"] == "databricks_change_sql" and entry.get("jsonString"):
                try:
                    change = json.loads(entry["jsonString"])
                except ValueError:
                    pass
    out["cost"] = {
        "warehouse_seconds": round(warehouse, 2),
        "cluster_seconds": round(cluster, 2),
        "compute": compute,
    }
    out["change"] = change
    if out["status"] == "SUCCESS" and isinstance(change, dict) and not change.get("skipped"):
        sync = (_ACTIVE_RUNS.get(run_id) or {}).get("sync")
        if sync:
            try:
                out["source_rows"] = _source_row_count(_demo_sync_config(sync))
            except Exception as error:
                out["source_rows_error"] = type(error).__name__

    # the session total and the history: once per finished run (the metadata is
    # cumulative per run, so a poll-time add would double-count). The total adds
    # the ROUNDED per-run values, so the cards' costs sum exactly to it.
    if out["status"] in ("SUCCESS", "FAILURE", "CANCELED") and run_id not in _COSTED_RUNS:
        _COSTED_RUNS.add(run_id)
        _ACTIVE_RUNS.pop(run_id, None)
        SESSION_COST["warehouse"] += round(warehouse, 2)
        SESSION_COST["cluster"] += round(cluster, 2)
        OPS_LOG.insert(0, {
            "id": run_id,
            "label": _RUN_LABELS.get(run_id, "Run"),
            "status": out["status"],
            "seconds": out["seconds"],
            "cost": out["cost"],
            "change": out["change"],
            "error": out.get("error"),
            "url": f"{DAGSTER_URL}/runs/{run_id}",
        })
        del OPS_LOG[25:]
    out["session_cost"] = dict(SESSION_COST)

    # A failed run must fail LOUDLY in the animation: surface the root cause (the
    # raise-from chain's innermost exception, which otherwise only shows in the
    # Dagster UI's error viewer) as a red sub-line on the page. Best-effort — the
    # FAILURE state itself still renders if this lookup hiccups.
    if out["status"] in ("FAILURE", "CANCELED"):
        try:
            errs = gql(
                "query($i:ID!){runOrError(runId:$i){... on Run{eventConnection{events{"
                "... on ExecutionStepFailureEvent{error{causes{className message}}} "
                "... on RunFailureEvent{error{causes{className message}}}}}}}}",
                {"i": run_id},
            )["runOrError"]
            causes = [
                cause
                for event in ((errs.get("eventConnection") or {}).get("events")) or []
                if event and event.get("error")
                for cause in (event["error"].get("causes") or [])
            ]
            if causes:
                root = causes[-1]  # the innermost cause is the actionable one
                text = f"[{root.get('className')}] {root.get('message') or ''}".strip()
                out["error"] = ("…" + text[-260:]) if len(text) > 260 else text
        except Exception:
            pass
    return out


def _demo_sync_config(sync: str):
    """The real YAML composition, without building Dagster definitions."""
    path = _sync_defs_path(sync)
    import yaml

    root = Path(__file__).resolve().parent.parent
    # The supervised entrypoint executes this file by path, so sys.path starts
    # with scripts/, not the repository root that contains orchestration/.
    if str(root) not in sys.path:
        sys.path.insert(0, str(root))
    from orchestration.components.reverse_etl_cdf_demo import ReverseEtlCdfDemo

    document = yaml.safe_load(path.read_text()) or {}
    component = ReverseEtlCdfDemo.from_attributes_dict(attributes=document["attributes"])
    return component.to_config()


def _connect_get(url: str, timeout: int):
    """The health helper's container URL must become the host URL here."""
    return requests.get(url.replace("http://kafka-connect:8083", CONNECT_URL, 1), timeout=timeout)


def _source_row_count(cfg) -> int:
    from orchestration.assets import reverse_etl_connections as connections

    databricks = connections.databricks()
    response = databricks.run_sql(
        databricks.cached_token(), f"SELECT COUNT(*) FROM {cfg.source_fqn}"
    )
    return int(response["result"]["data_array"][0][0])


def _target_row_count(cfg, target: str) -> int:
    if target == "postgres":
        table = cfg.postgres_table
        conn = psycopg2.connect(
            host="localhost", port=5432, dbname="postgres", connect_timeout=5,
            user=os.environ.get("POSTGRES_USER", "postgres"),
            password=os.environ.get("POSTGRES_PASSWORD", ""),
        )
    elif target == "risingwave":
        from orchestration.assets.reverse_etl_config import risingwave_target_config

        rw_cfg = risingwave_target_config(
            cfg.targets_config(), source_fqn=cfg.source_fqn, read_engine=cfg.read_engine,
            sharing_profile=getattr(cfg, "sharing_profile", ""),
            sharing_share=getattr(cfg, "sharing_share", ""),
        )
        table = rw_cfg.risingwave_table
        conn = psycopg2.connect(
            host="localhost", port=4566, user="root", dbname="dev",
            password=os.environ.get("RISINGWAVE_PASSWORD", ""), connect_timeout=5,
        )
    elif target == "starrocks":
        import pymysql

        from orchestration.assets.reverse_etl_config import starrocks_target_config

        sr_cfg = starrocks_target_config(
            cfg.targets_config(), source_fqn=cfg.source_fqn, read_engine=cfg.read_engine
        )
        table = sr_cfg.starrocks_table
        conn = pymysql.connect(
            host=os.environ.get("STARROCKS_HOST", "127.0.0.1"),
            port=int(os.environ.get("STARROCKS_PORT", "9030")),
            user=os.environ.get("STARROCKS_USER", "root"),
            database=sr_cfg.starrocks_database,
            connect_timeout=5,
            read_timeout=10,
        )
    else:
        raise ValueError(f"unknown row-count target {target!r}")
    try:
        return int(_rows(conn, f"SELECT COUNT(*) FROM {table}")[0][0])
    finally:
        conn.close()


def _row_count_observation(target: str, source_rows: int, target_rows: int, **evidence) -> dict:
    counts_match = target_rows == source_rows
    label = {"postgres": "Postgres", "risingwave": "RisingWave", "starrocks": "StarRocks"}[target]
    return {
        "target": target,
        "state": "delivered" if counts_match else "catching_up",
        "observed_at": time.time(),
        "verification": "row_count",
        "source_rows": source_rows,
        "target_rows": target_rows,
        "detail": f"source and {label} row counts match" if counts_match else f"{label} row count does not match the Databricks source yet",
        **evidence,
    }


def check_delivery(sync: str, target: str) -> dict:
    """One target's current evidence; done requires source/target row-count equality."""
    cfg = _demo_sync_config(sync)
    if target not in ("postgres", "risingwave", "starrocks") or target not in cfg.targets:
        raise ValueError(f"target {target!r} is not configured for {sync}")
    try:
        if target == "risingwave":
            source_rows = _source_row_count(cfg)
            target_rows = _target_row_count(cfg, target)
            return _row_count_observation(target, source_rows, target_rows)

        if target == "postgres":
            from orchestration.assets import reverse_etl_connections as connections
            from orchestration.assets.reverse_etl_health import (
                _connector_problems,
                _consumer_lag_with_clients,
            )

            problems, states = _connector_problems(SimpleNamespace(get=_connect_get), cfg)
            if problems:
                return {
                    "target": target,
                    "state": "failed" if states else "unknown",
                    "observed_at": time.time(),
                    "detail": "Kafka Connect connector/task is not healthy" if states else "Kafka Connect status is unavailable",
                    "connector_states": states,
                }
            kafka = connections.kafka()
            consumer = kafka.consumer(cfg.consumer_group)
            try:
                lag = _consumer_lag_with_clients(consumer, kafka.output_admin_client(), cfg)
            finally:
                consumer.close()
            if lag != 0:
                return {
                    "target": target,
                    "state": "catching_up",
                    "observed_at": time.time(),
                    "verification": "consumer_lag",
                    "lag": lag,
                    "connector_states": states,
                    "detail": f"{lag} messages are not committed yet",
                }
            source_rows = _source_row_count(cfg)
            target_rows = _target_row_count(cfg, target)
            return _row_count_observation(
                target, source_rows, target_rows, lag=lag, connector_states=states
            )

        import pymysql

        from orchestration.assets.reverse_etl_config import starrocks_target_config
        from orchestration.assets.reverse_etl_initialized import _routine_load_caught_up
        from orchestration.assets.reverse_etl_starrocks_target import _routine_load_state

        sr_cfg = starrocks_target_config(
            cfg.targets_config(), source_fqn=cfg.source_fqn, read_engine=cfg.read_engine
        )
        conn = pymysql.connect(
            host=os.environ.get("STARROCKS_HOST", "127.0.0.1"),
            port=int(os.environ.get("STARROCKS_PORT", "9030")),
            user=os.environ.get("STARROCKS_USER", "root"),
            database=sr_cfg.starrocks_database,
            connect_timeout=5,
            read_timeout=10,
        )
        try:
            with conn.cursor() as cur:
                job = _routine_load_state(cur, sr_cfg)
            caught_up = _routine_load_caught_up(job, 1)
            source_rows = _source_row_count(cfg) if caught_up else None
            target_rows = (
                int(_rows(conn, f"SELECT COUNT(*) FROM {sr_cfg.starrocks_table}")[0][0])
                if caught_up else None
            )
        finally:
            conn.close()
        job_state = str(job.get("State") or "").upper()
        viable = job_state in ("RUNNING", "NEED_SCHEDULE")
        try:
            progress = json.loads(job.get("Progress") or "{}")
            latest = json.loads(job.get("LatestSourcePosition") or "{}")
        except ValueError:
            progress, latest = {}, {}
        evidence = {
            "job_state": job_state,
            "progress": progress,
            "latest_source_position": latest,
        }
        if caught_up:
            return _row_count_observation(target, source_rows, target_rows, **evidence)
        return {
            "target": target,
            "state": "catching_up" if viable else ("failed" if job_state else "unknown"),
            "observed_at": time.time(),
            "verification": "routine_load",
            **evidence,
            "detail": "Routine Load has not confirmed catch-up",
        }
    except Exception as error:
        return {
            "target": target,
            "state": "unknown",
            "observed_at": time.time(),
            "detail": f"target observation failed ({type(error).__name__})",
        }


def _rows(conn, sql: str) -> list[list[str]]:
    with conn.cursor() as cur:
        cur.execute(sql)
        return [[str(v) for v in row] for row in cur.fetchall()]


def row_counts(sync: str) -> dict:
    """Independent current counts for the initial table labels and later refreshes."""
    cfg = _demo_sync_config(sync)
    targets = [name for name in ("postgres", "risingwave", "starrocks") if name in cfg.targets]

    def count(name):
        try:
            rows = _source_row_count(cfg) if name == "source" else _target_row_count(cfg, name)
            return name, {"rows": rows}
        except Exception as error:
            return name, {"error": type(error).__name__}

    with concurrent.futures.ThreadPoolExecutor(max_workers=1 + len(targets)) as pool:
        results = dict(pool.map(count, ["source", *targets]))
    return {
        "observed_at": time.time(),
        "source": results.pop("source"),
        "targets": {name: results[name] for name in targets},
    }


def check_readers(sync: str) -> dict:
    table, connector = f"reverse_etl_{sync}_target", f"reverse_etl_{sync}_sink"
    out = {}
    try:
        status = requests.get(f"{CONNECT_URL}/connectors/{connector}/status", timeout=5).json()
        out["kafka_connect"] = {"connector": status["connector"]["state"], "tasks": [t["state"] for t in status.get("tasks", [])]}
    except Exception as e:
        out["kafka_connect"] = {"error": type(e).__name__}
    try:
        conn = psycopg2.connect(host="localhost", port=4566, user="root", dbname="dev", connect_timeout=5)
        out["risingwave_rows"] = _rows(conn, f"select count(*) from {table}")[0][0]
        conn.close()
    except Exception as e:
        out["risingwave_rows"] = {"error": type(e).__name__}
    return out


def _kafka_inspect_conf() -> dict[str, str]:
    """Consumer config for the Jobotron topic check: the same KAFKA_OUTPUT_* SASL
    convention the producer uses. Needs the creds in the helper's environment --
    bin/3_run_reverse_etl_demo.sh sources .env for this."""
    bootstrap = os.environ.get("KAFKA_OUTPUT_BOOTSTRAP", "")
    if not bootstrap:
        raise ValueError(
            "KAFKA_OUTPUT_BOOTSTRAP is not set -- start the helper with "
            "bin/3_run_reverse_etl_demo.sh (it sources .env)"
        )
    conf: dict[str, str] = {
        "bootstrap.servers": bootstrap,
        "group.id": "reverse-etl-demo-inspect",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": "false",
    }
    username = os.environ.get("KAFKA_OUTPUT_SASL_USERNAME", "")
    if username:
        conf.update(
            {
                "security.protocol": "SASL_SSL",
                "sasl.mechanism": os.environ.get("KAFKA_OUTPUT_SASL_MECHANISM", "SCRAM-SHA-512"),
                "sasl.username": username,
                "sasl.password": os.environ.get("KAFKA_OUTPUT_SASL_PASSWORD", ""),
            }
        )
    return conf


def check_jobotron_topics(market: str) -> dict:
    """Everything currently on the instance's topic: assigned from the earliest offset,
    consumed to exhaustion, values decoded as the JSON they are (no registry -- the
    validated contract is plain JSON). This is the panel's 'target check'."""
    if market not in MARKETS:
        raise ValueError(f"market must be one of {MARKETS}")
    topic = f"jobotron_unverified_customers_{market}"
    # Imported lazily: only this check needs confluent-kafka, and the helper
    # should still serve the CDF pages if the host venv lacks it.
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer(_kafka_inspect_conf())
    messages: list = []
    try:
        consumer.assign([TopicPartition(topic, 0)])
        # Drain fully, verified against the broker's watermarks -- a plain "break on
        # the first quiet window" loses the race on a cold consumer and reports an
        # empty topic that actually holds messages (the bug the consume asset hit).
        for _ in range(10):
            while True:
                batch = consumer.consume(num_messages=500, timeout=5.0)
                if not batch:
                    break
                for message in batch:
                    if message.error() or message.topic() != topic:
                        continue
                    try:
                        messages.append(json.loads(message.value()))
                    except Exception as e:  # noqa: BLE001 - surface decode failures per message
                        messages.append({"error": f"{type(e).__name__}: {e}"})
            lo, hi = consumer.get_watermark_offsets(TopicPartition(topic, 0), timeout=10.0, cached=False)
            if hi - lo <= len(messages):
                break
        # Keep the payload bounded no matter what a run published.
        return {"topic": topic, "count": len(messages), "messages": messages[:12]}
    finally:
        consumer.close()


def check_jobotron_postgres(market: str) -> dict:
    """Rows currently in the instance's Postgres mirror table (table = topic name; one
    row per CustomerId, the Kafka key). Same credential convention as the CDF demo's
    postgres check: POSTGRES_USER/POSTGRES_PASSWORD from the environment."""
    if market not in MARKETS:
        raise ValueError(f"market must be one of {MARKETS}")
    topic = f"jobotron_unverified_customers_{market}"
    conn = psycopg2.connect(
        host="localhost", port=5432, dbname="postgres", connect_timeout=5,
        user=os.environ.get("POSTGRES_USER", "postgres"), password=os.environ.get("POSTGRES_PASSWORD", ""),
    )
    try:
        with conn.cursor() as cur:
            cur.execute(
                f"SELECT customer_id, company_id, run_id, processed_at "
                f"FROM {topic} ORDER BY customer_id"
            )
            rows = [[str(v) for v in row] for row in cur.fetchall()]
        return {"table": topic, "count": len(rows), "rows": rows[:12]}
    finally:
        conn.close()


def check_postgres(sync: str) -> dict:
    table = f"reverse_etl_{sync}_target"
    try:
        conn = psycopg2.connect(
            host="localhost", port=5432, dbname="postgres", connect_timeout=5,
            user=os.environ.get("POSTGRES_USER", "postgres"), password=os.environ.get("POSTGRES_PASSWORD", ""),
        )
        with conn.cursor() as cur:
            cur.execute(f"select count(*) from {table}")
            count = cur.fetchall()[0][0]
            cur.execute(f"select * from {table} order by 1 desc limit 5")
            latest = [[str(v) for v in row] for row in cur.fetchall()]
            # The column set moves with the demo's schema changes (add/rename),
            # so the names come from the query itself, not a hardcoded list.
            columns = [d.name for d in cur.description]
        conn.close()
        return {"rows": count, "latest": latest, "columns": columns}
    except Exception as e:
        return {"error": type(e).__name__}


def check_starrocks(sync: str) -> dict:
    """The StarRocks serving layer on the sync's target: an async rollup
    materialized view that the planner reaches transparently — a query written
    against the base table scans the MV, and EXPLAIN shows MaterializedView: true.
    Only the delta sync wires this optional MV demo (its rollup uses that source's
    description/updated_at columns); other configured StarRocks targets use the
    generic count/delivery checks. The MV is demo-owned here rather than in the
    target asset because the setup asset drops and recreates the target table on every setup,
    which turns any MV over it inactive — this check recreates the MV when
    needed and refreshes it synchronously, so what it reports is always current.
    Needs pymysql in the helper's environment (the devbox venv has it)."""
    table = f"reverse_etl_{sync}_target"
    mv = f"mv_{sync}_target_rollup"
    if sync != "delta":
        return {"error": f"the StarRocks MV rewrite demo is only wired for sync 'delta', not '{sync}'"}
    try:
        import pymysql

        conn = pymysql.connect(
            host=os.environ.get("STARROCKS_HOST", "127.0.0.1"),
            port=int(os.environ.get("STARROCKS_PORT", "9030")),
            user=os.environ.get("STARROCKS_USER", "root"), database="reverse_etl", connect_timeout=5,
        )
        try:
            cur = conn.cursor()
            cur.execute(
                "SELECT QUERY_REWRITE_STATUS FROM information_schema.materialized_views "
                "WHERE TABLE_SCHEMA = 'reverse_etl' AND TABLE_NAME = %s", (mv,)
            )
            row = cur.fetchone()
            if not row or row[0] != "VALID":
                cur.execute(f"DROP MATERIALIZED VIEW IF EXISTS {mv}")
                # Plain SPJG rollup over the synced Primary Key table: the shape
                # transparent rewrite is eligible for (no volatile predicates).
                cur.execute(
                    f"CREATE MATERIALIZED VIEW {mv} DISTRIBUTED BY HASH(description) "
                    f"REFRESH ASYNC EVERY (INTERVAL 10 SECOND) AS "
                    f"SELECT description, COUNT(*) AS n, MAX(updated_at) AS last_change "
                    f"FROM {table} GROUP BY description"
                )
            cur.execute(f"REFRESH MATERIALIZED VIEW {mv} WITH SYNC MODE")
            cur.execute(f"SELECT COUNT(*) FROM {mv}")
            mv_count = cur.fetchone()[0]
            cur.execute(f"SELECT description, n, last_change FROM {mv} ORDER BY description LIMIT 12")
            mv_rows = [[str(v) for v in r] for r in cur.fetchall()]
            # The MV's own DDL, read back from the engine rather than echoed
            # from the constant above, so what the card shows is what exists.
            cur.execute(f"SHOW CREATE MATERIALIZED VIEW {mv}")
            mv_definition = cur.fetchone()[1]
            cur.execute(f"SELECT COUNT(*) FROM {table}")
            target_rows = cur.fetchone()[0]
            # The rewrite proof: a query naming only the base table. If the
            # planner substitutes the MV, the plan scans it instead.
            cur.execute(f"EXPLAIN SELECT description, COUNT(*) FROM {table} GROUP BY description")
            plan = "\n".join(r[0] for r in cur.fetchall())
            scanned = re.search(r"TABLE: (\S+)", plan)
            return {
                "mv": mv,
                "mv_definition": mv_definition,
                "target_rows": target_rows,
                "mv_count": mv_count,
                "mv_rows": mv_rows,
                "rewritten": "MaterializedView: true" in plan,
                "scanned": scanned.group(1) if scanned else "",
                # Echo the exact query the rewrite proof ran, so the card can
                # show both sides: what was asked vs what StarRocks scanned,
                # and the query it is answered by (the planner substitutes the
                # MV's precomputed columns for the aggregates).
                "query": f"SELECT description, COUNT(*) FROM {table} GROUP BY description",
                "rewritten_query": f"SELECT description, n FROM {mv}",
            }
        finally:
            conn.close()
    except ImportError:
        return {"error": "pymysql not available in the helper's environment"}
    except Exception as e:
        return {"error": f"{type(e).__name__}: {e}"}


# UC mints a new storage path per table only on a rebuild; between rebuilds
# the `databricks tables get` answer is stable, so it is cached briefly (the
# five CLI invocations cost ~0.7s of process startup even in parallel). A
# stale cache after a rebuild shows up as COUNT failures — bust and re-run.
_UC_CACHE_TTL_S = 30
_uc_cache: dict = {"at": 0.0, "locs": None}


def _uc_locations() -> dict:
    import time

    now = time.monotonic()
    if _uc_cache["locs"] is None or now - _uc_cache["at"] > _UC_CACHE_TTL_S:
        import uc_sources as fed

        client = fed._workspace_client()
        with concurrent.futures.ThreadPoolExecutor(len(fed.SOURCES)) as pool:
            locs = dict(zip(fed.SOURCES, pool.map(lambda fqn: fed.table_location(client, fqn), fed.SOURCES)))
        _uc_cache.update(at=now, locs=locs)
    return _uc_cache["locs"]


def check_federation(sync: str) -> dict:
    """StarRocks reads the Databricks sources in place through its databricks_uc
    catalog (UniForm's Iceberg REST over UC, vending credentials) — no
    pipeline, no compute. The counts go through databricks_uc; the HMS shim
    and the delta_federation catalog it served were retired 2026-12-12.

    Since 2026-12-13 the delta source is the PLAIN-DELTA vended-credential
    trial (the sync reads it with delta-rs over a per-run vended SAS — zero
    DBU, no storage identity), so it no longer appears in the databricks_uc
    catalog: the detail queries here run on the avro source, a UniForm
    sibling. The sync argument is accepted for check-card symmetry; the check
    reads every UC source regardless."""
    try:
        import pymysql

        import uc_sources as fed
    except ImportError as e:
        return {"error": f"imports unavailable: {e}"}

    def connect():
        return pymysql.connect(
            host=os.environ.get("STARROCKS_HOST", "127.0.0.1"),
            port=int(os.environ.get("STARROCKS_PORT", "9030")),
            user=os.environ.get("STARROCKS_USER", "root"), connect_timeout=5,
        )

    def refresh_and_count(table_name: str) -> int | None:
        """REFRESH + COUNT on one source, on its own connection — the per-source
        work runs in parallel (~0.6s wall) instead of serially (~2.8s). A table
        that fails reports None — the delta source's steady state since it left
        the catalog with its plain-Delta trial (see run())."""
        conn = connect()
        try:
            cur = conn.cursor()
            cur.execute(f"REFRESH EXTERNAL TABLE databricks_uc.sr_poc_vented_test2.{table_name}")
            cur.execute(f"SELECT COUNT(*) FROM databricks_uc.sr_poc_vented_test2.{table_name}")
            return int(cur.fetchone()[0])
        except Exception:
            return None
        finally:
            conn.close()

    def run(locations: dict, uc_location: str) -> dict:
        # Since the sources moved to the vendable schema (2026-12-11), the read
        # path is databricks_uc + vending: UC's own metadata is always fresh, so
        # there is no HMS registration to go stale and nothing to self-heal.
        # The FE refreshes external-catalog metadata in the background every
        # hive_meta_cache_refresh_interval_s, so a Delta commit younger than
        # that is not yet visible. Each source's REFRESH + COUNT runs in its
        # own connection/thread, so the button always shows current state and
        # the wall cost is one table's, not five's. A table that fails (never
        # set up, or a moved path the cache didn't see) reports None.
        names = [fqn.rpartition(".")[2] for fqn in fed.SOURCES]
        with concurrent.futures.ThreadPoolExecutor(len(names)) as pool:
            counts = dict(zip(names, pool.map(refresh_and_count, names)))
        tables: dict[str, int | None] = dict(counts)
        # The detail queries run on the avro source (a UniForm sibling): the
        # delta source left the catalog with its plain-Delta trial (see the
        # docstring), and these prove the in-place path itself -- the plan
        # scanning Delta/Iceberg storage directly, a taste of the data, and
        # the cache evidence (two back-to-back counts: after the first ADLS
        # scan the CN's block cache answers repeats).
        detail_table = "reverse_etl_avro_source"
        rows = counts[detail_table]
        conn = connect()
        try:
            cur = conn.cursor()
            table = f"databricks_uc.sr_poc_vented_test2.{detail_table}"
            # GROUP BY id, not a data column: the avro source's schema resets to
            # the original (id, value, updated_at) on every fresh rebuild — a
            # hardcoded 'description' 1064'd the card after a recovery erased
            # the historical schema evolution (2026-12-13). id is the natural
            # key and survives every evolution.
            cur.execute(f"EXPLAIN SELECT id, COUNT(*) FROM {table} GROUP BY id")
            plan = "\n".join(r[0] for r in cur.fetchall())
            cur.execute(f"SELECT * FROM {table} ORDER BY id DESC LIMIT 5")  # id: the natural key (rid retired 2026-12-12)
            latest = [[str(v) for v in row] for row in cur.fetchall()]
            # pymysql's description rows are plain tuples (name first) — unlike
            # psycopg2's attribute-carrying ones the Postgres check reads.
            columns = [d[0] for d in cur.description]
            cache_ms = []
            for _ in range(2):
                t0 = time.perf_counter()
                cur.execute(f"SELECT COUNT(*) FROM {table}")
                cur.fetchall()
                cache_ms.append(round((time.perf_counter() - t0) * 1000))
        finally:
            conn.close()
        return {
            "location": uc_location,
            "detail_source": detail_table,
            "rows": rows,
            "tables": tables,
            "plain_delta": "reverse_etl_delta_source is the plain-Delta vended-credential trial (the sync reads it with delta-rs over a per-run vended SAS) -- it does not appear in this Iceberg catalog",
            "plan_scanned": next((n for n in ("IcebergScanNode", "DeltaLakeScanNode") if n in plan), ""),
            "latest": latest,
            "columns": columns,
            "query": f"SELECT COUNT(*) FROM {table}",
            "cache_ms": cache_ms,
        }

    try:
        fed.load_env()
        detail_fqn = f"de_dev.sr_poc_vented_test2.reverse_etl_avro_source"
        result = run(_uc_locations(), _uc_locations()[detail_fqn])
        # A COUNT failure on a cache-served location means UC moved since the
        # cache was filled (a rebuild) — bust and re-run once. The delta
        # source's None is expected now (it left the catalog with its
        # plain-Delta trial) and must not trigger the bust.
        if any(
            v is None
            for k, v in result["tables"].items()
            if k != "reverse_etl_delta_source"
        ):
            _uc_cache.update(at=0.0, locs=None)
            result = run(_uc_locations(), _uc_locations()[detail_fqn])
        return result
    except Exception as e:
        return {"error": f"{type(e).__name__}: {e}"}


def check_flight(sync: str) -> dict:
    """Arrow Flight SQL vs MySQL protocol, live (SR_POC_ARROW_FLIGHT_SQL_DEMO.md).
    Runs scripts/starrocks_flight_benchmark.py --json inside the dagster-webserver
    container: the FE advertises its Flight endpoint as grpc+tcp://starrocks:8010,
    which only resolves on the compose network, and the container already has
    pymysql + pyarrow (the ADBC driver is (re)installed into its writable layer
    here, same as bin/5_starrocks_flight_benchmark.sh). ~40s: 3 streamed pulls of
    the avro sibling source (whatever it holds — the UI's bulk insert grows it)
    + 200 point lookups each way. The sync argument is accepted for check-card
    symmetry; the benchmark always reads reverse_etl_avro_source."""
    cmd = [
        "docker", "exec", "dagster-webserver", "python", "/workspace/scripts/starrocks_flight_benchmark.py", "--json",
    ]
    try:
        subprocess.run(
            ["docker", "exec", "-u", "root", "dagster-webserver",
             "python", "-m", "pip", "install", "-q", "adbc-driver-flightsql"],
            check=True, capture_output=True, timeout=120,
        )
        proc = subprocess.run(cmd, check=True, capture_output=True, text=True, timeout=300)
    except FileNotFoundError:
        return {"error": "docker CLI not available to the demo server — it shells out to docker exec"}
    except subprocess.CalledProcessError as e:
        return {"error": f"benchmark failed: {e.stderr.strip().splitlines()[-1] if e.stderr else e}"}
    except subprocess.TimeoutExpired:
        return {"error": "benchmark timed out"}
    try:
        return json.loads(proc.stdout.strip().splitlines()[-1])
    except (ValueError, IndexError):
        return {"error": f"unparseable benchmark output: {proc.stdout[:200]}"}


def check_duckdb(sync: str) -> dict:
    """DuckDB over Arrow Flight SQL, live (SR_POC_ARROW_FLIGHT_SQL_DEMO.md,
    'Querying through DuckDB'). Unlike check_flight this runs in-process: the
    demo server's host venv already has duckdb + adbc-driver-flightsql, and
    the /etc/hosts 'starrocks' entry makes the FE's advertised endpoint
    resolvable from the host. If the venv lacks a dependency, the error says
    so (uv sync / uv pip install adbc-driver-flightsql). The sync argument is
    accepted for check-card symmetry; the demo always reads
    reverse_etl_avro_source (the UniForm sibling still in the catalog)."""
    try:
        import starrocks_duckdb_demo
    except ImportError as e:
        return {"error": f"{e.name} missing in the demo server's venv — pip install adbc-driver-flightsql duckdb"}
    except SystemExit as e:
        # starrocks_duckdb_demo sys.exits at import time on a missing dependency;
        # uncaught, that kills the handler thread before any response and the
        # browser reports "Failed to fetch".
        return {"error": str(e)}
    try:
        return starrocks_duckdb_demo.report_json()
    except Exception as e:
        return {"error": f"{type(e).__name__}: {e}"}


def _share_token_expiry() -> dict:
    """The recipient profile's expirationTime as a visibility dict, for the
    helper pill and the share card — best-effort, never an error (an absent
    or unparseable profile yields {})."""
    profile = os.environ.get(
        "DATABRICKS_SHARING_PROFILE",
        str(Path.home() / ".databricks" / "shares" / "open_sharing_test.share"),
    )
    try:
        expires = json.loads(Path(profile).read_text()).get("expirationTime")
        dt = datetime.fromisoformat(expires.replace("Z", "+00:00"))
        days = (dt - datetime.now(dt.tzinfo)).days
        return {"expires_at": dt.strftime("%Y-%m-%d"), "days_left": days}
    except Exception:
        return {}


def _share_duckdb_report(load_arrow, table_uri: str, profile: str) -> dict:
    """The share check's core, split out for service-free tests: one
    load_as_arrow call over the share, then DuckDB SQL over the zero-copy
    Arrow table — no StarRocks, no warehouse, no storage identity. The
    queries follow the table's ACTUAL schema, discovered from the Arrow
    types (found live 2026-12-18: the delta source's string column is
    `description`, not `value` — a hardcoded per-sync spec broke the moment
    a source shape differed)."""
    import duckdb
    import pyarrow as pa

    t0 = time.perf_counter()
    arrow = load_arrow(table_uri)
    seconds = round(time.perf_counter() - t0, 2)
    key = next((f'"{f.name}"' for f in arrow.schema if pa.types.is_integer(f.type)), None)
    makeup = next(
        (f'"{f.name}"' for f in arrow.schema if pa.types.is_string(f.type) or pa.types.is_large_string(f.type)),
        None,
    )
    time_col = next((f'"{f.name}"' for f in arrow.schema if pa.types.is_timestamp(f.type)), None)
    ddb = duckdb.connect()
    ddb.register("share_src", arrow)
    makeup_result = None
    if makeup:
        bucket = f"COALESCE(NULLIF(TRIM({makeup}), ''), '(none)')"
        makeup_result = ddb.sql(
            f"SELECT {bucket} AS bucket, COUNT(*) AS rows FROM share_src "
            "GROUP BY 1 ORDER BY rows DESC, bucket"
        )
    if time_col:
        # deterministic UTC rendering — DuckDB str() of a timestamptz shows the
        # host's local offset, which would flip with the machine's timezone
        stats = ddb.sql(
            f"SELECT COUNT(*) AS rows, COUNT(DISTINCT {key}) AS distinct_ids, "
            f"strftime(MIN({time_col}) AT TIME ZONE 'UTC', '%Y-%m-%dT%H:%M:%SZ') AS first_updated, "
            f"strftime(MAX({time_col}) AT TIME ZONE 'UTC', '%Y-%m-%dT%H:%M:%SZ') AS last_updated "
            "FROM share_src"
        )
    else:
        stats = ddb.sql(
            f"SELECT COUNT(*) AS rows, COUNT(DISTINCT {key}) AS distinct_ids"
            + (f", COUNT(DISTINCT {makeup}) AS distinct_buckets" if makeup else "")
            + " FROM share_src"
        )
    return {
        "table": table_uri.rsplit(".", 1)[-1],
        "rows": arrow.num_rows,
        "mib": round(arrow.nbytes / 1024 / 1024, 2),
        "seconds": seconds,
        "profile": profile,
        "makeup": {"columns": makeup_result.columns, "rows": [[str(v) for v in r] for r in makeup_result.fetchall()]}
        if makeup_result
        else {"columns": [], "rows": []},
        "stats": {"columns": stats.columns, "rows": [[str(v) for v in r] for r in stats.fetchall()]},
    }


def check_share(sync: str) -> dict:
    """DuckDB analytics over the Delta Sharing share, in-process: the demo
    server's host venv already has delta-sharing + duckdb, and the recipient
    profile under ~/.databricks/shares is the only credential involved — no
    StarRocks, no warehouse, zero DBU. The card reads the SELECTED sync's
    source (queries discover the table's schema from the Arrow types) and
    reports the profile's token expiry. funnel_summary_historical is deliberately
    not probed: its typewidening table feature 400s on both sharing read
    formats — its Iceberg face serves it instead (the StarRocks/federation
    cards read it through databricks_share)."""
    try:
        from delta_sharing import load_as_arrow
    except ImportError as e:
        return {"error": f"{e.name} missing in the demo server's venv — pip install delta-sharing duckdb"}
    profile = os.environ.get(
        "DATABRICKS_SHARING_PROFILE",
        str(Path.home() / ".databricks" / "shares" / "open_sharing_test.share"),
    )
    if not Path(profile).is_file():
        return {"error": f"sharing profile not found at {profile} — download it from the recipient's activation link"}
    table_uri = f"{profile}#open_sharing_test.sr_poc_vented_test2.reverse_etl_{sync}_source"
    try:
        report = _share_duckdb_report(load_as_arrow, table_uri, profile)
        report.update(_share_token_expiry())
        return report
    except Exception as e:
        text = str(e)
        if "401" in text or "403" in text or "FORBIDDEN" in text.upper():
            return {"error": "the sharing credential was rejected (expired or rotated) — download a fresh profile from the recipient's activation link"}
        return {"error": f"{type(e).__name__}: {text.splitlines()[0][:200]}"}


class Handler(BaseHTTPRequestHandler):
    def _send(self, code: int, body: bytes, ctype: str = "application/json") -> None:
        self.send_response(code)
        self.send_header("content-type", ctype)
        self.send_header("content-length", str(len(body)))
        # The pages and checks are live demo state — never let the browser
        # serve a stale copy from heuristic cache.
        self.send_header("cache-control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _json(self, code: int, payload: dict) -> None:
        self._send(code, json.dumps(payload).encode())

    def do_GET(self):
        try:
            if self.path.split("?")[0] == "/favicon_jobotron.ico":
                icon = '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 100 100"><text y=".9em" font-size="90">🤖</text></svg>'
                return self._send(200, icon.encode(), "image/svg+xml")
            if self.path.split("?")[0] == "/favicon.ico":
                icon = '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 100 100"><text y=".9em" font-size="90">🔁</text></svg>'
                return self._send(200, icon.encode(), "image/svg+xml")
            if self.path.split("?")[0] in ("/", "/reverse_etl_data_flow.html"):
                return self._send(200, PAGE.read_bytes(), "text/html; charset=utf-8")
            if self.path.split("?")[0] in ("/jobotron", "/jobotron_data_flow.html"):
                return self._send(200, JOBOTRON_PAGE.read_bytes(), "text/html; charset=utf-8")
            if self.path.split("?")[0] in ("/3d", "/reverse_etl_3d.html"):
                return self._send(200, PAGE_3D.read_bytes(), "text/html; charset=utf-8")
            if self.path.startswith("/img/"):
                name = urllib.parse.unquote(self.path[len("/img/"):])
                if not name or "/" in name or ".." in name or name.startswith("."):
                    raise ValueError("bad path")
                f = PAGE.parent / "img" / name
                ctype = {"png": "image/png", "svg": "image/svg+xml"}.get(f.suffix.lstrip("."))
                if not ctype or not f.is_file():
                    raise ValueError("not found")
                return self._send(200, f.read_bytes(), ctype)
            if self.path.startswith("/js/"):
                name = urllib.parse.unquote(self.path[len("/js/"):])
                if not name or "/" in name or ".." in name or name.startswith("."):
                    raise ValueError("bad path")
                f = PAGE.parent / "js" / name
                ctype = {"js": "text/javascript", "mjs": "text/javascript"}.get(f.suffix.lstrip("."))
                if not ctype or not f.is_file():
                    raise ValueError("not found")
                return self._send(200, f.read_bytes(), ctype)
            if self.path == "/api/ping":
                return self._json(200, {"ok": True, "dagster": dagster_health(), **_share_token_expiry()})
            if m := re.fullmatch(r"/api/run/([^/]+)", urllib.parse.urlparse(self.path).path):
                params = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
                return self._json(200, run_status(
                    m.group(1),
                    telemetry_cursor=params.get("cursor", [None])[0],
                    adopt=params.get("adopt") == ["1"],
                    telemetry=params.get("telemetry") == ["1"],
                ))
            if self.path == "/api/operations":
                # reconcile the in-flight registry: terminal runs leave it here
                # (run_status records them into the history/cost), still-running
                # ones come back as `active` so a reloaded page can re-attach
                active = None
                for run_id in list(_ACTIVE_RUNS):
                    try:
                        st = run_status(run_id)
                    except Exception:
                        continue   # a Dagster hiccup must not break the history
                    if st["status"] in ("SUCCESS", "FAILURE", "CANCELED"):
                        _ACTIVE_RUNS.pop(run_id, None)
                    else:
                        active = {"runId": run_id, **_ACTIVE_RUNS[run_id]}
                return self._json(200, {"operations": OPS_LOG, "session_cost": dict(SESSION_COST), "active": active})
            if m := re.fullmatch(r"/api/check/jobotron/(topics|postgres)", self.path.split("?")[0]):
                market = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query).get("market", [""])[0]
                check = check_jobotron_topics if m.group(1) == "topics" else check_jobotron_postgres
                return self._json(200, check(market))
            if m := re.fullmatch(r"/api/counts/(\w+)", urllib.parse.urlparse(self.path).path):
                return self._json(200, row_counts(m.group(1)))
            if m := re.fullmatch(r"/api/yaml/(\w+)", urllib.parse.urlparse(self.path).path):
                return self._json(200, yaml_info(m.group(1)))
            if m := re.fullmatch(r"/api/check/(\w+)/delivery/(postgres|risingwave|starrocks)", urllib.parse.urlparse(self.path).path):
                return self._json(200, check_delivery(m.group(1), m.group(2)))
            if m := re.fullmatch(r"/api/check/(\w+)/(readers|postgres|starrocks|federation|flight|duckdb|share)", self.path):
                if m.group(1) not in SYNCS:
                    raise ValueError("unknown sync")
                if m.group(2) == "starrocks":
                    return self._json(200, check_starrocks(m.group(1)))
                if m.group(2) == "federation":
                    return self._json(200, check_federation(m.group(1)))
                if m.group(2) == "flight":
                    return self._json(200, check_flight(m.group(1)))
                if m.group(2) == "duckdb":
                    return self._json(200, check_duckdb(m.group(1)))
                if m.group(2) == "share":
                    return self._json(200, check_share(m.group(1)))
                return self._json(200, (check_readers if m.group(2) == "readers" else check_postgres)(m.group(1)))
            if m := re.fullmatch(r"/api/schema/(\w+)", self.path):
                if m.group(1) not in SYNCS:
                    raise ValueError("unknown sync")
                return self._json(200, schema_info(m.group(1)))
            self._json(404, {"error": "not found"})
        except Exception as e:
            self._json(400, {"error": str(e)})

    def do_POST(self):
        try:
            if self.path != "/api/launch":
                return self._json(404, {"error": "not found"})
            body = json.loads(self.rfile.read(int(self.headers.get("content-length", 0))) or b"{}")
            self._json(
                200,
                launch(
                    body.get("sync", ""), body.get("action", ""), body.get("change"), body.get("rows"),
                    market=body.get("market"), dry_run=body.get("dry_run"),
                ),
            )
        except Exception as e:
            self._json(400, {"error": str(e)})

    def log_message(self, fmt, *args):
        print(self.address_string(), fmt % args, file=sys.stderr, flush=True)


if __name__ == "__main__":
    # bin/3_run_reverse_etl_demo.sh prints the complete one-URL-per-line summary
    # before starting this supervised server; do not duplicate its demo/Dagster links.
    class LoopbackHTTPServer(ThreadingHTTPServer):
        """Prefer IPv6 loopback because browsers resolve `localhost` to ::1 first
        on modern macOS. The IPv4-only fallback below covers kernels without IPv6;
        neither bind exposes the demo's raw configuration on other interfaces."""

        address_family = socket.AF_INET6

        def server_bind(self):
            try:
                self.socket.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 0)
            except OSError:
                pass  # no dual-stack on this kernel: ::1 still serves IPv6 loopback
            super().server_bind()

    try:
        server = LoopbackHTTPServer(("::1", PORT), Handler)
    except OSError:
        server = ThreadingHTTPServer(("127.0.0.1", PORT), Handler)
    # daemon_threads: if the accept loop (main thread) dies for any reason, the
    # process must die with it instead of lingering as a zombie socket that
    # holds the port but RSTs every connection (seen 2026-12-06 mid-demo).
    server.daemon_threads = True
    try:
        server.serve_forever()
    except Exception:
        # Log why the accept loop died before exiting, so the supervisor's
        # restart is diagnosable from the log file.
        import sys
        import traceback

        traceback.print_exc()
        sys.exit(1)
