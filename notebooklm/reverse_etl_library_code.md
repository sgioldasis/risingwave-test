# kaizen_dagster_reverse_etl — complete library source

The vendored reverse-ETL library (the demo's wheel, version 0.2.22), every module, in
full. Each file is preceded by its path in the package. Python 3.14, Dagster-native.


---

## __init__.py

```python
"""Batch reverse ETL for Kaizen teams: a Delta table's changes to Kafka, zero Databricks compute."""
```


---

## components/__init__.py

```python
```


---

## components/cdf_sync/__init__.py

```python
"""The sync component: Delta change capture to Kafka, zero DBUs."""
```


---

## components/cdf_sync/component.py

```python
import dataclasses
from typing import override

import dagster as dg

from .config import CdfSyncConfig
from .naming import dagster_names
from .sync import build_sync_asset


class ReverseEtlCdfSync(dg.Component, dg.Model, dg.Resolvable):
    """One Databricks Delta table's changes, read and written to Kafka as Debezium-style events.

    The reusable reverse-ETL component: it builds exactly one Dagster asset, the sync, and
    creates no infrastructure. The sync reads an existing Delta table with delta-rs (no Spark,
    no Databricks compute), keeps its watermark in the state backend the config chose
    (core/state.py: the shared Postgres table, a local DuckDB file, or a UC-named Delta table),
    and produces Debezium-style events to an existing Kafka topic in Connect JSON or Confluent
    Avro.

    The topic and the state table are the deployment's to create, both checked before anything
    runs: a missing one fails the sync with what to create (the topic wants compaction --
    cleanup.policy=compact, a Debezium-style change topic's documented default). The sync asset
    touches only the postgres, databricks, kafka and registry connections (the env contract,
    core/connections.py). Schema changes downstream -- column adds, drop/rename propagation --
    are a consuming project's concern: this component runs without them.

    `name` is a short label deriving the default asset and group names, as
    reverse_etl_<name>_<...>, and -- unless overridden -- the watermark key and topic with it.
    The watermark key (`sync_name`) is the one name a replay silently depends on: changing it
    for an existing sync restarts that sync from the beginning, which is why the sync refuses
    to do that silently (the watermark guard) and why an explicit override exists.
    """

    name: str
    catalog: str
    schema_name: str
    # The existing table. The component never creates it.
    source_table: str
    # The column that identifies a row downstream. No default: a surrogate
    # key means nothing for a real table.
    key_column: str
    # The topic to produce to. Omitted, it derives as reverse_etl_<name>_topic.
    kafka_topic: str | None = None
    # The watermark key and the Debezium envelope prefix. Omitted, it derives as
    # reverse_etl_<name>, so the whole derived name family stays consistent by
    # construction. Given, it is verbatim: pin it to keep the watermark across a
    # label rename -- the sync refuses to restart silently on a rename (the guard).
    sync_name: str | None = None
    # The watermark state (core/state.py): "delta" (the default -- a UC-named Delta
    # table, `state_table` in `state_schema`/`state_catalog`, defaulting to the source's
    # schema; resolved per environment through the UC lookup; it must exist and be
    # registered, and the failure carries the CREATE TABLE), "postgres" (`state_table`,
    # the shared table, which must exist -- the sync fails with the DDL otherwise) or
    # "duckdb" (a local file at `state_path`, created on first run, needing no postgres
    # connection). The default is delta: no Postgres dependency, and the state lives
    # under the same governance as the source.
    state_backend: str = "delta"
    state_table: str | None = None
    state_path: str | None = None
    state_schema: str | None = None
    state_catalog: str | None = None

    # "json" (default: Kafka Connect JSON with the schema embedded in every message) or "avro"
    # (Confluent wire format, schemas in the registry under <topic>-key and <topic>-value).
    encoding: str | None = None
    schema_registry_url: str | None = None

    # How the delta-rs engine authenticates against the source's storage:
    # "service_principal" (default: the env SP's client credentials) or "vended"
    # (UC vends a short-lived, table-scoped read credential per run -- no
    # storage identity presented anywhere, zero DBUs; the source must not be a
    # catalogManaged table, see CdfSyncConfig.storage_credential). The SQL
    # engine ignores this: it never touches storage.
    storage_credential: str | None = None

    # Overrides for the derived Dagster names.
    group_name: str | None = None
    sync_asset: str | None = None

    # Dagster asset-key segments prepended to every asset key this component mints
    # (the databricks job orchestration component's asset_key_prefix), so the
    # location's assets nest under it in a multi-location catalog. External names
    # (topic, watermark key) and job names are never prefixed.
    asset_key_prefix: list[str] | None = None

    # Upstream asset keys, so a team can order the sync after its own pipeline's assets.
    # These are the team's own keys: never prefixed.
    deps: list[str] | None = None

    def to_config(self) -> CdfSyncConfig:
        derived = dagster_names(self.name)
        config = CdfSyncConfig(
            sync_name=self.sync_name or f"reverse_etl_{self.name}",
            catalog=self.catalog,
            schema=self.schema_name,
            source_table=self.source_table,
            key_column=self.key_column,
            kafka_topic=self.kafka_topic or f"reverse_etl_{self.name}_topic",
            group_name=derived["group_name"],
            sync_asset=derived["sync_asset"],
            label=self.name,
            sync_name_explicit=self.sync_name is not None,
            state_backend=self.state_backend,
        )
        # The state fields go into the first replace so the config validates the
        # real backend+path combination (duckdb without a path fails here, at load).
        state_fields: dict[str, object] = {
            field: getattr(self, field)
            for field in ("state_table", "state_path", "state_schema", "state_catalog")
            if getattr(self, field) is not None
        }
        overrides: dict[str, object] = {
            field: getattr(self, field)
            for field in (
                "encoding",
                "schema_registry_url",
                "storage_credential",
                "group_name",
                "sync_asset",
                "asset_key_prefix",
            )
            if getattr(self, field) is not None
        }
        return dataclasses.replace(config, **{**state_fields, **overrides})

    @override
    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        # The sync asset, and nothing else: the component creates no infrastructure.
        # The topic must already exist (compacted -- a Debezium-style change topic's
        # documented default); a missing one fails the sync with what to create.
        team_deps = tuple(dg.AssetKey(dep) for dep in self.deps or ())
        return dg.Definitions(
            assets=[build_sync_asset(self.to_config(), deps=team_deps)]
        )
```


---

## components/cdf_sync/config.py

```python
"""One reverse-ETL sync's resolved configuration — everything the sync asset needs, and nothing demo-shaped.

`CdfSyncConfig` is the frozen value the sync component turns a `defs.yaml`
instance into, and the sync's engine, state and wire modules take nothing else.
Keyword-only, so fields can carry defaults without ordering constraints.

No imports from the other library modules, so any of them can import this one.
"""

from dataclasses import dataclass

from .naming import validate_asset_key_prefix

# The registry URL is a config field with an org-specific default: everything
# env-adjacent that is *not* a credential stays in YAML or config.
SCHEMA_REGISTRY_URL = "http://staging-schema-registry.kaizengaming.net/apis/ccompat/v7"


def avro_key_subject(kafka_topic: str) -> str:
    """The registry subject for a topic's key schema."""
    return f"{kafka_topic}-key"


def avro_value_subject(kafka_topic: str) -> str:
    """The registry subject for a topic's value schema."""
    return f"{kafka_topic}-value"


@dataclass(frozen=True, kw_only=True)
class CdfSyncConfig:
    # --- what is synced -------------------------------------------------------
    sync_name: str
    catalog: str
    schema: str
    # The existing table. The sync never creates or alters it.
    source_table: str
    # Surrogate key: identifies a row downstream. One column — see the component's Limits.
    key_column: str
    # The single topic the sync produces to and every consumer reads.
    kafka_topic: str

    # --- identity (the naming policy) ------------------------------------------
    # The YAML label every derived name comes from, and whether the watermark key was
    # pinned or derived. The watermark guard reads the latter: a label rename moves a
    # derived sync_name, a pinned one survives it.
    label: str
    sync_name_explicit: bool

    # --- the Dagster definitions built for it ----------------------------------
    group_name: str
    sync_asset: str
    # Dagster asset-key segments prepended to every asset key this component mints
    # (the databricks job orchestration component's asset_key_prefix), so a
    # location's assets nest under the location in a multi-location catalog. It
    # never touches the external names (topic, watermark key) or the job names.
    # The sync's own `deps` are team asset keys and are not prefixed.
    asset_key_prefix: tuple[str, ...] = ()

    # --- the watermark state (core/state.py) ------------------------------------
    # "delta" (default): a UC-named Delta table (`state_table` in
    # `state_schema`/`state_catalog`), resolved to storage through the same cached UC
    # lookup the source uses, so the YAML stays environment-neutral; it must exist and
    # be registered -- the failure carries the CREATE TABLE. Reads/writes are delta-rs
    # over storage: no compute, and no Postgres dependency at all.
    # "iceberg": a UC Iceberg table (`state_table` in `state_schema`/`state_catalog`)
    # reached through the Iceberg REST catalog with vended credentials — no direct
    # storage identity anywhere; the table is created once via warehouse statements the
    # failure carries (the REST catalog does not permit table creation for external
    # engines).
    # "postgres": the shared table `state_table` (keyed by sync_name), which must exist
    # -- the sync's precondition fails with the DDL when it is absent.
    # "duckdb": a local file at `state_path`, one sync per file (DuckDB allows one
    # writer), created on first run.
    # The watermark semantics are identical all four ways: append-only,
    # freshest-row-wins.
    state_backend: str = "delta"
    state_table: str = "reverse_etl_sync_state"
    state_path: str = ""
    # The delta backend's UC coordinates; empty inherits the source's schema/catalog.
    state_schema: str = ""
    state_catalog: str = ""

    # --- read engine -------------------------------------------------------------
    # How the sync reads the source's change feed:
    # "delta_rss" (default): delta-rs reads CDF from the source's storage location with
    # the SP's storage identity — zero warehouse compute, but it needs direct storage
    # access (the RBAC infra is removing; see core/delta_reader.py).
    # "databricks_sql": the same CDF rows via `table_changes()` on the SQL warehouse
    # (DATABRICKS_WAREHOUSE_ID) — no storage access at all, a few seconds of warehouse
    # time per sync. First run reads a snapshot (no time travel past the 7-day
    # retention); the idle check is a UC REST version pre-check. See
    # core/databricks_sql_reader.py for the verified primitives.
    read_engine: str = "delta_rss"

    # --- source storage credential (the delta-rs engine) --------------------------
    # How the engine authenticates against the source's storage:
    # "service_principal" (default): the env SP's client credentials
    # (core/connections.azure_storage_options) -- direct storage identity, which
    # is exactly the dependency the post-RBAC world removes (APR-351).
    # "vended": UC vends a short-lived, table-scoped read credential per run
    # (DatabricksApi.vended_read_credential) -- no storage identity is presented
    # anywhere and the run still costs zero DBUs. Requires the source NOT to be
    # a catalogManaged table: delta-rs reconstructs a version range from the
    # Delta log, and a catalogManaged table's reads must be constrained to the
    # catalog's max version, which the deltalake binding does not expose
    # (upstream delta-io/delta-rs#4549). The SQL engine ignores this field (it
    # never touches storage), so pairing it with databricks_sql is a
    # configuration error, not a silent no-op -- validated below.
    storage_credential: str = "service_principal"

    # --- message encoding ------------------------------------------------------
    # "json": Kafka Connect JSON with the schema embedded in every message (the default).
    # "avro": Confluent wire format, schemas in the registry under <topic>-key and <topic>-value.
    encoding: str = "json"
    schema_registry_url: str = SCHEMA_REGISTRY_URL

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "asset_key_prefix", validate_asset_key_prefix(self.asset_key_prefix)
        )
        if self.encoding not in ("json", "avro"):
            raise ValueError(
                f"encoding must be 'json' or 'avro', got {self.encoding!r}"
            )
        if self.state_backend not in ("postgres", "duckdb", "delta", "iceberg"):
            raise ValueError(
                f"state_backend must be 'postgres', 'duckdb' or 'delta', got {self.state_backend!r}"
            )
        if self.state_backend == "duckdb" and not self.state_path:
            raise ValueError("state_path is required for the duckdb state backend")
        if self.read_engine not in ("delta_rss", "databricks_sql"):
            raise ValueError(
                f"read_engine must be 'delta_rss' or 'databricks_sql', got {self.read_engine!r}"
            )
        if self.storage_credential not in ("service_principal", "vended"):
            raise ValueError(
                f"storage_credential must be 'service_principal' or 'vended', got {self.storage_credential!r}"
            )
        if self.storage_credential == "vended" and self.read_engine != "delta_rss":
            raise ValueError(
                "storage_credential='vended' pairs with read_engine='delta_rss' only -- the SQL engine never touches storage, so there is nothing to vend"
            )

    @property
    def key_subject(self) -> str:
        return avro_key_subject(self.kafka_topic)

    @property
    def value_subject(self) -> str:
        return avro_value_subject(self.kafka_topic)

    @property
    def source_fqn(self) -> str:
        return f"{self.catalog}.{self.schema}.{self.source_table}"

    @property
    def state_fqn(self) -> str:
        """The state table's UC name — the source's schema/catalog unless overridden."""
        return f"{self.state_catalog or self.catalog}.{self.state_schema or self.schema}.{self.state_table}"

    @property
    def envelope_schema_name(self) -> str:
        # Debezium's `<server>.<schema>.<table>` convention, which is what lets a
        # consumer recognise a Debezium event.
        return f"{self.sync_name}.{self.schema}.{self.source_table}"
```


---

## components/cdf_sync/naming.py

```python
"""The Dagster-side names a sync's `name` label mints.

The naming policy (the release design): minted names are derived, owned names
are typed. Everything `reverse_etl_<label>[_<role>]` comes from this module's
one formula, so every consumer of the sync's names derives byte-identical
values by arithmetic, not discipline. Every derived field keeps an explicit
override on the config that owns it — the override exists for migrations, and
typing a minted name is how typos mint accidental identities.
"""

from typing import cast


def dagster_names(label: str) -> dict[str, str]:
    """The Dagster object names for a sync labelled `label`, as
    reverse_etl_<label>[_<role>]: the asset group and the sync asset's name.
    The infrastructure names are never derived — they are explicit in the
    YAML."""
    base = f"reverse_etl_{label}"
    return {
        "group_name": base,
        "sync_asset": f"{base}_to_kafka",
    }


def validate_asset_key_prefix(prefix: object) -> tuple[str, ...]:
    """Normalize an asset_key_prefix to a tuple of segments, validating each.

    The Dagster-side key prefix (the databricks job orchestration component's
    `asset_key_prefix`): segments prepended to every asset key this component
    mints, so a location's assets nest under the location in a multi-location
    catalog. It never touches the external names (topic, watermark key)."""
    if prefix is None:
        return ()
    raw: list[object]
    if isinstance(prefix, str):
        raw = [prefix]
    elif isinstance(prefix, (list, tuple)):
        raw = list(cast("list[object]", prefix))
    else:
        raise TypeError(
            f"asset_key_prefix must be a string or a list of strings, got {prefix!r}"
        )
    segments: list[str] = []
    for segment in raw:
        if not isinstance(segment, str) or not segment.strip():
            raise ValueError(
                f"asset_key_prefix segments must be non-empty strings, got {segment!r}"
            )
        if "/" in segment:
            # AssetKey(["p", "a/b"]).to_user_string() is "p/a/b", which parses
            # back as three segments: a slash here would not round-trip
            # through a Dagster asset key.
            raise ValueError(
                f"asset_key_prefix segments must not contain '/', got {segment!r}"
            )
        segments.append(segment)
    return tuple(segments)
```


---

## components/cdf_sync/sync.py

```python
"""The sync asset: one Dagster asset that moves a Delta table's changes to a Kafka topic
for zero Databricks compute.

Everything here is orchestration of the library's own parts: the delta-rs engine
(core/delta_reader.py) reads, the state backends (core/state.py) hold the watermark,
the wire module (core/wire.py) envelopes, the env contract (core/connections.py)
connects. The asset declares no Dagster resources — its connections come from env-fed
functions, so the same defs.yaml deploys to staging and production with nothing for a
team to bind.

Replay safety is the contract this module is shaped around: the watermark is appended
only AFTER the final Kafka flush succeeded, so a failed run moves nothing and the next
run replays the same versions — consumers upsert by key, which makes the replay safe.
"""

import json
import os
import threading
import time
from collections.abc import Callable, Iterator
from typing import Protocol, cast

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from dagster import AssetExecutionContext, AssetKey, Field, MetadataValue, asset

from ...core import connections
from ...core import databricks_sql_reader as sql_reader
from ...core.delta_reader import (
    DeltaReadSession,
    get_current_version,
    get_earliest_available_version,
    get_schema,
    read_changes,
    set_vended_credential,
)
from ...core.state import SyncState, build_sync_state
from ...core.warehouse_meter import reset as _reset_warehouse_meter
from ...core.warehouse_meter import snapshot as _warehouse_meter_snapshot
from ...core.wire import (
    COMMIT_VERSION_COLUMN,
    DebeziumEvent,
    RowField,
    WireAvroSerializer,
    avro_payloads,
    avro_serializers,
    build_avro_message,
    build_connect_json_message,
    last_schema_json,
    summarize_ops,
    to_debezium_events,
)
from .config import CdfSyncConfig

type CdfRow = dict[str, object]
type AvroSerializers = tuple[WireAvroSerializer, WireAvroSerializer]

MESSAGE_PREVIEW_LIMIT = 50
RAW_MESSAGE_LIMIT = 3

# How many commit versions one read-and-produce chunk covers: a backlog of many
# commits streams through the driver instead of collecting every row up front. A
# single huge commit still arrives as one chunk — that is the memory ceiling, and
# it is comfortable to ~100k rows on the 512m driver.
_CDF_CHUNK_VERSIONS = int(os.environ.get("REVERSE_ETL_CDF_CHUNK_VERSIONS", "10"))

# How many rows one streamed-snapshot production batch carries: the snapshot's rows
# are ALL inserts -- each row is its own create event, so a batch boundary cannot
# split anything to_debezium_events would pair -- and the driver's memory is one
# batch, not one table. A billion-row first run is bounded by the warehouse's
# statement deadline, not Python (that deadline is the wall no client change
# removes; the bulk-baseline pattern answers it).
_SNAPSHOT_BATCH_ROWS = int(os.environ.get("REVERSE_ETL_SNAPSHOT_BATCH_ROWS", "50000"))


def _in_batches(rows: Iterator[CdfRow], size: int) -> Iterator[list[CdfRow]]:
    """A row stream as fixed-size batches (the last one whatever remains)."""
    batch: list[CdfRow] = []
    for row in rows:
        batch.append(row)
        if len(batch) >= size:
            yield batch
            batch = []
    if batch:
        yield batch


def _state_home(cfg: CdfSyncConfig) -> str:
    """Where the sync's watermark state lives, for the databricks_compute metadata text."""
    if cfg.state_backend == "delta":
        return (
            f"its UC Delta state table ({cfg.state_fqn}, read and written by delta-rs)"
        )
    if cfg.state_backend == "iceberg":
        return (
            f"its UC Iceberg state table ({cfg.state_fqn}, read and written by pyiceberg"
            " over vended credentials)"
        )
    if cfg.state_backend == "duckdb":
        return f"its local DuckDB file ({cfg.state_path})"
    return "the Postgres state table"


def _workspace_url() -> str:
    """The Databricks workspace URL the sync's control plane talks to (UC storage
    locations); the data plane never sees it — delta-rs reads ADLS directly."""
    url = os.environ.get("DATABRICKS_HOST", "") or os.environ.get(
        "DBT_DATABRICKS_HOST", ""
    )
    if not url:
        raise ValueError(
            "DATABRICKS_HOST (or DBT_DATABRICKS_HOST) is required (the workspace URL the sync's control plane reads)"
        )
    return url


def _resolve_backfill_version() -> int | None:
    """Explicit first-run override, e.g. to force starting from the exact
    version CDF was enabled at even though earlier history has already aged
    out of retention. Takes precedence over the automatic
    get_earliest_available_version()-based decision in the sync asset."""
    value = os.environ.get("REVERSE_ETL_BACKFILL_FROM_VERSION")
    return int(value) if value else None


def precheck_versions(
    state: SyncState,
    cfg: CdfSyncConfig,
    source_location: str,
    rows: list[tuple[int | None, str | None]] | None = None,
    session: DeltaReadSession | None = None,
) -> tuple[int | None, int, str | None]:
    """(watermark, source's current version, the state row's last_schema) without
    any warehouse compute: the source's version via a delta-rs log read, the
    watermark via the state backend (core/state.py).

    Powers the sync's no-op pre-check: when the source's version equals
    the watermark there is nothing to sync — a schema change is always a commit,
    so an unchanged version cannot hide one. Only the log is read for the source.
    The state used to be a Delta table next to the source (full-snapshot scans,
    plain-Delta/protocol constraints, a metered SQL write) — it moved to Postgres,
    which deleted all of that along with the sync's last warehouse touch. The
    last_schema rides along so the full path can reuse all three values instead
    of re-reading them. Raises on any problem; the caller fails open to the full
    sync. The deltalake import is module-level (in core.delta_reader):
    importing it lazily would add ~1.5s to every run's measured window."""
    current_version = get_current_version(source_location, session)
    rows = state.read(cfg.sync_name) if rows is None else rows
    if not rows:
        return None, current_version, None
    version, last_schema = rows[
        0
    ]  # freshest row wins (ORDER BY last_commit_version DESC)
    return version, current_version, last_schema


def _read_state(
    state: SyncState,
    cfg: CdfSyncConfig,
    rows: list[tuple[int | None, str | None]] | None = None,
) -> tuple[int | None, str | None]:
    """(watermark, last_schema) for this sync's state row. last_schema is the JSON
    list of source column names recorded at the previous sync — the evidence the
    drop-propagation pass needs (a column in last_schema but absent from the
    current read is a drop, not a partial read). The caller's startup rows are
    reusable because no state write occurs until after the final Kafka flush."""
    rows = state.read(cfg.sync_name) if rows is None else rows
    if not rows:
        return None, None
    version, last_schema = rows[0]
    return version, last_schema


def _write_state(
    state: SyncState, cfg: CdfSyncConfig, version: int, last_schema: str
) -> None:
    # Append-only: read takes the freshest row for the sync_name, so history accumulates
    # harmlessly and the write is a cheap single-statement insert. The source and label ride
    # along as the watermark guard's stable anchor (core/state.py): both sync_name and label
    # move on a rename, the source table does not.
    state.write(
        cfg.sync_name, version, last_schema, source_fqn=cfg.source_fqn, label=cfg.label
    )


def _require_topic(kafka: connections.KafkaClients, topic: str) -> None:
    """The topic is the team's to create (D5): the core checks it and fails fast if it is
    absent. It never creates one — the component's topic asset runs before the sync."""
    topics = cast(
        "dict[str, object]", kafka.admin_client().list_topics(timeout=15).topics
    )
    if topic not in topics:
        raise RuntimeError(
            f"Kafka topic {topic!r} does not exist -- create it before running the sync"
        )


def check_watermark_identity(
    state: SyncState,
    cfg: CdfSyncConfig,
    log: object,
    rows: list[tuple[int | None, str | None]] | None = None,
) -> None:
    """The watermark guard (the release design): a derived sync_name that lost its watermark must
    not silently restart the sync from the source's current version. When read() comes back
    empty, the run looks up rows for the same source_fqn:

    - this sync_name derived, prior rows also derived-named -> the rename error (a label was
      renamed, or an override typo minted a new identity);
    - this sync_name derived, prior rows explicitly named -> the collision error (a deliberate
      sync already watermarks this source);
    - this sync_name explicitly pinned -> warn and proceed (a deliberate identity: a pinned
      rename, or a legitimate second sync on one table);
    - no prior rows -> genuinely fresh, proceed.

    Legacy rows (NULL source_fqn) match nothing and are repopulated by the next write."""
    rows = state.read(cfg.sync_name) if rows is None else rows
    if rows:
        return  # this key has a watermark — genuinely continuing
    others = state.rows_for_source(cfg.source_fqn)
    if not others:
        return  # genuinely fresh
    described = ", ".join(
        f"sync_name='{name}' (label {label})" for name, label in others
    )
    if cfg.sync_name_explicit:
        log.warning(  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType] -- the caller passes a Dagster logger
            f"Watermark(s) exist for {cfg.source_fqn} under {described} — this sync's sync_name='{cfg.sync_name}' is explicitly pinned, so it starts fresh."
        )
        return
    # A stored row is derived-named when it matches the derivation formula over its own label:
    # that reproduces at read time whether the write's sync_name was minted or pinned.
    renamed = [
        (name, label)
        for name, label in others
        if label is not None and name == f"reverse_etl_{label}"
    ]
    if renamed:
        name, label = renamed[0]
        raise RuntimeError(
            f"A watermark exists for {cfg.source_fqn} under sync_name='{name}' (label '{label}'), but this instance derives sync_name='{cfg.sync_name}' — the label was renamed. Pin sync_name in the YAML to keep the watermark, or delete the old rows to start fresh."
        )
    name, label = others[0]
    raise RuntimeError(
        f"A deliberate sync (sync_name='{name}', label '{label}') already watermarks {cfg.source_fqn}, but this instance derives sync_name='{cfg.sync_name}' — this derived name collides with a deliberate sync; set sync_name explicitly."
    )


def _version_chunks(start: int, end: int, size: int) -> list[tuple[int, int]]:
    """Inclusive version sub-ranges covering [start, end], `size` versions each.

    The sync reads and produces one chunk at a time so a backlog of many commits
    streams through the driver instead of collecting every row up front. A single
    huge commit still arrives as one chunk — that is the memory ceiling, and it
    is comfortable to ~100k rows on the 512m driver."""
    if end < start:
        return []
    return [
        (version, min(version + size - 1, end))
        for version in range(start, end + 1, size)
    ]


def _schema_changed(last_schema: str | None, current: list[RowField]) -> bool:
    """Whether the schema changed within the unsynced window: the recorded schema's
    column names differ from the current ones — an add, a drop, or a rename. Any of
    them poisons the SQL engine's range read: Delta's CDF refuses a span whose start
    and end schemas are incompatible on a column-mapped table (a rename — found live
    2026-12-12: add + insert + rename in one window errored the sync with
    'incompatible data schema at version N'), and where it does read, it projects with
    the window's START schema, silently dropping the new column's values. The rescue
    re-snapshots instead (see the read dispatch)."""
    if last_schema is None:
        return False
    before = {
        str(column.get("name"))
        for column in cast("list[dict[str, object]]", json.loads(last_schema))
    }
    after = {name for name, _connect_type, _nullable in current}
    return before != after


def _split_at_schema_changes(
    chunks: list[tuple[int, int]], schema_at: Callable[[int], list[RowField]]
) -> list[tuple[int, int]]:
    """Split every chunk whose columns differ between its first and last version, so each chunk has one schema.

    A chunk spanning versions is read and enveloped with the schema of its top version: a row written before a
    rename in the same chunk would be produced under the new name with its value dropped. `schema_at(version)` is
    the table's columns at that version; a chunk is bisected until both ends agree, which costs two schema reads per
    multi-version chunk and a few more only where a schema really changed. Single-version chunks need no check."""
    split: list[tuple[int, int]] = []

    def visit(first: int, last: int) -> None:
        if first == last or schema_at(first) == schema_at(last):
            split.append((first, last))
            return
        middle = (first + last) // 2
        visit(first, middle)
        visit(middle + 1, last)

    for first, last in chunks:
        visit(first, last)
    return split


def _next_watermark(rows: list[CdfRow], current_version: int | None) -> int | None:
    """Highest `_commit_version` observed this run, or current_version if no rows.

    The Statement Execution API's JSON response returns every column value as
    a string regardless of its SQL type (confirmed directly against this
    workspace's responses) -- cast explicitly rather than relying on `max()`
    over strings, which would sort lexicographically instead of numerically.
    (The delta-rs reader returns ints; the cast discipline costs nothing and
    documents why max() must never run over raw values.)"""
    versions = [
        int(cast("int", row[COMMIT_VERSION_COLUMN]))
        for row in rows
        if row.get(COMMIT_VERSION_COLUMN) is not None
    ]
    if not versions:
        return current_version
    return max(versions)


class SyncHooks(Protocol):
    """The sync's extension points, called by the sync asset at two fixed points. A
    deployment whose downstream needs care the core does not provide (e.g. adding a
    column to a downstream table before the first message that uses it) passes hooks;
    a sync run without hooks touches only Databricks storage, Kafka and the state
    table — that is the reusable component's behaviour.

    Ordering contract:

    - `run_start` runs once per sync invocation, after the rename guard and before any
      registry/Kafka setup — per-run telemetry resets belong here. Its return merges into the
      run's metadata on the producing path only; a run that ends idle reports `idle_metadata()`.
    - `before_produce` runs once per EVENT-BEARING chunk, after the chunk's schema is resolved and
      before any of its messages are produced — a downstream column must exist before the first
      message that uses it.
    - `after_delivery` runs once, after the final Kafka flush SUCCEEDED and before the watermark is
      written — a failing hook fails the run before the watermark moves, so the next run repeats it.
      Every hook operation must be idempotent, because that replay re-runs it.
    - Neither hook is called on a run that produces nothing; such a run reports `idle_metadata()`.

    `before_produce` and `after_delivery` return metadata to add to the run: list values are merged
    across chunks (extended, order kept, duplicates dropped), any other value overwrites. Resources
    reach the hooks through the env-fed connection functions
    (core/connections.py)."""

    def run_start(self, context: object, cfg: CdfSyncConfig) -> dict[str, object]: ...

    def before_produce(
        self,
        context: object,
        cfg: CdfSyncConfig,
        row_fields: list[RowField],
    ) -> dict[str, object]: ...

    def after_delivery(
        self,
        context: object,
        cfg: CdfSyncConfig,
        schema: dict[str, object],
    ) -> dict[str, object]: ...

    def idle_metadata(self) -> dict[str, object]: ...


def _merge_hook_metadata(
    into: dict[str, object], extra: dict[str, object]
) -> dict[str, object]:
    """Merge one hook call's metadata into the run's: lists extend (dedup, order kept), the rest overwrite."""
    for key, value in extra.items():
        if isinstance(value, list):
            items = cast("list[object]", value)
            merged = cast("list[object]", into.setdefault(key, []))
            for item in items:
                if item not in merged:
                    merged.append(item)
        else:
            into[key] = value
    return into


def _message_previews(
    cfg: CdfSyncConfig,
    events: list[DebeziumEvent],
    key_columns: list[str],
    row_fields: list[RowField],
    limit: int = MESSAGE_PREVIEW_LIMIT,
) -> list[dict[str, object]]:
    """The (key, value) pairs actually sent to Kafka for the first `limit`
    events, so the run's materialization metadata can show real produced
    messages rather than just op counts. Only each message's `payload` is
    shown: the embedded schema repeats on every message and would drown it."""
    previews: list[dict[str, object]] = []
    for event in events[:limit]:
        if cfg.encoding == "avro":
            key_payload, value_payload = avro_payloads(event, key_columns, row_fields)
            previews.append({"key": key_payload, "value": value_payload})
            continue
        key, value = build_connect_json_message(cfg, event, key_columns, row_fields)
        previews.append(
            {
                "key": cast("dict[str, object]", json.loads(key))["payload"],
                "value": cast("dict[str, object]", json.loads(value))["payload"],
            }
        )
    return previews


def _raw_messages(
    registry_client: SchemaRegistryClient,
    cfg: CdfSyncConfig,
    events: list[DebeziumEvent],
    key_columns: list[str],
    row_fields: list[RowField],
    limit: int = RAW_MESSAGE_LIMIT,
    serializers: AvroSerializers | None = None,
) -> list[dict[str, object]]:
    """The first `limit` messages exactly as sent to Kafka, embedded
    `schema` included (_message_previews shows payloads only). Avro messages are shown as hex: the
    Confluent wire format, a zero byte and the 4-byte schema id before the Avro payload."""
    raw: list[dict[str, object]] = []
    serializers = serializers or (
        avro_serializers(cfg, key_columns, row_fields, registry_client)
        if cfg.encoding == "avro" and events
        else None
    )
    for event in events[:limit]:
        if serializers:
            key, value = build_avro_message(
                cfg, event, key_columns, row_fields, serializers
            )
            raw.append({"key_hex": key.hex(), "value_hex": value.hex()})
            continue
        key, value = build_connect_json_message(cfg, event, key_columns, row_fields)
        raw.append(
            {
                "key": cast("dict[str, object]", json.loads(key)),
                "value": cast("dict[str, object]", json.loads(value)),
            }
        )
    return raw


def _produce_to_kafka(
    producer: Producer,
    registry_client: SchemaRegistryClient,
    cfg: CdfSyncConfig,
    events: list[DebeziumEvent],
    key_columns: list[str],
    row_fields: list[RowField],
    flush: bool = True,
    serializers: AvroSerializers | None = None,
) -> list[str]:
    """Serialize + enqueue the events. Returns the delivery-error strings collected
    while enqueueing (the callbacks fire during flush()). With flush=False the
    caller owns the final wait — see _flush_producer."""
    # produce() is async (it only enqueues); delivery failures surface later in
    # librdkafka's background threads. Collect them per message via on_delivery
    # and fail the run on the flush -- BEFORE the watermark append that follows
    # -- so the next sync replays from the same version instead of silently
    # skipping events that never reached the topic (broker blip, rotated SASL
    # credentials, recreated topic). Duplicate replays are harmless: consumers
    # upsert by key.
    serializers = serializers or (
        avro_serializers(cfg, key_columns, row_fields, registry_client)
        if cfg.encoding == "avro"
        else None
    )
    delivery_errors: list[str] = []
    for event in events:
        if serializers:
            key, value = build_avro_message(
                cfg, event, key_columns, row_fields, serializers
            )
        else:
            key, value = build_connect_json_message(cfg, event, key_columns, row_fields)
        # Enqueuing outruns the wire: once librdkafka's queue ceiling is reached
        # (queue.buffering.max.messages = 500k -- above any 100k-row sync but
        # below a 1M-row one) produce() raises BufferError. Serve the delivery
        # callbacks with poll() to free queue space and retry, so a volume sync
        # backpressures on the broker instead of dying at the ceiling. Bounded
        # like the flush below: a wedged broker must fail the run, not hang it.
        queue_full_deadline = time.monotonic() + 120
        while True:
            try:
                _ = producer.produce(
                    topic=cfg.kafka_topic,
                    key=key,
                    value=value,
                    on_delivery=lambda err, msg: (
                        delivery_errors.append(str(err)) if err is not None else None
                    ),
                )
                break
            except BufferError:
                if time.monotonic() > queue_full_deadline:
                    raise RuntimeError(
                        f"Kafka producer queue stayed full for 120s (topic {cfg.kafka_topic})"
                    ) from None
                _ = producer.poll(0.1)
    # Bounded wait, mirroring the connections' connect_timeout: a wedged broker
    # must fail the run, not hang it. flush() returns the number of messages
    # still undelivered (their delivery callbacks have not fired).
    if flush:
        _flush_producer(cfg, producer, delivery_errors)
    return delivery_errors


def _flush_producer(
    cfg: CdfSyncConfig, producer: Producer, delivery_errors: list[str]
) -> None:
    """Wait for every enqueued message's delivery callback, then fail on the errors
    collected (the run's single delivery checkpoint)."""
    undelivered = producer.flush(30)
    if undelivered or delivery_errors:
        raise RuntimeError(
            f"Kafka delivery failed for {cfg.kafka_topic}: {undelivered} undelivered, errors: {delivery_errors[:3]}"
        )


def build_sync_asset(
    cfg: CdfSyncConfig,
    hooks: SyncHooks | None = None,
    deps: tuple[AssetKey, ...] = (),
):
    """The sync asset: delta-rs version-range reconstruction (see
    core/delta_reader.py) or the SQL warehouse's table_changes (see
    core/databricks_sql_reader.py, the vendable-storage engine) — no CDF read,
    no Spark. The watermark state lives in the backend the config chose
    (core/state.py); SQL-engine reads meter their warehouse usage
    (core/warehouse_meter.py). The asset declares no Dagster resources (the env
    contract, core/connections.py): its connections come from env-fed
    functions — databricks/kafka/registry always, the state Postgres when the
    backend is postgres (a DuckDB state file needs nothing but its path; a Delta
    state table reuses the databricks API's UC lookup). The
    asset writes to Kafka and its state, and nothing else. The Kafka
    topic and the state table must already exist: both are checked before anything
    else runs, and a missing one fails with what to create (D1, D5) — the core
    never creates either.

    `hooks` adds downstream care at the two points documented on SyncHooks — the hooks
    reach their connections through the same env-fed functions.
    `deps` declares upstream assets (a deployment wires its table-setup and topic
    assets in; the bare core declares none)."""

    @asset(
        name=cfg.sync_asset,
        key_prefix=list(cfg.asset_key_prefix) or None,
        group_name=cfg.group_name,
        deps=list(deps) or None,
        config_schema={
            "force_snapshot": Field(bool, is_required=False, default_value=False)
        },
        # No required_resource_keys (the env contract): the connections come from
        # the env-fed functions in core/connections.py, so the same defs.yaml deploys
        # to staging and production with nothing for a team to bind.
        description=(
            f"Batch-read new/changed/deleted rows from {cfg.source_fqn}'s Change "
            "Data Feed since the last watermark (delta-rs version-range "
            "reconstruction, or the SQL warehouse's table_changes when read_engine "
            "is databricks_sql — those reads are metered into "
            "databricks_warehouse_seconds), and produce them as Debezium-style "
            "events."
        ),
    )
    def cdf_to_kafka(context: AssetExecutionContext) -> int:
        op_config = cast(
            "dict[str, object]", context.op_execution_context.op_config or {}
        )
        force_snapshot = bool(op_config.get("force_snapshot", False))
        _reset_warehouse_meter()  # per-run usage: the SQL-engine reads meter themselves (core/warehouse_meter.py)
        set_vended_credential(
            None
        )  # defensive: a run never inherits a previous run's credential
        databricks, kafka = (
            connections.databricks(_workspace_url()),
            connections.kafka(),
        )
        state: SyncState = build_sync_state(
            cfg,
            connections.state_postgres() if cfg.state_backend == "postgres" else None,
            databricks,
        )
        # The topic and the state store are the team's to provide (D1, D5): both are checked
        # before anything else runs. Neither is ever created here -- except the DuckDB file,
        # which is local and appears on first run (D15).
        _require_topic(kafka, cfg.kafka_topic)
        # A forced snapshot constructs a producer below even for an empty table.
        # Start its TLS/SASL handshake now so the state/source setup and the
        # mandatory version read overlap it. Incremental runs stay lazy: a no-op
        # must not open a producer it never uses.
        producer: Producer | None = kafka.producer() if force_snapshot else None
        state.require()
        # One startup state read serves the identity guard, the no-op pre-check and
        # the full sync. Nothing writes state until after the final Kafka flush, so
        # later reads would repeat the same Iceberg/Postgres/Delta work.
        startup_state_rows = state.read(cfg.sync_name)
        # The rename guard, before anything reads the source: an empty watermark for this
        # sync's key must not mean a silent fresh start when the source already has one
        # under another key (check_watermark_identity's decision table).
        check_watermark_identity(state, cfg, context.log, startup_state_rows)
        hook_metadata: dict[str, object] = {}
        if hooks is not None:
            run_start = getattr(hooks, "run_start", None)
            if run_start is not None:
                _ = _merge_hook_metadata(
                    hook_metadata,
                    # getattr returns Any; the protocol pins the hook's shape
                    cast("dict[str, object]", run_start(context, cfg)),
                )
        registry_client = connections.registry().client(cfg.schema_registry_url)
        # Serializers are immutable for one exact schema. Cache them for this run only:
        # unchanged chunks stop repeating registry comparisons, and raw previews reuse
        # the production serializers instead of constructing a second pair. Registry
        # ids remain valid across runs, but a fresh run deliberately revalidates them.
        serializer_cache: dict[tuple[RowField, ...], AvroSerializers] = {}

        def serializers_for(fields: list[RowField]) -> AvroSerializers:
            key = tuple(fields)
            if key not in serializer_cache:
                serializer_cache[key] = avro_serializers(
                    cfg, key_columns, fields, registry_client
                )
            return serializer_cache[key]

        # The token is control-plane only here: it resolves the tables' storage
        # locations through the UC REST API. No SQL runs against a warehouse.
        # Both come from the disk cache when warm (see DatabricksApi.cached_token).
        databricks.require_env()
        token = databricks.cached_token()

        sql_engine = cfg.read_engine == "databricks_sql"
        if sql_engine:
            # The warehouse engine never touches storage: the location lookup would be
            # a pointless control-plane call, and nothing downstream needs an abfss://
            # path — the fqn IS the read handle (the hooks' metadata carries it).
            source_location = cfg.source_fqn
        elif cfg.storage_credential == "vended":
            # The vended mode: the catalog vends a table-scoped read credential
            # once per run -- the sync presents no storage identity anywhere and
            # the run still costs zero DBUs. The location comes fresh from the
            # same UC call (the credential is scoped to the path, and a
            # drop+recreate moves managed tables); the engine's reads pick the
            # credential up from module state (delta_reader.set_vended_credential),
            # the same run-scoped pattern as the warehouse meter.
            vended = databricks.vended_read_credential(token, cfg.source_fqn)
            source_location = vended["location"]
            set_vended_credential(
                {
                    "account_name": vended["account_name"],
                    "sas_token": vended["sas_token"],
                }
            )
            context.log.info(
                f"Vended a table-scoped read credential for {cfg.source_fqn} (no storage identity presented)"
            )
        else:
            source_location = databricks.table_location_cached(token, cfg.source_fqn)

        # Delta handles and history are immutable at their pinned versions. Reuse
        # them across the pre-check, every chunk, and the schema reads; SQL never
        # constructs storage handles.
        delta_session = None if sql_engine else DeltaReadSession(source_location)

        # One schema/ID pair per exact Delta version for this run. Schema splitting,
        # event envelopes and the final state write often revisit a version; they now
        # share its pinned handle instead of reopening it for each consumer. Never
        # carry a handle across versions: the version is the consistency boundary.
        versioned_schemas: dict[int, tuple[list[RowField], dict[str, int]]] = {}

        def schema_at(version: int) -> list[RowField]:
            if version not in versioned_schemas:
                versioned_schemas[version] = get_schema(
                    source_location, version, delta_session
                )
            return versioned_schemas[version][0]

        def column_ids_at(version: int) -> dict[str, int]:
            _ = schema_at(version)
            return versioned_schemas[version][1]

        # delta-rs no-op pre-check: read the source's current version and the
        # state table's watermark (no Spark, no warehouse) and end the run when
        # nothing moved — a schema change is always a commit, so an unchanged
        # version cannot hide one. This is the whole run for a no-op. Incremental
        # runs bound it by a 5s watchdog, because a hung pre-check must not make
        # a no-op slower than the sync it would have saved, and fail-open on any
        # error: the pre-check is an optimization, never a gate. A forced snapshot
        # needs the current version regardless, so it waits for this read instead
        # of timing out and repeating it on a second Delta session.
        precheck: dict[str, object] = {}

        if sql_engine:
            # The warehouse engine's pre-check: the state row plus the source's latest
            # version from the UC tables API (a ~200ms control-plane call — the idle
            # question never touches the warehouse, and `table_changes` past the latest
            # version ERRORS rather than returning empty, so the pre-check must come
            # first). No delta-rs, no storage identity, no watchdog needed.
            last_version, last_schema = _read_state(state, cfg, startup_state_rows)
            current_version = sql_reader.get_current_version(
                databricks, token, cfg.source_fqn
            )
            precheck["result"] = (last_version, current_version, last_schema)

        def _precheck() -> None:
            try:
                precheck["result"] = precheck_versions(
                    state, cfg, source_location, startup_state_rows, delta_session
                )
            except Exception as error:  # noqa: BLE001 — fail-open is the design
                precheck["error"] = error

        if not sql_engine and force_snapshot:
            _precheck()
        thread = (
            threading.Thread(target=_precheck, daemon=True)
            if not sql_engine and not force_snapshot
            else None
        )
        if thread is not None:
            thread.start()
            thread.join(5)
        if "error" in precheck:
            context.log.info(
                f"delta-rs pre-check unavailable ({type(precheck['error']).__name__}: {str(precheck['error'])[:120]}) — starting the full sync"
            )
        elif "result" not in precheck:
            context.log.info(
                "delta-rs pre-check did not return in 5s — starting the full sync"
            )
            # The daemon precheck thread may still be using its session. Give the
            # full sync an independent one rather than racing its lazy handle cache.
            delta_session = DeltaReadSession(source_location)
        else:
            last_version_pre, current_version_pre, _ = cast(
                "tuple[int | None, int, str | None]", precheck["result"]
            )
            if (
                not force_snapshot
                and last_version_pre is not None
                and current_version_pre == last_version_pre
            ):
                context.log.info(
                    f"No new commits since version {last_version_pre} for {cfg.sync_name} (version pre-check)"
                )
                context.add_output_metadata(
                    {
                        "events_synced": MetadataValue.int(0),
                        "op_counts": MetadataValue.json({}),
                        "last_commit_version": MetadataValue.int(last_version_pre),
                        "kafka_topic": MetadataValue.text(cfg.kafka_topic),
                        **(hooks.idle_metadata() if hooks else {}),
                        "databricks_warehouse_seconds": _warehouse_meter_snapshot()[
                            "warehouse_seconds"
                        ],
                        "databricks_statements": _warehouse_meter_snapshot()[
                            "statements"
                        ],
                        "kafka_messages": MetadataValue.json([]),
                        "kafka_messages_truncated": MetadataValue.bool(False),
                        "kafka_messages_raw": MetadataValue.json([]),
                        "extraction": MetadataValue.text(
                            "databricks_sql" if sql_engine else "delta_rs"
                        ),
                        "databricks_compute": MetadataValue.text(
                            f"{"the warehouse serves the CDF reads — the run's measured usage is databricks_warehouse_seconds" if sql_engine else 'delta-rs reads storage directly — no Databricks compute'}; the watermark state lives in {_state_home(cfg)}"
                        ),
                    }
                )
                return 0

        if precheck.get("result") is not None:
            # The pre-check read the state row and the source version seconds
            # ago — re-reading both costs two snapshot loads for the same answer.
            last_version, current_version, last_schema = cast(
                "tuple[int | None, int, str | None]", precheck["result"]
            )
        else:
            # The pre-check failed (or hung): the state read is the only
            # fallback that does not repeat whatever broke the delta-rs read.
            last_version, last_schema = _read_state(state, cfg, startup_state_rows)
            current_version = None
        chunk_start: int | None = None
        first_run_snapshot = False

        if force_snapshot:
            if current_version is None:
                current_version = (
                    sql_reader.get_current_version(databricks, token, cfg.source_fqn)
                    if sql_engine
                    else get_current_version(source_location, delta_session)
                )
            context.log.info(
                f"Forced fresh-start snapshot for {cfg.sync_name} -- reading {cfg.source_table} at version {current_version} as inserts; no historical CDF is replayed"
            )
            first_run_snapshot = True
            producer = producer or kafka.producer()
            chunk_start = current_version
        elif last_version is None:
            backfill_from = _resolve_backfill_version()
            if backfill_from is not None:
                context.log.info(
                    f"First run for {cfg.sync_name} -- backfilling {cfg.source_table} from explicit override version {backfill_from}"
                )
            elif sql_engine:
                # The warehouse engine's first run never time-travels: `table_changes`
                # from version 0 fails past the source's 7-day retention (verified on
                # the company source), so it reads the CURRENT SNAPSHOT as inserts at
                # the latest version — the same decision the delta-rs engine makes when
                # history has aged out, minus the failed attempt.
                if current_version is None:
                    current_version = sql_reader.get_current_version(
                        databricks, token, cfg.source_fqn
                    )
                context.log.info(
                    f"First run for {cfg.sync_name} -- reading {cfg.source_table}'s current snapshot ({current_version}) as inserts; the watermark baselines at that version"
                )
                first_run_snapshot = True
                producer = kafka.producer()
                chunk_start = current_version

            else:
                earliest_available = get_earliest_available_version(source_location)
                if earliest_available == 0:
                    backfill_from = 0
                    context.log.info(
                        f"First run for {cfg.sync_name} -- {cfg.source_table}'s full history is intact (earliest available version is 0), backfilling from the beginning"
                    )
                else:
                    context.log.info(
                        f"First run for {cfg.sync_name} -- earliest available version is {earliest_available} (history already partially aged out of retention), baselining at {cfg.source_table}'s current version with no historical rows synced"
                    )

            if backfill_from is not None:
                # The Kafka TLS/SASL handshake runs in librdkafka's background
                # threads while the version-diff reads and event building run.
                producer = kafka.producer()
                chunk_start = backfill_from
                if current_version is None:
                    current_version = get_current_version(
                        source_location, delta_session
                    )
        else:
            # The reconstruction reads every commit since the watermark, and
            # last_version was already fully processed -- +1 to resume from the
            # first un-synced version.
            next_version = last_version + 1
            if current_version is None:
                current_version = (
                    sql_reader.get_current_version(databricks, token, cfg.source_fqn)
                    if sql_engine
                    else get_current_version(source_location, delta_session)
                )
            if next_version > current_version:
                # No commits since the last run -- the common case for a daily
                # batch once caught up. Checked before reading so a no-op stays
                # a no-op.
                context.log.info(
                    f"No new commits since version {last_version} for {cfg.sync_name}"
                )
            else:
                _backlog = (
                    f"version {next_version} of {current_version}"
                    if next_version == current_version
                    else f"versions {next_version}-{current_version} of {current_version}"
                )
                context.log.info(f"Reading table {_backlog} ({cfg.source_table})")
                # The Kafka TLS/SASL handshake runs in librdkafka's background
                # threads while the version-diff read runs. The read is pinned to
                # current_version so its range matches the watermark exactly.
                producer = kafka.producer()
                chunk_start = next_version

        key_columns = [cfg.key_column]
        events_synced = 0
        op_counts: dict[str, int] = {}
        preview_events: list[dict[str, object]] = []
        raw_preview_events: list[dict[str, object]] = []
        delivery_errors: list[str] = []
        # The schema the last produced events were enveloped with, and its
        # version -- the propagation needs it to catch schema changes landing
        # inside the unsynced window AFTER the last data event (see below).
        event_row_fields: list[RowField] | None = None
        event_fields_version: int | None = None
        row_fields: list[RowField] = []
        new_version: int | None = None
        rows_seen = False
        snapshot_schema_done = False  # the streamed snapshot's per-chunk schema flag

        if chunk_start is not None:
            # The producer and the current version are both resolved whenever a chunk was
            # queued (see the branches above that set chunk_start).
            assert producer is not None
            assert current_version is not None
            # Read and produce one version chunk at a time so a backlog of many
            # commits streams through the driver instead of collecting every row
            # up front (_version_chunks). A single huge commit still arrives as
            # one chunk -- that is the memory ceiling. No prefetch thread: it
            # measured 187s vs 126s on the 1M sync -- the reader thread's
            # collect->dict conversion and the main thread's events/serialization
            # are both GIL-bound, so they contend instead of overlapping. The
            # overlap that DOES pay is flush=False's: the broker transfers while
            # the next chunk's read runs (GIL-free there).
            # BOTH engines read one statement per version chunk: a chunk's rows are
            # its <= _CDF_CHUNK_VERSIONS commits' rows, so the memory ceiling is a
            # chunk, not the whole window (the SQL engine used to read the entire
            # range in one statement — a many-commit backlog collected every row up
            # front). The demo's windows are 1-3 commits, so one statement either
            # way; a wide backlog pays one statement per ten versions, which is the
            # same change-proportional shape the reads themselves have.
            chunks = _version_chunks(chunk_start, current_version, _CDF_CHUNK_VERSIONS)
            if not sql_engine:
                # Per-version schema splitting is a delta-rs concern: its columnMapping
                # ids make a rename a genuine rename, and a chunk spanning one must
                # project with a single schema. The SQL engine's schema has no ids
                # (renames are drop + add wherever the commit lands) and the
                # schema-change rescue re-snapshots the whole window when the recorded
                # schema disagrees with the current columns.
                chunks = _split_at_schema_changes(
                    chunks,
                    schema_at,
                )

            # The streamed-snapshot production: the schema resolves once per chunk
            # (the snapshot's rows all carry one version, so one schema is correct
            # for every batch) and the hooks fire with it, before the chunk's first
            # messages -- the same before-any-message contract the range path keeps
            # per chunk. Returns the events produced.
            def emit_snapshot_batch(
                batch_rows: list[CdfRow], chunk_to: int, schema: list[RowField]
            ) -> int:
                nonlocal \
                    events_synced, \
                    event_row_fields, \
                    event_fields_version, \
                    row_fields, \
                    snapshot_schema_done
                nonlocal preview_events, raw_preview_events
                produced = 0
                events = to_debezium_events(batch_rows, key_columns)
                if events:
                    if not snapshot_schema_done:
                        row_fields = schema
                        event_row_fields = row_fields
                        event_fields_version = chunk_to
                        if hooks is not None:
                            _ = _merge_hook_metadata(
                                hook_metadata,
                                hooks.before_produce(context, cfg, row_fields),
                            )
                        snapshot_schema_done = True
                    # flush=False: the broker transfers while the next batch streams;
                    # one bounded flush after the last chunk (below) is the single
                    # delivery checkpoint.
                    delivery_errors.extend(
                        _produce_to_kafka(
                            producer,
                            registry_client,
                            cfg,
                            events,
                            key_columns=key_columns,
                            row_fields=row_fields,
                            flush=False,
                            serializers=(
                                serializers_for(row_fields)
                                if cfg.encoding == "avro"
                                else None
                            ),
                        )
                    )
                    produced = len(events)
                    events_synced += produced
                    for op, count in summarize_ops(events).items():
                        op_counts[op] = op_counts.get(op, 0) + count
                    if len(preview_events) < MESSAGE_PREVIEW_LIMIT:
                        preview_events += _message_previews(
                            cfg, events, key_columns, row_fields
                        )[: MESSAGE_PREVIEW_LIMIT - len(preview_events)]
                    if len(raw_preview_events) < RAW_MESSAGE_LIMIT:
                        raw_preview_events += _raw_messages(
                            registry_client,
                            cfg,
                            events,
                            key_columns,
                            row_fields,
                            serializers=(
                                serializers_for(row_fields)
                                if cfg.encoding == "avro"
                                else None
                            ),
                        )[: RAW_MESSAGE_LIMIT - len(raw_preview_events)]
                return produced

            # SQL's current schema serves every unchanged chunk, any snapshot/range
            # envelope and (when the final event is at the run's pinned version) the
            # state write. Each CDF result is checked against it below; a mismatch
            # takes the snapshot rescue instead of reusing a stale envelope.
            sql_row_fields = (
                sql_reader.get_row_fields(databricks, token, cfg.source_fqn)
                if sql_engine
                else None
            )
            for index, (chunk_from, chunk_to) in enumerate(chunks):
                snapshot_stream: Iterator[CdfRow] | None = None
                chunk_row_fields = (
                    sql_row_fields
                    if sql_engine
                    else schema_at(chunk_to)
                    if first_run_snapshot
                    else None
                )
                rows: list[CdfRow] | None = None
                if first_run_snapshot:
                    snapshot_stream = (
                        sql_reader.iter_snapshot_rows(
                            cfg, databricks, token, cfg.source_fqn, current_version
                        )
                        if sql_engine
                        else iter(
                            read_changes(
                                cfg,
                                source_location,
                                chunk_to,
                                chunk_to,
                                delta_session,
                                snapshot=True,
                            )
                        )
                    )
                elif sql_engine and _schema_changed(
                    last_schema,
                    cast("list[RowField]", chunk_row_fields),
                ):
                    # The window spans a schema change: the range read would fail
                    # outright on an incompatible span (a rename) or silently project
                    # with the window's start schema (an add — the new column's
                    # values dropped from the wire). Re-snapshot instead: the full
                    # current state as upserts under the CURRENT schema, with
                    # before_produce adding the column downstream before any message
                    # flows. Same key set on a rename, so no spurious deletes; a
                    # delete committing in the same window is the one case the
                    # snapshot misses (the target keeps the row — documented).
                    # The delta-rs engine needs none of this: its columnMapping ids
                    # make a rename a genuine rename and _split_at_schema_changes
                    # keeps every chunk single-schema.
                    snapshot_stream = sql_reader.iter_snapshot_rows(
                        cfg, databricks, token, cfg.source_fqn, chunk_to
                    )
                    context.log.info(
                        f"Schema change inside the unsynced window — re-snapshotting {cfg.source_fqn} at version {chunk_to} instead of a range read Delta's CDF would refuse or misproject"
                    )
                if snapshot_stream is None and sql_engine:
                    rows = sql_reader.read_changes(
                        cfg, databricks, token, cfg.source_fqn, chunk_from, chunk_to
                    )
                    if not sql_reader.rows_match_fields(
                        rows, cast("list[RowField]", chunk_row_fields)
                    ):
                        # A schema changed and reverted inside the window can evade
                        # the last-vs-current comparison. The result manifest exposes
                        # it through the row keys; never envelope those rows under the
                        # cached schema. Preserve the existing snapshot rescue.
                        chunk_row_fields = sql_reader.get_row_fields(
                            databricks, token, cfg.source_fqn
                        )
                        sql_row_fields = chunk_row_fields
                        snapshot_stream = sql_reader.iter_snapshot_rows(
                            cfg, databricks, token, cfg.source_fqn, chunk_to
                        )
                        rows = None
                        context.log.info(
                            f"CDF columns changed inside the unsynced window — re-snapshotting {cfg.source_fqn} at version {chunk_to}"
                        )
                if snapshot_stream is not None:
                    # The streamed snapshot: the rows are ALL inserts -- each row is
                    # its own create event (to_debezium_events pairs only update
                    # pre/post images, which a snapshot never carries) -- so
                    # producing in _SNAPSHOT_BATCH_ROWS batches is exactly
                    # equivalent to producing the chunk at once, and the driver's
                    # memory is one batch, not one table. The warehouse statement
                    # itself streams chunk-by-chunk behind the iterator (run_iter);
                    # the manifest's total is verified when the stream is exhausted,
                    # so a short read fails the run AFTER earlier batches were
                    # produced -- safe by the replay contract: the watermark moves
                    # only at the state write below, and consumers upsert by key.
                    rows_seen = True
                    snapshot_schema_done = False
                    chunk_rows = 0
                    chunk_events = 0
                    for batch_rows in _in_batches(
                        snapshot_stream, _SNAPSHOT_BATCH_ROWS
                    ):
                        chunk_rows += len(batch_rows)
                        chunk_events += emit_snapshot_batch(
                            batch_rows,
                            chunk_to,
                            cast("list[RowField]", chunk_row_fields),
                        )
                        # Drain the producer queue every batch: flush=False lets
                        # librdkafka accumulate the produced messages (its default
                        # queue caps at ~1 GB), which on a streamed snapshot would
                        # grow the driver with the window again — the very thing
                        # the streaming removed. An intermediate flush failing
                        # raises BEFORE the watermark moves (the replay contract:
                        # the next sync replays the same versions and converges).
                        _flush_producer(cfg, producer, delivery_errors)
                    # The snapshot's watermark: every row carries the pinned
                    # version, so the chunk reaches it by construction -- and an
                    # empty snapshot baselines there too (the first-run contract:
                    # _next_watermark with no rows returns current_version).
                    chunk_watermark = _next_watermark([], current_version)
                    assert (
                        chunk_watermark is not None
                    )  # current_version is pinned in this branch
                    new_version = (
                        chunk_watermark
                        if new_version is None
                        else max(new_version, chunk_watermark)
                    )
                    _range = (
                        f"table version {chunk_to} of {current_version}"
                        if chunk_from == chunk_to
                        else f"table versions {chunk_from}-{chunk_to} of {current_version}"
                    )
                    context.log.info(
                        f"Chunk {index + 1}/{len(chunks)}: {_range}, {chunk_rows} rows, {chunk_events} events (total {events_synced})"
                    )
                    continue
                if sql_engine:
                    assert rows is not None  # read above, before the snapshot rescue
                else:
                    rows = read_changes(
                        cfg, source_location, chunk_from, chunk_to, delta_session
                    )
                # The watermark advances for EVERY chunk -- including 0-row
                # schema-only ones -- because it must reach the pinned top.
                # Updating it only for row-bearing chunks stranded the
                # watermark on the last EVENT-bearing chunk: a RENAME
                # committing after the last data event in the same sync was
                # read (0 rows) but never watermarked, deferring its
                # propagation to the next sync (verified live 2026-10-19 --
                # Postgres kept the old column name after the rename demo).
                chunk_watermark = _next_watermark(rows, current_version)
                assert (
                    chunk_watermark is not None
                )  # current_version is pinned in this branch
                new_version = (
                    chunk_watermark
                    if new_version is None
                    else max(new_version, chunk_watermark)
                )
                if not rows:
                    # A 0-row chunk is a schema-only commit (the read dispatch's
                    # schema-change rescue has already handled renames pre-emptively,
                    # before any range read): the watermark advanced above — the
                    # propagation hooks fire at the state write below — and there is
                    # nothing to produce.
                    continue
                rows_seen = True
                events = to_debezium_events(rows, key_columns)
                if events:
                    # Resolve the schema PER EVENT-BEARING CHUNK, pinned to the
                    # chunk's top version -- the same commit the data was read
                    # at -- and give the hooks their chance BEFORE any message
                    # is produced (a hook may add the column downstream, which
                    # only fills a column from messages read after the column
                    # exists). Set-once-and-reuse is wrong the moment the schema
                    # changes between chunks: later chunks' events would be
                    # enveloped with the FIRST chunk's column list, and the
                    # wire's row projection would silently drop every value
                    # under a column the first chunk predated (verified live
                    # 2026-10-19 -- with the seed backfill in the same sync, the
                    # populate's new-column value was lost exactly this way).
                    # A chunk spanning multiple versions pins to its top, which
                    # is why chunks are split at schema changes
                    # (_split_at_schema_changes): one schema per chunk.
                    row_fields = (
                        cast("list[RowField]", chunk_row_fields)
                        if sql_engine
                        else schema_at(chunk_to)
                    )
                    event_row_fields = row_fields
                    event_fields_version = chunk_to
                    if hooks is not None:
                        _ = _merge_hook_metadata(
                            hook_metadata,
                            hooks.before_produce(context, cfg, row_fields),
                        )
                    # flush=False: the broker transfers while the NEXT chunk's
                    # version-diff read runs; one bounded flush after the last
                    # chunk (below) is the single delivery checkpoint.
                    delivery_errors.extend(
                        _produce_to_kafka(
                            producer,
                            registry_client,
                            cfg,
                            events,
                            key_columns=key_columns,
                            row_fields=row_fields,
                            flush=False,
                            serializers=(
                                serializers_for(row_fields)
                                if cfg.encoding == "avro"
                                else None
                            ),
                        )
                    )
                    events_synced += len(events)
                    for op, count in summarize_ops(events).items():
                        op_counts[op] = op_counts.get(op, 0) + count
                    # The previews snapshot the events AS PRODUCED, with THIS
                    # chunk's schema -- re-projecting earlier chunks' events at
                    # metadata-build time with a later chunk's schema would
                    # show nulls for columns those events never carried.
                    if len(preview_events) < MESSAGE_PREVIEW_LIMIT:
                        preview_events += _message_previews(
                            cfg, events, key_columns, row_fields
                        )[: MESSAGE_PREVIEW_LIMIT - len(preview_events)]
                    if len(raw_preview_events) < RAW_MESSAGE_LIMIT:
                        raw_preview_events += _raw_messages(
                            registry_client,
                            cfg,
                            events,
                            key_columns,
                            row_fields,
                            serializers=(
                                serializers_for(row_fields)
                                if cfg.encoding == "avro"
                                else None
                            ),
                        )[: RAW_MESSAGE_LIMIT - len(raw_preview_events)]
                # Per-chunk heartbeat: the pipeline is bursty by design (read
                # 100k -> build -> enqueue -> repeat), and without this line a
                # watching audience just sees the counts plateau every chunk.
                # The "of {current_version}" tail is the catch-up target: a
                # single-commit chunk reads "version N of M", a multi-commit
                # one "versions N-M of M".
                _range = (
                    f"table version {chunk_from} of {current_version}"
                    if chunk_from == chunk_to
                    else f"table versions {chunk_from}-{chunk_to} of {current_version}"
                )
                context.log.info(
                    f"Chunk {index + 1}/{len(chunks)}: {_range}, {len(rows)} rows, {len(events)} events (total {events_synced})"
                )
            if events_synced:
                context.log.info(
                    f"Produced {events_synced} event(s) to {cfg.kafka_topic}: {op_counts}"
                )
            if events_synced:
                # The single delivery checkpoint for the whole backlog: fail
                # here -- BEFORE the watermark append below -- and the next
                # sync replays the same versions (consumers upsert by key).
                _flush_producer(cfg, producer, delivery_errors)

        if last_version is None and not rows_seen:
            if current_version is None:
                current_version = (
                    sql_reader.get_current_version(databricks, token, cfg.source_fqn)
                    if sql_engine
                    else get_current_version(source_location, delta_session)
                )
            new_version = current_version
        elif not rows_seen:
            # No rows but the version advanced: schema-only commits (a DROP/ADD
            # COLUMN emits no row events) -- the watermark must still move,
            # otherwise the schema commit is re-read by every sync forever,
            # and drop propagation never fires.
            new_version = current_version

        # Skip the state write when the version is unchanged (no-op syncs):
        # writing the same version costs a full snapshot + commit for nothing.
        # A schema change is always a commit, so an unchanged version cannot
        # hide one.
        if new_version is not None and new_version != last_version:
            # The recorded schema is the table's FINAL schema -- the version the
            # watermark advances to -- against last_schema. The chunk loop's
            # row_fields are pinned to the last EVENT-bearing chunk and must
            # not leak here: a RENAME committing after the last data event in
            # the same sync would otherwise never leave that chunk's schema,
            # the diff would see no change, and the rename would never reach
            # the topic (verified live 2026-10-19: add + populate + rename in
            # one unsynced window left the value under the old column name in
            # Postgres). Reading the ids here unconditionally too keeps the
            # pair from the same commit -- the leak wrote state rows pairing
            # one commit's names with another's ids (id=None), which would
            # turn the next sync's diff into a bogus drop.
            if sql_engine:
                if (
                    event_fields_version == current_version
                    and event_row_fields is not None
                ):
                    # The last event chunk was pinned to the final version: its
                    # schema IS the final schema, so do not query it again.
                    row_fields = event_row_fields
                else:
                    row_fields = sql_reader.get_row_fields(
                        databricks, token, cfg.source_fqn
                    )
                # Delta columnMapping ids are invisible on every SQL surface
                # (information_schema, UC REST columns, table_changes) — recorded as
                # None, which the guard already treats as "renames are drop + add"
                # (the design doc's documented trade-off).
                column_ids = {}
            else:
                assert current_version is not None
                row_fields = schema_at(current_version)
                column_ids = column_ids_at(current_version)
            if hooks is not None:
                # Here: AFTER the flush above succeeded, BEFORE the watermark
                # write below -- a failing hook fails the run before the
                # watermark moves, and the next run replays the same versions
                # and re-runs it (every hook operation is idempotent).
                _ = _merge_hook_metadata(
                    hook_metadata,
                    hooks.after_delivery(
                        context,
                        cfg,
                        {
                            "row_fields": row_fields,
                            "column_ids": column_ids,
                            "last_schema": last_schema,
                            "event_row_fields": event_row_fields,
                            "event_fields_version": event_fields_version,
                            "source_location": source_location,
                        },
                    ),
                )
            _write_state(
                state, cfg, new_version, last_schema_json(row_fields, column_ids)
            )

        context.add_output_metadata(
            {
                "events_synced": MetadataValue.int(events_synced),
                "op_counts": MetadataValue.json(op_counts),
                "last_commit_version": (
                    MetadataValue.int(new_version)
                    if new_version is not None
                    else MetadataValue.text("none")
                ),
                "kafka_topic": MetadataValue.text(cfg.kafka_topic),
                **hook_metadata,
                "databricks_warehouse_seconds": _warehouse_meter_snapshot()[
                    "warehouse_seconds"
                ],
                "databricks_statements": _warehouse_meter_snapshot()["statements"],
                "kafka_messages": MetadataValue.json(preview_events),
                "kafka_messages_truncated": MetadataValue.bool(
                    events_synced > MESSAGE_PREVIEW_LIMIT
                ),
                "kafka_messages_raw": MetadataValue.json(raw_preview_events),
                "extraction": MetadataValue.text(
                    "databricks_sql" if sql_engine else "delta_rs"
                ),
                "databricks_compute": MetadataValue.text(
                    f"{"the warehouse serves the CDF reads — the run's measured usage is databricks_warehouse_seconds" if sql_engine else 'delta-rs reads storage directly — no Databricks compute'}; the watermark state lives in {_state_home(cfg)}"
                ),
            }
        )
        return events_synced

    return cdf_to_kafka
```


---

## core/__init__.py

```python
```


---

## core/connections.py

```python
"""The env contract: one env-fed function per connection.

The components declare no Dagster resources — the same defs.yaml deploys to
staging and production, and the environment is the only layer that differs per
deployment (the host location provisions env per environment: Vault → External
Secrets Operator → container_context.<env>.yaml). Every connection here reads
`os.environ` at call time — never import time, so a test (or a reconfigured
process) can change the environment between calls — and the assets call these
functions directly: no `required_resource_keys`, no `context.resources`,
nothing for a team to bind. Names and decisions live in files, values live in
the environment.

The functions return the connection's client surface (the methods the assets
call); the tests' fakes (tests/reverse_etl_fakes.py) implement the same shapes,
and a test patches these functions with them.

## The environment the functions read

| Function | Variables |
|---|---|
| `state_postgres` | `POSTGRES_HOST` (**required** — no default: `host.docker.internal` does not resolve on the macOS host, so one value cannot serve both the containers and the host), `POSTGRES_PORT` (5432), `POSTGRES_DB` (postgres), `POSTGRES_USER` (postgres), `POSTGRES_PASSWORD` ("") |
| `databricks(workspace_url)` | `DATABRICKS_AZURE_TENANT_ID`, `DATABRICKS_AZURE_CLIENT_ID`, `DATABRICKS_AZURE_CLIENT_SECRET` — the sync's own storage credentials, which delta-rs needs and no resource ever carries; **service principal, never a SAS token** (a SAS token expires and silently broke every MV refresh once), and PATs are org-banned. The workspace URL is an argument, not env: the sync component resolves `workspace:` against the root `databricks-workspaces.yaml` and passes it down |
| `kafka` | `KAFKA_OUTPUT_BOOTSTRAP` (required — the producer config raises without it) plus the optional `KAFKA_OUTPUT_SASL_USERNAME`/`_MECHANISM`/`_PASSWORD`; admin, producer and consumer share the one output-cluster scheme |
| `registry` | none — the registry URL is a config field with an org-specific default (everything env-adjacent that is not a credential stays in config) |

Everything env-adjacent that is not a credential stays in YAML or config: the
registry URL is a config field, the DuckDB path is typed, topic names are
derived.
"""

import json
import os
import time
from collections.abc import Callable
from typing import cast

import psycopg2
import requests
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient
from confluent_kafka.schema_registry import SchemaRegistryClient
from psycopg2.extensions import connection as _PgConnection

# The AAD app-id scope of Azure Databricks: the client-credentials grant the
# service principal exchanges its secret against. It is a fixed public
# identifier, not a deployment value.
_DATABRICKS_AAD_SCOPE = "2ff814a6-3304-4ab8-85cb-cd0e6f879c1d/.default"

# Transient network failures worth one retry: the brokers and the control plane
# are reached over VPN and blips are the common failure. The retry re-sends the
# request, so a statement that executed before the connection dropped may run
# twice; every call here tolerates that (the UC lookups are reads, the token
# grant is idempotent).
_TRANSIENT = (requests.exceptions.ConnectionError, requests.exceptions.Timeout)


def _with_retry(
    send: Callable[[], requests.Response], attempts: int = 2, delay: float = 3.0
) -> requests.Response:
    """Call send(), retrying once on transient connection errors (VPN blips)."""
    for attempt in range(attempts):
        try:
            return send()
        except _TRANSIENT:
            if attempt == attempts - 1:
                raise
            time.sleep(delay)
    raise AssertionError("unreachable: the loop either returns or raises")


# The psycopg2 surface the call sites use: a context-manager connection whose
# cursor is itself a context manager executing one statement and fetching its rows.
class Connectable:
    """The one method the Postgres call sites need: .connect(). Public because the state backends (core/state.py) type their postgres argument with it."""

    _open: Callable[[], _PgConnection]

    def __init__(self, open_connection: Callable[[], _PgConnection]) -> None:
        self._open = open_connection

    def connect(self) -> _PgConnection:
        return self._open()


def _require_postgres_host() -> str:
    host = os.environ.get("POSTGRES_HOST", "")
    if not host:
        raise ValueError(
            "POSTGRES_HOST is required (no default: host.docker.internal does not resolve on a macOS host, so one value cannot serve both the containers and the host). The host location sets it per environment in its container context."
        )
    return host


def state_postgres() -> Connectable:
    """The sync's watermark state (core/state.py's PostgresSyncState)."""

    def open_connection():
        return psycopg2.connect(
            host=_require_postgres_host(),
            port=int(os.environ.get("POSTGRES_PORT", "5432")),
            dbname=os.environ.get("POSTGRES_DB", "postgres"),
            user=os.environ.get("POSTGRES_USER", "postgres"),
            password=os.environ.get("POSTGRES_PASSWORD", ""),
        )

    return Connectable(open_connection)


def azure_storage_options(location: str) -> dict[str, str]:
    """delta-rs storage options for a table's ABFS location: the same service
    principal the sync already authenticates with, under the *bare* key names
    object_store's Azure builder accepts. The azure_-prefixed variants silently
    miss the tenant and secret, fall back to the IMDS managed-identity probe
    (169.254.169.254 — unreachable outside Azure) and hang until the retries
    exhaust (verified live)."""
    return {
        "account_name": location.split("@")[1].split(".")[0],
        "client_id": os.environ["DATABRICKS_AZURE_CLIENT_ID"],
        "tenant_id": os.environ["DATABRICKS_AZURE_TENANT_ID"],
        "client_secret": os.environ["DATABRICKS_AZURE_CLIENT_SECRET"],
    }


# The control-plane lookups (the AAD token, the UC storage locations) are stable
# for hours and cost ~1.3s per sync when fetched fresh. They are cached on disk
# with TTLs: the token retires well before its ~1h validity, the locations
# because a drop+recreate can move a managed table. The location TTL is short on
# purpose — a stale location after a drop+recreate points at the OLD table's
# storage, which is worse than a fresh fetch. A missing or corrupted cache just
# means a fresh fetch; the write is best-effort.
_CONTROL_PLANE_CACHE_PATH = os.path.join(
    os.environ.get("DAGSTER_HOME", "/workspace"),
    "dagster_storage",
    "reverse_etl_control_plane_cache.json",
)
_TOKEN_CACHE_TTL = 45 * 60
_LOCATION_CACHE_TTL = 10 * 60


def _control_plane_cache_read() -> dict[str, object]:
    try:
        with open(_CONTROL_PLANE_CACHE_PATH) as handle:
            loaded = cast("object", json.load(handle))
        # The cache's dict shape; anything else is a corrupted cache, which reads as a miss.
        cache = cast("dict[str, object]", loaded) if isinstance(loaded, dict) else {}
        return cache
    except OSError, ValueError:
        return {}


def _control_plane_cache_write(cache: dict[str, object]) -> None:
    try:
        parent = os.path.dirname(_CONTROL_PLANE_CACHE_PATH)
        if parent:
            os.makedirs(parent, exist_ok=True)
        temporary = _CONTROL_PLANE_CACHE_PATH + ".tmp"
        with open(temporary, "w") as handle:
            json.dump(cache, handle)
        os.replace(temporary, _CONTROL_PLANE_CACHE_PATH)
    except OSError:
        pass  # best-effort: a fresh fetch is always the fallback


class DatabricksApi:
    """The Databricks REST surface the sync reaches — all control plane, no
    compute: the AAD token grant, Unity Catalog storage locations, and their
    disk cache. The data plane is delta-rs reading ADLS directly (the zero-DBU
    seam); this class never touches a warehouse."""

    _workspace_url: str

    def __init__(self, workspace_url: str) -> None:
        self._workspace_url = workspace_url.rstrip("/")

    def require_env(self) -> None:
        """Fail fast with the missing service-principal variable names."""
        missing = [
            name
            for name in (
                "DATABRICKS_AZURE_TENANT_ID",
                "DATABRICKS_AZURE_CLIENT_ID",
                "DATABRICKS_AZURE_CLIENT_SECRET",
            )
            if not os.environ.get(name, "")
        ]
        if missing:
            raise ValueError(f"Missing required env vars: {missing}")

    def token(self) -> str:
        """A fresh AAD access token (client-credentials grant)."""
        response = _with_retry(
            lambda: requests.post(
                f"https://login.microsoftonline.com/{os.environ['DATABRICKS_AZURE_TENANT_ID']}/oauth2/v2.0/token",
                data={
                    "grant_type": "client_credentials",
                    "client_id": os.environ["DATABRICKS_AZURE_CLIENT_ID"],
                    "client_secret": os.environ["DATABRICKS_AZURE_CLIENT_SECRET"],
                    "scope": _DATABRICKS_AAD_SCOPE,
                },
                timeout=30,
            )
        )
        response.raise_for_status()
        payload = cast("dict[str, object]", response.json())
        return str(payload["access_token"])

    def cached_token(self) -> str:
        """token() with a 45-minute disk cache (the AAD token lives ~1h). The
        sync's pre-check needs the token for the UC location lookups on every
        run; a fresh client-credentials request costs ~0.4s of each one."""
        cache = _control_plane_cache_read()
        entry = _cast_entry(cache.get("token"))
        if _cache_fresh(entry):
            return str(entry["value"])
        token = self.token()
        cache["token"] = {"value": token, "expires": time.time() + _TOKEN_CACHE_TTL}
        _control_plane_cache_write(cache)
        return token

    def table_metadata(self, token: str, fqn: str) -> dict[str, object]:
        """The UC table metadata, including its properties and storage location.
        Demo setup uses the properties to reuse compatible tables instead of
        issuing drop/create DDL unconditionally. Control plane only, no compute."""
        response = _with_retry(
            lambda: requests.get(
                f"{self._workspace_url}/api/2.1/unity-catalog/tables/{fqn}",
                headers={"Authorization": f"Bearer {token}"},
                timeout=30,
            )
        )
        if not response.ok:
            raise RuntimeError(
                f"UC REST lookup for {fqn} failed ({response.status_code}): {response.text[:300]}"
            )
        return cast("dict[str, object]", response.json())

    def table_location(self, token: str, fqn: str) -> str:
        """The table's abfss storage location, from the Unity Catalog REST API.

        Control-plane call — no compute, no DBUs. Replaces the DESCRIBE DETAIL
        the prototypes ran once on the warehouse."""
        payload = self.table_metadata(token, fqn)
        location = str(payload.get("storage_location") or "")
        if not location:
            raise RuntimeError(f"UC REST returned no storage_location for {fqn}")
        return location

    def table_location_cached(self, token: str, fqn: str) -> str:
        """table_location() with a 10-minute disk cache. Managed tables' storage
        locations only move when the table is dropped and recreated; the TTL
        bounds a stale entry and clear_location_cache clears it immediately. If
        a fetch fails (e.g. a rotated secret invalidated a cached token), the
        whole cache is discarded so the next run starts fresh."""
        cache = _control_plane_cache_read()
        locations = _cast_locations(cache.get("locations"))
        entry = _cast_entry(locations.get(fqn))
        if _cache_fresh(entry):
            return str(entry["value"])
        try:
            location = self.table_location(token, fqn)
        except RuntimeError:
            _control_plane_cache_write({})
            raise
        locations[fqn] = {
            "value": location,
            "expires": time.time() + _LOCATION_CACHE_TTL,
        }
        cache["locations"] = locations
        _control_plane_cache_write(cache)
        return location

    def table_version(self, token: str, fqn: str) -> int | None:
        """The table's latest Delta version, from the same UC tables GET the location
        lookup uses — `properties.delta.lastUpdateVersion`. The SQL read engine's idle
        pre-check: one control-plane call (no compute, no DBUs) that answers "are there
        new commits?" without a warehouse statement (reading past the latest version
        errors rather than returning empty, so the pre-check must come first)."""
        response = _with_retry(
            lambda: requests.get(
                f"{self._workspace_url}/api/2.1/unity-catalog/tables/{fqn}",
                headers={"Authorization": f"Bearer {token}"},
                timeout=30,
            )
        )
        if not response.ok:
            raise RuntimeError(
                f"UC REST lookup for {fqn} failed ({response.status_code}): {response.text[:300]}"
            )
        payload = cast("dict[str, object]", response.json())
        properties = cast("dict[str, object]", payload.get("properties") or {})
        raw = properties.get("delta.lastUpdateVersion")
        if raw is None:
            return None
        try:
            return int(str(raw))
        except ValueError:
            return None

    def table_version_cached(self, token: str, fqn: str) -> int | None:
        """table_version(), deliberately NOT disk-cached — unlike the storage location,
        a table's version moves constantly, and a cached one would make the idle check
        under-see fresh commits for up to the TTL (a clicked sync would no-op for ten
        minutes). One ~200ms control-plane call per run buys immediate visibility; the
        watermark can never advance past the table's real head either way."""
        return self.table_version(token, fqn)

    def vended_read_credential(self, token: str, fqn: str) -> dict[str, str]:
        """A short-lived, table-scoped read credential for the delta-rs engine's
        vended mode: UC's temporary table credentials -- an Azure user-delegation
        SAS for the table's own storage path. The sync presents no storage
        identity of its own; the catalog vends the data plane's access, once per
        run (zero DBUs, zero storage RBAC).

        Returns {"location", "account_name", "sas_token"}: the location is the
        table's storage path from the same UC tables GET (fetched fresh, not
        from the location cache -- the credential is scoped to the path, and a
        drop+recreate moves managed tables), the rest are delta-rs storage
        options. The call keys on the table's UC id, not the name (the
        name-keyed request is rejected: `Missing required field: table_id`,
        verified live). The SAS lives ~2h; a sync run is minutes and fetches at
        start, so expiry mid-run is not a practical risk. The credential
        material is never logged and never cached -- unlike the token and the
        location, which are control-plane values."""

        def tables_get() -> requests.Response:
            return requests.get(
                f"{self._workspace_url}/api/2.1/unity-catalog/tables/{fqn}",
                headers={"Authorization": f"Bearer {token}"},
                timeout=30,
            )

        response = _with_retry(tables_get)
        if not response.ok:
            raise RuntimeError(
                f"UC REST lookup for {fqn} failed ({response.status_code}): {response.text[:300]}"
            )
        payload = cast("dict[str, object]", response.json())
        table_id = str(payload.get("table_id") or "")
        location = str(payload.get("storage_location") or "")
        if not table_id or not location:
            raise RuntimeError(
                f"UC REST returned no table_id/storage_location for {fqn}"
            )

        def vend() -> requests.Response:
            return requests.post(
                f"{self._workspace_url}/api/2.1/unity-catalog/temporary-table-credentials",
                headers={"Authorization": f"Bearer {token}"},
                json={"table_id": table_id, "operation": "READ"},
                timeout=30,
            )

        vend_response = _with_retry(vend)
        if not vend_response.ok:
            raise RuntimeError(
                f"UC credential vending for {fqn} failed ({vend_response.status_code}): {vend_response.text[:300]}"
            )
        vend_payload = cast("dict[str, object]", vend_response.json())
        delegation = cast(
            "dict[str, object]", vend_payload.get("azure_user_delegation_sas") or {}
        )
        sas_token = delegation.get("sas_token")
        if not sas_token:
            raise RuntimeError(
                f"UC credential vending for {fqn} returned no azure_user_delegation_sas.sas_token"
            )
        return {
            "location": location,
            "account_name": location.split("@")[1].split(".")[0],
            "sas_token": str(sas_token),
        }

    def clear_location_cache(self) -> None:
        """Delete the on-disk token/location cache (best-effort). A drop+recreate
        moves managed tables to new storage locations, and a cached location
        would point at the dead tables — the sync would pre-check 'no new
        commits' against them and silently no-op until the TTL expired (bit us
        live: reset → insert → sync produced nothing for ten minutes)."""
        try:
            os.remove(_CONTROL_PLANE_CACHE_PATH)
        except OSError:
            pass  # nothing cached (or already gone) — a fresh fetch is the fallback

    @property
    def workspace_url(self) -> str:
        """The workspace URL this API was built against (the iceberg state backend
        derives the UC Iceberg REST endpoint from it)."""
        return self._workspace_url


def _cast_entry(entry: object) -> dict[str, object]:
    return cast("dict[str, object]", entry) if isinstance(entry, dict) else {}


def _cast_locations(locations: object) -> dict[str, object]:
    return cast("dict[str, object]", locations) if isinstance(locations, dict) else {}


def _cache_fresh(entry: dict[str, object]) -> bool:
    expires = entry.get("expires")
    return (
        isinstance(expires, (int, float))
        and expires > time.time()
        and bool(entry.get("value"))
    )


class KafkaClients:
    """The Kafka clients: the admin (the sync's topic check) and the output
    cluster's producer. One credential scheme for both: KAFKA_OUTPUT_*."""

    def admin_client(self) -> AdminClient:
        bootstrap = os.environ.get("KAFKA_OUTPUT_BOOTSTRAP", "")
        if not bootstrap:
            raise ValueError("KAFKA_OUTPUT_BOOTSTRAP must be set")
        conf: dict[str, str | int | float | bool] = {"bootstrap.servers": bootstrap}
        username = os.environ.get("KAFKA_OUTPUT_SASL_USERNAME", "")
        if username:
            conf.update(
                {
                    "security.protocol": "SASL_SSL",
                    "sasl.mechanism": os.environ.get(
                        "KAFKA_OUTPUT_SASL_MECHANISM", "SCRAM-SHA-512"
                    ),
                    "sasl.username": username,
                    "sasl.password": os.environ.get("KAFKA_OUTPUT_SASL_PASSWORD", ""),
                }
            )
        return AdminClient(conf)

    def producer(self) -> Producer:
        """A producer whose TLS/SASL handshake starts now, in librdkafka's
        background threads. The brokers are reached over VPN and connecting
        takes ~9s; creating the producer before the delta reads lets that happen
        off the critical path (a fresh process per run means there is nothing to
        reuse it from)."""
        producer = Producer(kafka_producer_config())
        _ = producer.poll(0)
        return producer


def kafka_producer_config() -> dict[str, str]:
    """The output cluster's client config, shared by the admin and the
    producer: one credential scheme, one place."""
    bootstrap = os.environ.get("KAFKA_OUTPUT_BOOTSTRAP", "")
    if not bootstrap:
        raise ValueError("KAFKA_OUTPUT_BOOTSTRAP must be set")

    conf: dict[str, str] = {"bootstrap.servers": bootstrap}
    username = os.environ.get("KAFKA_OUTPUT_SASL_USERNAME", "")
    if username:
        conf.update(
            {
                "security.protocol": "SASL_SSL",
                "sasl.mechanism": os.environ.get(
                    "KAFKA_OUTPUT_SASL_MECHANISM", "SCRAM-SHA-512"
                ),
                "sasl.username": username,
                "sasl.password": os.environ.get("KAFKA_OUTPUT_SASL_PASSWORD", ""),
            }
        )
    # Volume headroom (100k+ event syncs): compress on the wire, let librdkafka
    # batch briefly (the produce loop's final flush absorbs the linger), and
    # raise the queue ceilings so a large backlog never blocks the enqueuer.
    conf.update(
        {
            "compression.type": "lz4",
            "linger.ms": "50",
            "batch.size": str(1024 * 1024),
            "queue.buffering.max.messages": str(500000),
            "batch.num.messages": str(20000),
        }
    )
    return conf


class SchemaRegistry:
    """The registry client factory. The URL is a config field (an org-specific
    default), so this connection reads no environment."""

    def client(self, url: str) -> SchemaRegistryClient:
        return SchemaRegistryClient({"url": url})


def iceberg_state_catalog(workspace_url: str, warehouse: str):
    """The pyiceberg REST catalog for the iceberg state backend (core/state.py's
    IcebergSyncState): the same service principal, pointed at the workspace's UC
    Iceberg REST endpoint with the catalog name as the warehouse. pyiceberg requests
    vended credentials by default (X-Iceberg-Access-Delegation), so the data plane
    rides the catalog's short-lived tokens — no direct storage identity anywhere.

    Property keys are dash-style per pyiceberg's convention; underscore variants
    (e.g. oauth2_server_uri) are silently ignored and surface as a confusing 401
    from the wrong token endpoint."""
    from pyiceberg.catalog import load_catalog

    return load_catalog(
        "reverse_etl_state",
        **{
            "type": "rest",
            "uri": f"{workspace_url.rstrip('/')}/api/2.1/unity-catalog/iceberg-rest",
            "credential": (
                f"{os.environ['DATABRICKS_AZURE_CLIENT_ID']}:"
                f"{os.environ['DATABRICKS_AZURE_CLIENT_SECRET']}"
            ),
            "oauth2-server-uri": (
                f"https://login.microsoftonline.com/"
                f"{os.environ['DATABRICKS_AZURE_TENANT_ID']}/oauth2/v2.0/token"
            ),
            "scope": _DATABRICKS_AAD_SCOPE,
            "warehouse": warehouse,
        },
    )


def databricks(workspace_url: str) -> DatabricksApi:
    return DatabricksApi(workspace_url)


def kafka() -> KafkaClients:
    return KafkaClients()


def registry() -> SchemaRegistry:
    return SchemaRegistry()
```


---

## core/databricks_sql_reader.py

```python
"""The warehouse read engine (option b): CDF via `table_changes()` over Statement Execution.

The delta-rs engine (core/delta_reader.py) reads CDF from the source's storage location with
the SP's storage identity — the direct-access dependency infra is removing (APR-351 comment
22436461: the sr-poc-cont1 RBAC disappears after the PoC and never comes back). This engine
reads the *same* CDF rows through the workspace's SQL warehouse, so the sync needs nothing
but the SP's catalog-plane identity — the warehouse serves the data, UC serves the
permissions, and no storage credential is ever presented.

Verified primitives (2026-12-11, against the demo's real sources on the risingwave-poc
warehouse — see risingwave-test/docs/poc/REVERSE_ETL_SQL_READER_DESIGN.md):

- `table_changes(fqn, since)` returns exactly the rows delta-rs reconstructs (data columns +
  _change_type/_commit_version/_commit_timestamp); the version space is identical, start
  inclusive — the caller resumes from `last_version + 1` exactly as the delta-rs path does.
- Reading past the latest version raises DELTA_CDC_START_VERSION_AFTER_LATEST instead of
  returning empty, so the idle check is a pre-check against the table's latest version —
  served from the UC tables API (`properties.delta.lastUpdateVersion`), the same endpoint
  the location lookup already disk-caches.
- Reading from version 0 on a table older than the 7-day retention fails
  (DELTA_UNSUPPORTED_TIME_TRAVEL_BEYOND_DELETED_FILE_RETENTION_DURATION), so the first run
  reads a snapshot (`SELECT * FROM fqn`) recorded at the latest version — no time travel.
- A 50k-row single-commit result is one 4.5MB response, chunked by size; the client follows
  `next_chunk_index` and verifies the collected count against the manifest (the silent
  partial-chunk lesson, found live 2026-10-07).

Everything downstream of the rows (Debezium envelopes, watermark guard, state backends,
targets) is engine-agnostic and untouched.
"""

import json
import os
import time
from collections.abc import Callable, Iterator
from typing import cast, final

import requests

from ..components.cdf_sync.config import CdfSyncConfig
from .connections import DatabricksApi
from .delta_reader import CdfRow
from .warehouse_meter import record as _record_warehouse
from .wire import (
    CHANGE_TYPE_COLUMN,
    COMMIT_TIMESTAMP_COLUMN,
    COMMIT_VERSION_COLUMN,
    DATE,
    ZONED_TIMESTAMP,
    RowField,
)

# information_schema's data_type → the connect type the wire maps to Avro/JSON with.
# Compound types (struct/map/array) travel as plain strings, same as the delta-rs engine
# maps them ("Anything compound travels as a plain string").
_CONNECT_TYPE_BY_SQL_TYPE: dict[str, str] = {
    "tinyint": "int8",
    "smallint": "int16",
    "int": "int32",
    "integer": "int32",
    "bigint": "int64",
    "long": "int64",
    "float": "float",
    "real": "float",
    "double": "double",
    "boolean": "boolean",
    "string": "string",
    "varchar": "string",
    "char": "string",
    "timestamp": ZONED_TIMESTAMP,
    "date": DATE,
}

# The statement client's timing: 50s inline wait (the API holds the HTTP open), then poll
# every 5s to a 600s deadline, cancelling on timeout so the warehouse stops billing for a
# result nobody reads. The Jobotron ran exactly these values in production.
_INLINE_WAIT = "50s"
_POLL_INTERVAL = 5
_POLL_DEADLINE = 600

_TERMINAL_STATES = ("SUCCEEDED", "FAILED", "CANCELED", "CLOSED")


def _as_dict(value: object) -> dict[str, object]:
    return cast("dict[str, object]", value)


@final
class StatementExecution:
    """The Statement Execution API client: submit, poll to a terminal state, fetch every
    result chunk. One instance per sync run, built on the databricks connection the sync
    already carries (workspace URL + cached token) — no extra configuration."""

    _databricks: DatabricksApi
    _token: str

    def __init__(self, databricks: DatabricksApi, token: str) -> None:
        self._databricks = databricks
        self._token = token

    def _headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self._token}"}

    def run(self, statement: str, warehouse_id: str) -> list[dict[str, object]]:
        """Run one statement to completion and return its rows as dicts, in the manifest's
        column order. A missing warehouse_id fails here, at call time, naming the variable
        — the config never carries it (one defs.yaml still deploys to stg and prd). Every
        statement's measured wall time lands in the warehouse meter (warehouse_meter),
        which the sync asset reports as run metadata."""
        return list(self.run_iter(statement, warehouse_id))

    def run_iter(
        self, statement: str, warehouse_id: str
    ) -> Iterator[dict[str, object]]:
        """Run one statement and YIELD its rows as dicts, result chunk by result chunk —
        the consumer works each chunk while the next downloads, so memory is one result
        chunk, not the whole result. Same statement contract as run() (the warehouse-id
        check, the metering); the manifest's total_row_count is verified when the stream
        is EXHAUSTED, so a short read raises there — after earlier chunks were already
        yielded. A caller that produces per chunk may therefore have emitted rows for a
        statement that turned out incomplete; that is safe by the sync's replay contract
        (the watermark moves only after everything is produced, and consumers upsert by
        key, so the next sync replays the same versions and converges)."""
        if not warehouse_id:
            raise ValueError(
                "DATABRICKS_WAREHOUSE_ID is required for read_engine 'databricks_sql' (the CDF read runs on a SQL warehouse); set it in the environment"
            )
        started = time.monotonic()
        try:
            response = self._submit(statement, warehouse_id)
            status = _as_dict(response.get("status") or {})
            state = str(status.get("state") or "")
            if state not in _TERMINAL_STATES:
                response = self._poll(response)
                status = _as_dict(response.get("status") or {})
            if str(status.get("state") or "") != "SUCCEEDED":
                error = _as_dict(status.get("error") or {})
                message = str(error.get("message") or "")
                raise RuntimeError(
                    f"Statement failed: {status}{': ' + message if message else ''}"
                )
            manifest = _as_dict(response.get("manifest") or {})
            schema = _as_dict(manifest.get("schema") or {})
            columns = [
                str(column.get("name"))
                for column in cast(
                    "list[dict[str, object]]", schema.get("columns") or []
                )
            ]
            count = 0
            for chunk_rows in self._result_chunks(response):
                count += len(chunk_rows)
                for row in chunk_rows:
                    yield dict(zip(columns, row, strict=True))
            self._verify_complete(manifest, count)
        finally:
            _record_warehouse(time.monotonic() - started)

    def _submit(self, statement: str, warehouse_id: str) -> dict[str, object]:
        resp = requests.post(
            f"{self._databricks.workspace_url}/api/2.0/sql/statements",
            headers=self._headers(),
            json={
                "statement": statement,
                "warehouse_id": warehouse_id,
                "wait_timeout": _INLINE_WAIT,
                "format": "JSON_ARRAY",
                "disposition": "EXTERNAL_LINKS",
            },
            timeout=60,
        )
        if not resp.ok:
            raise RuntimeError(
                f"Statement Execution submit failed ({resp.status_code}): {resp.text[:300]}"
            )
        return _as_dict(cast("object", resp.json()))

    def _cancel(self, statement_id: str) -> None:
        try:
            _ = requests.post(
                f"{self._databricks.workspace_url}/api/2.0/sql/statements/{statement_id}/cancel",
                headers=self._headers(),
                timeout=30,
            )
        except requests.RequestException:
            pass  # best-effort: the original failure still propagates

    def _poll(self, response: dict[str, object]) -> dict[str, object]:
        statement_id = str(response["statement_id"])
        deadline = time.monotonic() + _POLL_DEADLINE
        while time.monotonic() < deadline:
            time.sleep(_POLL_INTERVAL)
            resp = requests.get(
                f"{self._databricks.workspace_url}/api/2.0/sql/statements/{statement_id}",
                headers=self._headers(),
                timeout=30,
            )
            if not resp.ok:
                raise RuntimeError(
                    f"Statement poll for {statement_id} failed ({resp.status_code}): {resp.text[:300]}"
                )
            response = _as_dict(cast("object", resp.json()))
            status = _as_dict(response.get("status") or {})
            if str(status.get("state") or "") in _TERMINAL_STATES:
                return response
        self._cancel(statement_id)
        raise TimeoutError(
            f"Statement {statement_id} did not reach a terminal state within {_POLL_DEADLINE}s -- cancelled"
        )

    def _result_chunks(
        self, response: dict[str, object]
    ) -> Iterator[list[list[object]]]:
        """Each result chunk's RAW rows, in manifest order.

        The API returns a large result in chunks and the first response holds only the
        first one; without the others a CDF read is silently partial and the watermark
        moves past rows that were never read (found live 2026-10-07: 49,152 of 80,300
        delete events). EXTERNAL_LINKS results hand the payload as presigned URLs — those
        are fetched WITHOUT the Authorization header (the header breaks the signature).

        Coverage is driven by the manifest's `total_chunk_count` (verified live
        2026-12-12 on a 150k-row CDF read: the first response's `external_links` lists
        ONLY chunk 0's link — chunks 1..n are minted per GET of
        `/result/chunks/{index}`, whose payload carries the links at the TOP level,
        unwrapped), with the inline `next_chunk_index` chain (the 2026-10 shape) still
        followed when the manifest carries no chunk count. A chunk's rows arrive either
        inline (`data_array`) or behind its presigned link."""
        result = _as_dict(response.get("result") or {})
        manifest = _as_dict(response.get("manifest") or {})
        covered: set[int] = set()

        def _download(link: dict[str, object]) -> list[list[object]]:
            dl = requests.get(str(link["external_link"]), timeout=120)
            if not dl.ok:
                raise RuntimeError(
                    f"Downloading result chunk {link.get('chunk_index')} failed ({dl.status_code})"
                )
            # The presigned payload is a JSON array of rows (verified: one 4.5MB
            # link carried all 50k rows).
            return cast(
                "list[list[object]]",
                json.loads(dl.content.decode("utf-8-sig")),
            )

        def _chunk_rows(payload: dict[str, object]) -> list[list[object]]:
            """One chunk's rows, wherever the API put them: an inline `data_array`, or
            presigned links under `result` (the first response's shape) or at the top
            level (a chunk GET's shape)."""
            source = _as_dict(payload.get("result") or payload)
            if "data_array" in source:
                return list(cast("list[list[object]]", source["data_array"]))
            links = source.get("external_links")
            if links is None and "external_link" in source:
                links = [source["external_link"]]
            out: list[list[object]] = []
            for link in cast("list[dict[str, object]]", links or []):
                out.extend(_download(link))
            return out

        if "data_array" in result:
            yield cast("list[list[object]]", result["data_array"])
            covered.add(0)
        for link in cast("list[dict[str, object]]", result.get("external_links") or []):
            index = int(cast("int", link.get("chunk_index") or 0))
            if index in covered:
                continue  # the inline data_array already delivered this chunk
            yield _download(link)
            covered.add(index)
        next_index = result.get("next_chunk_index")
        chunk_count = int(cast("int", manifest.get("total_chunk_count") or 0))
        while True:
            pending: int | None = None
            if next_index is not None and int(cast("int", next_index)) not in covered:
                pending = int(cast("int", next_index))
            elif chunk_count and any(i not in covered for i in range(chunk_count)):
                pending = min(i for i in range(chunk_count) if i not in covered)
            if pending is None:
                break
            resp = requests.get(
                f"{self._databricks.workspace_url}/api/2.0/sql/statements/"
                + f"{response['statement_id']}/result/chunks/{pending}",
                headers=self._headers(),
                timeout=60,
            )
            if not resp.ok:
                raise RuntimeError(
                    f"Fetching result chunk {pending} failed ({resp.status_code}): {resp.text[:300]}"
                )
            chunk = cast("dict[str, object]", resp.json())
            yield _chunk_rows(chunk)
            covered.add(pending)
            wrapped = _as_dict(chunk.get("result") or {})
            next_index = wrapped.get("next_chunk_index", chunk.get("next_chunk_index"))

    @staticmethod
    def _verify_complete(manifest: dict[str, object], count: int) -> None:
        """The completeness check: the manifest's total must match what was read —
        the silent partial-chunk lesson may never resurface as a moved watermark
        over unread rows (2026-10-07)."""
        total = manifest.get("total_row_count")
        truncated = manifest.get("truncated")
        if truncated or (total is not None and count != int(cast("int", total))):
            raise RuntimeError(
                f"Incomplete result: read {count} row(s), manifest total_row_count={total}, truncated={truncated}"
            )


# The engine's client seam: tests patch this module attribute instead of the network.
_client: Callable[[DatabricksApi, str], StatementExecution] = StatementExecution


def _statement_client(databricks: DatabricksApi, token: str) -> StatementExecution:
    """The client instance a read uses — module-level indirection so the offline tests
    swap it without touching the callers."""
    return _client(databricks, token)


def _warehouse_id() -> str:
    return os.environ.get("DATABRICKS_WAREHOUSE_ID", "")


def get_current_version(databricks: DatabricksApi, token: str, fqn: str) -> int:
    """The source's latest Delta version, from the warehouse's DESCRIBE HISTORY — the
    authority. The UC tables API's `properties.delta.lastUpdateVersion` was the original
    source (a ~200ms control-plane call), but on catalogManaged tables it LAGS commits by
    minutes (found live 2026-12-12: the property said version 1 while DESCRIBE HISTORY
    showed 4 — warehouse commits invisible to the property), silently idling syncs on
    fresh commits and truncating read ranges. The idle check therefore costs one ~1s
    statement — accepted: the sync already budgets 1–2 warehouse statements."""
    client = _statement_client(databricks, token)
    identifier = ".".join(f"`{part}`" for part in fqn.split("."))
    rows = client.run(
        f"SELECT max(version) AS v FROM (DESCRIBE HISTORY {identifier})",
        _warehouse_id(),
    )
    if not rows:
        raise RuntimeError(f"DESCRIBE HISTORY returned no rows for {fqn}")
    version = rows[0].get("v")
    if version is None:
        raise RuntimeError(f"DESCRIBE HISTORY returned no version for {fqn}")
    return int(cast("int", version))


def get_row_fields(databricks: DatabricksApi, token: str, fqn: str) -> list[RowField]:
    """The source's columns via the warehouse's information_schema — (name, connect type,
    nullable) per column, the same contract the delta-rs engine serves. Delta
    columnMapping ids are invisible on every SQL surface, so the SQL engine's schema has
    no ids: renames surface as drop + add (the documented trade-off — see the design doc's
    §3), which the guard already treats as the unmapped-table behaviour."""
    client = _statement_client(databricks, token)
    catalog, schema, table = fqn.split(".")
    # information_schema is per-catalog in UC: query the SOURCE's catalog's schema
    # (the statement runs without a catalog context, so an unqualified
    # information_schema.columns would show the warehouse default catalog only).
    rows = client.run(
        f"SELECT column_name, full_data_type, is_nullable FROM {catalog}.information_schema.columns WHERE table_schema = '{schema}' AND table_name = '{table}' ORDER BY ordinal_position",
        _warehouse_id(),
    )
    if not rows:
        raise RuntimeError(f"No columns found for {fqn} in information_schema")
    fields: list[RowField] = []
    for row in rows:
        sql_type = str(row["full_data_type"]).lower()
        nullable = str(row["is_nullable"]).upper() == "YES"
        fields.append(
            (
                str(row["column_name"]),
                _CONNECT_TYPE_BY_SQL_TYPE.get(sql_type, "string"),
                nullable,
            )
        )
    return fields


def _quoted(fqn: str) -> str:
    """The fqn as table_changes() wants it: a single-quoted STRING literal (the TVF
    takes the table name, not a table reference — backticked identifiers resolve as a
    column and fail with UNRESOLVED_COLUMN)."""
    return "'" + fqn.replace("'", "''") + "'"


def _as_cdf_row(row: dict[str, object], version: object, change_type: object) -> CdfRow:
    """One warehouse row in the CdfRow contract: the data columns plus the three CDF
    metadata columns, the version cast to int (the Statement Execution API returns
    every value as a string regardless of its SQL type)."""
    return {
        **{
            k: v
            for k, v in row.items()
            if k
            not in (
                CHANGE_TYPE_COLUMN,
                COMMIT_VERSION_COLUMN,
                COMMIT_TIMESTAMP_COLUMN,
            )
        },
        CHANGE_TYPE_COLUMN: change_type,
        COMMIT_VERSION_COLUMN: int(cast("int", version))
        if version is not None
        else None,
        COMMIT_TIMESTAMP_COLUMN: row.get(COMMIT_TIMESTAMP_COLUMN),
    }


def iter_changes(
    cfg: CdfSyncConfig,
    databricks: DatabricksApi,
    token: str,
    fqn: str,
    since_version: int,
    until_version: int,
) -> Iterator[CdfRow]:
    """The CDF rows for the inclusive version range, ordered by _commit_version, YIELDED
    as the warehouse delivers each result chunk — read_changes' row stream without the
    whole-range materialization. Same statement, same order, same completeness check
    (at stream exhaustion — see StatementExecution.run_iter for the replay-safety
    argument). Timestamps arrive as the warehouse's ISO strings, already in the
    contract's format; the wire's coercion handles the rest. The ORDER BY is
    load-bearing: without it the warehouse returns the rows in arbitrary order, an
    update can precede its own create on the wire, and consumers applying in offset
    order resurrect deleted rows (found live 2026-12-12: the demo's seed produced
    {'u':1,'d':1,'c':3} and the targets kept `second` + a deleted `third`)."""
    del cfg  # signature parity with the delta-rs engine's read_changes
    client = _statement_client(databricks, token)
    rows = client.run_iter(
        f"SELECT * FROM table_changes({_quoted(fqn)}, {since_version}, {until_version}) ORDER BY _commit_version",
        _warehouse_id(),
    )
    for row in rows:
        yield _as_cdf_row(
            row, row.get(COMMIT_VERSION_COLUMN), row.get(CHANGE_TYPE_COLUMN)
        )


def rows_match_fields(rows: list[CdfRow], fields: list[RowField]) -> bool:
    """Whether CDF rows carry exactly the data columns in the run's cached schema.
    StatementExecution builds every row from the result manifest, so the first row
    validates the whole result; empty results have no event envelope to validate."""
    if not rows:
        return True
    metadata = {
        CHANGE_TYPE_COLUMN,
        COMMIT_VERSION_COLUMN,
        COMMIT_TIMESTAMP_COLUMN,
    }
    return set(rows[0]) == {name for name, _type, _nullable in fields} | metadata


def read_changes(
    cfg: CdfSyncConfig,
    databricks: DatabricksApi,
    token: str,
    fqn: str,
    since_version: int,
    until_version: int,
) -> list[CdfRow]:
    """The CDF rows for the inclusive version range, materialized — list(iter_changes).
    One statement per range; prefer iter_changes when the caller can produce per
    chunk (the sync's streamed snapshot does)."""
    return list(iter_changes(cfg, databricks, token, fqn, since_version, until_version))


def iter_snapshot_rows(
    cfg: CdfSyncConfig,
    databricks: DatabricksApi,
    token: str,
    fqn: str,
    version: int,
) -> Iterator[CdfRow]:
    """The table's current snapshot as insert rows recorded at `version`, YIELDED per
    result chunk — the first-run read without the whole-table materialization (the
    driver's memory is one result chunk, so a huge first run is bounded by the
    warehouse's statement deadline, not Python). `table_changes` from version 0 fails
    past the 7-day retention, so the first run never time-travels: it reads what the
    table holds now and baselines the watermark at the latest version (the same
    decision the delta-rs engine makes when history has aged out, minus the failed
    attempt)."""
    del cfg  # signature parity with the delta-rs engine's read_changes
    client = _statement_client(databricks, token)
    identifier = ".".join(f"`{part}`" for part in fqn.split("."))
    rows = client.run_iter(f"SELECT * FROM {identifier}", _warehouse_id())
    for row in rows:
        yield {
            **row,
            CHANGE_TYPE_COLUMN: "insert",
            COMMIT_VERSION_COLUMN: version,
            COMMIT_TIMESTAMP_COLUMN: None,
        }


def snapshot_rows(
    cfg: CdfSyncConfig,
    databricks: DatabricksApi,
    token: str,
    fqn: str,
    version: int,
) -> list[CdfRow]:
    """The table's current snapshot materialized — list(iter_snapshot_rows). Prefer
    iter_snapshot_rows when the caller can produce per chunk."""
    return list(iter_snapshot_rows(cfg, databricks, token, fqn, version))
```


---

## core/delta_reader.py

```python
"""delta-rs backend for the reverse-ETL syncs: the change feed reconstructed from
snapshot diffs alone -- no CDF read, no Spark, no warehouse scans.

Replaces both former backends -- the Databricks SQL path (table_changes(), DBUs)
and the OSS Spark path (a local JVM reading the change feed) -- with version-range
reconstruction on delta-rs alone:

    for each commit version v in the requested range:
        diff the snapshot at v-1 against the snapshot at v
        -> insert / delete / update_preimage + update_postimage rows

which is exactly what Spark's readChangeFeed does internally for tables without
the CDF table feature -- it reconstructs changes by diffing versions too. The
reconstruction needs no CDF read at all (delta-rs grew a CdfLoadBuilder later,
but per-version snapshot diffing is what makes the file-pair fast path
possible): no warehouse, and no JVM -- per commit version, either just the new
files' rows
(append-only commits) or two column-pruned snapshot scans and a dict diff
(rewrites).
Per-version diffing is required for correctness: a key deleted in one
commit and reinserted in the next must emit both events, which an endpoint diff
over a range would net out to nothing.

Row contract (identical to what table_changes()/readChangeFeed produced, so
to_debezium_events() and everything downstream is unchanged):
- one dict per CDF row; payload values typed (int/bool/str), every TIMESTAMP
  column rendered as a microsecond UTC string (_PY_MICROSECOND_TIMESTAMP_FORMAT);
- `_change_type` in {insert, update_preimage, update_postimage, delete};
- `_commit_version` int, `_commit_timestamp` formatted the same way;
- rows ordered by `_commit_version` (required: consumers apply events for the
  same key oldest-to-newest); within one version order is irrelevant --
  to_debezium_events() groups preimages/postimages by key and pairs them
  positionally.

Writes stay out of this module by design: the watermark state lives in Postgres
(reverse_etl_sync_state -- private bookkeeping nothing in Databricks reads), so a
sync has ZERO Databricks warehouse touches: reads (the expensive part) are
delta-rs and free, and the watermark advances through one small Postgres INSERT
(write_state in the sync module). The state used to be a Delta table next to
the source -- delta-rs could read but not commit to the warehouse-created table
(this runtime stamps rowTracking and domainMetadata writer features delta-rs
1.6 refuses), which is why the write was SQL and metered; the Postgres move
deleted that last cost along with the table's protocol constraints.

Memory profile, two paths: an **append-only commit reads only its new files**
(constant memory per version -- the 1M-row bulk load syncs at ~100k rows of
working set per chunk), while a **rewritten-files commit diffs two full
cumulative snapshots** (materialized lazily, then carried forward). For a table
whose history is append-heavy -- the common production shape -- memory stays at
the commit size; a table that rewrites everything in every commit is the honest
limit of snapshot reconstruction, and REVERSE_ETL_CDF_CHUNK_VERSIONS bounds how
many versions accumulate before they stream to Kafka.
"""

import datetime
import io
import json
import re
from collections.abc import Sequence
from typing import cast

import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq
import requests
from deltalake import DeltaTable

from ..components.cdf_sync.config import CdfSyncConfig
from .connections import azure_storage_options
from .wire import (
    CHANGE_TYPE_COLUMN,
    COMMIT_TIMESTAMP_COLUMN,
    COMMIT_VERSION_COLUMN,
    DATE,
    ZONED_TIMESTAMP,
    RowField,
)

# Delta/Spark schema types -> Kafka Connect types, same semantics as the SQL
# path's map: anything not listed travels as a plain string. Delta's type names
# match Spark's typeName() for the common primitives ('long', 'string',
# 'timestamp', ...), which is why the same map served the Spark backend
# unchanged.
_CONNECT_TYPE_BY_DELTA_TYPE = {
    "byte": "int8",
    "short": "int16",
    "integer": "int32",
    "long": "int64",
    "float": "float",
    "double": "double",
    "boolean": "boolean",
    "string": "string",
    "timestamp": ZONED_TIMESTAMP,
    "date": DATE,
}

# The SQL path rendered timestamps with the Java pattern
# ("yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'" -> "2026-10-18T17:26:36.779212Z"); the
# strftime equivalent for Python datetimes out of delta-rs (always UTC instants,
# hence the literal Z).
_PY_MICROSECOND_TIMESTAMP_FORMAT = "%Y-%m-%dT%H:%M:%S.%f"

type CdfRow = dict[str, object]


def _format_timestamp(value: object) -> str:
    """One TIMESTAMP value -> the SQL path's exact microsecond UTC string."""
    if not isinstance(value, datetime.datetime):
        return str(value)
    if value.tzinfo is not None:
        value = value.astimezone(datetime.UTC).replace(tzinfo=None)
    return value.strftime(_PY_MICROSECOND_TIMESTAMP_FORMAT) + "Z"


def _format_commit_timestamp(timestamp_ms: int) -> str:
    """A commit's timestamp (epoch milliseconds, from the delta log) in the same
    microsecond format -- CDF's _commit_timestamp is the commit's own timestamp,
    and the SQL path rendered it with the same date_format as payload columns."""
    moment = datetime.datetime.fromtimestamp(timestamp_ms / 1000, tz=datetime.UTC)
    return moment.strftime(_PY_MICROSECOND_TIMESTAMP_FORMAT) + "Z"


# The source's storage credential for the vended mode: {"account_name",
# "sas_token"} -- UC vends a table-scoped read credential per run (see
# DatabricksApi.vended_read_credential), so the sync presents no storage
# identity of its own and the run costs zero DBUs. None restores the default
# service-principal contract (azure_storage_options). Module-level like the
# warehouse meter: the engine builds fresh handles per call, so only a
# process-wide setting sees the whole run, and Dagster's multiprocess executor
# keeps each step's process to itself. The sync sets it once per run, next to
# the meter reset; the credential rides in process memory for the run's
# duration -- the same exposure as the service principal's env credentials the
# default mode reads.
_vended_credential: dict[str, str] | None = None


def set_vended_credential(credential: dict[str, str] | None) -> None:
    """Point the engine's reads at a vended, table-scoped credential ({"account_name",
    "sas_token"}), or None to restore the default service-principal contract."""
    global _vended_credential
    _vended_credential = dict(credential) if credential else None


def _options(location: str) -> dict[str, str]:
    """Storage options for a DeltaTable handle: the vended credential when set,
    else the env service principal."""
    if _vended_credential is not None:
        return dict(_vended_credential)
    return azure_storage_options(location)


class _VendedBytes(io.BytesIO):
    """BytesIO with the readall() the pafs handles carry -- pyright's stubs do not
    surface it through BytesIO, and the raw-read call sites are shared."""

    def readall(self) -> bytes:
        return self.getvalue()


class _VendedFileReader:
    """The raw-file reader for the vended mode, shaped like the one
    pafs.FileSystem method the call sites use (open_input_stream).

    pyarrow's AzureFileSystem cannot serve this: it mangles SAS tokens -- the
    token lands in the request as a path segment instead of the query string
    (verified live 2026-12-13). The vended mode reads files over plain HTTPS
    GETs with the SAS as the query, the same pattern as the SQL reader's
    presigned chunk downloads: no Authorization header on the request (the
    header breaks a signed URL), and the container in the path -- a path
    without it fails the signature (also verified live, by the 403s that
    taught this)."""

    _account_name: str
    _sas_token: str

    def __init__(self, account_name: str, sas_token: str) -> None:
        self._account_name = account_name
        self._sas_token = sas_token

    def open_input_stream(self, path: str) -> _VendedBytes:
        url = f"https://{self._account_name}.dfs.core.windows.net/{path}?{self._sas_token}"
        response = requests.get(url, timeout=300)
        if response.status_code != 200:
            raise RuntimeError(
                f"vended read of .../{path.rsplit('/', 1)[-1]} failed ({response.status_code}): {response.text[:200]}"
            )
        return _VendedBytes(response.content)


def _open(location: str) -> DeltaTable:
    return DeltaTable(location, storage_options=_options(location))


def _row_fields_from_delta(delta: DeltaTable, location: str) -> list[RowField]:
    """Row fields from an already-open handle, so related reads share its snapshot."""
    fields = delta.schema().fields
    row_fields: list[RowField] = []
    for field in fields:
        type_name = getattr(
            field.type, "type", None
        )  # PrimitiveType carries the Delta name; compound types don't
        row_fields.append(
            (
                field.name,
                _CONNECT_TYPE_BY_DELTA_TYPE.get(str(type_name), "string"),
                field.nullable,
            )
        )
    if not row_fields:
        raise RuntimeError(f"No columns found in the Delta schema at {location}")
    return row_fields


def get_row_fields(location: str, version: int | None = None) -> list[RowField]:
    """The source table's columns via delta-rs -- (name, connect type, nullable)
    per column, the same contract the information_schema read served.

    `version=None` reads the current snapshot; a version pins the read to that
    commit -- the sync pins it to the same version as the data it read, because
    a commit landing between the data read and the schema read would name the
    envelope's columns with the newer schema and silently null out every value
    under a renamed column (coerce_row projects by row.get(name)).

    Anything compound (struct/map/array) travels as a plain string, exactly as
    the Spark variant mapped StructType."""
    delta = (
        _version_handle(location, version) if version is not None else _open(location)
    )
    return _row_fields_from_delta(delta, location)


def get_current_version(location: str, session: DeltaReadSession | None = None) -> int:
    """The table's latest committed version (DESCRIBE HISTORY LIMIT 1 equivalent)."""
    return (session.current() if session is not None else _open(location)).version()


_VERSION_LOAD_FAILURE = re.compile(
    # "No table version found." is deltalake >=1.7's message for a version the log
    # has aged out; the rest cover 1.6-era and storage-side wordings. "Max catalog
    # version" is the kernel's refusal to load any version whose metadata carries
    # UC's catalogManaged feature (delta-io/delta-rs#4549): UC auto-upgrades managed
    # tables at CREATE, the feature stays in every version below the commit that
    # drops it, and those versions are permanently unloadable to this reader — so
    # the earliest-version search must read the refusal as "history not readable"
    # and let the caller baseline, exactly as it does for aged-out retention.
    "status.*404|does not exist|not found|no valid|Cannot find|cannot load|earliest|truncated|expired|No files in log segment|table version found|Max catalog version",
    re.IGNORECASE,
)


def get_earliest_available_version(location: str) -> int:
    """Earliest version still loadable from the table's transaction log (full
    DESCRIBE HISTORY equivalent), by bisection on load_as_version().

    What "loadable" means here is exactly what this reader needs: a version the
    reconstruction can read as a snapshot, whether through commit files or a
    checkpoint. 0 means the log's full history is intact and a first-run backfill
    can reconstruct everything; anything greater means history has aged out and
    the sync baselines instead of backfilling a silently incomplete picture."""
    delta = _open(location)
    latest = delta.version()
    if latest <= 0:
        return max(latest, 0)
    lo, hi = 0, latest
    while lo < hi:
        mid = (lo + hi) // 2
        try:
            delta.load_as_version(mid)
        except Exception as e:
            if not _VERSION_LOAD_FAILURE.search(str(e)):
                raise
            lo = mid + 1
        else:
            hi = mid
    delta.load_as_version(latest)  # leave the handle on the current snapshot
    return lo


def _column_ids_from_delta(delta: DeltaTable) -> dict[str, int]:
    """Column-mapping ids from an already-open handle."""
    ids: dict[str, int] = {}
    for field in delta.schema().fields:
        if field.metadata and "delta.columnMapping.id" in field.metadata:
            ids[field.name] = int(cast("str", field.metadata["delta.columnMapping.id"]))
    return ids


def get_column_ids(location: str, version: int | None = None) -> dict[str, int]:
    """{column name: delta.columnMapping.id}, read via delta-rs.

    The mapping id is stable across RENAME COLUMN while the name changes, which is
    how the sync tells a rename from a drop. The ids live in the schema's per-field
    metadata: Spark's DataFrame schema strips it (verified live back when the sync
    ran on OSS Delta Spark -- the plain load and the change-feed read both returned
    empty field metadata), but delta-rs
    preserves it, so this is a ~0.2s local read replacing the multi-second Spark
    JVM log-scan it replaced. Returns {} when the table has no column mapping;
    callers then treat renames as drop + add. The optional version pins the read
    to that commit, for the same reason get_row_fields pins."""
    delta = (
        _version_handle(location, version) if version is not None else _open(location)
    )
    return _column_ids_from_delta(delta)


class DeltaReadSession:
    """Run-scoped Delta metadata: one current handle, one handle per exact version,
    and one history map. Version handles never cross versions; the current handle's
    history is shared because delta-rs mislabels history on pinned handles."""

    location: str

    def __init__(self, location: str) -> None:
        self.location = location
        self._current_handle: DeltaTable | None = None
        self._version_handles: dict[int, DeltaTable] = {}
        self._commit_timestamps: dict[int, str] | None = None

    def current(self) -> DeltaTable:
        if self._current_handle is None:
            self._current_handle = _open(self.location)
        return self._current_handle

    def at(self, version: int) -> DeltaTable:
        if version not in self._version_handles:
            self._version_handles[version] = _version_handle(self.location, version)
        return self._version_handles[version]

    def commit_timestamps(self) -> dict[int, str]:
        if self._commit_timestamps is None:
            self._commit_timestamps = {
                int(cast("int", entry["version"])): _format_commit_timestamp(
                    int(cast("int", entry["timestamp"]))
                )
                for entry in cast(
                    "list[dict[str, object]]",
                    cast("object", self.current().history()),
                )
            }
        return self._commit_timestamps


def get_schema(
    location: str,
    version: int | None = None,
    session: DeltaReadSession | None = None,
) -> tuple[list[RowField], dict[str, int]]:
    """Row fields and column-mapping ids from ONE handle at the same pinned version.

    The sync caches this pair per version for the run: schema splitting, envelope
    construction and the final state read must agree, but must not reopen the same
    snapshot once per consumer. A fresh handle is still constructed for every new
    version -- version pinning remains the consistency boundary."""
    if session is not None:
        delta = session.at(version) if version is not None else session.current()
    else:
        delta = (
            _version_handle(location, version)
            if version is not None
            else _open(location)
        )
    return _row_fields_from_delta(delta, location), _column_ids_from_delta(delta)


def _physical_rename_map(delta: DeltaTable) -> dict[str, str]:
    """{physical name: logical name} per column, from the schema's
    delta.columnMapping.physicalName metadata. Empty when the table has no
    column mapping (physical names are the logical names)."""
    rename: dict[str, str] = {}
    for field in delta.schema().fields:
        if field.metadata and "delta.columnMapping.physicalName" in field.metadata:
            rename[
                str(cast("object", field.metadata["delta.columnMapping.physicalName"]))
            ] = field.name
    return rename


def _version_handle(location: str, version: int) -> DeltaTable:
    """A DeltaTable pinned to exactly this version -- a fresh handle per read.

    Constructing at the version keeps schema, add actions and data consistent
    by construction: everything the versioned reads derive from the handle
    (logical column order, physical rename map, file set, snapshot) comes from
    one snapshot, with no dependence on how a reused handle refreshes its
    cached state across load_as_version() jumps.

    Note the one delta-rs quirk this does NOT fix (see read_changes): history()
    on a version-pinned handle returns the full log with version fields offset
    by the pin -- per-version commit metadata must come from a current handle's
    history(), keyed by each entry's version field."""
    return DeltaTable(location, storage_options=_options(location), version=version)


def _format_rows(
    rows: list[CdfRow], timestamp_columns: list[str], date_columns: Sequence[str] = ()
) -> None:
    """Timestamps become the contract's microsecond strings IN PLACE, before any
    comparison or envelope building, so a datetime-vs-formatted-string mismatch
    can never read as a change. Idempotent (formatted values are not datetimes).
    DATE columns become their ISO strings the same way -- the SQL path's rows
    carried dates as strings (the warehouse JSON), and a datetime.date would
    neither diff cleanly nor serialize."""
    for row in rows:
        for column in timestamp_columns:
            if row.get(column) is not None:
                row[column] = _format_timestamp(row[column])
        for column in date_columns:
            value = row.get(column)
            if isinstance(value, datetime.date) and not isinstance(
                value, datetime.datetime
            ):
                row[column] = value.isoformat()


def _read_files_as_rows(
    delta: DeltaTable,
    azure: pafs.FileSystem | _VendedFileReader,
    container: str,
    uris: list[str],
    timestamp_columns: list[str],  # pyright: ignore[reportUnusedParameter] -- the source's signature; formatting is the caller's job
    masks: dict[str, list[bool]] | None = None,
    partition_values: dict[str, dict[str, object]] | None = None,
) -> list[CdfRow]:
    """Rows of specific parquet data files, with the columnMapping physical->logical
    rename applied. delta-rs 1.6 does not apply the rename for warehouse-written
    column-mapped tables (verified live, deltalake 1.6, default pyarrow engine):
    to_pyarrow_table() returned the logical schema with every value None.
    1.7's datafusion engine (the reader's engine) returns real values, so the
    all-None detection in _snapshot_rows no longer triggers -- kept as a safety net. Columns the files carry beyond the logical
    schema (CDF's _change_type/__is_cdc sidecars on files written by an UPDATE)
    are dropped. Timestamp formatting is the caller's job (_format_rows).

    `masks` optionally maps a file URI to its deletion-vector keep-mask (one bool
    per row, True = live, padded to the file's row count -- delta-rs's
    deletion_vectors() contract). The mask is applied after the read, so
    DV-deleted rows never reach the diff; files without a DV are absent from
    the mapping and read unfiltered.

    `partition_values` optionally maps a file URI to {partition column: typed
    value} -- partition columns live in the file PATHS, not in the files, so
    raw reads come back without them and the caller injects them (see
    _partition_values)."""
    rename = _physical_rename_map(delta)
    logical_order = [field.name for field in delta.schema().fields]
    tables: list[pa.Table] = []
    for uri in uris:
        path = uri.split(".dfs.core.windows.net/", 1)[1]
        with azure.open_input_stream(f"{container}/{path}") as handle:
            file_table = pq.read_table(io.BytesIO(handle.readall()))  # pyright: ignore[reportUnknownMemberType] -- pyarrow-stubs leave pq partially typed
        if rename:
            file_table = file_table.rename_columns(
                [rename.get(name, name) for name in file_table.column_names]
            )
        file_table = file_table.select(  # pyright: ignore[reportUnknownMemberType] -- pyarrow-stubs
            [name for name in logical_order if name in file_table.column_names]
        )
        if partition_values:
            values = partition_values.get(uri)
            if values:
                for name, value in values.items():
                    if name not in file_table.column_names:
                        file_table = file_table.append_column(
                            name,
                            pa.array([value] * file_table.num_rows),  # pyright: ignore[reportUnknownMemberType, reportCallIssue, reportArgumentType, reportUnknownArgumentType]
                        )
        if masks:
            mask = masks.get(uri)
            if mask is not None:
                if len(mask) != file_table.num_rows:
                    raise RuntimeError(
                        f"deletion vector mask for {uri} has {len(mask)} entries but the file has {file_table.num_rows} rows -- the mask and the file are out of sync"
                    )
                file_table = file_table.filter(pa.array(mask))  # pyright: ignore[reportUnknownMemberType] -- pyarrow-stubs
        tables.append(file_table)
    # Files written by different operations record different column nullability
    # (e.g. the CDF sidecar columns on an UPDATE's rewrite); promote merges them.
    table = pa.concat_tables(tables, promote_options="default") if tables else None
    return cast("list[CdfRow]", table.to_pylist()) if table is not None else []


def _snapshot_rows(
    delta: DeltaTable,
    timestamp_columns: list[str],
    key_columns: list[str],
    azure: pafs.FileSystem | _VendedFileReader | None = None,
    container: str = "",
    date_columns: Sequence[str] = (),
) -> dict[tuple[object, ...], CdfRow]:
    """One version's snapshot as {key tuple: payload row}, timestamps formatted.

    `delta` must be a handle pinned to that version (see _version_handle) --
    schema, add actions and data all read from the same snapshot. Timestamps
    become the contract's microsecond strings BEFORE any comparison, so a
    datetime-vs-formatted-string mismatch can never read as a change."""
    rows = cast("list[CdfRow]", delta.to_pyarrow_table(engine="datafusion").to_pylist())
    if rows and all(value is None for row in rows for value in row.values()):
        if azure is None:
            raise RuntimeError(
                "delta-rs returned an all-None snapshot and no Azure filesystem is available to re-read the files"
            )
        rows = _read_files_as_rows(
            delta, azure, container, delta.file_uris(), timestamp_columns
        )
    _format_rows(rows, timestamp_columns, date_columns)
    return {tuple(row[name] for name in key_columns): row for row in rows}


def _changed_payload_columns(old_row: CdfRow, new_row: CdfRow, skip: set[str]) -> bool:
    """True when the two rows differ on any non-key column. A column absent from
    one side (added or dropped between the versions) reads as None, so schema
    drift alone never produces an event -- drop propagation handles schema."""
    return any(
        old_row.get(name) != new_row.get(name)
        for name in (set(old_row) | set(new_row)) - skip
    )


def _file_paths(delta: DeltaTable) -> set[str]:
    """The snapshot's data-file paths (relative to the table root) from the add
    actions -- a log-only read, no data."""
    return {
        str(action["path"])
        for action in cast(
            "list[dict[str, object]]",
            pa.table(delta.get_add_actions(flatten=True)).to_pylist(),  # pyright: ignore[reportUnknownMemberType] -- pyarrow-stubs
        )
        if action.get("path")
    }


def _commit_actions(
    azure: pafs.FileSystem | _VendedFileReader, log_dir: str, version: int
) -> tuple[list[dict[str, object]], list[dict[str, object]]]:
    """(add actions, remove actions) of one commit, read straight from the
    commit's JSON log entry.

    Path-set comparison cannot see a same-path remove+add pair -- a
    deletion-vector update re-adds the SAME data file with a new DV, which set
    diffing reports as no change at all -- so DV-aware reads take each commit's
    real actions from the log. Every add carries its `deletionVector` reference
    when the file has one; the payloads themselves are decoded by delta-rs
    (_dv_masks), not here."""
    with azure.open_input_stream(f"{log_dir}/{version:020d}.json") as handle:
        content = handle.readall().decode()
    adds: list[dict[str, object]] = []
    removes: list[dict[str, object]] = []
    for line in content.splitlines():
        obj = cast("dict[str, object]", json.loads(line))
        if "add" in obj:
            adds.append(cast("dict[str, object]", obj["add"]))
        elif "remove" in obj:
            removes.append(cast("dict[str, object]", obj["remove"]))
    return adds, removes


def _dv_masks(delta: DeltaTable) -> dict[str, list[bool]]:
    """{file URI: keep-mask} for every file carrying a deletion vector in this
    handle's snapshot -- delta-rs's deletion_vectors() decodes the payloads
    (inline or log-referenced) and pads each mask to the file's row count
    (True = keep, verified live: a delete of the middle of three rows reads
    [True, False, True]). Files without a DV are absent. The keys are the same
    abfss URIs the raw file reads use, so callers look up by URI."""
    try:
        reader = delta.deletion_vectors()
    except AttributeError:
        raise RuntimeError(
            "the installed deltalake cannot read deletion vectors; upgrade (read support landed in 1.3)"
        ) from None
    masks: dict[str, list[bool]] = {}
    for row in cast(
        "list[dict[str, object]]",
        pa.table(reader.read_all()).to_pylist(),  # pyright: ignore[reportUnknownMemberType] -- pyarrow-stubs
    ):
        mask = row.get("selection_vector")
        if mask is not None:
            masks[str(row["filepath"])] = cast("list[bool]", mask)
    return masks


def _partition_values(delta: DeltaTable, root: str) -> dict[str, dict[str, object]]:
    """{file URI: {partition column: typed value}} for every file in this
    handle's snapshot. Partition columns live in the file PATHS, not in the
    files, so raw file reads come back without them -- this restores them from
    the add actions. delta-rs's flattened add actions carry the values in their
    schema types (partition.<name> columns: a DATE partition arrives as date32,
    verified live), which is exactly the contract the snapshot read produces.
    A file's partition never changes, so one entry per path serves pre- and
    post-images alike."""
    out: dict[str, dict[str, object]] = {}
    for action in cast(
        "list[dict[str, object]]",
        pa.table(delta.get_add_actions(flatten=True)).to_pylist(),  # pyright: ignore[reportUnknownMemberType] -- pyarrow-stubs
    ):
        uri = f"{root}/{action['path']}"
        values = {
            name[len("partition.") :]: action[name]
            for name in action
            if name.startswith("partition.")
        }
        if values:
            out[uri] = values
    return out


def _emit_row(
    change_type: str, row: CdfRow, version: int, commit_timestamp: str
) -> CdfRow:
    return {
        **row,
        CHANGE_TYPE_COLUMN: change_type,
        COMMIT_VERSION_COLUMN: version,
        COMMIT_TIMESTAMP_COLUMN: commit_timestamp,
    }


def read_changes(
    cfg: CdfSyncConfig,
    location: str,
    since_version: int,
    until_version: int | None = None,
    session: DeltaReadSession | None = None,
    snapshot: bool = False,
) -> list[CdfRow]:
    """Reconstructed CDF rows for the inclusive version range [since_version,
    until_version], ordered by `_commit_version`.

    The caller pins `until_version` to the source's current version right before
    reading (the same rule the Spark backend followed), so the read range matches
    exactly what the watermark will advance to.

    Three read paths, chosen per commit:

    - **Append-only commit** (files added, none removed): every row of the NEW
      files is an insert -- read only those, never the cumulative snapshot. This
      is what keeps a 1M-row bulk load constant-memory per version (verified: it
      cut the 1M-row sync's wall time by reading ~1M row-versions instead of
      ~11M). Also covers version 0, whose whole content is inserts.
    - **Rewritten files** (an UPDATE/DELETE/MERGE rewrite, or compaction): diff
      only the REWRITTEN FILE PAIRS. The commit's log names exactly which files
      it removed and added; the changed rows live only in those pairs, rows in
      untouched files cannot have changed, and compaction's pairs diff to
      nothing. The removed files hold the touched rows' pre-image (they were
      still referenced one version earlier), the added files the post-image, so
      memory and I/O are sized by the touched files -- not by the table, which
      is what the previous full-snapshot diff cost (two full scans plus an
      O(all rows) key-dict carried forward).
    - **Deletion vectors** (tables with the DV writer feature): DV-aware, not
      refused. A DV-only commit -- Delta marking rows dead inside an existing
      file -- re-adds the SAME data file, which path-set comparison reports as
      no change, so on DV tables every commit's real actions come from its JSON
      log entry (_commit_actions) instead of the file-set diff. Every touched
      file's rows are filtered through its deletion-vector keep-mask
      (_dv_masks: delta-rs decodes the payloads), and the mask must be the one
      in force at the diffed version -- a file's DV evolves commit by commit,
      so pre-images read the masks of the version-1 handle (cached per
      version). DV tables require the fast path: delta-rs's own scan refuses
      DV tables under the pyarrow engine (deltalake 1.6's only engine); 1.7's
      datafusion engine scans them with masks applied (verified), so the
      no-Azure-filesystem refusal could be revisited -- it stays because the
      raw-file fast path is the live-verified read, not the engine's scan.
      Partitioned DV tables read raw with their partition columns injected
      from the add actions' typed partition values (_partition_values). The
      tables keep DVs off at creation (simpler protocol; the state table must
      stay DV-free regardless, because the no-op pre-check reads it with
      delta-rs).
    - **Fallback for partitioned tables or a missing Azure filesystem**: the
      full snapshot diff, correct at any shape but sized by the table. The
      previous snapshot is materialized lazily -- an append-only history never
      pays for it; the first rewrite scans its own v-1 once and the dict
      carries forward.

    Partitioned tables without DVs disable the fast path: partition values
    live in file paths, not in the files, so added-file reads would come back
    without them (partitioned DV tables read raw with the values injected --
    see the DV bullet)."""
    session = session if session is not None else DeltaReadSession(location)
    end = (
        until_version
        if until_version is not None
        else get_current_version(location, session)
    )
    if end < since_version:
        return []

    delta = session.current()
    features = (delta.protocol().writer_features or []) + (
        delta.protocol().reader_features or []
    )
    dv_enabled = "deletionVectors" in features
    if dv_enabled and not hasattr(delta, "deletion_vectors"):
        raise RuntimeError(
            f"{cfg.source_fqn} has deletion vectors enabled but the installed deltalake cannot read them (read support landed in deltalake 1.3, keep-mask padding in 1.6); upgrade deltalake"
        )

    fields = _row_fields_from_delta(delta, location)
    timestamp_columns = [
        name for name, connect_type, _ in fields if connect_type == ZONED_TIMESTAMP
    ]
    date_columns = [
        field.name
        for field in delta.schema().fields
        if str(getattr(field.type, "type", None)) == "date"
    ]
    key_columns = [cfg.key_column]
    skip = set(key_columns) | {
        CHANGE_TYPE_COLUMN,
        COMMIT_VERSION_COLUMN,
        COMMIT_TIMESTAMP_COLUMN,
    }
    container = location.split("@")[0].replace("abfss://", "").replace("az://", "")
    azure: pafs.FileSystem | _VendedFileReader | None = None
    if container and "@" in location:
        options = _options(location)
        if _vended_credential is not None:
            azure = _VendedFileReader(options["account_name"], options["sas_token"])
        else:
            azure = pafs.AzureFileSystem(
                account_name=location.split("@")[1].split(".")[0],
                # pyarrow-stubs predate the service-principal kwargs (runtime accepts them, verified live).
                client_id=options["client_id"],  # pyright: ignore[reportCallIssue]
                tenant_id=options["tenant_id"],  # pyright: ignore[reportCallIssue]
                client_secret=options["client_secret"],  # pyright: ignore[reportCallIssue]
            )
    root = location.rstrip("/")
    partition_columns = delta.metadata().partition_columns
    fast_path = azure is not None and not partition_columns
    # DV tables take the raw-read fast path even when partitioned: the reads
    # get their partition columns injected from the add actions' typed
    # partition values (a file's partition is fixed, so one lookup per path
    # serves pre- and post-images alike). Without DVs, partitioned tables keep
    # the snapshot fallback -- delta-rs's own scan (which the fallback uses)
    # refuses DV tables, so the fallback cannot serve them.
    use_fast = fast_path or (dv_enabled and azure is not None)
    if dv_enabled and azure is None:
        raise RuntimeError(
            f"{cfg.source_fqn} has deletion vectors enabled but no Azure filesystem is available for raw file reads: delta-rs's own scan refuses DV tables, so the source cannot be read -- run where the storage credentials resolve, or read the table another way"
        )
    # The commit JSONs live under the table root's _delta_log; needed only by the
    # DV-aware fast path (which reads each commit's real actions).
    log_dir: str | None = None
    if dv_enabled and use_fast:
        root_path = root.split(".dfs.core.windows.net/", 1)[1].lstrip("/")
        log_dir = f"{container}/{root_path}/_delta_log"

    if snapshot:
        # Fresh-start initialization: emit the pinned CURRENT table contents as
        # inserts, never reconstruct the TRUNCATE/overwrite commits that got it
        # there. A previous million-row table therefore costs only its new rows
        # on the wire, not a million CDC deletes. The caller still advances the
        # watermark only after Kafka delivery succeeds.
        commit_timestamp = session.commit_timestamps()[end]
        snapshot_rows = _snapshot_rows(
            session.at(end),
            timestamp_columns,
            key_columns,
            azure,
            container,
            date_columns,
        )
        return [
            _emit_row("insert", row, end, commit_timestamp)
            for row in snapshot_rows.values()
        ]

    # Deletion-vector keep-masks and typed partition values per version, fetched
    # lazily and cached: the post-image of version v and the pre-image of
    # version v+1 share one read.
    dv_cache: dict[int, dict[str, list[bool]]] = {}
    pv_cache: dict[int, dict[str, dict[str, object]]] = {}

    def dv_masks_at(v: int) -> dict[str, list[bool]]:
        if v not in dv_cache:
            dv_cache[v] = _dv_masks(session.at(v)) if v >= 0 else {}
        return dv_cache[v]

    def partition_values_at(v: int, paths: set[str]) -> dict[str, dict[str, object]]:
        if v not in pv_cache:
            pv_cache[v] = _partition_values(session.at(v), root) if v >= 0 else {}
        all_values = pv_cache[v]
        wanted = {f"{root}/{path}" for path in paths}
        return {uri: values for uri, values in all_values.items() if uri in wanted}

    rows: list[CdfRow] = []
    if since_version > 0:
        prev_files: set[str] = _file_paths(session.at(since_version - 1))
    else:
        prev_files = set()
    # Per-version commit timestamps from the log, read through a CURRENT (never
    # version-pinned) handle. delta-rs mislabels history on pinned handles
    # (verified 2026-10-19): pinned below the latest version, history() returns
    # the full log with every entry's version field offset by the pin, and
    # history(1) reports the newest commit's operation and timestamp under the
    # pinned version's label -- so events from a multi-version read would all
    # carry one wrong timestamp instead of their own commit's. On the current
    # handle history() is correct, so the map is keyed by the real version.
    commit_timestamps = session.commit_timestamps()
    # Full snapshots for the fallback diff (no Azure filesystem or partitioned
    # tables), materialized lazily: an append-only history never needs one, the
    # first rewrite scans its own v-1 once.
    prev_rows: dict[tuple[object, ...], CdfRow] | None = None

    cur_files: set[str] = prev_files
    for version in range(since_version, end + 1):
        delta = session.at(version)
        commit_timestamp = commit_timestamps[version]

        if dv_enabled and use_fast:
            # A DV commit can re-add the SAME data file (a deletion-vector
            # update touches the log, not the parquet), which path-set
            # comparison reports as no change -- so the actions come from the
            # commit's own log entry.
            adds, removes_actions = _commit_actions(
                cast("pafs.FileSystem", azure), cast("str", log_dir), version
            )
            removed = {str(action["path"]) for action in removes_actions}
            added = sorted(str(action["path"]) for action in adds)
            added_with_dv = any(action.get("deletionVector") for action in adds)
        else:
            cur_files = _file_paths(delta)
            removed = prev_files - cur_files
            added = sorted(cur_files - prev_files)
            added_with_dv = False

        if use_fast:
            # The masks are keyed by file URI; _read_files_as_rows applies the
            # entry of each file it reads, so the whole per-version dict can
            # go in as-is. The post-image uses the DVs of this version, the
            # pre-image the DVs of version-1 (a file's DV evolves commit by
            # commit). Partition values ride along for partitioned DV tables
            # -- the only case where partitioned tables read raw.
            post_masks = dv_masks_at(version) if dv_enabled and added_with_dv else None
            added_pv = (
                partition_values_at(version, set(added))
                if partition_columns and dv_enabled
                else None
            )
            if not removed:
                # Append-only: the changed rows are exactly the new files' rows
                # -- memory and I/O are the commit size, never the table size.
                # A new file can carry a DV already (MERGE outputs do), so its
                # mask filters the inserts.
                new_rows = _read_files_as_rows(
                    delta,
                    cast("pafs.FileSystem", azure),
                    container,
                    [f"{root}/{path}" for path in added],
                    timestamp_columns,
                    masks=post_masks,
                    partition_values=added_pv,
                )
                _format_rows(new_rows, timestamp_columns, date_columns)
                for row in new_rows:
                    rows.append(_emit_row("insert", row, version, commit_timestamp))
                if not dv_enabled:
                    prev_files = cur_files
                continue
            # A rewrite: diff only the REWRITTEN FILE PAIRS. The commit's log
            # names exactly which files it removed and added; the changed rows
            # live only in those pairs, rows in untouched files cannot have
            # changed, and compaction's pairs diff to nothing. The removed
            # files hold the touched rows' pre-image (they were still
            # referenced one version earlier), the added files the post-image,
            # so memory and I/O are sized by the touched files -- not by the
            # table, which is what the full-snapshot diff below costs. With
            # DVs the same-path remove+add pair (a DV-only update) reads the
            # one data file twice through different masks, and the keyed diff
            # below emits exactly the DV's deletes/updates.
            pre_masks = dv_masks_at(version - 1) if dv_enabled and version > 0 else None
            removed_pv = (
                partition_values_at(version - 1, removed)
                if partition_columns and dv_enabled and removed and version > 0
                else None
            )
            pre_rows = _read_files_as_rows(
                delta,
                cast("pafs.FileSystem", azure),
                container,
                [f"{root}/{path}" for path in sorted(removed)],
                timestamp_columns,
                masks=pre_masks,
                partition_values=removed_pv,
            )
            post_rows = _read_files_as_rows(
                delta,
                cast("pafs.FileSystem", azure),
                container,
                [f"{root}/{path}" for path in added],
                timestamp_columns,
                masks=post_masks,
                partition_values=added_pv,
            )
            _format_rows(pre_rows, timestamp_columns, date_columns)
            _format_rows(post_rows, timestamp_columns, date_columns)
            pre = {tuple(row[name] for name in key_columns): row for row in pre_rows}
            post = {tuple(row[name] for name in key_columns): row for row in post_rows}
            for key, old_row in pre.items():
                new_row = post.get(key)
                if new_row is None:
                    # Deleted (or updated-away): the delete row carries the
                    # full preimage, which is what the Debezium envelope's
                    # before needs.
                    rows.append(_emit_row("delete", old_row, version, commit_timestamp))
                elif _changed_payload_columns(old_row, new_row, skip):
                    # CDF emits an update as preimage + postimage sharing the
                    # key and commit version; to_debezium_events() pairs them.
                    rows.append(
                        _emit_row("update_preimage", old_row, version, commit_timestamp)
                    )
                    rows.append(
                        _emit_row(
                            "update_postimage", new_row, version, commit_timestamp
                        )
                    )
            for key, new_row in post.items():
                if key not in pre:
                    rows.append(_emit_row("insert", new_row, version, commit_timestamp))
            if not dv_enabled:
                prev_files = cur_files
            continue

        # Fallback (partitioned tables, or no Azure filesystem to read files
        # with): diff the full snapshots, correct at any shape but sized by
        # the table. The first rewrite materializes the diff base (the
        # snapshot one version earlier) with one full scan. (DV tables never
        # reach this path -- refused above, since delta-rs's scan cannot read
        # them and raw reads cannot rebuild partition columns.)
        current = _snapshot_rows(
            delta, timestamp_columns, key_columns, azure, container, date_columns
        )
        if prev_rows is None:
            prev_rows = (
                _snapshot_rows(
                    session.at(version - 1),
                    timestamp_columns,
                    key_columns,
                    azure,
                    container,
                    date_columns,
                )
                if version > 0
                else {}
            )
        for key, old_row in prev_rows.items():
            if key not in current:
                # Deleted (or updated-away): CDF's delete row carries the full
                # preimage, which is what the Debezium envelope's before needs.
                rows.append(_emit_row("delete", old_row, version, commit_timestamp))
        for key, new_row in current.items():
            old_row = prev_rows.get(key)
            if old_row is None:
                rows.append(_emit_row("insert", new_row, version, commit_timestamp))
            elif _changed_payload_columns(old_row, new_row, skip):
                # CDF emits an update as preimage + postimage sharing the key
                # and commit version; to_debezium_events() pairs them.
                rows.append(
                    _emit_row("update_preimage", old_row, version, commit_timestamp)
                )
                rows.append(
                    _emit_row("update_postimage", new_row, version, commit_timestamp)
                )
        prev_rows = current
        prev_files = cur_files

    return rows
```


---

## core/state.py

```python
"""The sync's watermark state: where the last synced version and the last-seen schema live.

Four backends behind one small interface:

- `DeltaSyncState` — the default: a Delta table addressed by its UC name and resolved to storage
  through the same cached UC lookup the source uses, so the YAML stays environment-neutral. The
  table is the deployment's one-time setup: the lookup failure carries the CREATE TABLE, and a
  registered-but-empty table fails with how to initialize it. Reads and writes are delta-rs over
  storage — no compute, no DBUs, no Postgres dependency.
- `IcebergSyncState` — a UC Iceberg table reached through the Iceberg REST catalog with the same
  service principal; pyiceberg requests vended credentials by default, so the data plane rides
  the catalog's short-lived tokens and no direct storage identity exists anywhere. The table is
  the deployment's one-time setup: creation through the REST catalog is not permitted for external
  engines, so the failure and create() carry the warehouse statements to run.
- `PostgresSyncState` — the shared Postgres table `reverse_etl_sync_state`, keyed by sync_name,
  that the team creates (D1). The precondition fails with the DDL when it is absent.
- `DuckDBSyncState` — a local file, single writer, created on first run (D15): a local file is not
  shared infrastructure, so the sync may bring it into being itself.

All keep the same columns and the same semantics — append-only writes, freshest-row-wins reads —
so a sync's replay behaviour does not depend on the backend. No imports from the other library
modules (beyond the connection types), so any of them can import this one.

Besides the watermark, every write records WHERE it came from: `source_fqn` and `label` beside
`sync_name` (the watermark guard's stable anchor — both sync_name and label move on a rename,
the source table does not).
"""

import datetime
from typing import TYPE_CHECKING, Protocol, cast, final

import psycopg2

from ..components.cdf_sync.config import CdfSyncConfig
from .connections import Connectable, DatabricksApi, azure_storage_options

if TYPE_CHECKING:
    import duckdb
    from pyiceberg.catalog import Catalog
    from pyiceberg.table import Table

STATE_TABLE = "reverse_etl_sync_state"


def state_table_ddl(table: str = STATE_TABLE) -> str:
    """The state table's DDL — what the host location's setup runs and what the Postgres
    precondition's error carries, so a team can create the table from the failure message alone."""
    return f"""CREATE TABLE IF NOT EXISTS {table} (
    sync_name TEXT NOT NULL,
    last_commit_version BIGINT NOT NULL,
    last_schema TEXT,
    source_fqn TEXT,
    label TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
)"""


# The guard's columns: every write records WHERE it came from (source_fqn, label) beside
# sync_name, so an empty read for this sync's key can be checked against rows for the same
# source under another key — sync_name and label both move on a rename, the source does not.
GUARD_COLUMNS = ("source_fqn", "label")


def state_table_migration_ddl(table: str = STATE_TABLE) -> str:
    """The guard columns' migration for a pre-guard table: what require()'s failure carries
    verbatim (check-only) and what create() runs (migrate), so an existing deployment's next
    setup run upgrades its table in place. DuckDB files pre-dating the guard are recreated,
    not migrated — disposable, single-writer."""
    return (
        ";\n".join(
            f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS {column} TEXT"
            for column in GUARD_COLUMNS
        )
        + ";"
    )


class SyncState(Protocol):
    """The sync's watermark store. A failed run leaves the watermark unmoved, so the next run
    replays the same versions and re-runs whatever failed — every implementation must keep that
    true (targets upsert by key, which makes the replay safe)."""

    def require(self) -> None:
        """The run's precondition. Postgres: fail with the DDL when the table is absent. DuckDB:
        create the file and table on first run."""
        ...

    def read(self, sync_name: str) -> list[tuple[int | None, str | None]]:
        """[(last_commit_version, last_schema), ...] freshest first. An empty list is the
        first-run state, not an error."""
        ...

    def write(
        self,
        sync_name: str,
        version: int,
        last_schema: str | None,
        *,
        source_fqn: str | None = None,
        label: str | None = None,
    ) -> None:
        """Append the watermark. source_fqn and label ride along as the watermark guard's stable
        anchor (a legacy row written without them matches no source and is repopulated by the
        next run)."""

    def rows_for_source(self, source_fqn: str) -> list[tuple[str, str | None]]:
        """[(sync_name, label), ...] for rows recorded against this source table — the watermark
        guard's lookup. A row written without a source (NULL) matches nothing, like SQL NULL."""
        ...

    def create(self) -> None:
        """Create the store if absent (the host location's setup)."""
        ...

    def clear(self, sync_name: str) -> str:
        """Delete one sync's rows (the store may be shared — never drop it); returns the line to
        log."""
        ...


@final
class PostgresSyncState:
    """The watermark in the shared Postgres table (keyed by sync_name, so a reset clears only its
    own rows)."""

    def __init__(self, postgres: Connectable, table: str = STATE_TABLE) -> None:
        self.postgres, self.table = postgres, table

    def ddl(self) -> str:
        return state_table_ddl(self.table)

    def require(self) -> None:
        conn = self.postgres.connect()
        try:
            with conn.cursor() as cur:
                cur.execute(f"SELECT to_regclass('{self.table}')")
                rows = cast("list[tuple[object, ...]]", cur.fetchall())
                present = rows[0][0] is not None
                columns: set[str] = set()
                if present:
                    cur.execute(
                        "SELECT column_name FROM information_schema.columns WHERE table_name = %s",
                        (self.table.split(".")[-1],),
                    )
                    columns = {
                        str(row[0])
                        for row in cast("list[tuple[object, ...]]", cur.fetchall())
                    }
        finally:
            conn.close()
        if not present:
            raise RuntimeError(
                f"The watermark state table {self.table} does not exist -- create it before running the sync:\n{self.ddl()}"
            )
        missing = sorted(set(GUARD_COLUMNS) - columns)
        if missing:
            # Check-only: the run refuses to start on a pre-guard table rather than failing at
            # write time with UndefinedColumn — the fix travels with the failure (D15-consistent).
            raise RuntimeError(
                f"The watermark state table {self.table} predates the watermark guard (missing column(s): {', '.join(missing)}). Add them before running the sync:\n{state_table_migration_ddl(self.table)}"
            )

    def read(self, sync_name: str) -> list[tuple[int | None, str | None]]:
        conn = self.postgres.connect()
        try:
            with conn.cursor() as cur:
                try:
                    cur.execute(
                        f"SELECT last_commit_version, last_schema FROM {self.table} WHERE sync_name = %s ORDER BY last_commit_version DESC",
                        (sync_name,),
                    )
                except psycopg2.errors.UndefinedTable:
                    conn.rollback()
                    return []
                rows = cast("list[tuple[object, ...]]", cur.fetchall())
                return [
                    (
                        int(cast("int", v)) if v is not None else None,
                        cast("str | None", s),
                    )
                    for v, s in rows
                ]
        finally:
            conn.close()

    def rows_for_source(self, source_fqn: str) -> list[tuple[str, str | None]]:
        conn = self.postgres.connect()
        try:
            with conn.cursor() as cur:
                try:
                    cur.execute(
                        f"SELECT sync_name, label FROM {self.table} WHERE source_fqn = %s",
                        (source_fqn,),
                    )
                except psycopg2.errors.UndefinedTable:
                    conn.rollback()
                    return []
                rows = cast("list[tuple[object, ...]]", cur.fetchall())
                return [(str(name), cast("str | None", label)) for name, label in rows]
        finally:
            conn.close()

    def write(
        self,
        sync_name: str,
        version: int,
        last_schema: str | None,
        *,
        source_fqn: str | None = None,
        label: str | None = None,
    ) -> None:
        # The precondition at the top of the run checked the table, so an INSERT here never
        # creates it — a table dropped mid-run fails the run with the watermark unmoved, and the
        # next run replays the same versions.
        conn = self.postgres.connect()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    f"INSERT INTO {self.table} (sync_name, last_commit_version, last_schema, source_fqn, label) VALUES (%s, %s, %s, %s, %s)",
                    (sync_name, version, last_schema, source_fqn, label),
                )
            conn.commit()
        finally:
            conn.close()

    def create(self) -> None:
        conn = self.postgres.connect()
        try:
            with conn.cursor() as cur:
                cur.execute(self.ddl())
                # The migration rides with create(): a pre-guard table upgrades in place, so the
                # host's next setup run brings its state table to the guard's shape.
                cur.execute(state_table_migration_ddl(self.table))
            conn.commit()
        finally:
            conn.close()

    def clear(self, sync_name: str) -> str:
        conn = self.postgres.connect()
        try:
            with conn.cursor() as cur:
                try:
                    cur.execute(
                        f"DELETE FROM {self.table} WHERE sync_name = %s", (sync_name,)
                    )
                except psycopg2.errors.UndefinedTable:
                    conn.rollback()
                    return f"{self.table} does not exist — nothing to clear"
                else:
                    conn.commit()
                    return f"Cleared {sync_name}'s watermark rows from {self.table} (other syncs' watermarks untouched)"
        finally:
            conn.close()


@final
class DuckDBSyncState:
    """The watermark in a local DuckDB file: one sync per file (DuckDB allows one writer), same
    table and columns as the Postgres backend. Created on first run (D15) — a local file is not
    shared infrastructure, so require() brings it into being instead of failing."""

    def __init__(self, path: str) -> None:
        self.path = path

    def _connect(self) -> duckdb.DuckDBPyConnection:
        # Imported here so a Postgres-state sync never pays the duckdb import.
        import duckdb

        return duckdb.connect(self.path)

    def ddl(self) -> str:
        return state_table_ddl(STATE_TABLE)

    def require(self) -> None:
        self.create()

    def create(self) -> None:
        with self._connect() as con:
            _ = con.execute(self.ddl())

    def read(self, sync_name: str) -> list[tuple[int | None, str | None]]:
        with self._connect() as con:
            rows = cast(
                "list[tuple[object, ...]]",
                con.execute(
                    f"SELECT last_commit_version, last_schema FROM {STATE_TABLE} WHERE sync_name = ? ORDER BY last_commit_version DESC",
                    [sync_name],
                ).fetchall(),
            )
        return [
            (int(cast("int", v)) if v is not None else None, cast("str | None", s))
            for v, s in rows
        ]

    def rows_for_source(self, source_fqn: str) -> list[tuple[str, str | None]]:
        # A file pre-dating the guard has no source_fqn column and is not migrated (disposable,
        # single-writer): delete the file and let the next run recreate it.
        with self._connect() as con:
            rows = cast(
                "list[tuple[object, ...]]",
                con.execute(
                    f"SELECT sync_name, label FROM {STATE_TABLE} WHERE source_fqn = ?",
                    [source_fqn],
                ).fetchall(),
            )
        return [(str(name), cast("str | None", label)) for name, label in rows]

    def write(
        self,
        sync_name: str,
        version: int,
        last_schema: str | None,
        *,
        source_fqn: str | None = None,
        label: str | None = None,
    ) -> None:
        with self._connect() as con:
            _ = con.execute(
                f"INSERT INTO {STATE_TABLE} (sync_name, last_commit_version, last_schema, source_fqn, label) VALUES (?, ?, ?, ?, ?)",
                [sync_name, version, last_schema, source_fqn, label],
            )

    def clear(self, sync_name: str) -> str:
        with self._connect() as con:
            _ = con.execute(
                f"DELETE FROM {STATE_TABLE} WHERE sync_name = ?", [sync_name]
            )
        return f"Cleared {sync_name}'s watermark rows from {self.path} (other syncs' watermarks untouched)"


def delta_state_ddl(table_fqn: str) -> str:
    """The UC state table's DDL — one warehouse statement per environment (the deployment's
    one-time setup; the sync's own path never touches compute), and what the delta backend's
    failure carries so a team can create the table from the message alone.

    Both Databricks default-on table features are disabled: delta-rs (the sync's reader and
    writer) can neither read a table whose protocol carries the deletionVectors reader feature
    nor write one carrying RowTracking/DomainMetadata. An empty state table needs neither, ever
    (verified live: both defaults produced a table delta-rs refused)."""
    return f"""CREATE TABLE {table_fqn} (
    sync_name STRING NOT NULL,
    last_commit_version BIGINT NOT NULL,
    last_schema STRING,
    source_fqn STRING,
    label STRING,
    updated_at TIMESTAMP
)
TBLPROPERTIES (
    'delta.enableDeletionVectors' = false,
    'delta.enableRowTracking' = false
)"""


# The Delta state table's columns — the same six the SQL backends keep, in Delta types.
DELTA_STATE_COLUMNS: tuple[tuple[str, str], ...] = (
    ("sync_name", "string"),
    ("last_commit_version", "long"),
    ("last_schema", "string"),
    ("source_fqn", "string"),
    ("label", "string"),
    ("updated_at", "timestamp"),
)


def _delta_state_arrow_schema():
    """The state table's pyarrow schema (lazy: a Postgres-state sync never pays the import)."""
    import pyarrow as pa

    types = {
        "string": pa.string(),
        "long": pa.int64(),
        "timestamp": pa.timestamp("us", tz="UTC"),
    }
    return pa.schema([(name, types[kind]) for name, kind in DELTA_STATE_COLUMNS])


@final
class DeltaSyncState:
    """The watermark in a Delta table resolved from its UC name (build_sync_state does the
    lookup; this class holds the storage location it resolves to). Keyed by sync_name exactly
    like the Postgres backend; writes append, and every read opens a FRESH DeltaTable so a run
    reads its own write. The table is the deployment's one-time setup: require() is check-only,
    and create() initializes the Delta log of a registered-but-empty table."""

    def __init__(
        self, location: str, storage_options: dict[str, str] | None = None
    ) -> None:
        self.location, self.storage_options = location, storage_options or {}

    def _open(self):
        # A fresh DeltaTable per call: the read must see the write from moments before
        # (read-your-write), which a cached snapshot would not guarantee.
        from deltalake import DeltaTable

        return DeltaTable(self.location, storage_options=self.storage_options)

    def require(self) -> None:
        from deltalake.exceptions import TableNotFoundError

        try:
            table = self._open()
        except TableNotFoundError as error:
            raise RuntimeError(
                f"The watermark state table is registered but has no Delta log at {self.location} -- initialize it once (DeltaSyncState(location).create(), or one CREATE TABLE on the warehouse) before running the sync."
            ) from error
        present = {str(field.name) for field in table.schema().fields}
        missing = sorted({name for name, _ in DELTA_STATE_COLUMNS} - present)
        if missing:
            raise RuntimeError(
                f"The watermark state table at {self.location} predates the watermark guard (missing column(s): {', '.join(missing)}). Recreate it: register the new table in UC, then point state_table/state_schema at it."
            )

    def read(self, sync_name: str) -> list[tuple[int | None, str | None]]:
        # The state table holds one row per run -- Python-side filtering over to_pylist()
        # is the typed path (the dataset bridge and pyarrow.compute are stubs swamps).
        rows = cast(
            "list[dict[str, object]]",
            self._open().to_pyarrow_table(engine="datafusion").to_pylist(),
        )
        # Freshest first, the Postgres read's ORDER BY last_commit_version DESC.
        pairs = [
            (
                cast("int | None", row.get("last_commit_version")),
                cast("str | None", row.get("last_schema")),
            )
            for row in rows
            if row.get("sync_name") == sync_name
        ]
        pairs.sort(
            key=lambda pair: pair[0] if pair[0] is not None else -1, reverse=True
        )
        return pairs

    def rows_for_source(self, source_fqn: str) -> list[tuple[str, str | None]]:
        rows = cast(
            "list[dict[str, object]]",
            self._open().to_pyarrow_table(engine="datafusion").to_pylist(),
        )
        # A row written without a source (NULL) never matches an equality filter, like SQL NULL.
        return [
            (
                str(cast("object", row.get("sync_name"))),
                cast("str | None", row.get("label")),
            )
            for row in rows
            if row.get("source_fqn") == source_fqn
        ]

    def write(
        self,
        sync_name: str,
        version: int,
        last_schema: str | None,
        *,
        source_fqn: str | None = None,
        label: str | None = None,
    ) -> None:
        import pyarrow as pa
        from deltalake import write_deltalake

        row = pa.Table.from_pylist(
            [
                {
                    "sync_name": sync_name,
                    "last_commit_version": version,
                    "last_schema": last_schema,
                    "source_fqn": source_fqn,
                    "label": label,
                    "updated_at": datetime.datetime.now(datetime.UTC),
                }
            ],
            schema=_delta_state_arrow_schema(),
        )
        write_deltalake(
            self.location, row, mode="append", storage_options=self.storage_options
        )

    def create(self) -> None:
        """Initialize the Delta log of a registered-but-empty state table (the host setup's
        equivalent of running the DDL). Idempotent: an existing log is overwritten with the
        empty schema — the watermark rows, if any, do not survive, so this is setup-only."""
        import pyarrow as pa
        from deltalake import write_deltalake

        empty = pa.Table.from_pylist([], schema=_delta_state_arrow_schema())
        write_deltalake(
            self.location, empty, mode="overwrite", storage_options=self.storage_options
        )

    def clear(self, sync_name: str) -> str:
        from deltalake.exceptions import TableNotFoundError

        try:
            table = self._open()
        except TableNotFoundError:
            return f"{self.location} has no Delta log — nothing to clear"
        # Delta DELETE appends a tombstone commit: the store is shared, so only this sync's
        # rows go; the operation is one more commit, never a table drop.
        _ = table.delete(f"sync_name = '{sync_name.replace(chr(39), chr(39) * 2)}'")
        return f"Cleared {sync_name}'s watermark rows from the state table at {self.location} (other syncs' watermarks untouched)"


def iceberg_state_ddl(table_fqn: str) -> str:
    """The UC Iceberg state table's DDL — one CREATE plus the unlock ALTER (both warehouse
    statements, the deployment's one-time setup; the sync's own path never touches compute).
    The failure and create() carry these verbatim, so a team can create the table from the
    message alone.

    The same two flags the Kafka Connect probe needed: UC-managed Iceberg defaults silently
    reject external REST-catalog commits (catalogManaged), and the deletion-vectors/row-tracking
    defaults constrain external writers. Dropping catalogManaged is a protocol-feature
    operation — UNSET TBLPROPERTIES does not fix it."""
    return f"""CREATE TABLE {table_fqn} (
    sync_name STRING NOT NULL,
    last_commit_version BIGINT NOT NULL,
    last_schema STRING,
    source_fqn STRING,
    label STRING,
    updated_at TIMESTAMP
) USING ICEBERG
TBLPROPERTIES (
    'iceberg.enableDeletionVectors' = false,
    'iceberg.enableRowTracking' = false
);
ALTER TABLE {table_fqn} DROP FEATURE catalogManaged"""


class IcebergSyncState:
    """The watermark in a UC Iceberg table reached through the Iceberg REST catalog (the
    constructor takes the loaded pyiceberg catalog and the schema.table identifier —
    build_sync_state wires both). Keyed by sync_name exactly like the other backends; writes
    append, and reads reload the table so a run reads its own write. The first read may reuse
    the handle require() has just validated, before any intervening write.

    The table is the deployment's one-time setup: the UC IRC does not permit table creation
    for external engines, so require()/create() carry the warehouse statements instead of
    running them."""

    catalog: Catalog
    table_identifier: str

    def __init__(self, catalog: Catalog, table_identifier: str) -> None:
        self.catalog = catalog
        self.table_identifier = table_identifier
        self._validated_table: Table | None = None

    def _open(self) -> Table:
        # A fresh load per call: the read must see the write from moments before
        # (read-your-write), which a cached table object would not guarantee. Any
        # other operation also invalidates require()'s one-read startup handle.
        self._validated_table = None
        return self.catalog.load_table(self.table_identifier)

    def require(self) -> None:
        from pyiceberg.exceptions import NoSuchTableError

        try:
            table = self._open()
        except NoSuchTableError as error:
            raise RuntimeError(
                f"The watermark state table {self.table_identifier} does not exist -- create it before running the sync (the warehouse statements below; the UC REST catalog does not permit table creation for external engines):\n{iceberg_state_ddl('<catalog>.' + self.table_identifier)}"
            ) from error
        present = {field.name for field in table.schema().fields}
        missing = sorted({name for name, _ in DELTA_STATE_COLUMNS} - present)
        if missing:
            raise RuntimeError(
                f"The watermark state table {self.table_identifier} predates the watermark guard (missing column(s): {', '.join(missing)}). Recreate it with the statements in iceberg_state_ddl()."
            )
        # The sync reads immediately after require(), before any write. Reuse this
        # just-loaded handle for that first read instead of repeating the REST load.
        self._validated_table = table

    def read(self, sync_name: str) -> list[tuple[int | None, str | None]]:
        # The state table holds one row per run -- Python-side filtering over to_pylist()
        # is the typed path, mirroring the Delta backend. Only the first read after
        # require() reuses a handle; every later read reloads to see intervening writes.
        table = self._validated_table
        self._validated_table = None
        if table is None:
            table = self._open()
        rows = cast(
            "list[dict[str, object]]",
            table.scan().to_arrow().to_pylist(),
        )
        # Freshest first, the Postgres read's ORDER BY last_commit_version DESC.
        pairs = [
            (
                cast("int | None", row.get("last_commit_version")),
                cast("str | None", row.get("last_schema")),
            )
            for row in rows
            if row.get("sync_name") == sync_name
        ]
        pairs.sort(
            key=lambda pair: pair[0] if pair[0] is not None else -1, reverse=True
        )
        return pairs

    def rows_for_source(self, source_fqn: str) -> list[tuple[str, str | None]]:
        rows = cast(
            "list[dict[str, object]]",
            self._open().scan().to_arrow().to_pylist(),
        )
        # A row written without a source (NULL) never matches an equality filter, like SQL NULL.
        return [
            (
                str(cast("object", row.get("sync_name"))),
                cast("str | None", row.get("label")),
            )
            for row in rows
            if row.get("source_fqn") == source_fqn
        ]

    def write(
        self,
        sync_name: str,
        version: int,
        last_schema: str | None,
        *,
        source_fqn: str | None = None,
        label: str | None = None,
    ) -> None:
        import pyarrow as pa

        table = self._open()
        # Cast through the table's own arrow schema: the warehouse-created types (e.g. UC's
        # TIMESTAMP) are authoritative, and pyiceberg validates the append against them.
        row = pa.Table.from_pylist(
            [
                {
                    "sync_name": sync_name,
                    "last_commit_version": version,
                    "last_schema": last_schema,
                    "source_fqn": source_fqn,
                    "label": label,
                    "updated_at": datetime.datetime.now(datetime.UTC),
                }
            ],
            schema=table.schema().as_arrow(),
        )
        # Append-only: one more snapshot, never a rewrite -- the UC REST catalog accepts
        # append commits from external engines (verified live) where update-style commits
        # with delete files are refused.
        table.append(row)

    def create(self) -> None:
        """The iceberg backend cannot create its store: the UC IRC returns 403 for table
        creation to every external engine (verified live). The deployment's setup runs the
        warehouse statements iceberg_state_ddl() carries; this method validates what exists
        and points at them when it doesn't."""
        self.require()

    def clear(self, sync_name: str) -> str:
        from pyiceberg.exceptions import NoSuchTableError
        from pyiceberg.expressions import EqualTo, Reference
        from pyiceberg.expressions.literals import literal
        from pyiceberg.typedef import LiteralValue

        try:
            table = self._open()
        except NoSuchTableError:
            return f"{self.table_identifier} does not exist — nothing to clear"
        # An expression object, not a SQL string: no quoting rules to get wrong. The delete
        # commit is accepted by the UC REST catalog (verified live) -- the store is shared,
        # so only this sync's rows go; never a table drop.
        table.delete(
            delete_filter=EqualTo(
                term=Reference("sync_name"),
                value=cast("LiteralValue", literal(sync_name)),
            )
        )
        return f"Cleared {sync_name}'s watermark rows from the state table {self.table_identifier} (other syncs' watermarks untouched)"


def build_sync_state(
    cfg: CdfSyncConfig,
    postgres: Connectable | None = None,
    databricks: DatabricksApi | None = None,
) -> SyncState:
    """The state backend the config chose. Postgres needs the postgres connectable; DuckDB needs
    only its file path; Delta needs the Databricks API for the UC lookup; Iceberg needs the
    workspace URL (the REST catalog endpoint) — the data-plane credentials ride the environment
    either way. A duckdb-state sync never requires the postgres connection, and none of the four
    binds a Dagster resource."""
    if cfg.state_backend == "duckdb":
        return DuckDBSyncState(cfg.state_path)
    if cfg.state_backend == "iceberg":
        if databricks is None:
            raise ValueError(
                "the iceberg state backend needs the Databricks workspace URL (the REST catalog endpoint)"
            )
        from .connections import iceberg_state_catalog

        # warehouse = the catalog name (UC's Iceberg REST warehouse is the catalog); the
        # identifier is schema.table — the warehouse level is prepended by the catalog.
        warehouse = cfg.state_catalog or cfg.catalog
        identifier = f"{cfg.state_schema or cfg.schema}.{cfg.state_table}"
        return IcebergSyncState(
            iceberg_state_catalog(databricks.workspace_url, warehouse), identifier
        )
    if cfg.state_backend == "delta":
        if databricks is None:
            raise ValueError(
                "the delta state backend needs the Databricks API (the UC lookup)"
            )
        try:
            location = databricks.table_location_cached(
                databricks.cached_token(), cfg.state_fqn
            )
        except Exception as error:
            raise RuntimeError(
                f"The watermark state table {cfg.state_fqn} does not exist -- create it before running the sync (one warehouse statement, then re-run):\n{delta_state_ddl(cfg.state_fqn)}"
            ) from error
        # Local paths (the tests' tmp stand-ins) carry no storage options; abfss does.
        options = azure_storage_options(location) if "abfss://" in location else None
        return DeltaSyncState(location, options)
    if postgres is None:
        raise ValueError("the postgres state backend needs the postgres connection")
    return PostgresSyncState(postgres, cfg.state_table)
```


---

## core/warehouse_meter.py

```python
"""Per-process meter for the sync's Databricks warehouse usage.

The sync's CDF reads run on a SQL warehouse (read_engine `databricks_sql`): the
version probe, the column reads, the `table_changes`/snapshot read — every one
a warehouse statement with real serverless-warehouse seconds. `StatementExecution.run()`
records each statement's measured duration here; the sync asset resets the meter at
run start and emits the snapshot as run metadata (`databricks_warehouse_seconds` /
`databricks_statements`), so a run's cost chip shows what the run actually spent.

Deliberately per-process and module-level (not per-client-instance): the reader
builds a fresh `StatementExecution` per call (version probe, columns, read), so
only a process-wide accumulator sees the whole run. Dagster's multiprocess
executor runs each step in its own process, which keeps the snapshots per-step.
"""

import threading

_LOCK = threading.Lock()
_STATE: dict[str, float] = {"warehouse_seconds": 0.0, "statements": 0}


def record(seconds: float) -> None:
    """Record one warehouse statement's measured duration (a failed statement still counts)."""
    with _LOCK:
        _STATE["warehouse_seconds"] += max(seconds, 0.0)
        _STATE["statements"] += 1


def reset() -> None:
    """Zero the meter — called at the start of every sync run."""
    with _LOCK:
        _STATE["warehouse_seconds"] = 0.0
        _STATE["statements"] = 0


def snapshot() -> dict[str, float]:
    """Usage since the last reset: {"warehouse_seconds": float, "statements": int}."""
    with _LOCK:
        return {
            "warehouse_seconds": round(_STATE["warehouse_seconds"], 2),
            "statements": int(_STATE["statements"]),
        }
```


---

## core/wire.py

```python
"""The sync's wire contract: the Debezium-style envelope and its two encodings.

Consumers (the Debezium JDBC sink, the schema registry) depend on
the exact output, so the builders here are the contract's text: the envelope is
Debezium's `before`/`after`/`op`/`source` shape, the JSON encoding is Kafka
Connect JSON with the schema embedded in every message, and the Avro encoding
registers `<topic>-key`/`<topic>-value` subjects in the registry.

Nothing here touches Kafka, Dagster or the environment -- which is what makes
the wire-format tests possible without services: golden files pin the output
byte for byte.

The CDF row contract these builders consume (identical to what
table_changes()/readChangeFeed produced, so the delta reader's reconstruction
slots straight in): one dict per row, payload values typed,
`_change_type` in {insert, update_preimage, update_postimage, delete},
`_commit_version` int, `_commit_timestamp` a microsecond UTC string.
"""

import datetime
import io
import json
import struct
from itertools import zip_longest
from typing import Protocol, TypedDict, cast

import fastavro
from confluent_kafka.schema_registry import (
    Schema,
    SchemaRegistryClient,
    SchemaRegistryError,
)
from confluent_kafka.serialization import MessageField, SerializationContext

from ..components.cdf_sync.config import CdfSyncConfig

# One row's payload: column -> a JSON-shaped value. The delta reader returns
# typed scalars; the wire never needs more than that.
type RowPayload = dict[str, object]

# The registry subject records only its id through confluent-kafka's typing;
# the schema text is read back through this narrow seam.
type RegisteredSchema = str


class EventSource(TypedDict):
    """The change-event metadata Debezium keeps under `source`."""

    commit_version: int | None
    commit_timestamp: str | None


class DebeziumEvent(TypedDict):
    """One logical change: CDF's update preimage/postimage pair collapsed into
    one `before`/`after` envelope, `op` in Debezium's c/u/d vocabulary."""

    before: RowPayload | None
    after: RowPayload | None
    op: str
    source: EventSource


# CDF's own metadata columns -- see Databricks' Change Data Feed docs.
CHANGE_TYPE_COLUMN = "_change_type"
COMMIT_VERSION_COLUMN = "_commit_version"
COMMIT_TIMESTAMP_COLUMN = "_commit_timestamp"
CDF_METADATA_COLUMNS = (
    CHANGE_TYPE_COLUMN,
    COMMIT_VERSION_COLUMN,
    COMMIT_TIMESTAMP_COLUMN,
)

# Not a Connect type: marks a column carried as an ISO-8601 string with a
# timezone (e.g. 2026-10-03T03:41:08.345Z) whose schema field is named
# io.debezium.time.ZonedTimestamp, so the Debezium sink creates a timestamptz
# column. See connect_field().
ZONED_TIMESTAMP = "zoned_timestamp"
_ZONED_TIMESTAMP_SCHEMA_NAME = "io.debezium.time.ZonedTimestamp"

# Not a Connect type either: marks a DATE column, carried as days since 1970-01-01 (int32) so the
# Debezium sink creates a date column (JSON: schema name io.debezium.time.Date; Avro: logicalType date).
# The reader hands dates over as ISO strings; coerce converts them.
DATE = "date"
_DATE_SCHEMA_NAME = "io.debezium.time.Date"
_EPOCH = datetime.date(1970, 1, 1)
# The Avro timestamp's epoch zero (timestamp-micros), and the unit it counts.
_EPOCH_MICROS = datetime.datetime(1970, 1, 1, tzinfo=datetime.UTC)
_MICROSECOND = datetime.timedelta(microseconds=1)

RowField = tuple[str, str, bool]  # (column name, connect type, optional)


def registered_schema_text(schema: object) -> RegisteredSchema:
    """The schema text of a registry version entry. confluent-kafka returns it
    as a Schema object in recent versions and a plain string in older ones --
    both through one seam here."""
    return cast("str", getattr(schema, "schema_str", schema))


def last_schema_json(row_fields: list[RowField], column_ids: dict[str, int]) -> str:
    """The state row's last_schema: the source's current columns with their
    delta.columnMapping ids (None when unknown), so the next sync can tell a
    rename from a drop."""
    return json.dumps(
        [{"name": field[0], "id": column_ids.get(field[0])} for field in row_fields]
    )


def _row_without_cdf_columns(row: RowPayload) -> RowPayload:
    return {k: v for k, v in row.items() if k not in CDF_METADATA_COLUMNS}


def to_debezium_events(
    rows: list[RowPayload], key_columns: list[str]
) -> list[DebeziumEvent]:
    """Group raw CDF rows into one Debezium-style envelope per logical change.

    CDF emits an update as *two* rows -- update_preimage and
    update_postimage, sharing the same key and `_commit_version` -- which is
    audit-useful but redundant for any consumer that just wants current
    state, and isn't a shape most downstream systems (FORMAT
    DEBEZIUM sources, generic CDC consumers) understand natively. Grouping
    by (row key, commit version) rather than assuming preimage/postimage are
    adjacent in the input list -- table_changes() documents no ordering
    guarantee, and the delta reader's reconstruction orders only by
    `_commit_version`.

    Groups accumulate *lists* of rows per change type, not a single row --
    the source table has no enforced uniqueness on key_columns (a real,
    reachable state, not a theoretical one), so a single commit can touch more
    than one physical row sharing the same key. Preimages and postimages are
    paired positionally (`zip_longest`, in per-commit ordering) rather than
    assuming exactly one of each -- CDF emits each affected physical row's own
    preimage next to its own postimage, so this correctly reconstructs N
    independent update events for N duplicate rows instead of silently
    collapsing them into one.

    Output shape per event: before/after carry the row's own columns only
    (CDF's `_change_type`/`_commit_version`/`_commit_timestamp` moved into
    `source`, which is where Debezium's own convention puts change-event
    metadata as opposed to row content).
    """
    groups: dict[tuple[object, ...], dict[str, list[RowPayload]]] = {}
    order: list[tuple[object, ...]] = []

    for row in rows:
        change_type = row.get(CHANGE_TYPE_COLUMN)
        row_key = tuple(row.get(col) for col in key_columns)
        group_key = (row_key, row.get(COMMIT_VERSION_COLUMN))
        if group_key not in groups:
            groups[group_key] = {}
            order.append(group_key)
        groups[group_key].setdefault(str(change_type), []).append(row)

    events: list[DebeziumEvent] = []
    for group_key in order:
        group = groups[group_key]
        _, commit_version = group_key
        any_row = next(iter(next(iter(group.values()))))
        raw_timestamp = any_row.get(COMMIT_TIMESTAMP_COLUMN)
        source = EventSource(
            commit_version=commit_version if isinstance(commit_version, int) else None,
            commit_timestamp=raw_timestamp if isinstance(raw_timestamp, str) else None,
        )

        for insert_row in group.get("insert", []):
            events.append(
                DebeziumEvent(
                    before=None,
                    after=_row_without_cdf_columns(insert_row),
                    op="c",
                    source=source,
                )
            )
        for delete_row in group.get("delete", []):
            events.append(
                DebeziumEvent(
                    before=_row_without_cdf_columns(delete_row),
                    after=None,
                    op="d",
                    source=source,
                )
            )
        preimages = group.get("update_preimage", [])
        postimages = group.get("update_postimage", [])
        for pre, post in zip_longest(preimages, postimages):
            events.append(
                DebeziumEvent(
                    before=_row_without_cdf_columns(pre) if pre is not None else None,
                    after=_row_without_cdf_columns(post) if post is not None else None,
                    op="u",
                    source=source,
                )
            )
    return events


def summarize_ops(events: list[DebeziumEvent]) -> dict[str, int]:
    """Count events per Debezium `op` value, for run metadata."""
    counts: dict[str, int] = {}
    for event in events:
        op = event.get("op", "unknown")
        counts[op] = counts.get(op, 0) + 1
    return counts


def coerce(value: object, connect_type: str) -> object:
    """A value as the reader handed it over -> the declared Connect type. The
    delta reader returns typed payloads already; this still casts the string
    forms (the state's recorded values, a hand-fed row) so the JSON converter's
    laxness cannot leak into the wire."""
    if value is None:
        return None
    if connect_type.startswith("int"):
        return (
            int(str(value))
            if not isinstance(value, int) or isinstance(value, bool)
            else value
        )
    if connect_type in ("float", "double"):
        return float(str(value)) if not isinstance(value, (int, float)) else value
    if connect_type == "boolean":
        return value if isinstance(value, bool) else str(value).lower() == "true"
    if connect_type == DATE:
        return (datetime.date.fromisoformat(str(value)[:10]) - _EPOCH).days
    return value


def coerce_row(row: RowPayload | None, row_fields: list[RowField]) -> RowPayload | None:
    if row is None:
        return None
    return {
        name: coerce(row.get(name), connect_type)
        for name, connect_type, _ in row_fields
    }


def coerce_avro_value(value: object, connect_type: str) -> object:
    """One field's value for the AVRO wire. The timestamp is where Avro departs
    from the JSON encoding: under the `timestamp-micros` logical type the wire
    carries epoch MICROSECONDS (what real Debezium Avro streams emit), not the
    ISO string the JSON path keeps -- see avro_value_type. Everything else
    shares the JSON coercion."""
    if value is None or connect_type != ZONED_TIMESTAMP:
        return coerce(value, connect_type)
    dt = datetime.datetime.fromisoformat(str(value))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=datetime.UTC)
    # Exact integer arithmetic: float seconds lose microsecond precision at
    # 2026-era magnitudes (float64 has ~256-micros granularity past 2^53 micros).
    return (dt - _EPOCH_MICROS) // _MICROSECOND


def coerce_avro_row(
    row: RowPayload | None, row_fields: list[RowField]
) -> RowPayload | None:
    if row is None:
        return None
    return {
        name: coerce_avro_value(row.get(name), connect_type)
        for name, connect_type, _ in row_fields
    }


def connect_field(name: str, connect_type: str, optional: bool) -> dict[str, object]:
    if connect_type == ZONED_TIMESTAMP:
        return {
            "field": name,
            "type": "string",
            "name": _ZONED_TIMESTAMP_SCHEMA_NAME,
            "optional": optional,
        }
    if connect_type == DATE:
        return {
            "field": name,
            "type": "int32",
            "name": _DATE_SCHEMA_NAME,
            "optional": optional,
        }
    return {"field": name, "type": connect_type, "optional": optional}


def connect_row_schema(
    cfg: CdfSyncConfig, optional: bool, row_fields: list[RowField]
) -> dict[str, object]:
    return {
        "type": "struct",
        "name": f"{cfg.envelope_schema_name}.Value",
        "optional": optional,
        "fields": [connect_field(n, t, o) for n, t, o in row_fields],
    }


def build_connect_json_message(
    cfg: CdfSyncConfig,
    event: DebeziumEvent,
    key_columns: list[str],
    row_fields: list[RowField],
) -> tuple[bytes, bytes]:
    """Build the (key, value) pair for one event as Kafka Connect JSON with
    embedded schemas (`{"schema": ..., "payload": ...}`), for the Debezium
    JDBC sink. Key must be non-null so the sink can resolve the primary key
    from `record_key`; deletes carry the row in `before` and `op` = "d"."""
    row_for_key = event.get("after") or event.get("before") or {}
    field_types = {n: t for n, t, _ in row_fields}
    key_schema: dict[str, object] = {
        "type": "struct",
        "name": f"{cfg.envelope_schema_name}.Key",
        "optional": False,
        "fields": [connect_field(c, field_types[c], False) for c in key_columns],
    }
    key = {
        "schema": key_schema,
        "payload": {c: coerce(row_for_key.get(c), field_types[c]) for c in key_columns},
    }

    value_schema: dict[str, object] = {
        "type": "struct",
        "name": f"{cfg.envelope_schema_name}.Envelope",
        "optional": False,
        "fields": [
            {
                "field": "before",
                **connect_row_schema(cfg, optional=True, row_fields=row_fields),
            },
            {
                "field": "after",
                **connect_row_schema(cfg, optional=True, row_fields=row_fields),
            },
            {"field": "op", "type": "string", "optional": False},
            {
                "field": "source",
                "type": "struct",
                "optional": True,
                "fields": [
                    {"field": "commit_version", "type": "int64", "optional": True},
                    {"field": "commit_timestamp", "type": "string", "optional": True},
                ],
            },
        ],
    }
    source = event.get("source") or EventSource(
        commit_version=None, commit_timestamp=None
    )
    payload: dict[str, object] = {
        "before": coerce_row(event.get("before"), row_fields),
        "after": coerce_row(event.get("after"), row_fields),
        "op": event["op"],
        "source": {
            "commit_version": coerce(source.get("commit_version"), "int64"),
            "commit_timestamp": source.get("commit_timestamp"),
        },
    }
    value = {"schema": value_schema, "payload": payload}
    return (
        json.dumps(key, default=str, sort_keys=True).encode("utf-8"),
        json.dumps(value, default=str).encode("utf-8"),
    )


# --- Avro (Confluent wire format, schemas in the registry) ----------------------
# Same envelope as the JSON message. Every row column is a nullable union defaulting to null, so a column
# added later is a backward-compatible schema change; timestamps stay ZonedTimestamp strings, the one form
# that gives timestamptz with microseconds downstream. The registry (Apicurio) matches a
# schema by its exact string, and the Confluent converter looks the schema up in the Avro library's compact
# canonical form, so schemas are registered in that form: compact JSON, with the namespace only on the
# top-level record (nested records inherit it and are referenced by their short name).

_AVRO_TYPE_BY_CONNECT_TYPE = {
    "int8": "int",
    "int16": "int",
    "int32": "int",
    "int64": "long",
    "float": "float",
    "double": "double",
    "boolean": "boolean",
    "string": "string",
}


def avro_value_type(connect_type: str) -> object:
    """The Avro schema type for one Connect type. The timestamp is the Avro
    encoding's one departure from the JSON one: a `long` carrying epoch
    MICROSECONDS, declared BOTH as the `timestamp-micros` logical type AND as
    `io.debezium.time.MicroTimestamp` -- the two consumers key on different
    properties (verified live 2026-12-12): RisingWave 3.1.2 maps by the logical
    type onto TIMESTAMPTZ, while the Debezium JDBC sink connector (3.7.1) maps
    by the Connect schema name onto TIMESTAMP; a shape with only one of the two
    lands as a raw bigint in the other engine. The StarRocks load converts from
    the epoch either way."""
    if connect_type == ZONED_TIMESTAMP:
        return {
            "type": "long",
            "logicalType": "timestamp-micros",
            "connect.name": "io.debezium.time.MicroTimestamp",
        }
    if connect_type == DATE:
        return {"type": "int", "logicalType": "date"}
    return _AVRO_TYPE_BY_CONNECT_TYPE[connect_type]


class AvroSchemaSource(Protocol):
    """The config surface the Avro schema builders read: the envelope's name and the
    two subjects. The sync's CdfSyncConfig carries them -- the wire contract's
    arithmetic lives in one place."""

    @property
    def envelope_schema_name(self) -> str: ...

    @property
    def key_subject(self) -> str: ...

    @property
    def value_subject(self) -> str: ...


def avro_schemas(
    cfg: AvroSchemaSource, key_columns: list[str], row_fields: list[RowField]
) -> tuple[dict[str, object], dict[str, object]]:
    """(key schema, value schema); the value schema is the Debezium envelope."""
    namespace = cfg.envelope_schema_name
    field_types = {n: t for n, t, _ in row_fields}
    key_schema: dict[str, object] = {
        "type": "record",
        "name": "Key",
        "namespace": namespace,
        "fields": [
            {"name": c, "type": avro_value_type(field_types[c])} for c in key_columns
        ],
    }
    row_schema: dict[str, object] = {
        "type": "record",
        "name": "Value",
        "fields": [
            {"name": n, "type": ["null", avro_value_type(t)], "default": None}
            for n, t, _ in row_fields
        ],
    }
    source_schema: dict[str, object] = {
        "type": "record",
        "name": "Source",
        "fields": [
            {"name": "commit_version", "type": ["null", "long"], "default": None},
            {"name": "commit_timestamp", "type": ["null", "string"], "default": None},
        ],
    }
    value_schema: dict[str, object] = {
        "type": "record",
        "name": "Envelope",
        "namespace": namespace,
        "fields": [
            {"name": "before", "type": ["null", row_schema], "default": None},
            {"name": "after", "type": ["null", "Value"], "default": None},
            {"name": "op", "type": "string"},
            {"name": "source", "type": ["null", source_schema], "default": None},
        ],
    }
    return key_schema, value_schema


def avro_schema_string(schema: dict[str, object]) -> str:
    return json.dumps(schema, separators=(",", ":"))


def avro_payloads(
    event: DebeziumEvent, key_columns: list[str], row_fields: list[RowField]
) -> tuple[dict[str, object], dict[str, object]]:
    row_for_key = event.get("after") or event.get("before") or {}
    field_types = {n: t for n, t, _ in row_fields}
    source = event.get("source") or EventSource(
        commit_version=None, commit_timestamp=None
    )
    key: dict[str, object] = {
        c: coerce_avro_value(row_for_key.get(c), field_types[c]) for c in key_columns
    }
    value: dict[str, object] = {
        "before": coerce_avro_row(event.get("before"), row_fields),
        "after": coerce_avro_row(event.get("after"), row_fields),
        "op": event["op"],
        "source": {
            "commit_version": coerce(source.get("commit_version"), "int64"),
            "commit_timestamp": source.get("commit_timestamp"),
        },
    }
    return key, value


class WireAvroSerializer:
    """A Confluent-wire Avro serializer that resolves the schema id ONCE, at
    construction, and encodes each message directly with fastavro plus the
    hand-written framing (magic byte 0, big-endian int32 schema id, payload).

    It replaces confluent-kafka's AvroSerializer, whose output is byte-identical
    but whose per-call machinery (subject-name strategy, schema-parse cache,
    the rules engine, original-key tracking) costs ~1.5 ms per message -- at a
    1M-row sync that is ~25 minutes of pure overhead against ~0.01 ms/msg here
    (measured 2026-11-09: 1.46 ms/msg via AvroSerializer, 0.009 ms/msg via
    fastavro.schemaless_writer for the same events and schema).

    `use_latest=True` mirrors the conf the old path passed when the schemas are
    already in the registry: the id is the registry's LATEST version for the
    subject (get_latest_version), not a fresh register. `use_latest=False`
    mirrors auto.register.schemas: the schema registers at construction (the
    old path registered on the first message -- the sync only builds
    serializers for event-bearing chunks, so the registration happens either
    way) and that register's id is used."""

    _parsed: dict[str, object]
    _schema_id: int

    def __init__(
        self,
        client: SchemaRegistryClient,
        schema: dict[str, object],
        subject: str,
        use_latest: bool,
    ) -> None:
        self._parsed = cast("dict[str, object]", fastavro.parse_schema(schema))
        if use_latest:
            self._schema_id = cast("int", client.get_latest_version(subject).schema_id)
        else:
            # register_schema_full_response, not register_schema: the latter
            # returns the bare id int, the former the RegisteredSchema the id
            # comes from -- and it is the call the old AvroSerializer path
            # made, so registry-recording fakes see the same request.
            self._schema_id = cast(
                "int",
                client.register_schema_full_response(
                    subject, Schema(avro_schema_string(schema), "AVRO")
                ).schema_id,
            )

    def __call__(
        self, obj: object, ctx: SerializationContext | None = None
    ) -> bytes | None:
        if obj is None:
            return None
        buf = io.BytesIO()
        fastavro.schemaless_writer(buf, self._parsed, obj)  # pyright: ignore[reportUnknownMemberType]
        return _WIRE_MAGIC + struct.pack(">i", self._schema_id) + buf.getvalue()


_WIRE_MAGIC = b"\x00"


def avro_serializers(
    cfg: CdfSyncConfig,
    key_columns: list[str],
    row_fields: list[RowField],
    client: SchemaRegistryClient,
) -> tuple[WireAvroSerializer, WireAvroSerializer]:
    """Serializers that write the Confluent wire format. When both schemas are already in the registry (checked
    here, one GET per subject) they point at the latest registered version instead of re-registering on the first
    message -- two fewer round-trips per unchanged sync. When they are not (first run), the serializers register
    them at construction. See WireAvroSerializer for why the encoding is direct
    fastavro rather than confluent-kafka's AvroSerializer."""
    key_schema, value_schema = avro_schemas(cfg, key_columns, row_fields)
    known = all(
        schema_already_registered(client, subject, schema)
        for subject, schema in (
            (cfg.key_subject, key_schema),
            (cfg.value_subject, value_schema),
        )
    )
    return (
        WireAvroSerializer(client, key_schema, cfg.key_subject, use_latest=known),
        WireAvroSerializer(client, value_schema, cfg.value_subject, use_latest=known),
    )


def schema_already_registered(
    client: SchemaRegistryClient, subject: str, schema: dict[str, object]
) -> bool:
    """True when the registry's latest version for subject is identical to schema.

    Both sides are parsed before comparing, so key-order/whitespace differences
    between what we build and what the registry stores cannot false-negative.
    Any registry error -- a missing subject above all -- counts as "not
    registered": the caller then registers anyway, exactly as before this check
    existed, so a registry blip can never skip a needed registration."""
    try:
        latest = client.get_latest_version(subject)
        registered = registered_schema_text(latest.schema)
        same = cast(
            "bool", json.loads(registered) == json.loads(avro_schema_string(schema))
        )
        return same
    except SchemaRegistryError:
        return False


def register_avro_schemas(
    client: SchemaRegistryClient,
    cfg: AvroSchemaSource,
    key_columns: list[str],
    row_fields: list[RowField],
) -> None:
    """Register both schemas and make sure the registry's LATEST version is the one
    the sync just built.

    Re-registering content that already exists as an OLDER version is a no-op on
    Confluent-compatible registries: the register returns that version's schema id
    and does not create a new version, so the latest stays wherever it was.
    Consumers validate a new column against the registry's latest, so
    "registered" is not enough -- the built schema must BE the latest.

    The latest-version READ also lags the writes for seconds (Apicurio, seen
    live: a register answered with a NEW version's schema id while
    get_latest_version still reported the old one past a 4s retry window), so
    the decision here never reads after writing: it takes a FRESH snapshot of
    the subject (versions, ids, contents) before the register, then reads the
    register's returned schema id -- authoritative for what the register did.
    A returned id unknown to the snapshot means a new version was created (the
    latest is ours); an id matching the version that WAS the latest means the
    register deduped onto it (the latest is ours); an id matching an OLDER
    version means the register deduped onto it, and the versions after it are
    soft-deleted before registering again -- the dedup then lands on that
    version, which is now the latest. Soft delete keeps the content resolvable
    by id, so messages already on the topic still deserialize (verified live:
    ids of the deleted versions still answer GET /schemas/ids/<id>)."""
    key_schema, value_schema = avro_schemas(cfg, key_columns, row_fields)
    for subject, schema in (
        (cfg.key_subject, key_schema),
        (cfg.value_subject, value_schema),
    ):
        built = avro_schema_string(schema)
        # FRESH reads, before any write: version -> (schema id, content == built).
        snapshot: dict[int, tuple[int, bool]] = {}
        try:
            for version in client.get_versions(subject):
                entry = client.get_version(subject, version)
                if entry.schema_id is None:
                    continue  # an entry without an id cannot match a register's return
                stored = cast(
                    "bool",
                    json.loads(registered_schema_text(entry.schema))
                    == json.loads(built),
                )
                snapshot[version] = (entry.schema_id, stored)
        except SchemaRegistryError:
            pass  # a missing subject registers below
        if snapshot and snapshot[max(snapshot)][1]:
            continue  # the latest already IS the built schema
        schema_id = client.register_schema(subject, Schema(built, "AVRO"))
        holder = next((v for v, (i, _) in snapshot.items() if i == schema_id), None)
        if holder is None or holder == max(snapshot):
            continue  # a new version was created, or the dedup landed on the version that was already latest
        # The register deduped onto an OLDER version: retire everything after it
        # (soft delete) and register again -- the dedup then lands on that
        # version, now the latest. No reads after the writes: the register's id
        # already told us everything this check would ask.
        for version in sorted((v for v in snapshot if v > holder), reverse=True):
            try:
                _ = client.delete_version(subject, version)
            except SchemaRegistryError:
                pass  # already gone
        _ = client.register_schema(subject, Schema(built, "AVRO"))


def build_avro_message(
    cfg: CdfSyncConfig,
    event: DebeziumEvent,
    key_columns: list[str],
    row_fields: list[RowField],
    serializers: tuple[WireAvroSerializer, WireAvroSerializer],
) -> tuple[bytes, bytes]:
    key, value = avro_payloads(event, key_columns, row_fields)
    key_serializer, value_serializer = serializers
    key_bytes = key_serializer(
        key, SerializationContext(cfg.kafka_topic, MessageField.KEY)
    )
    value_bytes = value_serializer(
        value, SerializationContext(cfg.kafka_topic, MessageField.VALUE)
    )
    # A None return means the serializer refused the payload -- a configuration
    # error, not a wire format; surface it as one instead of producing None.
    if key_bytes is None or value_bytes is None:
        raise RuntimeError(f"Avro serialization returned None for {cfg.kafka_topic}")
    return key_bytes, value_bytes
```
