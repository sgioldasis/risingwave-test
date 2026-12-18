"""Configuration for one reverse-ETL CDF sync (APR-233): Databricks Delta table ->
Kafka -> Postgres (Debezium JDBC sink) and RisingWave.

Two frozen dataclasses split the configuration by audience:

- `CdfSyncConfig` holds exactly what the sync asset needs: the Databricks source
  and key column, the Kafka topic, the Dagster names, and the message encoding.
  This is the configuration a team using the reverse-ETL component provides.
  It lives in the vendored library (kaizen_dagster_reverse_etl) and is re-exported
  here; the sync asset itself is the library's build_sync_asset.
- `ReverseEtlSyncConfig(CdfSyncConfig)` adds everything the demo needs around the
  sync: the tables and connector it creates, the targets, the reset allowlist, the
  seed. The demo's modules take this one; the sync's pure helpers take the base.
- `ReverseEtlTargetsConfig` is the downstream side of the sync/targets seam
  (decoupling plan section 13): the seam fields (topic, key column, encoding)
  plus the target names -- and nothing about the source table, which a target
  cannot know. `ReverseEtlSyncConfig.targets_config()` derives it.

Both are keyword-only, so the demo fields can carry defaults without ordering
constraints. The modules in this package take a config as a parameter;
reverse_etl_defs.build_demo_defs (the demo's builder) turns one into Definitions. Build the demo
config with ReverseEtlSyncConfig.for_name(), which derives every name from a short
label; the ReverseEtlCdfSync component does so from YAML.

The notebook (notebooks/reverse_etl_cdf_to_kafka.py) runs inside Databricks and
cannot import this module, so it repeats the Databricks-side values as widget
defaults; keep them equal to the config it serves.

No imports from the asset modules, so any of them can import this one.
"""

from dataclasses import dataclass

from kaizen_dagster_reverse_etl.components.cdf_sync.config import CdfSyncConfig


def dagster_names(label: str) -> dict:
    """The Dagster object names for a sync labelled `label` (reverse_etl_<label>_<role>): the
    asset group and names, and the job names. The demo component derives these from its `name`
    attribute. The infrastructure names are never derived — they are explicit in the YAML.

    bootstrap_job is build-only: the released ReverseEtlCdfSync component's bootstrap job,
    which no config object carries (the demo's setup job orders topic then sync itself)."""
    base = f"reverse_etl_{label}"
    return {
        "group_name": base,
        "table_setup_asset": f"{base}_table_setup",
        "sync_asset": f"{base}_to_kafka",
        "risingwave_asset": f"{base}_risingwave_target",
        "sink_asset": f"{base}_jdbc_sink",
        "topic_asset": f"{base}_topic_setup",
        "bootstrap_job": f"{base}_bootstrap_job",
        "setup_job": f"{base}_setup_job",
        "reset_job": f"{base}_reset_job",
        "seed_asset": f"{base}_seed",
    }


def connect_consumer_group(connector_name: str) -> str:
    """Kafka Connect names a sink connector's consumer group connect-<name>."""
    return f"connect-{connector_name}"


def avro_key_subject(kafka_topic: str) -> str:
    """The registry subject for a topic's key schema."""
    return f"{kafka_topic}-key"


def avro_value_subject(kafka_topic: str) -> str:
    """The registry subject for a topic's value schema."""
    return f"{kafka_topic}-value"


def _check_targets(targets: tuple[str, ...], duckdb_target_path: str, starrocks_table: str = "") -> None:
    """The target selection (plan section 12, option A), validated identically wherever it
    appears: both the sync config and the targets config carry it."""
    unknown = set(targets) - {"risingwave", "postgres", "duckdb", "starrocks"}
    if unknown:
        raise ValueError(f"unknown target(s) {sorted(unknown)} -- targets may contain 'risingwave', 'postgres', 'duckdb', 'starrocks'")
    if "duckdb" in targets and not duckdb_target_path:
        raise ValueError("duckdb_target_path is required when the duckdb target is selected")
    if "starrocks" in targets and not starrocks_table:
        raise ValueError("starrocks_table is required when the starrocks target is selected")


@dataclass(frozen=True, kw_only=True)
class ReverseEtlTargetsConfig:
    """The downstream side of the sync/targets seam (decoupling plan section 13): everything the
    targets need to consume the sync's topic, and nothing about the source table — a target
    cannot know where the events came from. The one source knowledge left is `source_fqn`, an
    explicit composition argument to the RisingWave builder (its CREATE reads the source's
    columns and types once), not a field here."""

    # --- the seam (section 13.2): what the sync puts on the topic ---------------
    sync_name: str
    # The targets' only input.
    kafka_topic: str
    # The message key: the RisingWave primary key and the sink's primary.key.fields.
    key_column: str
    # The Debezium envelope's name (<sync_name>.<schema>.<source_table>): the Avro
    # schemas' namespace, which the RisingWave registration must match exactly to
    # read the wire. The sync decides it; a target treats it as opaque text.
    envelope_schema_name: str
    # How to decode: Connect JSON with the schema embedded in every message, or the
    # registry's <topic>-key and <topic>-value subjects.
    encoding: str = "json"
    schema_registry_url: str = "http://staging-schema-registry.kaizengaming.net/apis/ccompat/v7"

    # --- the Dagster names and the target names (section 11) ---------------------
    group_name: str
    # Composition: the target assets are consumers, ordered after the sync's (and the
    # topic's) assets by name -- the only hold they have on the upstream side.
    sync_asset: str
    topic_asset: str
    risingwave_asset: str
    sink_asset: str
    connector_name: str
    postgres_table: str
    risingwave_table: str

    # --- the selection (section 12) ----------------------------------------------
    sink_tasks_max: int = 1
    targets: tuple[str, ...] = ("risingwave", "postgres")
    duckdb_target_path: str = ""
    # The StarRocks target's table (typed like postgres_table): a PK table fed by a
    # Routine Load on the topic. Required when "starrocks" is in targets.
    starrocks_table: str = ""

    def __post_init__(self) -> None:
        if self.encoding not in ("json", "avro"):
            raise ValueError(f"encoding must be 'json' or 'avro', got {self.encoding!r}")
        if self.sink_tasks_max < 1:
            raise ValueError(f"sink_tasks_max must be at least 1, got {self.sink_tasks_max}")
        _check_targets(self.targets, self.duckdb_target_path, self.starrocks_table)

    @property
    def consumer_group(self) -> str:
        return connect_consumer_group(self.connector_name)

    @property
    def key_subject(self) -> str:
        return avro_key_subject(self.kafka_topic)

    @property
    def value_subject(self) -> str:
        return avro_value_subject(self.kafka_topic)


@dataclass(frozen=True, kw_only=True)
class ReverseEtlSyncConfig(CdfSyncConfig):
    """The demo's configuration: `CdfSyncConfig` plus everything the PoC creates
    around the sync (source and state tables, connector, targets, reset, seed)."""

    # Column DDL for the source table besides the key, used only when the setup
    # asset creates the table (the demo does; a real table already exists).
    source_columns: tuple[str, ...]
    connector_name: str
    postgres_table: str
    risingwave_table: str
    # StarRocks target table; empty = the sync has no StarRocks target.
    starrocks_table: str = ""

    # --- the rest of the Dagster definitions built for it ----------------------
    table_setup_asset: str
    risingwave_asset: str
    sink_asset: str
    # Name of the asset that makes sure the topic exists. If create_topic_asset is
    # False it must already exist elsewhere (the demo uses the shared
    # kafka_output_topics_setup); if True the sync's own asset of that name is built.
    topic_asset: str
    create_topic_asset: bool
    setup_job: str
    reset_job: str

    # --- reset safety allowlist ------------------------------------------------
    # The reset job drops tables, a connector and a topic, so it refuses to run
    # unless every name it touches starts with one of these prefixes and the
    # Databricks schema equals reset_schema. Set them deliberately.
    reset_name_prefixes: tuple[str, ...]
    reset_schema: str

    # --- optional demo seed ----------------------------------------------------
    # SQL run against the source table by the seed asset, after everything else in
    # the setup job, so the rows wait in Databricks until the sync is run. Each
    # statement may use {source_table}. Leave empty for a real table.
    seed_asset: str = ""
    seed_statements: tuple[str, ...] = ()

    # --- connector throughput --------------------------------------------------
    # tasks.max of the Debezium JDBC sink. One task drained 300,000 messages at about 35,000 to
    # 40,000 rows a second in a local test, far more than a daily load needs; raise it (the topic has 15
    # partitions) for a backfill. See docs/poc/REVERSE_ETL_DRT_COMPARISON.md section 4.8.
    sink_tasks_max: int = 1

    # --- source table format ----------------------------------------------------
    # True (default): the setup asset creates the source with UniForm (Iceberg
    # compat) so other engines — StarRocks via UC's Iceberg REST catalog — can read
    # it. False: plain Delta with only Change Data Feed, for showing the sync is
    # UniForm-agnostic (the delta sync). Only affects a table the setup asset
    # creates; an existing source table is never touched.
    uniform: bool = True

    # --- target schema reconciliation --------------------------------------------
    # False (default): targets only ever gain columns (add_missing_columns, and
    # the Debezium JDBC sink does the same on Postgres). True: a schema change
    # the source made — recorded in the state table's last_schema and absent
    # from the current schema read — is followed at the next sync: a dropped
    # column is dropped from RisingWave and Postgres, and a renamed column (its
    # delta.columnMapping.id survives the rename) is renamed on both with the
    # target data preserved. Opt-in because drops destroy target data
    # automatically; the evidence rule is what keeps a partial schema read from
    # ever cascading into changes (docs/poc/REVERSE_ETL_LIVE_DEMO.md,
    # drop-propagation section).
    propagate_drops: bool = False

    # --- target selection (plan section 12, option A) ----------------------------
    # Which target stacks the demo builds, as consumers of the sync's Kafka topic:
    # "risingwave" (the RisingWave table), "postgres" (the Debezium JDBC sink and its
    # health check) and "duckdb" (a local DuckDB file mirror at duckdb_target_path).
    # Default: both warehouse targets, the demo's shape so far. The sync itself is
    # untouched by this -- it produces to Kafka and its state, and nothing else.
    targets: tuple[str, ...] = ("risingwave", "postgres")
    # The DuckDB target's file. Explicit like every infrastructure name: it lands in
    # a real system. Local file, one target per file (DuckDB allows one writer).
    duckdb_target_path: str = ""

    def __post_init__(self) -> None:
        super().__post_init__()
        if self.sink_tasks_max < 1:
            raise ValueError(f"sink_tasks_max must be at least 1, got {self.sink_tasks_max}")
        _check_targets(self.targets, self.duckdb_target_path, self.starrocks_table)

    @property
    def consumer_group(self) -> str:
        return connect_consumer_group(self.connector_name)

    @property
    def key_subject(self) -> str:
        return avro_key_subject(self.kafka_topic)

    @property
    def value_subject(self) -> str:
        return avro_value_subject(self.kafka_topic)

    def targets_config(self) -> ReverseEtlTargetsConfig:
        """The downstream half of this config (plan section 13): the seam fields and the target
        names, nothing about the source. The demo's builder hands this to build_target_defs."""
        return ReverseEtlTargetsConfig(
            sync_name=self.sync_name,
            kafka_topic=self.kafka_topic,
            key_column=self.key_column,
            envelope_schema_name=self.envelope_schema_name,
            encoding=self.encoding,
            schema_registry_url=self.schema_registry_url,
            group_name=self.group_name,
            sync_asset=self.sync_asset,
            topic_asset=self.topic_asset,
            risingwave_asset=self.risingwave_asset,
            sink_asset=self.sink_asset,
            connector_name=self.connector_name,
            postgres_table=self.postgres_table,
            risingwave_table=self.risingwave_table,
            sink_tasks_max=self.sink_tasks_max,
            targets=self.targets,
            duckdb_target_path=self.duckdb_target_path,
            starrocks_table=self.starrocks_table,
        )

    @classmethod
    def for_name(
        cls,
        name: str,
        *,
        catalog: str,
        schema: str,
        source_columns: tuple[str, ...],
        key_column: str = "rid",
        seed_statements: tuple[str, ...] = (),
        uniform: bool = True,
    ) -> "ReverseEtlSyncConfig":
        """A test helper: a config for a sync labelled `name` (for example "cdf" or "orders") with
        every name derived as reverse_etl_<name>_<role> and the default state backend. Production
        paths keep the infrastructure names explicit (the components' YAML); only the tests derive
        them, to stay short."""
        return cls(
            sync_name=f"reverse_etl_{name}",
            label=name,
            # for_name derives everything (a test helper): the watermark key is not pinned.
            sync_name_explicit=False,
            catalog=catalog,
            schema=schema,
            source_table=f"reverse_etl_{name}_source",
            key_column=key_column,
            source_columns=source_columns,
            kafka_topic=f"reverse_etl_{name}_topic",
            connector_name=f"reverse_etl_{name}_sink",
            postgres_table=f"reverse_etl_{name}_target",
            risingwave_table=f"reverse_etl_{name}_target",
            create_topic_asset=True,
            reset_name_prefixes=("reverse_etl_",),
            reset_schema=schema,
            seed_statements=seed_statements,
            uniform=uniform,
            # bootstrap_job is build-only (the released component's); see the dagster_names docstring.
            **{k: v for k, v in dagster_names(name).items() if k != "bootstrap_job"},
        )


# --- the slim per-target configs (release design) ---------------------------------------------
#
# One dataclass per target, each carrying only that target's fields: a team takes only the
# targets it wants, and a target cannot know things its target does not need (the postgres and
# duckdb targets carry no source knowledge at all). Names the target mints derive from the label
# (reverse_etl_<label>[_<role>]); every derived field keeps an explicit override — including the
# Dagster-internal ones, which the released components simply never expose in YAML but the demo
# bridge passes through (the demo's naming rule keeps its per-name overrides).


@dataclass(frozen=True, kw_only=True)
class RisingwaveTargetConfig:
    """The RisingWave target only: the seam fields plus the one composition input `source_fqn`
    (its CREATE reads the source's columns and types once — the seam's single composition input)
    and nothing about the sync's state, reset or demo."""

    # --- identity ---
    label: str

    # --- the seam (section 13.2): what the sync puts on the topic, plus the composition input ---
    # The envelope's prefix: the envelope schema name composes from it and the source's last two
    # components — the same formula the sync side uses, so the Avro registration byte-matches by
    # arithmetic, not discipline (the wire contract).
    sync_name: str
    kafka_topic: str
    key_column: str
    source_fqn: str

    # --- overrides (empty derives from the label) ---
    risingwave_table: str = ""
    group_name: str = ""
    risingwave_asset: str = ""
    encoding: str = "json"
    schema_registry_url: str = "http://staging-schema-registry.kaizengaming.net/apis/ccompat/v7"
    # The sync's read engine: the CREATE's schema read follows it (the SQL engine's
    # sources have no blob-readable location for the SP — the schema comes from the
    # warehouse's information_schema instead).
    read_engine: str = "delta_rss"
    # The delta_sharing engine's fields (schema comes from the share's table metadata).
    sharing_profile: str = ""
    sharing_share: str = ""

    # --- ordering: asset-key names this target's asset runs after ---
    deps: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if self.encoding not in ("json", "avro"):
            raise ValueError(f"encoding must be 'json' or 'avro', got {self.encoding!r}")
        if self.read_engine == "delta_sharing" and not (self.sharing_profile and self.sharing_share):
            raise ValueError(
                "read_engine='delta_sharing' requires sharing_profile and sharing_share on the target config"
            )
        if not self.risingwave_table:
            object.__setattr__(self, "risingwave_table", f"reverse_etl_{self.label}_target")
        if not self.group_name:
            object.__setattr__(self, "group_name", dagster_names(self.label)["group_name"])
        if not self.risingwave_asset:
            object.__setattr__(self, "risingwave_asset", dagster_names(self.label)["risingwave_asset"])

    @property
    def envelope_schema_name(self) -> str:
        # Debezium's <server>.<schema>.<table> convention over the source's last two components —
        # CdfSyncConfig.envelope_schema_name is the same formula on the sync side.
        schema, table = self.source_fqn.rsplit(".", 2)[-2:]
        return f"{self.sync_name}.{schema}.{table}"

    @property
    def key_subject(self) -> str:
        return avro_key_subject(self.kafka_topic)

    @property
    def value_subject(self) -> str:
        return avro_value_subject(self.kafka_topic)


@dataclass(frozen=True, kw_only=True)
class PostgresTargetConfig:
    """The Debezium JDBC sink target plus the sink health check with its job and schedule (D19:
    the check watches the connector and its lag, so it exists only when this target does). The
    connector's Postgres coordinates are deliberately absent — the connector opens the JDBC
    connection itself and reads them from the environment (the env contract)."""

    # --- identity ---
    label: str

    # --- the seam: what the sync puts on the topic ---
    kafka_topic: str
    key_column: str

    # --- overrides (empty derives from the label) ---
    connector_name: str = ""
    postgres_table: str = ""
    group_name: str = ""
    sink_asset: str = ""
    sink_tasks_max: int = 1
    encoding: str = "json"
    schema_registry_url: str = "http://staging-schema-registry.kaizengaming.net/apis/ccompat/v7"

    # --- ordering ---
    deps: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if self.encoding not in ("json", "avro"):
            raise ValueError(f"encoding must be 'json' or 'avro', got {self.encoding!r}")
        if self.sink_tasks_max < 1:
            raise ValueError(f"sink_tasks_max must be at least 1, got {self.sink_tasks_max}")
        if not self.connector_name:
            object.__setattr__(self, "connector_name", f"reverse_etl_{self.label}_sink")
        if not self.postgres_table:
            object.__setattr__(self, "postgres_table", f"reverse_etl_{self.label}_target")
        if not self.group_name:
            object.__setattr__(self, "group_name", dagster_names(self.label)["group_name"])
        if not self.sink_asset:
            object.__setattr__(self, "sink_asset", dagster_names(self.label)["sink_asset"])

    @property
    def consumer_group(self) -> str:
        return connect_consumer_group(self.connector_name)

    @property
    def health_job_name(self) -> str:
        return f"reverse_etl_{self.label}_sink_health_job"

    @property
    def health_schedule_name(self) -> str:
        return f"reverse_etl_{self.label}_sink_health_schedule"


@dataclass(frozen=True, kw_only=True)
class DuckdbTargetConfig:
    """The stateless local mirror: drains the topic, keeps the latest event per key, tombstones on
    op=="d", table named after the topic. The path is typed — a deployment decision, not a minted
    name. It re-reads the whole topic every run (no committed offsets), so it is a dev mirror with
    a stated ceiling: PoC-volume topics, not a high-rate production topic."""

    # --- identity ---
    label: str

    # --- the seam ---
    kafka_topic: str
    key_column: str
    # Defaulted empty so omitting it fails with the explanation below, not a TypeError.
    duckdb_target_path: str = ""

    # --- overrides (empty derives from the label) ---
    group_name: str = ""
    duckdb_asset: str = ""
    encoding: str = "json"
    schema_registry_url: str = "http://staging-schema-registry.kaizengaming.net/apis/ccompat/v7"

    # --- ordering ---
    deps: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if self.encoding not in ("json", "avro"):
            raise ValueError(f"encoding must be 'json' or 'avro', got {self.encoding!r}")
        if not self.duckdb_target_path:
            raise ValueError("duckdb_target_path is required: the mirror's file is a deployment decision, not a minted name")
        if not self.group_name:
            object.__setattr__(self, "group_name", dagster_names(self.label)["group_name"])
        if not self.duckdb_asset:
            object.__setattr__(self, "duckdb_asset", f"reverse_etl_{self.label}_duckdb_target")

    @property
    def consumer_group(self) -> str:
        # Rename-safe on purpose: the mirror reads from earliest and never commits offsets, so a
        # renamed label does not strand a group's committed state.
        return f"{self.label}-duckdb-target"


def risingwave_target_config(
    cfg: ReverseEtlTargetsConfig,
    source_fqn: str = "",
    read_engine: str = "delta_rss",
    sharing_profile: str = "",
    sharing_share: str = "",
) -> RisingwaveTargetConfig:
    """The demo bridge (release design): the slim RisingWave config composed from the demo's
    merged targets config. The label strips the minted prefix (every demo sync_name conforms to
    reverse_etl_<label>), the table and encoding pass through, and the deps pin today's ordering
    (topic then sync) — the demo's target assets keep their upstream edges byte-identically.
    `read_engine` (and the delta_sharing engine's profile/share) is an explicit composition
    input (the targets config cannot know it — the seam keeps source knowledge out; the caller
    takes it from the sync's config)."""
    return RisingwaveTargetConfig(
        label=cfg.sync_name.removeprefix("reverse_etl_"),
        source_fqn=source_fqn,
        sync_name=cfg.sync_name,
        kafka_topic=cfg.kafka_topic,
        key_column=cfg.key_column,
        risingwave_table=cfg.risingwave_table,
        group_name=cfg.group_name,
        risingwave_asset=cfg.risingwave_asset,
        encoding=cfg.encoding,
        schema_registry_url=cfg.schema_registry_url,
        read_engine=read_engine,
        sharing_profile=sharing_profile,
        sharing_share=sharing_share,
        deps=(cfg.topic_asset, cfg.sync_asset),
    )


def postgres_target_config(cfg: ReverseEtlTargetsConfig) -> PostgresTargetConfig:
    """The demo bridge's postgres half: same label rule, the connector and table names pass
    through (byte-identical demo names), the health job and schedule keep theirs via the label."""
    return PostgresTargetConfig(
        label=cfg.sync_name.removeprefix("reverse_etl_"),
        kafka_topic=cfg.kafka_topic,
        key_column=cfg.key_column,
        connector_name=cfg.connector_name,
        postgres_table=cfg.postgres_table,
        group_name=cfg.group_name,
        sink_asset=cfg.sink_asset,
        sink_tasks_max=cfg.sink_tasks_max,
        encoding=cfg.encoding,
        schema_registry_url=cfg.schema_registry_url,
        deps=(cfg.topic_asset, cfg.sync_asset),
    )


def duckdb_target_config(cfg: ReverseEtlTargetsConfig) -> DuckdbTargetConfig:
    """The demo bridge's duckdb half. One accepted demo delta: the consumer group becomes
    <label>-duckdb-target (was <sync_name>-duckdb-target) — rename-safe, the mirror never
    commits offsets."""
    return DuckdbTargetConfig(
        label=cfg.sync_name.removeprefix("reverse_etl_"),
        kafka_topic=cfg.kafka_topic,
        key_column=cfg.key_column,
        duckdb_target_path=cfg.duckdb_target_path,
        group_name=cfg.group_name,
        encoding=cfg.encoding,
        schema_registry_url=cfg.schema_registry_url,
        deps=(cfg.sync_asset,),
    )


@dataclass(frozen=True, kw_only=True)
class StarrocksTargetConfig:
    """The StarRocks target: a Primary Key table fed by a Routine Load on the sync's topic
    (docs/poc/STARROCKS_SERVING_LAYER.md §12). Native upserts keyed by the sync's key column;
    Debezium deletes handled in the COLUMNS mapping (before-image fallback + __op marker).
    Debezium Avro and Connect JSON are both supported: Avro carries the envelope directly,
    while Connect JSON nests it under the top-level `payload` beside the embedded schema."""

    # --- identity ---
    label: str
    sync_name: str

    # --- the seam ---
    kafka_topic: str
    key_column: str
    encoding: str = "json"
    schema_registry_url: str = "http://staging-schema-registry.kaizengaming.net/apis/ccompat/v7"

    # --- the target (typed, a deployment decision) ---
    starrocks_table: str = ""
    starrocks_database: str = "reverse_etl"
    # The table needs the source's current columns and types once, like the RisingWave
    # target — the one composition input the seam allows (plan section 13.2).
    source_fqn: str = ""
    # The CREATE's schema read follows the sync's read engine (see RisingwaveTargetConfig).
    read_engine: str = "delta_rss"
    # The delta_sharing engine's fields (schema comes from the share's table metadata).
    sharing_profile: str = ""
    sharing_share: str = ""

    # --- overrides (empty derives from the label) ---
    group_name: str = ""
    starrocks_asset: str = ""

    # --- ordering ---
    deps: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if self.encoding not in ("json", "avro"):
            raise ValueError(f"the starrocks target supports encoding='json' or 'avro', got {self.encoding!r}")
        if not self.starrocks_table:
            raise ValueError("starrocks_table is required: the table name is a deployment decision, not a minted name")
        if not self.source_fqn:
            raise ValueError("source_fqn is required for the starrocks target: the CREATE reads the source's columns")
        if not self.group_name:
            object.__setattr__(self, "group_name", dagster_names(self.label)["group_name"])
        if not self.starrocks_asset:
            object.__setattr__(self, "starrocks_asset", f"reverse_etl_{self.label}_starrocks_target")

    @property
    def routine_load_name(self) -> str:
        return f"reverse_etl_{self.label}_rl"


def starrocks_target_config(
    cfg: ReverseEtlTargetsConfig,
    source_fqn: str = "",
    read_engine: str = "delta_rss",
    sharing_profile: str = "",
    sharing_share: str = "",
) -> StarrocksTargetConfig:
    """The demo bridge's starrocks half: same label rule as the other slim configs, the table
    and encoding pass through, deps pin today's ordering (topic then sync). `read_engine`
    (and the delta_sharing engine's profile/share) is an explicit composition input like
    source_fqn (the CREATE reads the source's columns)."""
    return StarrocksTargetConfig(
        label=cfg.sync_name.removeprefix("reverse_etl_"),
        sync_name=cfg.sync_name,
        kafka_topic=cfg.kafka_topic,
        key_column=cfg.key_column,
        encoding=cfg.encoding,
        schema_registry_url=cfg.schema_registry_url,
        starrocks_table=cfg.starrocks_table,
        group_name=cfg.group_name,
        deps=(cfg.topic_asset, cfg.sync_asset),
        source_fqn=source_fqn,
        read_engine=read_engine,
        sharing_profile=sharing_profile,
        sharing_share=sharing_share,
    )
