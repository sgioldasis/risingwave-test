"""Turn a ReverseEtlSyncConfig into Dagster definitions: the four assets (source
table setup, CDF -> Kafka, RisingWave table, Debezium JDBC sink), a setup job that
materializes them in order, a reset job, and a sink health check with its job and schedule. Optionally also an asset that creates
the sync's Kafka topic (config.create_topic_asset).

    defs = Definitions.merge(base_defs, build_demo_defs(config))
"""

import dataclasses

from dagster import (
    AssetKey,
    AssetSelection,
    Definitions,
    define_asset_job,
    in_process_executor,
)

from kaizen_dagster_reverse_etl.components.cdf_sync.sync import build_sync_asset

from .reverse_etl_demo_assets import build_seed_asset, build_table_setup_asset
from .reverse_etl_duckdb_target import build_duckdb_target_asset
from .reverse_etl_config import (
    ReverseEtlSyncConfig,
    ReverseEtlTargetsConfig,
    duckdb_target_config,
    postgres_target_config,
    risingwave_target_config,
    starrocks_target_config,
)
from .reverse_etl_demo_hooks import DemoSyncHooks
from .reverse_etl_debezium_sink import build_debezium_sink_asset
from .reverse_etl_health import build_sink_health_check, build_sink_health_job_and_schedule
from .reverse_etl_initialized import build_initialized_asset, initialized_asset_name
from .reverse_etl_change import build_change_asset, build_change_job
from .reverse_etl_reset import build_reset_asset, reset_all_asset_name
from .reverse_etl_risingwave_setup import build_risingwave_table_asset
from .reverse_etl_starrocks_target import build_starrocks_target_asset
from .reverse_etl_topic import build_topic_asset


def build_target_defs(
    cfg: ReverseEtlTargetsConfig,
    source_fqn: str = "",
    read_engine: str = "delta_rss",
    sharing_profile: str = "",
    sharing_share: str = "",
    starrocks_deps: tuple[str, ...] | None = None,
    risingwave_deps: tuple[str, ...] | None = None,
    postgres_deps: tuple[str, ...] | None = None,
) -> Definitions:
    """The downstream side of the sync/targets seam (decoupling plan section 13): the selected
    target assets plus the sink health check with its job and schedule (D19: the check watches
    the connector and the lag, so it lives on the targets side). Takes only the targets config --
    no field of it names the source -- plus the two composition inputs the targets need:
    `source_fqn` (the RisingWave builder's CREATE reads the source's columns and types once) and
    `read_engine` (the schema read follows the sync's engine — `databricks_sql` sources have no
    SP-blob-readable location, so the CREATE reads the schema from the warehouse instead).

    The demo bridge (release design step 4): each target builds from its slim config, composed
    here from the merged one — the label strips the minted prefix, the default deps pin the
    reusable ordering (topic then sync), and the demo can move Kafka targets ahead of the
    snapshot so their background ingestion overlaps it."""
    has_postgres_target = "postgres" in cfg.targets
    if has_postgres_target:
        postgres_cfg = postgres_target_config(cfg)
        if postgres_deps is not None:
            # Start consuming as soon as the snapshot produces, rather than
            # paying the connector's catch-up and offset flush after delivery.
            postgres_cfg = dataclasses.replace(postgres_cfg, deps=postgres_deps)
        health_check = build_sink_health_check(postgres_cfg)
        health_job, health_schedule = build_sink_health_job_and_schedule(postgres_cfg, health_check)
    risingwave_cfg = None
    if "risingwave" in cfg.targets:
        risingwave_cfg = risingwave_target_config(
            cfg,
            source_fqn,
            read_engine=read_engine,
            sharing_profile=sharing_profile,
            sharing_share=sharing_share,
        )
        if risingwave_deps is not None:
            # Demo-only warm start: CREATE still runs serially, but Kafka
            # ingestion overlaps the snapshot instead of starting after it.
            risingwave_cfg = dataclasses.replace(risingwave_cfg, deps=risingwave_deps)
    has_starrocks_target = "starrocks" in cfg.targets
    starrocks_job = None
    if has_starrocks_target:
        starrocks_cfg = starrocks_target_config(
            cfg,
            source_fqn,
            read_engine=read_engine,
            sharing_profile=sharing_profile,
            sharing_share=sharing_share,
        )
        if starrocks_deps is not None:
            # Demo-only warm start: begin the offset-0 Routine Load before the
            # snapshot, hiding its external Kafka setup behind the sync. The
            # released target component keeps the default deps (topic + sync).
            starrocks_cfg = dataclasses.replace(starrocks_cfg, deps=starrocks_deps)
        # The recovery's phase D launches this by name: in_process (the same shape as
        # the sync/setup jobs) so the run pays the code import once — the asset's own
        # vended schema read + the StarRocks scheduler wait dominate, a per-step
        # subprocess re-import just added a second one.
        starrocks_job = define_asset_job(
            name=f"{cfg.sync_name}_starrocks_target_job",
            selection=AssetSelection.assets(AssetKey(starrocks_cfg.starrocks_asset)),
            executor_def=in_process_executor,
        )
    return Definitions(
        assets=[
            *([build_risingwave_table_asset(risingwave_cfg)] if risingwave_cfg is not None else []),
            *([build_debezium_sink_asset(postgres_cfg)] if has_postgres_target else []),
            *([build_duckdb_target_asset(duckdb_target_config(cfg))] if "duckdb" in cfg.targets else []),
            *([build_starrocks_target_asset(starrocks_cfg)] if has_starrocks_target else []),
        ],
        asset_checks=[health_check] if has_postgres_target else [],
        jobs=[
            *([health_job] if has_postgres_target else []),
            *([starrocks_job] if starrocks_job is not None else []),
        ],
        schedules=[health_schedule] if has_postgres_target else [],
    )


def build_demo_defs(cfg: ReverseEtlSyncConfig) -> Definitions:
    """The demo's builder: the sync asset plus everything the demo needs around it (table setup,
    topic, seed, make-change, the setup and reset jobs), composed with the downstream side via
    build_target_defs on the config's targets half. The reusable component builds only the sync
    asset itself (decoupling plan step 6). The targets are consumers of the sync's topic,
    selected by cfg.targets (plan section 12, option A): "risingwave" builds the RisingWave
    table, "postgres" the Debezium JDBC sink with its health check, "duckdb" a local file
    mirror."""
    assets = [
        build_table_setup_asset(cfg, reset_dep=AssetKey(reset_all_asset_name(cfg))),
        # The demo's hooks reach RisingWave, Kafka Connect and the Postgres target through the
        # env-fed connection functions (reverse_etl_connections.py) — nothing to declare as a
        # Dagster resource; the setup and topic assets are wired in as upstream deps.
        build_sync_asset(
            cfg,
            hooks=DemoSyncHooks(),
            # The seed rides as a dep: setup/rebuild force-snapshots its final
            # rows. Kafka targets are upstream in the demo so their background
            # ingestion overlaps this sync. Ordinary sync jobs
            # select neither seed nor targets and stay incremental.
            deps=[AssetKey(cfg.table_setup_asset), AssetKey(cfg.topic_asset)]
                 + ([AssetKey(cfg.seed_asset)] if cfg.seed_statements else [])
                 + ([AssetKey(cfg.risingwave_asset)] if "risingwave" in cfg.targets else [])
                 + ([AssetKey(cfg.sink_asset)] if "postgres" in cfg.targets else [])
                 + ([AssetKey(f"{cfg.sync_name}_starrocks_target")] if "starrocks" in cfg.targets else []),
        ),
    ]
    assets.append(build_reset_asset(cfg))
    assets.append(build_initialized_asset(cfg))
    if cfg.create_topic_asset:
        assets.append(build_topic_asset(cfg, cfg.topic_asset))
    if cfg.seed_statements:
        assets.append(build_seed_asset(cfg))
    # The demo-change helper builds its SQL from source_columns and the demo key `id`; a sync on an
    # existing table (no source_columns) has no such shape, so it gets no make_change asset or job.
    change_asset = build_change_asset(cfg) if cfg.source_columns else None
    if change_asset is not None:
        assets.append(change_asset)

    # AssetKey selection (not asset objects) so the shared topic asset, which this
    # function does not build, is still part of the job.
    job_assets = [
        cfg.table_setup_asset,
        cfg.topic_asset,
        cfg.sync_asset,
        *([cfg.risingwave_asset] if "risingwave" in cfg.targets else []),
        *([cfg.sink_asset] if "postgres" in cfg.targets else []),
        *([f"{cfg.sync_name}_duckdb_target"] if "duckdb" in cfg.targets else []),
        *([f"{cfg.sync_name}_starrocks_target"] if "starrocks" in cfg.targets else []),
    ]
    if cfg.seed_statements:
        job_assets.append(cfg.seed_asset)
    job_assets.append(initialized_asset_name(cfg))
    selection = AssetSelection.assets(*[AssetKey(name) for name in job_assets]).without_checks()
    snapshot_run_config = {
        "ops": {
            cfg.sync_asset: {"config": {"force_snapshot": True}},
            cfg.table_setup_asset: {"config": {"prefetch_seed": True}},
        }
    }
    rebuild_run_config = {
        "ops": {
            **snapshot_run_config["ops"],
            reset_all_asset_name(cfg): {
                "config": {"preserve_watermark": True}
            },
            cfg.table_setup_asset: {
                "config": {"preserve_watermark": True, "prefetch_seed": True}
            },
        }
    }
    setup_job = define_asset_job(
        name=cfg.setup_job,
        selection=selection,
        description=(
            f"Validate {cfg.sync_name}'s Databricks tables and Kafka topic, reset any demo "
            "seed rows, deliver a fresh snapshot, then build the selected targets "
            "(RisingWave, Postgres, DuckDB and StarRocks as configured)."
        ),
        executor_def=in_process_executor,
        config=snapshot_run_config,
    )
    # The UI's Sync button and the recovery's first syncs launch this job by name,
    # in_process like the setup/change jobs: the multiprocess default (what a bare
    # asset selection on __ASSET_JOB gets) spawns a fresh subprocess per step that
    # re-imports dagster + the library (~15-27s on this VM) before doing ~1s of
    # work — the topic step alone clocked 27.5s of which the list was ~1s. Topic
    # first, per the component's contract (_require_topic): a deleted topic
    # self-heals on the next sync instead of failing fast.
    sync_job = define_asset_job(
        name=f"{cfg.sync_name}_sync_job",
        selection=AssetSelection.assets(AssetKey(cfg.topic_asset), AssetKey(cfg.sync_asset)),
        description=f"Ensure {cfg.sync_name}'s Kafka topic exists, then run the sync.",
        executor_def=in_process_executor,
    )
    # The recovery's phase C launches ONE job per sync: the teardown asset ahead of the
    # full setup selection — one run (one code import) where the reset+setup chain used
    # to launch two. The order is graph-enforced, not selection-order luck: table_setup
    # carries a dep on reset_all, which only binds here (the setup job's selection
    # leaves the reset asset out, so a plain setup runs unblocked).
    rebuild_job = define_asset_job(
        name=f"{cfg.sync_name}_rebuild_job",
        selection=AssetSelection.assets(
            AssetKey(reset_all_asset_name(cfg)),
            *[AssetKey(name) for name in job_assets],
        ).without_checks(),
        description=(
            f"Reset and set up {cfg.sync_name} in one run: reset downstream history, "
            "validate/reuse Databricks tables, reset any seed rows, force a fresh "
            "snapshot sync, initialize targets, and verify readiness."
        ),
        executor_def=in_process_executor,
        config=rebuild_run_config,
    )
    return Definitions.merge(
        Definitions(
            assets=assets,
            jobs=[
                setup_job,
                sync_job,
                rebuild_job,
                *([build_change_job(cfg, change_asset)] if change_asset is not None else []),
            ],
        ),
        # The downstream side, on the config's targets half: the source knowledge crosses the
        # seam only as this explicit composition argument (plan section 13.2).
        build_target_defs(
            cfg.targets_config(),
            source_fqn=cfg.source_fqn,
            read_engine=cfg.read_engine,
            sharing_profile=cfg.sharing_profile,
            sharing_share=cfg.sharing_share,
            starrocks_deps=(cfg.topic_asset, cfg.table_setup_asset),
            risingwave_deps=(cfg.topic_asset, cfg.table_setup_asset),
            postgres_deps=(cfg.topic_asset, cfg.table_setup_asset),
        ),
    )
