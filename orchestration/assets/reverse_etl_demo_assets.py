"""The demo's own assets: the source-table setup and the demo seed. They create
infrastructure -- the source table (when the demo configures source_columns), the
Postgres watermark table, the demo rows -- so they belong to the demo, not to the
reusable sync component (decoupling plan step 4): a team pointing the sync at an
existing table brings their own table and their own state, and gets neither asset.
"""

import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor

from dagster import AssetExecutionContext, AssetKey, Field, MetadataValue, asset
from deltalake import DeltaTable
from kaizen_dagster_reverse_etl.core import delta_reader
from kaizen_dagster_reverse_etl.core.connections import DatabricksApi as LibraryDatabricks
from kaizen_dagster_reverse_etl.core.state import delta_state_ddl, iceberg_state_ddl

from . import reverse_etl_connections as connections
from .databricks_cost_meter import record as meter_record
from .databricks_cost_meter import reset as meter_reset
from .reverse_etl_cdf_setup import _cost_metadata, _run_sql_unmetered
from .reverse_etl_state import DuckDBSyncState, PostgresSyncState, build_sync_state
from .reverse_etl_config import ReverseEtlSyncConfig


_SEED_EXECUTOR = ThreadPoolExecutor(max_workers=1, thread_name_prefix="reverse-etl-seed")
_SEED_FUTURES: dict[str, Future] = {}
_SEED_FUTURES_LOCK = threading.Lock()


def _seed_work(token: str, cfg: ReverseEtlSyncConfig) -> tuple[list[float], Exception | None]:
    """Execute seed SQL without touching the process-wide meter; the seed asset records it."""
    durations: list[float] = []
    for statement in cfg.seed_statements:
        started = time.monotonic()
        try:
            _run_sql_unmetered(token, statement.replace("{source_table}", cfg.source_fqn))
        except Exception as error:
            durations.append(time.monotonic() - started)
            return durations, error
        durations.append(time.monotonic() - started)
    return durations, None


def _start_seed_prefetch(run_id: str, token: str, cfg: ReverseEtlSyncConfig) -> None:
    future = _SEED_EXECUTOR.submit(_seed_work, token, cfg)
    with _SEED_FUTURES_LOCK:
        _SEED_FUTURES[run_id] = future


def _take_seed_future(run_id: str) -> Future | None:
    with _SEED_FUTURES_LOCK:
        return _SEED_FUTURES.pop(run_id, None)


def _metadata_or_none(databricks, token: str, cfg, fqn: str) -> dict | None:
    try:
        return databricks.table_metadata(token, cfg, fqn)
    except RuntimeError as error:
        if "404" in str(error) or "TABLE_DOES_NOT_EXIST" in str(error):
            return None
        raise


def _properties(metadata: dict) -> dict[str, str]:
    return {str(k): str(v).lower() for k, v in (metadata.get("properties") or {}).items()}


def _source_matches(metadata: dict, cfg: ReverseEtlSyncConfig) -> bool:
    props = _properties(metadata)
    required = {
        "delta.enableChangeDataFeed": "true",
        "delta.columnMapping.mode": "name",
        "delta.enableDeletionVectors": "false",
    }
    if cfg.uniform:
        required.update({
            "delta.enableIcebergCompatV2": "true",
            "delta.universalFormat.enabledFormats": "iceberg",
        })
    if any(props.get(name) != value for name, value in required.items()):
        return False
    # delta-rs cannot honor UC's catalog max-version contract; the warehouse and
    # Delta Sharing engines can (the share's server-side version handling) — a
    # catalogManaged source is the production shape those engines exist for.
    return cfg.read_engine in ("databricks_sql", "delta_sharing") or "delta.feature.catalogManaged" not in props


def _state_matches(metadata: dict) -> bool:
    props = _properties(metadata)
    return (
        "delta.feature.catalogManaged" not in props
        and props.get("delta.enableDeletionVectors") == "false"
        and props.get("delta.enableRowTracking") == "false"
    )


def build_table_setup_asset(cfg: ReverseEtlSyncConfig, reset_dep: "AssetKey | None" = None):
    @asset(
        name=cfg.table_setup_asset,
        group_name=cfg.group_name,
        config_schema={
            "preserve_watermark": Field(bool, is_required=False, default_value=False),
            "prefetch_seed": Field(bool, is_required=False, default_value=False),
        },
        # reset_dep (the rebuild job only): one Nothing-edge puts the teardown ahead of
        # the create in the graph. The setup job's selection does not include the reset
        # asset, so a plain setup runs unblocked — the dep only binds where both are
        # selected.
        deps=([reset_dep] if reset_dep is not None else []),
        description=(
            f"Create the reverse-ETL source table {cfg.source_fqn} (Change Data Feed enabled "
            "at creation) and its watermark bookkeeping table, if absent. "
            "See docs/poc/REVERSE_ETL_CDF_POC_PLAN.md."
        ),
    )
    def table_setup(context: AssetExecutionContext):
        postgres, databricks = connections.state_postgres(), connections.databricks()
        databricks.require_env()
        token = databricks.cached_token()
        meter_reset()
        op_config = context.op_execution_context.op_config or {}
        preserve_watermark = bool(op_config.get("preserve_watermark", False))
        source_metadata = _metadata_or_none(databricks, token, cfg, cfg.source_fqn)
        source_valid = source_metadata is not None and _source_matches(source_metadata, cfg)
        if source_metadata is not None and not source_valid and cfg.source_columns:
            # Incompatible demo-owned table: preserve is not safe. If rebuild
            # deferred the watermark clear, the state check below clears it
            # before this version-reset source can reach the sync.
            databricks.run_sql(token, f"DROP TABLE IF EXISTS {cfg.source_fqn}")
            source_metadata = None

        # The key column leads the DDL, NOT NULL, no IDENTITY: the identity variant
        # was the UniForm blocker (2026-11) and rid's retirement (2026-12-12) leaves
        # the natural key (id) as the column anyway — the seeds and the change helper
        # supply key values explicitly (max+1), so the table needs no sequence. The
        # key column is deduped against source_columns (which also names it). The
        # informational primary key exposes that logical key to JDBC data editors;
        # Databricks does not enforce uniqueness, so the seeds still must preserve it.
        key_ddl = f"{cfg.key_column} BIGINT NOT NULL"
        primary_key_ddl = (
            f"CONSTRAINT {cfg.source_table}_pk PRIMARY KEY ({cfg.key_column}) NOT ENFORCED"
        )
        columns = ",\n            ".join(
            [
                key_ddl,
                *[c for c in cfg.source_columns if not c.split()[0] == cfg.key_column],
                primary_key_ddl,
            ]
        )
        if cfg.uniform:
            # UniForm (Iceberg compat) so other engines — StarRocks via UC's Iceberg
            # REST catalog — can read this table. Column mapping is an Iceberg-compat
            # requirement; deletion vectors must stay off for the same reason.
            properties = (
                "'delta.enableChangeDataFeed' = 'true',\n"
                "            'delta.columnMapping.mode' = 'name',\n"
                "            'delta.enableDeletionVectors' = 'false',\n"
                "            'delta.enableIcebergCompatV2' = 'true',\n"
                "            'delta.universalFormat.enabledFormats' = 'iceberg'"
            )
            ready = f"{cfg.source_fqn} ready (CDF + UniForm Iceberg enabled)"
        else:
            # The non-UniForm path: the shape of the real tables (catalogManaged
            # without UniForm — UC stamps catalogManaged on managed tables at
            # CREATE and this setup leaves the stamp in place unless the engine is
            # delta-rs, see below). Since 2026-12-18 the delta sync reads it over
            # Delta Sharing (zero DBU, no storage identity, no warehouse); the
            # trade is that StarRocks's databricks_uc catalog — which reads
            # UniForm's Iceberg metadata — does not see the table. Column mapping
            # is on anyway — it is NOT a UniForm feature, and without it Delta
            # refuses DROP COLUMN (and renames) outright, which the
            # drop-propagation demo needs. Note: such a table will NOT appear in
            # StarRocks' databricks_uc catalog. Deletion vectors are OFF: with DVs
            # enabled, a 1-row DELETE makes the Change Data Feed emit the whole
            # touched file (verified live: two single-row deletes on 100k-row files
            # produced 200000 delete + 100000 insert CDF rows, and the targets lost
            # 100000 legitimate rows) — the sync would relay that verbatim.
            properties = (
                "'delta.enableChangeDataFeed' = 'true',\n"
                "            'delta.columnMapping.mode' = 'name',\n"
                "            'delta.enableDeletionVectors' = 'false'"
            )
            ready = f"{cfg.source_fqn} ready (catalogManaged Delta: CDF + column mapping, no UniForm)"
        if cfg.source_columns and not source_valid:
            databricks.run_sql(
                token,
                f"""
        CREATE TABLE IF NOT EXISTS {cfg.source_fqn} (
            {columns}
        ) USING DELTA
        TBLPROPERTIES (
            {properties}
        )
        """,
            )
            if not cfg.uniform and cfg.read_engine == "delta_rss":
                # UC auto-upgrades managed tables on its own (vended-capable)
                # storage to catalogManaged the moment they are created — and a
                # catalogManaged table is unreadable by delta-rs: its reads must
                # honor the catalog's max catalog version, which the deltalake
                # binding does not expose (delta-io/delta-rs#4549). Dropping the
                # feature right after the CREATE reverts the auto-upgrade;
                # verified live (2026-12-13): the drop sticks — UC does not
                # re-upgrade on later DML — and vended reads work from then on.
                # Best-effort: a table without the feature fails the ALTER
                # harmlessly (the external-table escape needs a CREATE EXTERNAL
                # TABLE grant the SP does not have; this needs no infra).
                dropped = False
                try:
                    databricks.run_sql(token, f"ALTER TABLE {cfg.source_fqn} DROP FEATURE catalogManaged")
                    dropped = True
                    context.log.info(f"Dropped catalogManaged from {cfg.source_fqn} (UC's auto-upgrade at CREATE would block delta-rs)")
                except Exception as exc:
                    context.log.info(f"{cfg.source_fqn} carries no catalogManaged feature; nothing to drop ({type(exc).__name__})")
                if dropped:
                    # The removal commits through UC and reaches the Delta log
                    # through UC's asynchronous publication — measured live
                    # (2026-12-13): ~2s. Until it lands, the log head still
                    # carries catalogManaged and the deltalake binding refuses
                    # to load it (delta-io/delta-rs#4549), so a sync started in
                    # that window fails at its first read. Poll until delta-rs
                    # loads the head — with the sync's OWN read path, a vended
                    # credential plus the delta-rs open: pyarrow's
                    # AzureFileSystem cannot parse the vended container's
                    # `container@account` path form, so the SP-options probe
                    # fails a healthy table forever (that false timeout cost a
                    # setup run before this was found).
                    library_databricks = LibraryDatabricks(databricks.workspace_url)
                    deadline = time.monotonic() + 120
                    while True:
                        try:
                            probe_credential = library_databricks.vended_read_credential(token, cfg.source_fqn)
                            delta_reader.set_vended_credential(
                                {"account_name": probe_credential["account_name"], "sas_token": probe_credential["sas_token"]}
                            )
                            DeltaTable(probe_credential["location"], storage_options=delta_reader._options(probe_credential["location"])).version()
                            context.log.info(f"{cfg.source_fqn}: catalogManaged removal published to the Delta log (delta-rs loads the head)")
                            break
                        except Exception as exc:
                            if time.monotonic() > deadline:
                                raise RuntimeError(f"{cfg.source_fqn}: the catalogManaged removal was not published to the Delta log within 120s ({type(exc).__name__})") from None
                            time.sleep(5)
            context.log.info(ready)
        elif cfg.source_columns:
            context.log.info(f"{cfg.source_fqn} schema/options already compatible; reusing it without DDL")
        else:
            # No source_columns: an externally managed table. Validate but never
            # recreate it; a missing/incompatible source fails with its real reason.
            if source_metadata is None:
                databricks.table_location(token, cfg, cfg.source_fqn)  # raises the UC 404
            elif not source_valid:
                raise RuntimeError(f"{cfg.source_fqn} does not have the source options required by {cfg.sync_name}; the external table is left untouched")
            context.log.info(f"{cfg.source_fqn} exists with compatible options; left untouched (no source_columns configured)")

        # The sync's watermark state lives outside the lakehouse (private bookkeeping
        # nothing in Databricks reads), in the backend the config chose: the shared
        # Postgres table (the team creates it in production; the demo setup creates it
        # here), a local DuckDB file, which appears on first run (D15), or the UC-named
        # Delta table, created here with one warehouse statement (managed UC tables
        # cannot be created through the UC REST API from outside Databricks — the
        # statement-execution path is the one that works, and it costs no dedicated
        # compute). Same columns and semantics either way: append-only, freshest-row-wins.
        state_metadata = (
            _metadata_or_none(databricks, token, cfg, cfg.state_fqn)
            if cfg.state_backend in ("delta", "iceberg")
            else None
        )
        state_valid = state_metadata is not None and _state_matches(state_metadata)
        if state_metadata is not None and not state_valid:
            databricks.run_sql(token, f"DROP TABLE IF EXISTS {cfg.state_fqn}")
            state_metadata = None
        if cfg.state_backend == "duckdb":
            DuckDBSyncState(cfg.state_path).create()
            state_desc = f"{cfg.state_path} (DuckDB)"
        elif cfg.state_backend == "delta":
            if not state_valid:
                # The DDL keeps delta-rs able to read/write (DVs and RowTracking off).
                databricks.run_sql(token, delta_state_ddl(cfg.state_fqn).replace("CREATE TABLE ", "CREATE TABLE IF NOT EXISTS ", 1))
            state_desc = f"{cfg.state_fqn} (Delta, resolved through UC at run time)"
        elif cfg.state_backend == "iceberg":
            # The vendable-storage path: the state table is an Iceberg table created by
            # warehouse statements (the UC REST catalog returns 403 for external table
            # creation), then unlocked for external writers by dropping catalogManaged.
            # The sync itself reads/writes it through pyiceberg with vended credentials —
            # no direct storage identity anywhere. The library's DDL is one-time-setup
            # (a bare CREATE TABLE); the demo patches it for re-runs: IF NOT EXISTS on
            # the create, and the unlock ALTER tolerated when the feature is already
            # absent (DROP FEATURE has no IF EXISTS) — together those keep re-runs green.
            if not state_valid:
                state_ddl = iceberg_state_ddl(cfg.state_fqn).replace(
                    f"CREATE TABLE {cfg.state_fqn} (",
                    f"CREATE TABLE IF NOT EXISTS {cfg.state_fqn} (",
                    1,
                )
                for statement in state_ddl.split(";\n"):
                    try:
                        databricks.run_sql(token, statement)
                    except Exception as exc:
                        if "DROP FEATURE" in statement:
                            context.log.info(f"{cfg.state_fqn}: catalogManaged already absent; unlock ALTER skipped ({type(exc).__name__})")
                        else:
                            raise
            state_desc = f"{cfg.state_fqn} (Iceberg, read and written by pyiceberg over vended credentials)"
        else:
            PostgresSyncState(postgres, cfg.state_table).create()
            state_desc = f"{cfg.state_table} (Postgres)"
        context.log.info(f"{state_desc} ready (watermark + last_schema per sync)")

        # A reused source keeps advancing its Delta version, so the deferred
        # rebuild clear is unnecessary: the forced snapshot writes the newest
        # cursor after delivery. A recreated source can restart at version zero;
        # clear an existing compatible store so an older high cursor cannot win.
        if (
            preserve_watermark
            and cfg.source_columns
            and not source_valid
            and (cfg.state_backend not in ("delta", "iceberg") or state_valid)
        ):
            context.log.info(
                build_sync_state(cfg, postgres, databricks).clear(cfg.sync_name)
            )

        # No pre-seed watermark write: setup/rebuild jobs force a current-version
        # snapshot after seeding, and the sync writes state only after Kafka delivery.
        # The in-process executor runs assets serially. Start the independent seed
        # now so JDBC/RisingWave/StarRocks setup overlaps it; the seed asset waits.
        if op_config.get("prefetch_seed") and cfg.seed_statements:
            _start_seed_prefetch(context.run.run_id, token, cfg)
            context.log.info(f"Started seed prefetch for {cfg.source_fqn}")

        context.add_output_metadata({
            "source_table": MetadataValue.text(cfg.source_fqn),
            "state_table": MetadataValue.text(state_desc),
            **_cost_metadata(),
        })

    return table_setup


def build_seed_asset(cfg: ReverseEtlSyncConfig):
    @asset(
        name=cfg.seed_asset,
        group_name=cfg.group_name,
        # After table validation and BEFORE the forced snapshot sync. Seeded demo
        # sources are truncated and refilled by these statements; company has no
        # seed asset, so its external source is never truncated.
        deps=[AssetKey(cfg.table_setup_asset)],
        description=(
            f"Reset the demo seed rows in {cfg.source_fqn}. "
            f"Delivered as a fresh snapshot by {cfg.sync_asset}, which runs right after this."
        ),
    )
    def seed(context: AssetExecutionContext):
        future = _take_seed_future(context.run.run_id)
        meter_reset()
        prefetched = future is not None
        if future is None:
            databricks = connections.databricks()
            databricks.require_env()
            token = databricks.cached_token()
            for statement in cfg.seed_statements:
                databricks.run_sql(token, statement.replace("{source_table}", cfg.source_fqn))
        else:
            durations, error = future.result()
            for duration in durations:
                meter_record(duration)
            if error is not None:
                raise error
        context.log.info(f"Ran {len(cfg.seed_statements)} seed statement(s) against {cfg.source_fqn}")
        context.add_output_metadata({
            "statements": MetadataValue.int(len(cfg.seed_statements)),
            "prefetched": MetadataValue.bool(prefetched),
            **_cost_metadata(),
        })

    return seed
