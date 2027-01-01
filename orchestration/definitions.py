"""Dagster definitions for the realtime funnel dbt project."""
import logging
import os
import subprocess
import json
from datetime import datetime, timezone
from pathlib import Path
from dagster import (
    Definitions,
    define_asset_job,
    in_process_executor,
    ScheduleDefinition,
    AssetExecutionContext,
    asset,
    sensor,
    RunRequest,
    DefaultSensorStatus,
    AssetKey,
    AssetSelection,
    AssetSpec,
    load_defs,
)
from dagster_dbt import DbtCliResource, DbtProject, dbt_assets, DagsterDbtTranslator

from .assets.reverse_etl_drt import drt_resource
from .assets.reverse_etl_notebook_job import reverse_etl_notebook_sync_job
from .assets.iceberg_countries import iceberg_countries
from .assets.risingwave_udfs import risingwave_python_udfs
from .assets.postgres_sink_setup import postgres_funnel_table
from .assets.modern_dashboard_setup import modern_dashboard_databricks_table
from .assets.modern_dashboard_preflight import modern_dashboard_preflight
from .assets.iceberg_compaction import iceberg_compaction_job, spark_session_resource
from .assets.casino_prd_setup import (
    casino_prd_proto_fetch,
    casino_prd_proto_compile,
    casino_prd_proto_upload,
    casino_avro_schema_register,
    casino_trino_views,
    databricks_uc_tables_setup,
)
from .assets.datafusion_demo import casino_datafusion_demo
from .assets.databricks_optimize import databricks_optimize
from .assets.databricks_turnover_views import databricks_turnover_latest_view
from .assets.landing_to_bronze import casino_landing_to_bronze
from .assets.kafka_topics_setup import kafka_output_topics_setup
from .assets.reverse_etl_consumer import (
    reverse_etl_consumer_job,
    reverse_etl_delta_consumer_report,
    reverse_etl_delta_json_jdbc_sink,
    reverse_etl_delta_postgres_target,
)
from .assets.databricks_datafusion_demo import databricks_datafusion_demo
from .assets.funnel_direct_kafka_setup import funnel_events_direct_kafka
from .assets.starrocks_feature_demo_setup import starrocks_feature_demo_setup
from .assets.funnel_historical_watermark import (
    funnel_historical_watermark,
    funnel_historical_watermark_job,
    funnel_historical_watermark_schedule,
)
from .assets.wallet_direct_kafka_setup import (
    wallet_transactions_direct_kafka_setup,
    wallet_status_update_load_job,
)
from .assets.wallet_sync_mv_setup import wallet_transactions_log_setup
from .assets.wallet_agg_key_setup import wallet_type_totals_agg
from .assets.funnel_agg_key_setup import funnel_daily_totals_agg
from .assets.funnel_sync_mv_setup import funnel_sync_mvs
from . import defs as reverse_etl_yaml_defs  # not `defs`: that is the Definitions below
from .assets import reverse_etl_jobotron as jobotron_assets
from .assets.jobotron_partition_sync import jobotron_dynamic_partition_sync

from .constants import dbt_PROJECT_PATH, dbt_STARROCKS_PROJECT_PATH
# Set up logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# Load .env into the process so dbt picks up ADLS/Kafka vars.
# Dagster does not auto-source .env; without this the SAS token is absent and
# RisingWave rejects the schema.location HTTPS request with 409.
# Only sets vars not already present — existing process-level vars take precedence.
_env_file = Path(__file__).parent.parent / ".env"
if _env_file.exists():
    import re as _re
    _env_re = _re.compile(r'^(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*[=:]\s*"?(.*?)"?\s*(?:#.*)?\s*$')
    with open(_env_file) as _ef:
        for _line in _ef:
            _line = _line.strip()
            if _line and not _line.startswith('#'):
                _m = _env_re.match(_line)
                if _m and _m.group(1) not in os.environ:
                    os.environ[_m.group(1)] = _m.group(2)
    del _re, _env_re, _ef

# The vendored delta-to-kafka wheel reads the same SP and Kafka secrets under its
# own names: its auth path (read_credentials) ignores DATABRICKS_AZURE_* and wants
# MULTI_WORKSPACE_ARM_*, and its kafka_profiles.conf pins OPENSHIFT_STG_KAFKA_PASSWORD.
# Derive the aliases from the canonical vars instead of duplicating the secrets in .env.
for _alias, _canonical in (
    ("MULTI_WORKSPACE_ARM_TENANT_ID", "DATABRICKS_AZURE_TENANT_ID"),
    ("MULTI_WORKSPACE_ARM_CLIENT_ID", "DATABRICKS_AZURE_CLIENT_ID"),
    ("MULTI_WORKSPACE_ARM_CLIENT_SECRET", "DATABRICKS_AZURE_CLIENT_SECRET"),
    ("OPENSHIFT_STG_KAFKA_PASSWORD", "KAFKA_OUTPUT_SASL_PASSWORD"),
):
    if _canonical in os.environ:
        os.environ.setdefault(_alias, os.environ[_canonical])
del _alias, _canonical

# Note: RisingWave native Iceberg source is working via Trino-written tables.
# Keep runtime setup lightweight; avoid dropping/recreating Iceberg tables on each dbt run.


def _ensure_valid_manifest():
    """Ensure manifest exists with all required fields for Dagster."""
    manifest_path = Path(dbt_PROJECT_PATH) / "target" / "manifest.json"
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    
    manifest = None
    needs_write = False

    if manifest_path.exists():
        try:
            with open(manifest_path) as f:
                manifest = json.load(f)
        except Exception:
            manifest = None

    if manifest is None:
        # The manifest is missing or corrupt: regenerate it with `dbt parse`. Writing an
        # empty skeleton here instead made the whole code location fail to load -- the
        # dbt assets vanish and every job selecting them raises DagsterInvalidSubsetError
        # (seen live 2026-10-26 after dbt/target was wiped: a 0-node manifest and
        # 'Error loading repository location'). The parse below is the same one the
        # no-manifest branch used to be preempted from running.
        logger.info("Manifest missing or unparseable -- running `dbt parse` to regenerate it...")
        parse_env = os.environ.copy()
        parse_env.setdefault("DBT_PROFILES_DIR", str(dbt_PROJECT_PATH))
        parse = subprocess.run(
            ["dbt", "parse", "--no-partial-parse", "--project-dir", str(dbt_PROJECT_PATH)],
            capture_output=True, text=True,
            cwd=str(dbt_PROJECT_PATH.parent), env=parse_env,
        )
        if parse.returncode != 0:
            raise RuntimeError(
                f"`dbt parse` failed while regenerating {manifest_path} "
                f"(the code location cannot load without it): {parse.stderr.strip()[-300:]}"
            )
        logger.info("`dbt parse` completed -- manifest regenerated")
        with open(manifest_path) as f:
            manifest = json.load(f)
    
    # Ensure all required fields exist
    required_fields = {
        "nodes": {},
        "sources": {},
        "metrics": {},
        "exposures": {},
        "macros": {},
        "docs": {},
        "child_map": {},
        "parent_map": {},
        "groups": {},
        "selectors": {},
        "disabled": {},
    }
    
    for field, default_value in required_fields.items():
        if field not in manifest:
            manifest[field] = default_value
            needs_write = True
    
    # Ensure metadata exists
    if "metadata" not in manifest:
        manifest["metadata"] = {
            "dbt_schema_version": "https://schemas.getdbt.com/dbt/manifest/v12.json",
            "dbt_version": "1.10.0",
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "invocation_id": "init",
            "env": {}
        }
        needs_write = True
    
    if needs_write:
        with open(manifest_path, 'w') as f:
            json.dump(manifest, f)
        logger.info(f"Validated/fixed manifest at {manifest_path}")


# Run validation immediately on module load
_ensure_valid_manifest()


# Custom translator to add compute kind and group based on dbt tags
#
# NOTE: dbt SOURCES (e.g. dbt_starrocks's risingwave/databricks_uc/
# lakekeeper_local sources.yml entries) don't get their group from this
# class at all -- confirmed 2026-09-08 that overriding get_group_name here
# has no effect for them, since @dbt_assets never invokes it for pure
# external/upstream references this project doesn't build. Their group is
# set via map_asset_specs on starrocks_unified_dbt_assets below instead.
class CustomDagsterDbtTranslator(DagsterDbtTranslator):
    def get_asset_spec(self, manifest, unique_id, project):
        # Get base spec from parent
        spec = super().get_asset_spec(manifest, unique_id, project)
        
        # Get the dbt resource properties
        dbt_resource_props = manifest.get("nodes", {}).get(unique_id, {})
        tags = dbt_resource_props.get("tags", [])
        package_name = dbt_resource_props.get("package_name", "")
        config = dbt_resource_props.get("config", {})
        meta = config.get("meta", {})
        dagster_meta = meta.get("dagster", {})
        deps = dagster_meta.get("deps", [])
        
        # Build deps list from meta config
        asset_deps = []
        for dep in deps:
            if isinstance(dep, str):
                asset_deps.append(AssetKey(dep))
            elif isinstance(dep, dict):
                asset_key = dep.get("asset_key")
                if asset_key:
                    if isinstance(asset_key, str):
                        asset_deps.append(AssetKey(asset_key))
                    elif isinstance(asset_key, list):
                        asset_deps.append(AssetKey(asset_key))
        
        # Check materialization type
        materialized = config.get("materialized", "")
        
        # If the model has 'iceberg' tag, add it as a kind
        if "iceberg" in tags:
            kinds = set(spec.kinds) if spec.kinds else set()
            kinds.add("iceberg")
            spec = spec.replace_attributes(kinds=frozenset(kinds))
        
        # StarRocks models get their own organizational group, regardless of their
        # materialization type. This keeps them separate from the RisingWave PoC.
        if package_name == "starrocks_unified_funnel":
            new_spec = spec.replace_attributes(group_name="starrocks")
        # sink_funnel_to_databricks carries the same 'databricks' tag as every
        # casino_prd sink (below), which would otherwise sweep it into
        # casino_databricks. It's a funnel-project RisingWave sink, not a
        # casino asset -- runs inside RisingWave regardless of its target, so
        # it belongs in modern_dashboard_setup_job's "risingwave" group (see
        # docs/SR_POC_ICEBERG_COUNTRIES_MIGRATION.md's 4-group scheme).
        # Checked before the generic 'databricks' tag branch for that reason.
        elif dbt_resource_props.get("name") == "sink_funnel_to_databricks":
            new_spec = spec.replace_attributes(group_name="risingwave")
        # local_infra must be checked first — some models carry both casino_prd_setup
        # and local_infra tags, and we want them excluded from casino_stg_job.
        elif "local_infra" in tags:
            new_spec = spec.replace_attributes(group_name="casino_local_infra")
        elif "casino_prd_setup" in tags:
            new_spec = spec.replace_attributes(group_name="casino_prd_setup")
        elif "casino_uc2" in tags and "casino_uc1" not in tags:
            new_spec = spec.replace_attributes(group_name="casino_uc2")
        elif "casino_uc1" in tags:
            new_spec = spec.replace_attributes(group_name="casino_uc1")
        elif "casino_avro" in tags:
            new_spec = spec.replace_attributes(group_name="casino_avro")
        elif "databricks" in tags:
            new_spec = spec.replace_attributes(group_name="casino_databricks")
        elif "lakekeeper" in tags:
            new_spec = spec.replace_attributes(group_name="casino_lakekeeper")
        # Assign group based on where the model runs (not its target)
        # Models materialized as sinks, materialized_views, or tables in RisingWave
        # go to the "risingwave" group, even if they target Iceberg
        elif materialized in ["sink", "materialized_view", "view", "table"]:
            new_spec = spec.replace_attributes(group_name="risingwave")
        elif "iceberg" in tags:
            # True Iceberg tables (not RisingWave objects targeting Iceberg)
            new_spec = spec.replace_attributes(group_name="datalake")
        else:
            # Default to risingwave group
            new_spec = spec.replace_attributes(group_name="risingwave")
        
        # Add explicit deps if specified in meta
        if asset_deps:
            from dagster import AssetDep
            existing_deps = list(new_spec.deps) if new_spec.deps else []
            existing_keys = {dep.asset_key for dep in existing_deps}
            for new_dep_key in asset_deps:
                if new_dep_key not in existing_keys:
                    existing_deps.append(AssetDep(asset=new_dep_key))
            new_spec = new_spec.replace_attributes(deps=existing_deps)

        dashboard_assets = {
            "src_page",
            "src_cart",
            "src_purchase",
            "funnel",
            "funnel_summary",
            "funnel_enriched",
            "src_iceberg_countries",
            "funnel_for_iceberg",
            "sink_funnel_to_kafka",
        }
        if dbt_resource_props.get("name") in dashboard_assets:
            from dagster import AssetDep
            existing_deps = list(new_spec.deps) if new_spec.deps else []
            preflight_key = AssetKey(["modern_dashboard_preflight"])
            if preflight_key not in {dep.asset_key for dep in existing_deps}:
                existing_deps.append(AssetDep(asset=preflight_key))
            new_spec = new_spec.replace_attributes(deps=existing_deps)

        # Only the specific StarRocks models that actually read
        # databricks_uc.funnel_summary_historical need this cross-PoC dep --
        # NOT every model in the package. Was previously gated on
        # `package_name == "starrocks_unified_funnel"`, which matches every
        # model in dbt_starrocks/ (that's the whole project's dbt_project.yml
        # name), so unrelated models like wallet_transactions and
        # mv_iceberg_countries_cache incorrectly inherited a dependency on
        # the Funnel Dashboard's Databricks sink -- confirmed live 2026-09-13:
        # wallet_pipeline_setup_job's Launchpad warned "sink_funnel_to_databricks
        # not materialized" even though the wallet pipeline has nothing to do
        # with it.
        _MODELS_READING_FUNNEL_SUMMARY_HISTORICAL = {
            "dashboard_funnel_serving",
            "mv_funnel_daily_country_rollup",
            "mv_unified_funnel_summary",
        }
        if dbt_resource_props.get("name") in _MODELS_READING_FUNNEL_SUMMARY_HISTORICAL:
            from dagster import AssetDep
            existing_deps = list(new_spec.deps) if new_spec.deps else []
            # funnel_summary_historical is now populated by the RW-free
            # watermark asset (the RW Iceberg sink was retired 2026-11-15),
            # so the models that read it serialize behind that asset.
            watermark_key = AssetKey(["funnel_historical_watermark"])
            if watermark_key not in {dep.asset_key for dep in existing_deps}:
                existing_deps.append(AssetDep(asset=watermark_key))
            new_spec = new_spec.replace_attributes(deps=existing_deps)

        # hot_funnel_summary is a VIEW over risingwave.public.funnel_summary
        # (JDBC catalog) -- it needs the RisingWave MV to exist before the
        # view can be created. Without this cross-PoC dep it raced
        # realtime_funnel_dbt_assets on a fresh stack and failed with
        # "Unknown table 'public.funnel_summary'" (first click of the
        # StarRocks Superset Demo button, 2026-11-13). The models above
        # already serialize behind the RW step transitively via
        # sink_funnel_to_databricks; models reading the RW table directly
        # need their own edge. dbt refs chain the rest -- but note
        # source('risingwave', 'funnel_summary') carries NO such edge
        # (dbt sources aren't materialized by any step), which is how
        # dashboard_funnel_serving and dashboard_funnel_serving_cached
        # raced the same way on the next cold stack (2026-11-15). Any
        # model adding a source('risingwave', ...) read must join this set.
        _MODELS_READING_RW_FUNNEL_SUMMARY = {
            "hot_funnel_summary",
            "dashboard_funnel_serving",
            "dashboard_funnel_serving_cached",
        }
        if dbt_resource_props.get("name") in _MODELS_READING_RW_FUNNEL_SUMMARY:
            from dagster import AssetDep
            existing_deps = list(new_spec.deps) if new_spec.deps else []
            rw_funnel_key = AssetKey(["public", "funnel_summary"])
            if rw_funnel_key not in {dep.asset_key for dep in existing_deps}:
                existing_deps.append(AssetDep(asset=rw_funnel_key))
            new_spec = new_spec.replace_attributes(deps=existing_deps)

        # dashboard_funnel_serving_cached_direct used to need a cross-asset
        # dep on funnel_events_direct_kafka (which created the
        # funnel_summary_direct view it reads). Since 2026-11-17 the view
        # and the tables under it are all dbt models
        # (dbt_starrocks/models/funnel_summary_direct*.sql), ordered
        # inside the build by ref() -- and a dep here on the funnel asset
        # would be a dependency CYCLE (funnel asset depends on the dbt
        # table models since they became dbt-managed; fresh-stack
        # failure 2026-11-17).

        # Casino Kafka source tables depend on proto descriptors being in MinIO.
        # Declaring this here (on the AssetSpec) is required before the function
        # parameter on @dbt_assets can reference casino_prd_proto_upload.
        if materialized == "kafka_table" and (
            "casino_uc1" in tags or "casino_uc2" in tags
        ):
            from dagster import AssetDep
            existing_deps = list(new_spec.deps) if new_spec.deps else []
            proto_key = AssetKey(["casino_prd_proto_upload"])
            if proto_key not in {d.asset_key for d in existing_deps}:
                existing_deps.append(AssetDep(asset=proto_key))
            new_spec = new_spec.replace_attributes(deps=existing_deps)

        # Avro sink and source both need the schema pre-registered in Redpanda before
        # RisingWave can validate/create them. Per-model dep here (not a function
        # parameter) keeps the dependency scoped to avro models only, so jobs that
        # exclude avro models (e.g. casino_stg_job) don't require casino_avro_schema_register.
        if materialized in ["sink", "kafka_table"] and "casino_avro" in tags:
            from dagster import AssetDep
            existing_deps = list(new_spec.deps) if new_spec.deps else []
            schema_key = AssetKey(["casino_avro_schema_register"])
            if schema_key not in {d.asset_key for d in existing_deps}:
                existing_deps.append(AssetDep(asset=schema_key))
            new_spec = new_spec.replace_attributes(deps=existing_deps)

        # Databricks sinks require the UC tables to exist before RisingWave creates
        # them. All UC sink models carry the 'databricks' tag, so this wires the dep
        # automatically for every current and future Databricks sink.
        if materialized == "sink" and "databricks" in tags:
            from dagster import AssetDep
            existing_deps = list(new_spec.deps) if new_spec.deps else []
            if dbt_resource_props.get("name") == "sink_funnel_to_databricks":
                uc_key = AssetKey(["modern_dashboard_databricks_table"])
            else:
                uc_key = AssetKey(["databricks_uc_tables_setup"])
            if uc_key not in {d.asset_key for d in existing_deps}:
                existing_deps.append(AssetDep(asset=uc_key))
            new_spec = new_spec.replace_attributes(deps=existing_deps)

        return new_spec


# Always regenerate manifest.json on code load via `dbt parse`, so model
# enable/disable, tag, and config changes are picked up without a manual
# recompile (this is what was missing — a stale manifest kept showing
# disabled models in Dagster).
#
# `dbt parse` rebuilds the manifest from the model files. In this project the
# on-run-start hooks (create_udfs / iceberg connection) may also fire, which
# touch RisingWave — they are idempotent, but if RisingWave/network is down at
# code-load time parse may fail. In that case we fall back to the existing
# manifest so the code location still loads.
_manifest_path = Path(dbt_PROJECT_PATH) / "target" / "manifest.json"
_manifest_path.parent.mkdir(parents=True, exist_ok=True)

_dbt_env = os.environ.copy()
_dbt_env.setdefault("DBT_HOST", os.environ.get("RISINGWAVE_HOST", "risingwave-frontend"))
_dbt_env.setdefault("DBT_PROFILES_DIR", str(dbt_PROJECT_PATH))

if not _manifest_path.exists():
    # No manifest at all — must parse on first load.
    logger.info("No manifest found — running `dbt parse` to generate it...")
    _parse = subprocess.run(
        ["dbt", "parse", "--no-partial-parse", "--project-dir", str(dbt_PROJECT_PATH)],
        capture_output=True, text=True,
        cwd=str(dbt_PROJECT_PATH.parent), env=_dbt_env,
    )
    if _parse.returncode != 0:
        logger.warning(f"`dbt parse` failed: {_parse.stderr.strip()[-300:]}")
    else:
        logger.info("`dbt parse` completed — manifest generated")
else:
    logger.info("Using existing manifest.json (run `dbt parse` manually to refresh after model changes)")

# Initialize DbtProject with explicit manifest path
dbt_project = DbtProject(
    project_dir=str(dbt_PROJECT_PATH),
)

# Verify manifest was loaded correctly
logger.info(f"DbtProject initialized with manifest: {dbt_project.manifest_path}")
if dbt_project.manifest_path.exists():
    try:
        with open(dbt_project.manifest_path) as f:
            manifest_check = json.load(f)
        nodes_count = len(manifest_check.get("nodes", {}))
        logger.info(f"Manifest loaded successfully with {nodes_count} nodes")
        if nodes_count == 0:
            logger.warning("WARNING: Manifest has 0 nodes, assets will not appear in Dagster UI")
    except Exception as e:
        logger.error(f"ERROR reading manifest: {e}")
else:
    logger.error(f"ERROR: Manifest not found at {dbt_project.manifest_path}")

# Create translator instance
custom_translator = CustomDagsterDbtTranslator()

# Initialize StarRocks dbt project
logger.info("Initializing dbt_starrocks project for Dagster...")
dbt_starrocks_project = DbtProject(
    project_dir=str(dbt_STARROCKS_PROJECT_PATH),
)

# Verify dbt_starrocks manifest
logger.info(f"DbtProject (starrocks) initialized with manifest: {dbt_starrocks_project.manifest_path}")
if dbt_starrocks_project.manifest_path.exists():
    try:
        with open(dbt_starrocks_project.manifest_path) as f:
            sr_manifest_check = json.load(f)
        sr_nodes_count = len(sr_manifest_check.get("nodes", {}))
        logger.info(f"StarRocks manifest loaded with {sr_nodes_count} nodes")
    except Exception as e:
        logger.error(f"ERROR reading StarRocks manifest: {e}")
else:
    logger.info(f"StarRocks manifest not found at {dbt_starrocks_project.manifest_path} (will be created on first dbt run)")

@dbt_assets(manifest=dbt_project.manifest_path, dagster_dbt_translator=custom_translator, exclude="casino_prd")
def realtime_funnel_dbt_assets(context: AssetExecutionContext, dbt: DbtCliResource):
    """All dbt assets for the realtime funnel project."""
    context.log.info(f"Starting dbt build for project: {dbt_PROJECT_PATH}")
    
    # Check if we have actual models in the manifest
    manifest_path = Path(dbt_PROJECT_PATH) / "target" / "manifest.json"
    has_models = False
    try:
        with open(manifest_path) as f:
            manifest = json.load(f)
            has_models = len(manifest.get("nodes", {})) > 0
    except Exception:
        pass
    
    if not has_models:
        context.log.info("No dbt models found in manifest. Running dbt compile first...")
        _dbt_env = os.environ.copy()
        if "DBT_HOST" not in _dbt_env:
            _dbt_env["DBT_HOST"] = os.environ.get("RISINGWAVE_HOST", "risingwave-frontend")
        if "DBT_PROFILES_DIR" not in _dbt_env:
            _dbt_env["DBT_PROFILES_DIR"] = str(dbt_PROJECT_PATH)
        if "DBT_PASSWORD" not in _dbt_env:
            _dbt_env["DBT_PASSWORD"] = "root"
        
        result = subprocess.run(
            ["dbt", "compile", "--project-dir", str(dbt_PROJECT_PATH)],
            capture_output=True,
            text=True,
            cwd=str(dbt_PROJECT_PATH.parent),
            env=_dbt_env
        )
        if result.returncode != 0:
            context.log.error(f"dbt compile failed: {result.stderr}")
            raise Exception(f"dbt compile failed: {result.stderr}")
        context.log.info("dbt compile completed. Models will appear on next materialization.")
        return {"status": "initial_compile", "message": "Run again to materialize models"}

    # Sinks use CREATE SINK IF NOT EXISTS, so a routine re-run silently keeps
    # a stale definition if a sink's SQL/config changed since it was last
    # created -- dropping first (this block) is what guarantees freshness.
    # Made opt-in 2026-09-08 (default: skip), same pattern as
    # FORCE_ICEBERG_SOURCE_REFRESH below: confirmed this project's
    # sink_funnel_to_databricks specifically can take anywhere from ~5s to
    # 2m40s+ to drop, highly variable run to run with identical code and
    # scoping -- RisingWave's own logs showed zero activity during both the
    # fast and slow cases, pointing at a stale/cold Iceberg-Databricks
    # connection needing a slow timeout-based teardown rather than a
    # RisingWave-side bug (see docs/SR_POC_ICEBERG_COUNTRIES_MIGRATION.md).
    # Not something further fixable from this side, so instead: only pay
    # this cost when actually needed (after editing a sink's SQL), not on
    # every routine run. Set FORCE_SINK_REFRESH=true in Dagster env to force
    # it when needed.
    force_sink_refresh = os.environ.get("FORCE_SINK_REFRESH", "false").lower() in {"1", "true", "yes"}
    _dbt_env = os.environ.copy()
    if "DBT_HOST" not in _dbt_env:
        _dbt_env["DBT_HOST"] = "risingwave-frontend"
    if "DBT_PROFILES_DIR" not in _dbt_env:
        _dbt_env["DBT_PROFILES_DIR"] = str(dbt_PROJECT_PATH)
    if "DBT_PASSWORD" not in _dbt_env:
        _dbt_env["DBT_PASSWORD"] = "root"

    if force_sink_refresh:
        context.log.info("FORCE_SINK_REFRESH=true: dropping pre-build sinks via dbt run-operation...")
        drop_command = [
            "dbt",
            "run-operation",
            "drop_prebuild_sinks",
            "--project-dir",
            str(dbt_PROJECT_PATH),
            "--profiles-dir",
            str(dbt_PROJECT_PATH),
        ]
        if context.is_subset:
            sink_object_names = {
                "sink_funnel_to_rw_iceberg": "rw_managed_funnel_sink",
                "sink_hermes_features_to_iceberg": "sink_hermes_features_to_iceberg",
                "sink_funnel_to_kafka": "funnel_kafka_sink",
                "sink_funnel_to_postgres": "funnel_postgres_sink",
                "sink_funnel_to_databricks": "sink_funnel_to_databricks",
            }
            selected_sink_names = sorted(
                sink_object_names[key.path[-1]]
                for key in context.selected_asset_keys
                if key.path[-1] in sink_object_names
            )
            drop_command.extend(
                ["--args", json.dumps({"sink_names": selected_sink_names})]
            )

        drop_result = subprocess.run(
            drop_command,
            capture_output=True,
            text=True,
            cwd=str(dbt_PROJECT_PATH.parent),
            env=_dbt_env,
        )
        if drop_result.returncode != 0:
            context.log.error(f"dbt run-operation drop_prebuild_sinks failed: {drop_result.stderr}")
            raise Exception(f"dbt run-operation drop_prebuild_sinks failed: {drop_result.stderr}")
        context.log.info("Pre-build sinks dropped successfully")
    else:
        context.log.info(
            "Skipping pre-build sink drop (default -- set FORCE_SINK_REFRESH=true "
            "if a sink's SQL/config changed and needs to be picked up)."
        )

    # Optional emergency refresh for Iceberg sources.
    # Set FORCE_ICEBERG_SOURCE_REFRESH=true in Dagster env when a manual refresh is needed.
    force_iceberg_refresh = os.environ.get("FORCE_ICEBERG_SOURCE_REFRESH", "false").lower() in {"1", "true", "yes"}
    if force_iceberg_refresh:
        context.log.info("FORCE_ICEBERG_SOURCE_REFRESH=true: dropping Iceberg sources before dbt build...")
        iceberg_drop_result = subprocess.run(
            [
                "dbt",
                "run-operation",
                "drop_stale_iceberg_sources",
                "--project-dir",
                str(dbt_PROJECT_PATH),
                "--profiles-dir",
                str(dbt_PROJECT_PATH),
            ],
            capture_output=True,
            text=True,
            cwd=str(dbt_PROJECT_PATH.parent),
            env=_dbt_env,
        )
        if iceberg_drop_result.returncode != 0:
            context.log.warning(f"dbt run-operation drop_stale_iceberg_sources failed (non-fatal): {iceberg_drop_result.stderr[-200:]}")
        else:
            context.log.info("Stale Iceberg sources dropped successfully")
    
    # Run dbt build and stream events
    yield from dbt.cli(["build"], context=context).stream()


@dbt_assets(
    manifest=dbt_project.manifest_path,
    dagster_dbt_translator=custom_translator,
    select="casino_prd",
    name="casino_prd_dbt_assets",
)
def casino_prd_dbt_assets(
    context: AssetExecutionContext,
    dbt: DbtCliResource,
    casino_prd_proto_upload,
):
    """dbt assets for Casino production — UC1 (Real Bet Amount) + UC2 (Turnover Percentage) in one step."""
    drop_result = subprocess.run(
        ["dbt", "run-operation", "drop_prebuild_sinks_casino",
         "--project-dir", str(dbt_PROJECT_PATH),
         "--profiles-dir", str(dbt_PROJECT_PATH)],
        capture_output=True, text=True,
        cwd=str(dbt_PROJECT_PATH.parent), env=_dbt_env,
    )
    if drop_result.returncode != 0:
        context.log.warning(f"drop_prebuild_sinks_casino failed (safe on fresh start): {drop_result.stderr[-200:]}")
    else:
        context.log.info("Pre-build casino sinks dropped")
    
    # Exclude datafusion Iceberg read-sources — created AFTER sinks commit; handled by casino_datafusion_demo
    yield from dbt.cli(["build", "--exclude", "tag:datafusion"], context=context).stream()
    # NOTE: sources are intentionally left at their build-time source_rate_limit = 1
    # (a near-pause) and are NO LONGER auto-ramped here. Raise them manually when ready
    # via the script-runner button "🎚️ Set Source Rate Limit"
    # (bin/set_source_rate_limit.sh <N>): 0 = pause, -1 = unlimited, or e.g. 150 / 200 for
    # steady state (150 ×4 ≈ 600/s sits below the ~800/s compute ceiling — §16/§18).
    context.log.info(
        "Sources left at build-time source_rate_limit=1 (no auto-ramp). "
        "Use bin/set_source_rate_limit.sh <N> (or the 'Set Source Rate Limit' button) to change."
    )


@dbt_assets(
    manifest=dbt_starrocks_project.manifest_path,
    dagster_dbt_translator=custom_translator,
    name="starrocks_unified_dbt_assets",
)
def starrocks_unified_dbt_assets(
    context: AssetExecutionContext,
    starrocks_dbt: DbtCliResource,
):
    """dbt assets for the StarRocks hot and cold unified MV."""
    context.log.info(f"Starting dbt build for StarRocks project: {dbt_STARROCKS_PROJECT_PATH}")
    context.log.info("Building the RisingWave hot view and unified funnel MV")

    # --threads 6 (2027-01-01, cold start): the model graph has three
    # independent chains — 2 lanes (the gitignored profiles.yml default)
    # serialized them; 6 lets dim_users' 100M generate overlap the
    # independent MV/table builds. The flag beats the profile, so this
    # holds even where profiles.yml is the old local-only file.
    yield from starrocks_dbt.cli(["build", "--threads", "6"], context=context).stream()


# dbt SOURCES (risingwave.funnel_summary, databricks_uc.funnel_summary_historical,
# databricks_uc.iceberg_countries, lakekeeper_local.funnel_summary) are pure
# external/upstream references this project never builds -- confirmed
# 2026-09-08 that CustomDagsterDbtTranslator.get_group_name (which does
# return the right group when called directly) never actually gets invoked
# for them by the @dbt_assets machinery, so they always land in Dagster's
# bare "default" group regardless of translator logic. map_asset_specs
# overrides them directly on the built AssetsDefinition instead, which does
# work reliably. Part of modern_dashboard_setup_job's 4-group scheme
# (risingwave/starrocks/postgres/setup) -- see
# docs/SR_POC_ICEBERG_COUNTRIES_MIGRATION.md.
_SOURCE_GROUP_OVERRIDES = {
    AssetKey(["risingwave", "funnel_summary"]): "risingwave",
    AssetKey(["databricks_uc", "funnel_summary_historical"]): "setup",
    AssetKey(["databricks_uc", "iceberg_countries"]): "setup",
    AssetKey(["lakekeeper_local", "funnel_summary"]): "setup",
}
starrocks_unified_dbt_assets = starrocks_unified_dbt_assets.map_asset_specs(
    lambda spec: (
        spec.replace_attributes(group_name=_SOURCE_GROUP_OVERRIDES[spec.key])
        if spec.key in _SOURCE_GROUP_OVERRIDES
        else spec
    )
)
# Define jobs
dbt_build_job = define_asset_job(
    name="dbt_build_job",
    selection=[realtime_funnel_dbt_assets],
    description="Build all dbt models for the realtime funnel project",
)

# Job to setup PostgreSQL sink table and create the sink
# First creates the postgres table, then runs dbt (which creates the sink)
postgres_sink_job = define_asset_job(
    name="postgres_sink_job",
    selection=AssetSelection.assets(postgres_funnel_table) | AssetSelection.assets(realtime_funnel_dbt_assets),
    description="Create PostgreSQL table and RisingWave sink for funnel data",
)

# Job to build StarRocks unified MV
dbt_starrocks_build_job = define_asset_job(
    name="dbt_starrocks_build_job",
    selection=[starrocks_unified_dbt_assets],
    description="Build the StarRocks hot view and unified funnel MV",
)

# Named separately (not inlined into define_asset_job calls) so
# starrocks_demo_setup_job below can union them into one combined
# selection without duplicating the asset lists.
_MODERN_DASHBOARD_SELECTION = (
    AssetSelection.assets(modern_dashboard_preflight)
    | AssetSelection.assets(iceberg_countries)
    | AssetSelection.assets(risingwave_python_udfs)
    | AssetSelection.assets(modern_dashboard_databricks_table)
    | AssetSelection.assets(
        AssetKey(["public", "src_page"]),
        AssetKey(["public", "src_cart"]),
        AssetKey(["public", "src_purchase"]),
        AssetKey(["public", "funnel"]),
        AssetKey(["public", "funnel_training"]),
        AssetKey(["public", "funnel_summary"]),
        AssetKey(["public", "funnel_enriched"]),
        AssetKey(["public", "funnel_for_iceberg"]),
        AssetKey(["public", "sink_funnel_to_kafka"]),
    )
    | AssetSelection.assets(starrocks_unified_dbt_assets)
    | AssetSelection.assets(funnel_daily_totals_agg)
    | AssetSelection.assets(funnel_sync_mvs)
    | AssetSelection.assets(funnel_events_direct_kafka)
    # Serving-features demo data side (computed-columns table, ASOF feed,
    # UNIQUE KEY table, superset_demo user + workload group) -- discovered
    # the hard way 2026-11-17: a fresh StarRocks volume wipes all of these,
    # and a demo reset that didn't include this asset left the Serving
    # Features dashboard with "Access denied" on every chart
    | AssetSelection.assets(starrocks_feature_demo_setup)
)

modern_dashboard_setup_job = define_asset_job(
    name="modern_dashboard_setup_job",
    # Without this, Dagster's default multiprocess executor spawns a fresh
    # subprocess per step, each re-importing the whole orchestration.definitions
    # module (two dbt manifests, both DbtProjects, dbt-core, dagster-dbt,
    # sqlalchemy, confluent_kafka...) before the step's actual work starts.
    # Confirmed 2026-09-07: this accounted for ~104s of a ~229s run (45%) as
    # pure inter-step gaps with zero step activity -- not DDL/query time at
    # all. Other jobs in this file already use in_process_executor for the
    # same reason; this one was missed.
    executor_def=in_process_executor,
    selection=_MODERN_DASHBOARD_SELECTION,
    description=(
        "Create all RisingWave, Kafka sink, Iceberg/Databricks, and StarRocks "
        "objects required by the modern dashboard and the Query Rewrite "
        "Demo. Infrastructure services must already be running. Also "
        "includes funnel_daily_totals_agg, an independent AGGREGATE KEY "
        "table-model demo add-on -- see "
        "docs/SR_POC_FUNNEL_AGGREGATE_KEY_DEMO.md."
    ),
)

_WALLET_PIPELINE_SELECTION = (
    AssetSelection.assets(
        AssetKey(["public", "src_wallet_transactions"]),
        AssetKey(["public", "sink_wallet_transactions_to_starrocks"]),
        # dbt-starrocks model keys have no schema prefix since the +schema
        # config was removed (dagster-dbt keys models as [config.schema, name],
        # and config.schema is now unset) -- the old doubled name
        # sr_local_db_sr_local_db used to appear here as the prefix.
        AssetKey(["wallet_transactions"]),
    )
    | AssetSelection.assets(wallet_transactions_direct_kafka_setup)
    | AssetSelection.assets(wallet_status_update_load_job)
    | AssetSelection.assets(wallet_transactions_log_setup)
    | AssetSelection.assets(wallet_type_totals_agg)
)

wallet_pipeline_setup_job = define_asset_job(
    name="wallet_pipeline_setup_job",
    executor_def=in_process_executor,
    selection=_WALLET_PIPELINE_SELECTION,
    description=(
        "Build the synthetic wallet-transaction pipeline (StarRocks Primary "
        "Key upsert/point-lookup demo, see docs/SR_POC_WALLET_UPSERT_DEMO.md): "
        "RisingWave source, RisingWave->StarRocks upsert sink, and the "
        "StarRocks-side Primary Key table -- plus the add-on direct "
        "Kafka->StarRocks comparison path (wallet_transactions_direct_kafka), "
        "which needs no RisingWave asset in this selection since it only "
        "depends on the Kafka topic and StarRocks. Scoped narrowly, separate "
        "from modern_dashboard_setup_job, since this is an unrelated demo."
    ),
)

# Single entry point for "prepare everything needed for the StarRocks demo
# session" -- the union of modern_dashboard_setup_job and
# wallet_pipeline_setup_job's selections (Dagster dedupes the one asset
# they share, the dbt-starrocks wallet_transactions model, transitively via
# starrocks_unified_dbt_assets -- see the note on that overlap in
# docs/SR_POC_SUPERSET_DEMOS_RUNBOOK.md). One click covers the Funnel
# Dashboard, the Query Rewrite Demo (MV warm-up included), and the Wallet
# Upsert Demo (all five table-model add-ons). Run this before starting any
# producers, not while one is already writing -- see the wallet_transactions
# concurrent-rebuild caveat in docs/SR_POC_FUNNEL_AGGREGATE_KEY_DEMO.md.
# SR-only variant of the setup job (2026-12-20): everything the StarRocks
# demo needs that does NOT touch RisingWave -- the SR dbt models minus the
# RW-dependent closure (hot_funnel_summary reads risingwave.funnel_summary
# through SR's JDBC catalog at BUILD time, and the unified MV + the three
# dashboard_funnel_serving* views hang off it), the funnel AGGREGATE demo,
# the direct-Kafka funnel setup, the serving-features setup, and the SR
# halves of the wallet pipeline. Launched by
# 3_run_starrocks_superset_demo.sh --no-rw; RisingWave (and these excluded
# objects) arrive later via 3_add_risingwave.sh -> modern_dashboard_setup_job.
# 2026-12-30: mv_unified_funnel_summary and dashboard_funnel_serving_cached_direct
# LEFT this exclusion — the MV's hot tail now reads funnel_summary_direct
# (SR's own Routine-Load recompute) instead of hot_funnel_summary (a view over
# risingwave.public.funnel_summary), so both build SR-only and the live-vs-cached
# page works on a cold SR-only stack. Still excluded: the genuinely RW-dependent
# objects (dashboard_funnel_serving's live branch reads RW over JDBC).
_SR_ONLY_EXCLUDED = AssetSelection.assets(
    "dashboard_funnel_enriched",
    "dashboard_funnel_serving",
    "dashboard_funnel_serving_cached",
    "hot_funnel_summary",
)
starrocks_demo_setup_sr_only_job = define_asset_job(
    name="starrocks_demo_setup_sr_only_job",
    executor_def=in_process_executor,
    selection=(
        AssetSelection.assets(starrocks_unified_dbt_assets) - _SR_ONLY_EXCLUDED
        | AssetSelection.assets(funnel_daily_totals_agg)
        | AssetSelection.assets(funnel_sync_mvs)
        | AssetSelection.assets(funnel_events_direct_kafka)
        | AssetSelection.assets(starrocks_feature_demo_setup)
        | AssetSelection.assets(
            wallet_transactions_direct_kafka_setup,
            wallet_status_update_load_job,
            wallet_transactions_log_setup,
            wallet_type_totals_agg,
        )
    ),
    description=(
        "SR-only half of starrocks_demo_setup_job: builds every StarRocks "
        "object the demo needs without RisingWave (the RW-dependent dbt "
        "closure -- hot_funnel_summary, mv_unified_funnel_summary and the "
        "dashboard_funnel_serving* views -- is excluded and arrives via "
        "modern_dashboard_setup_job when RisingWave is added)."
    ),
)

starrocks_demo_setup_job = define_asset_job(
    name="starrocks_demo_setup_job",
    executor_def=in_process_executor,
    selection=_MODERN_DASHBOARD_SELECTION | _WALLET_PIPELINE_SELECTION,
    description=(
        "Single entry point that builds everything for the StarRocks demo "
        "session in one run: the Funnel Dashboard, the Query Rewrite Demo, "
        "and the Wallet Upsert Demo (all five "
        "table-model add-ons). Equivalent to running "
        "modern_dashboard_setup_job and wallet_pipeline_setup_job together. "
        "Run before starting any producers, not while one is already "
        "writing to wallet_transactions."
    ),
)

# demo_warm_job and the starrocks_mv_warm asset it wrapped were retired
# 2026-09-08 as part of the zero-copy migration -- there's no longer a
# unified funnel MV to warm; dashboard_funnel_serving reads RisingWave and
# Databricks live on every query. See
# docs/SR_POC_ICEBERG_COUNTRIES_MIGRATION.md for the full history.
# Define schedules - run every 5 minutes
dbt_build_schedule = ScheduleDefinition(
    job=dbt_build_job,
    cron_schedule="*/5 * * * *",
    name="dbt_build_schedule",
    description="Run dbt build every 5 minutes",
)

# StarRocks dbt build schedule (runs every 10 minutes, offset from main dbt to avoid contention)
dbt_starrocks_build_schedule = ScheduleDefinition(
    job=dbt_starrocks_build_job,
    cron_schedule="*/10 * * * *",
    name="dbt_starrocks_build_schedule",
    description="Run StarRocks dbt build (unified MV refresh) every 10 minutes",
)
# ML Training Asset - depends on funnel_training dbt model
@asset(
    group_name="ml",
    description="Train ML models using last minute of funnel data and save to MinIO",
    deps=[AssetKey(["public", "funnel_training"])],
)
def ml_trained_models(context: AssetExecutionContext):
    """Asset that trains ML models and saves them to MinIO model registry."""
    import sys
    sys.path.insert(0, str(Path(__file__).parent.parent))
    
    from ml.training.trainer import ModelTrainer
    
    context.log.info("Starting ML model training...")
    
    try:
        trainer = ModelTrainer()
        results = trainer.train_all_metrics(minutes_back=4)
        
        if results and results.successful_models > 0:
            context.log.info(f"Successfully trained {results.successful_models} models")
            for metric, result in results.models.items():
                context.log.info(
                    f"  {metric}: {result.model_type}, "
                    f"r²={result.r2:.4f}, mae={result.mae:.4f}, "
                    f"version={result.version}"
                )
            return {
                "trained_models": results.successful_models,
                "total_models": results.total_models,
                "metrics": list(results.models.keys())
            }
        else:
            context.log.warning("No models were trained - insufficient data")
            return {"trained_models": 0, "metrics": []}
            
    except Exception as e:
        context.log.error(f"ML training failed: {e}")
        raise


# Define ML training job
ml_training_job = define_asset_job(
    name="ml_training_job",
    selection=[ml_trained_models],
    description="Train ML models on latest funnel data",
)

# Define Iceberg countries job
iceberg_countries_job = define_asset_job(
    name="iceberg_countries_job",
    selection=["iceberg_countries"],
    description="Create and populate Iceberg countries reference table",
)

casino_datafusion_job = define_asset_job(
    name="casino_datafusion_job",
    selection=AssetSelection.assets(casino_datafusion_demo),
    description=(
        "Runs OLAP-style queries on the Lakekeeper Iceberg tables directly from RisingWave "
        "using the DataFusion engine, showcasing the unified stream + batch capability where "
        "RisingWave queries its own Iceberg output tables as a batch query engine. Runs a "
        "handful of analytical queries (top customers by bet amount, turnover ratio "
        "segmentation, etc.) against src_iceberg_casino_real_bet and similar Iceberg sources, "
        "logging results as Dagster metadata. Separate from casino_prd_full_job — run "
        "on-demand as a demo/showcase step after the core pipeline has populated the tables."
    ),
    executor_def=in_process_executor,
)

databricks_datafusion_job = define_asset_job(
    name="databricks_datafusion_job",
    selection=AssetSelection.assets(databricks_optimize, databricks_datafusion_demo),
    description="OPTIMIZE Databricks tables + DataFusion analytics via RisingWave",
    executor_def=in_process_executor,
)


kafka_topics_setup_job = define_asset_job(
    name="casino_kafka_topics_setup_job",
    selection=AssetSelection.assets(kafka_output_topics_setup),
    description="Create required output Kafka topics on the configured broker (idempotent — skips topics that already exist).",
    executor_def=in_process_executor,
)

casino_prd_full_job = define_asset_job(
    name="casino_prd_full_job",
    selection=(
        AssetSelection.assets(
            casino_prd_proto_fetch,
            casino_prd_proto_compile,
            casino_prd_proto_upload,
            casino_avro_schema_register,
            databricks_uc_tables_setup,
        )
        | AssetSelection.assets(casino_prd_dbt_assets)
        | AssetSelection.assets(casino_trino_views)
        | AssetSelection.assets(databricks_turnover_latest_view)
    ),
    description="End-to-end casino demo: proto setup → UC1 + UC2 → Trino views → Databricks turnover view → Iceberg sources",
    executor_def=in_process_executor,
)

casino_stg_job = define_asset_job(
    name="casino_stg_job",
    selection=(
        AssetSelection.assets(
            casino_prd_proto_fetch,
            casino_prd_proto_compile,
            casino_prd_proto_upload,
            casino_avro_schema_register,
            databricks_uc_tables_setup,
        )
        | (AssetSelection.assets(casino_prd_dbt_assets) - AssetSelection.groups("casino_local_infra"))
        | AssetSelection.assets(databricks_turnover_latest_view)
    ),
    description="Casino demo for STG RisingWave: sources + MVs + Databricks sinks. No Lakekeeper/MinIO/Redpanda.",
    executor_def=in_process_executor,
)

# ML Training Schedule (5 minutes - Production)
ml_training_schedule = ScheduleDefinition(
    job=ml_training_job,
    cron_schedule="*/5 * * * *",
    name="ml_training_schedule",
    description="Train ML models every 5 minutes",
)

# Realtime Demo Schedule (20 seconds - Demo)
@sensor(
    job=ml_training_job,
    name="ml_training_sensor_realtime",
    description="Train ML models every 20 seconds for realtime demo",
    default_status=DefaultSensorStatus.STOPPED,
    minimum_interval_seconds=20,
)
def ml_training_sensor_realtime(context):
    """Sensor that triggers ML training every 20 seconds for demos."""
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    return RunRequest(run_key=f"ml_training_{timestamp}")


# Explicit external-asset declarations for dbt_starrocks's dbt SOURCES
# (risingwave.funnel_summary, databricks_uc.funnel_summary_historical,
# databricks_uc.iceberg_countries, lakekeeper_local.funnel_summary). These
# are pure upstream references dbt_starrocks depends on but never builds --
# confirmed 2026-09-08 that neither CustomDagsterDbtTranslator overrides nor
# map_asset_specs on starrocks_unified_dbt_assets can set their group, since
# they aren't part of any AssetsDefinition at all; Dagster auto-synthesizes
# a bare placeholder (always shown as "default" group, no matter what) for
# any dependency key nothing else defines. A bare AssetSpec passed directly
# to Definitions(assets=[...]) is the documented way to give such a
# placeholder real metadata. Part of modern_dashboard_setup_job's 4-group
# scheme (risingwave/starrocks/postgres/setup) -- see
# docs/SR_POC_ICEBERG_COUNTRIES_MIGRATION.md.
external_dbt_source_assets = [
    AssetSpec(key=AssetKey(["risingwave", "funnel_summary"]), group_name="risingwave"),
    AssetSpec(key=AssetKey(["databricks_uc", "funnel_summary_historical"]), group_name="setup"),
    AssetSpec(key=AssetKey(["databricks_uc", "iceberg_countries"]), group_name="setup"),
    AssetSpec(key=AssetKey(["lakekeeper_local", "funnel_summary"]), group_name="setup"),
]

# Dagster definitions. APR-233 reverse-ETL evaluation (Databricks CDF -> Kafka ->
# Postgres + RisingWave, see docs/poc/REVERSE_ETL_CDF_POC_PLAN.md) is merged in at
# the end, one ReverseEtlCdfSync YAML instance per sync. Dagster allows only one
# module-level Definitions, so the base one is nested inside the merge.
defs = Definitions.merge(
    # Jobotron demo plumbing (setup/consume/reset per market) -- the publish assets
    # themselves are the vendored Jobotron component's defs.yaml instances under
    # orchestration/defs/, loaded by load_defs below.
    # (Reached through the module: two module-scope Definitions in here are refused.)
    jobotron_assets.jobotron_demo_defs,
    Definitions(
        assets=[
            *external_dbt_source_assets,
            # Yield iceberg_countries first (dependency of dbt assets)
            iceberg_countries,
            modern_dashboard_preflight,
            # Create Python UDFs before dbt models run
            risingwave_python_udfs,
            # Create PostgreSQL table for RisingWave sink
            postgres_funnel_table,
            # Create the Databricks historical funnel table before its RisingWave sink
            modern_dashboard_databricks_table,
            realtime_funnel_dbt_assets,
            ml_trained_models,
            # StarRocks unified MV (cold-path-only, Pilot B)
            starrocks_unified_dbt_assets,
            # The three day-grain sync rollups over the raw event tables
            # (page 2's identity construction) — deps on the dbt raw models
            # above; MUST be in this list: the setup jobs' AssetSelection
            # names it, and a selection naming an asset outside this list
            # hard-fails the whole code location (fresh-stack launch,
            # 2026-12-29)
            funnel_sync_mvs,
            # Casino production prerequisites
            casino_prd_proto_fetch,
            casino_prd_proto_compile,
            casino_prd_proto_upload,
            casino_avro_schema_register,
            databricks_uc_tables_setup,
            # Casino dbt assets (UC1 + UC2 in one step)
            casino_prd_dbt_assets,
            # Trino metadata views for Grafana (snapshot count, live data files)
            casino_trino_views,
            # DataFusion batch analytics demo — OLAP queries on casino Iceberg tables
            casino_datafusion_demo,
            # Databricks OPTIMIZE + DataFusion analytics
            databricks_optimize,
            databricks_datafusion_demo,
            # Databricks "latest turnover per customer" view (QUALIFY over append-only table)
            databricks_turnover_latest_view,
            # Kafka output topic provisioning
            kafka_output_topics_setup,
            # Landing → Bronze re-processing notebook
            casino_landing_to_bronze,
            # Direct Kafka -> StarRocks path for the wallet upsert demo (no
            # RisingWave in the loop), add-on comparison against the
            # RisingWave-mediated path
            wallet_transactions_direct_kafka_setup,
            # Second Routine Load job on the same table: partial_update from an
            # independent status-updates topic
            wallet_status_update_load_job,
            # Duplicate Key log table + synchronous rollup MV -- zero-lag,
            # no-REFRESH-ever aggregation, contrasted against the async MVs
            # elsewhere in this project
            wallet_transactions_log_setup,
            # Aggregate Key table -- storage-level incremental SUM/REPLACE on
            # ingest, a third way (alongside the ad-hoc aggregate query and the
            # sync rollup MV) to answer "totals per type"
            wallet_type_totals_agg,
            # AGGREGATE KEY table-model demo applied to the funnel use case --
            # pure additive counts (viewers/carters/purchasers), no
            # reversal/upsert semantics to fight, unlike the wallet attempt
            funnel_daily_totals_agg,
            # Direct Kafka -> StarRocks funnel leg (Routine Load tables +
            # funnel_summary_direct VIEW), powering the side-by-side
            # "via RisingWave" vs "Direct-from-Kafka" pair on the Funnel
            # Dashboard -- no RisingWave in the loop
            funnel_events_direct_kafka,
            # Serving-features demo: computed columns (funnel_window_stats +
            # 1-min refresh task), ASOF JOIN feed (country_scores) and the
            # rg_superset_demo workload group -- powering the StarRocks
            # Serving Features dashboard
            starrocks_feature_demo_setup,
            # RW-free micro-batch updater for funnel_summary_historical --
            # replaces the RW Iceberg sink (sink_funnel_to_databricks):
            # inserts closed windows from the direct-Kafka leg into the UC
            # Iceberg table every minute, watermark + NOT EXISTS guarded
            funnel_historical_watermark,
            # Delta sync's Postgres target: table setup + JSON sink connector + consumer report
            reverse_etl_delta_postgres_target,
            reverse_etl_delta_json_jdbc_sink,
            reverse_etl_delta_consumer_report,
        ],
        jobs=[
            dbt_build_job,
            ml_training_job,
            iceberg_countries_job,
            iceberg_compaction_job,
            postgres_sink_job,
            dbt_starrocks_build_job,
            modern_dashboard_setup_job,
            wallet_pipeline_setup_job,
            starrocks_demo_setup_job,
            starrocks_demo_setup_sr_only_job,
            kafka_topics_setup_job,
            reverse_etl_consumer_job,
            reverse_etl_notebook_sync_job,
            funnel_historical_watermark_job,
            casino_prd_full_job,
            casino_stg_job,
            casino_datafusion_job,
            databricks_datafusion_job,
            define_asset_job(
                name="casino_landing_to_bronze_job",
                selection=AssetSelection.assets(casino_landing_to_bronze),
                description=(
                    "Landing → Bronze layer for casino events. Triggers the Databricks notebook "
                    "/Workspace/Shared/rw_poc/landing_to_bronze_casino on an existing cluster. "
                    "The notebook reads raw Protobuf bytes written by sink_casino_landing_databricks "
                    "into the rw_casino_landing Iceberg table, decodes them into typed columns, and "
                    "writes the result into rw_casino_landing_bronze. Run on-demand after the core "
                    "streaming pipeline (casino_prd_full_job) has landed data."
                ),
                executor_def=in_process_executor,
            ),
        ],
        schedules=[
            dbt_build_schedule,
            ml_training_schedule,
            dbt_starrocks_build_schedule,
            funnel_historical_watermark_schedule,
        ],
        sensors=[
            ml_training_sensor_realtime,
            jobotron_dynamic_partition_sync,
        ],
        resources={
            "dbt": DbtCliResource(
                project_dir=str(dbt_PROJECT_PATH),
                dbt_executable=os.getenv("DBT_EXECUTABLE", "dbt"),
            ),
            "starrocks_dbt": DbtCliResource(
                project_dir=str(dbt_STARROCKS_PROJECT_PATH),
                profiles_dir=str(dbt_STARROCKS_PROJECT_PATH),
                profile="starrocks_profile",
                target="dev",
                dbt_executable=os.getenv("DBT_EXECUTABLE", "dbt"),
            ),
            "spark": spark_session_resource,
            "drt": drt_resource,
        },
    ),
    # Reverse-ETL syncs, one ReverseEtlCdfSync YAML instance each under
    # orchestration/defs/<name>/defs.yaml (the POC and orders_sync).
    # project_root is explicit because the Dagster containers mount only
    # ./orchestration, so there is no pyproject.toml for load_defs to search for.
    load_defs(reverse_etl_yaml_defs, project_root=Path(__file__).resolve().parent.parent),
)
