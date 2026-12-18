"""The table-setup asset: an existing table is checked, never created from the key alone.

Runs through Dagster (materialize) with fake resources. Run from the repo root:  .venv/bin/python -m pytest
"""

import dagster as dg

from orchestration.assets import reverse_etl_demo_assets as demo_assets
from tests.fakes import FakeDatabricks, bind_connections, error_text, make_config


def run_setup(cfg, monkeypatch, resources, run_config=None, **options):
    bind_connections(monkeypatch, resources(**options))
    return dg.materialize(
        [demo_assets.build_table_setup_asset(cfg)],
        run_config=run_config,
        raise_on_error=False,
    )


def source_metadata() -> dict:
    return {"properties": {
        "delta.enableChangeDataFeed": "true",
        "delta.columnMapping.mode": "name",
        "delta.enableDeletionVectors": "false",
        "delta.enableIcebergCompatV2": "true",
        "delta.universalFormat.enabledFormats": "iceberg",
    }}


def state_metadata() -> dict:
    return {"properties": {
        "delta.enableDeletionVectors": "false",
        "delta.enableRowTracking": "false",
    }}


def creates(calls) -> list:
    return [c for c in calls if c[0] == "databricks" and "CREATE TABLE" in c[1]]


def test_without_source_columns_an_existing_table_is_checked_not_created(calls, monkeypatch, resources):
    cfg = make_config(source_columns=())
    assert run_setup(cfg, monkeypatch, resources, metadata=source_metadata()).success
    assert ("metadata", cfg.source_fqn) in calls
    assert not creates(calls)


def test_without_source_columns_a_missing_table_fails_instead_of_being_created(calls, monkeypatch, resources):
    result = run_setup(
        make_config(source_columns=()), monkeypatch, resources, location_error=RuntimeError("UC REST lookup failed (404)")
    )
    assert not result.success
    assert "404" in error_text(result)
    assert not creates(calls)


def test_with_source_columns_the_table_is_created_if_absent(calls, monkeypatch, resources):
    cfg = make_config(source_columns=("description STRING",))
    assert run_setup(cfg, monkeypatch, resources).success
    statements = [c for c in creates(calls) if "CREATE TABLE IF NOT EXISTS" in c[1]]
    assert len(statements) == 1
    assert cfg.source_fqn in statements[0][1]
    assert "description STRING" in statements[0][1]
    assert (
        f"CONSTRAINT {cfg.source_table}_pk PRIMARY KEY ({cfg.key_column}) NOT ENFORCED"
        in statements[0][1]
    )
    assert ("location", cfg.source_fqn) not in calls


def test_the_watermark_table_is_created_in_postgres(calls, monkeypatch, resources):
    assert run_setup(make_config(), monkeypatch, resources).success
    assert [c for c in calls if c[0] == "postgres" and "CREATE TABLE IF NOT EXISTS reverse_etl_sync_state" in c[1]]


def test_setup_uses_the_shared_token_cache(calls, monkeypatch, resources):
    def fresh_token_is_not_needed(self):
        raise AssertionError("setup requested a fresh token instead of the shared cache")

    monkeypatch.setattr(FakeDatabricks, "token", fresh_token_is_not_needed)
    assert run_setup(make_config(), monkeypatch, resources).success


def test_rebuild_preserves_watermark_for_a_compatible_source(calls, monkeypatch, resources):
    cfg = make_config()
    run_config = {
        "ops": {cfg.table_setup_asset: {"config": {"preserve_watermark": True}}}
    }
    assert run_setup(
        cfg,
        monkeypatch,
        resources,
        run_config=run_config,
        metadata=source_metadata(),
    ).success
    assert not [
        sql
        for kind, sql in calls
        if kind == "postgres" and "DELETE FROM reverse_etl_sync_state" in sql
    ]


def test_rebuild_clears_watermark_when_the_source_is_recreated(calls, monkeypatch, resources):
    cfg = make_config(source_columns=("description STRING",))
    run_config = {
        "ops": {cfg.table_setup_asset: {"config": {"preserve_watermark": True}}}
    }
    assert run_setup(
        cfg, monkeypatch, resources, run_config=run_config
    ).success
    assert [
        sql
        for kind, sql in calls
        if kind == "postgres" and "DELETE FROM reverse_etl_sync_state" in sql
    ]


def test_compatible_source_and_iceberg_state_skip_all_warehouse_ddl(calls, monkeypatch, resources):
    cfg = make_config(state_backend="iceberg")
    metadata = {
        cfg.source_fqn: source_metadata(),
        cfg.state_fqn: state_metadata(),
    }
    assert run_setup(cfg, monkeypatch, resources, metadata_by_fqn=metadata).success
    assert not [sql for kind, sql in calls if kind == "databricks"]


def test_catalog_managed_blocks_a_delta_rs_source_but_not_its_state():
    cfg = make_config(read_engine="delta_rss", uniform=False)
    incompatible = source_metadata()
    incompatible["properties"]["delta.feature.catalogManaged"] = "supported"
    assert not demo_assets._source_matches(incompatible, cfg)
    assert demo_assets._state_matches(state_metadata())


def test_a_sharing_engine_source_may_be_catalog_managed():
    """The delta_sharing engine reads catalogManaged tables natively (the share's
    server-side version handling) — a catalogManaged-without-UniForm source is the
    production shape, not an incompatibility."""
    cfg = make_config(
        read_engine="delta_sharing",
        uniform=False,
        sharing_profile="/tmp/open_sharing_test.share",
        sharing_share="open_sharing_test",
    )
    source = source_metadata()
    source["properties"]["delta.feature.catalogManaged"] = "supported"
    for name in (
        "delta.enableIcebergCompatV2",
        "delta.universalFormat.enabledFormats",
    ):
        source["properties"].pop(name, None)
    assert demo_assets._source_matches(source, cfg)


def test_a_sharing_engine_setup_keeps_the_catalog_managed_stamp(calls, monkeypatch, resources):
    """UC stamps catalogManaged on the managed source at CREATE; the delta-rs era
    dropped it right after. The sharing engine needs no drop — the setup creates
    the table and leaves the stamp in place."""
    cfg = make_config(
        read_engine="delta_sharing",
        uniform=False,
        sharing_profile="/tmp/open_sharing_test.share",
        sharing_share="open_sharing_test",
    )
    assert run_setup(cfg, monkeypatch, resources).success
    statements = [c for c in creates(calls) if "CREATE TABLE IF NOT EXISTS" in c[1]]
    assert len(statements) == 1
    assert not [c for c in calls if c[0] == "databricks" and "DROP FEATURE catalogManaged" in c[1]]


def test_seed_prefetch_is_opt_in(calls, monkeypatch, resources):
    cfg = make_config(state_backend="iceberg", seed_statements=("SEED 1",))

    def no_prefetch(token, statement):
        raise AssertionError("plain table setup must not start seed work")

    monkeypatch.setattr(demo_assets, "_run_sql_unmetered", no_prefetch)
    metadata = {cfg.source_fqn: source_metadata(), cfg.state_fqn: state_metadata()}
    assert run_setup(cfg, monkeypatch, resources, metadata_by_fqn=metadata).success


def test_prefetched_seed_is_reused_and_metered(calls, monkeypatch, resources):
    monkeypatch.setenv("DBT_DATABRICKS_HOST", "https://databricks.invalid")
    cfg = make_config(state_backend="iceberg", seed_statements=("SEED 1",))
    metadata = {cfg.source_fqn: source_metadata(), cfg.state_fqn: state_metadata()}
    bind_connections(monkeypatch, resources(metadata_by_fqn=metadata))
    seen = []
    monkeypatch.setattr(
        demo_assets, "_run_sql_unmetered", lambda token, statement: seen.append(statement) or {}
    )
    result = dg.materialize(
        [demo_assets.build_table_setup_asset(cfg), demo_assets.build_seed_asset(cfg)],
        run_config={"ops": {cfg.table_setup_asset: {"config": {"prefetch_seed": True}}}},
        raise_on_error=False,
    )
    assert result.success
    assert seen == ["SEED 1"]
    assert ("databricks", "SEED 1") not in calls
    event = next(
        event
        for event in result.all_events
        if event.is_step_materialization and event.asset_key == dg.AssetKey(cfg.seed_asset)
    )
    metadata = event.step_materialization_data.materialization.metadata
    assert metadata["prefetched"].value is True
    assert metadata["databricks_statements"].value == 1


def test_prefetch_failure_fails_the_seed_asset(calls, monkeypatch, resources):
    cfg = make_config(state_backend="iceberg", seed_statements=("SEED 1",))
    metadata = {cfg.source_fqn: source_metadata(), cfg.state_fqn: state_metadata()}
    bind_connections(monkeypatch, resources(metadata_by_fqn=metadata))

    def fail_seed(token, statement):
        raise RuntimeError("prefetch failed")

    monkeypatch.setattr(demo_assets, "_run_sql_unmetered", fail_seed)
    result = dg.materialize(
        [demo_assets.build_table_setup_asset(cfg), demo_assets.build_seed_asset(cfg)],
        run_config={"ops": {cfg.table_setup_asset: {"config": {"prefetch_seed": True}}}},
        raise_on_error=False,
    )
    assert not result.success
    assert "prefetch failed" in error_text(result)
