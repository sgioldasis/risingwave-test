"""The lean code location contains every job used by the reverse-ETL demo."""

from pathlib import Path

import dagster as dg
import yaml

from orchestration.reverse_etl_definitions import defs

SYNCS = ("avro", "cdf", "orders", "delta", "company")


def test_lean_reverse_etl_definitions_and_job_selections_are_loadable():
    dg.Definitions.validate_loadable(defs)
    jobs = {job.name for job in defs.get_repository_def().get_all_jobs()}

    for sync in SYNCS:
        assert {
            f"reverse_etl_{sync}_setup_job",
            f"reverse_etl_{sync}_sync_job",
            f"reverse_etl_{sync}_rebuild_job",
        } <= jobs
    for sync in ("avro", "cdf", "orders", "delta"):
        assert f"reverse_etl_{sync}_make_change_job" in jobs
    assert "reverse_etl_delta_starrocks_target_job" in jobs
    assert {"reverse_etl_notebook_sync_job", "reverse_etl_consumer_job"} <= jobs
    for sync in ("cdf", "orders", "company"):
        assert {
            f"reverse_etl_{sync}_drt_setup_job",
            f"reverse_etl_{sync}_drt_reset_job",
        } <= jobs
    assert "drt" in defs.resources
    assert not any(job.startswith("jobotron_") for job in jobs)


def test_lean_dagster_entrypoint_skips_dbt_parse():
    script = (Path(__file__).parent.parent / "docker-entrypoint-dagster.sh").read_text()
    assert (
        'if [ "$DAGSTER_CODE_LOCATION" != "orchestration.reverse_etl_definitions" ] '
        '&& [ ! -f "/workspace/dbt/target/manifest.json" ]; then'
    ) in script
    compose = (Path(__file__).parent.parent / "docker-compose.yml").read_text()
    assert compose.count(
        "- DAGSTER_CODE_LOCATION=${DAGSTER_CODE_LOCATION:-orchestration.definitions}"
    ) == 2


def test_seeded_sources_use_one_scripted_truncate_and_insert_request():
    root = Path(__file__).parent.parent
    for sync in ("avro", "cdf", "orders", "delta"):
        path = root / "orchestration" / "defs" / f"reverse_etl_{sync}" / "defs.yaml"
        config = yaml.safe_load(path.read_text())
        statements = config["attributes"]["sync"]["seed_statements"]
        assert len(statements) == 1
        script = statements[0]
        assert script.startswith("BEGIN\n")
        assert not script.startswith("BEGIN ATOMIC")
        assert script.index("TRUNCATE TABLE {source_table};") < script.index("INSERT INTO {source_table}")
        assert script.rstrip().endswith("END")
