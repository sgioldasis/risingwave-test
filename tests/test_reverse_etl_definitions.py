"""The lean code location contains every job used by the reverse-ETL demo."""

import dagster as dg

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
