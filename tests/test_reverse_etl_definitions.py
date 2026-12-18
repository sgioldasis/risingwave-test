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
    for sync in ("delta", "company"):
        assert f"reverse_etl_{sync}_starrocks_target_job" in jobs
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


def test_lean_entrypoint_supervises_the_warm_worker_process_group():
    root = Path(__file__).parent.parent
    script = (root / "docker-entrypoint-dagster.sh").read_text()
    assert '[ "$1" = "dagster-webserver" ]' in script
    assert "setsid /opt/dagster-venv/bin/python -m orchestration.reverse_etl_warm_worker" in script
    assert 'kill -KILL -- "-$worker_pid"' in script
    assert script.rstrip().endswith('exec "$@"')
    # Fresh SQLite storage must be migrated before the worker, code server, or
    # daemon can initialize it concurrently and stamp duplicate Alembic heads.
    assert 'lock_path = Path("/workspace/dagster_storage/instance-init.lock")' in script
    assert "fcntl.flock(lock_file, fcntl.LOCK_EX)" in script
    assert script.index("with DagsterInstance.get():") < script.index("reverse_etl_warm_worker")
    startup = (root / "bin" / "3_run_reverse_etl_demo.sh").read_text()
    assert "if ! ./bin/2_recover_demo_state.sh full; then" in startup
    compose = (root / "docker-compose.yml").read_text()
    assert compose.count("- REVERSE_ETL_WARM_ENABLED=${REVERSE_ETL_WARM_ENABLED:-1}") == 2


def test_dagster_image_hash_covers_baked_runtime_configuration():
    script = (Path(__file__).parent.parent / "bin" / "1_up.sh").read_text()
    assert "git hash-object uv.lock Dockerfile.dagster dagster.yaml docker-entrypoint-dagster.sh" in script


def test_fresh_postgres_boots_recreate_the_dagster_database():
    """Found live 2026-12-18 (the first post-migration start): 6_down wipes the
    postgres-0 volume, so a fresh start recreated the container WITHOUT the
    `dagster` database and the webserver retried forever on "database dagster
    does not exist". The postgres image runs /docker-entrypoint-initdb.d/* only
    on an empty data dir — exactly the wipe-on-reset cadence — so the compose
    must mount the init script that creates the database."""
    sql = (Path(__file__).parent.parent / "docker" / "postgres-init" / "01-dagster-db.sql").read_text()
    assert "CREATE DATABASE dagster;" in sql
    compose = (Path(__file__).parent.parent / "docker-compose.yml").read_text()
    postgres_block = compose[compose.index("  postgres-0:") : compose.index("  lakekeeper-db:") :]
    assert "postgres-init:/docker-entrypoint-initdb.d" in postgres_block


def test_dagster_instance_storage_is_the_dedicated_postgres_database():
    """The 2026-12-18 migration: SQLite's single-writer lock stalled parallel
    rebuilds and UI polling ("Commit failed due to a concurrent update"). The
    storage block must point at the postgres-0 container's dedicated `dagster`
    database via the env-fed URL, and both dagster services must carry the URL
    and wait for postgres-0's health before booting against it. The devbox
    table-drop in 6_down cannot touch this database; the postgres-0 VOLUME
    wipe on 6_down resets history with the stack (the same wipe-on-reset the
    SQLite volume had)."""
    instance = (Path(__file__).parent.parent / "dagster.yaml").read_text()
    assert "postgres:\n    postgres_url:\n      env: DAGSTER_PG_URL" in instance
    assert "sqlite" not in instance
    compose = (Path(__file__).parent.parent / "docker-compose.yml").read_text()
    url = "DAGSTER_PG_URL=postgresql://postgres@postgres-0:5432/dagster"
    assert compose.count(url) == 2  # webserver + daemon
    daemon = compose[compose.index("  dagster-daemon:"):]
    assert "postgres-0:\n        condition: service_healthy" in daemon
    webserver = compose[compose.index("  dagster-webserver:") : compose.index("  dagster-daemon:") :]
    assert "postgres-0:\n        condition: service_healthy" in webserver


def test_dagster_image_precompiles_run_worker_bytecode():
    dockerfile = (Path(__file__).parent.parent / "Dockerfile.dagster").read_text()
    compile_command = "/opt/dagster-venv/bin/python -m compileall -q -j 4"
    assert compile_command in dockerfile
    assert "/opt/dagster-venv/lib/python3.14/site-packages" in dockerfile
    assert dockerfile.index("uv sync --frozen") < dockerfile.index(compile_command) < dockerfile.index("USER dagster")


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


def test_starrocks_recovery_discovers_targets_and_reuses_the_asset_ddl():
    script = (Path(__file__).parent.parent / "bin" / "2_recover_demo_state.sh").read_text()
    assert 'glob("reverse_etl_*/defs.yaml")' in script
    assert "targets = configured_targets()" in script
    assert "for cfg in targets:" in script
    assert "_routine_load_ddl(cfg, fields, partitions, offsets)" in script
    # Recovery must not grow a second, Delta/Avro-only mapping beside the asset's JSON one.
    assert 'ON `reverse_etl_delta_target`' not in script
    assert '"format" = "avro"' not in script


def test_company_source_has_no_seed_or_make_change_definition():
    root = Path(__file__).parent.parent
    config = yaml.safe_load((root / "orchestration/defs/reverse_etl_company/defs.yaml").read_text())["attributes"]
    assert "source_columns" not in config["sync"]
    assert "seed_statements" not in config["sync"]
    jobs = {job.name for job in defs.get_repository_def().get_all_jobs()}
    assert "reverse_etl_company_make_change_job" not in jobs
