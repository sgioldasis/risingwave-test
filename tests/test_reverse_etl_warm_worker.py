"""Offline contract tests for the lean demo's persistent Dagster run worker."""

from __future__ import annotations

import os
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import dagster as dg
import pytest
from dagster import DagsterInstance
from dagster._core.launcher.base import LaunchRunContext
from dagster._core.launcher.default_run_launcher import DefaultRunLauncher
from dagster._core.storage.dagster_run import DagsterRunStatus
from dagster._core.definitions.reconstruct import ReconstructableJob
from dagster._core.events import DagsterEventType

from orchestration.reverse_etl_run_launcher import (
    ACCEPTED,
    ACTIVE,
    CANCELED,
    CLAIMED,
    FAILED,
    INTERACTIVE_TAG,
    SUCCEEDED,
    WARM_OWNER_TAG,
    WARM_PROTOCOL,
    WARM_PROTOCOL_TAG,
    WARM_STATE_TAG,
    ReverseEtlWarmRunLauncher,
    worker_is_ready,
)
from orchestration.reverse_etl_warm_worker import WarmWorker, acquire_worker_lock, write_heartbeat


class FakeRun:
    def __init__(self, run_id: str, state: str = ACCEPTED, status=DagsterRunStatus.STARTING):
        self.run_id = run_id
        self.status = status
        self.tags = {WARM_PROTOCOL_TAG: WARM_PROTOCOL, WARM_STATE_TAG: state}
        self.job_code_origin = None

    @property
    def is_finished(self):
        return self.status in {DagsterRunStatus.SUCCESS, DagsterRunStatus.FAILURE, DagsterRunStatus.CANCELED}


class FakeInstance:
    def __init__(self):
        self.runs = {}
        self.events = []
        self.tag_hook = None

    def add(self, run_id: str, state: str = ACCEPTED, status=DagsterRunStatus.STARTING):
        run = FakeRun(run_id, state, status)
        self.runs[run_id] = run
        return run

    def get_run_by_id(self, run_id):
        return self.runs.get(run_id)

    def add_run_tags(self, run_id, tags):
        self.runs[run_id].tags.update(tags)
        if self.tag_hook:
            self.tag_hook(run_id, tags)

    def report_run_canceling(self, run, *args, **kwargs):
        run.status = DagsterRunStatus.CANCELING
        self.events.append((run.run_id, "canceling"))

    def report_run_canceled(self, run, *args, **kwargs):
        run.status = DagsterRunStatus.CANCELED
        self.events.append((run.run_id, "canceled"))

    def report_run_failed(self, run, *args, **kwargs):
        run.status = DagsterRunStatus.FAILURE
        self.events.append((run.run_id, "failed"))

    def get_run_records(self, filters=None, order_by=None, ascending=False, limit=None, **kwargs):
        runs = list(self.runs.values())
        if filters.tags:
            runs = [run for run in runs if all(run.tags.get(key) == value for key, value in filters.tags.items())]
        if filters.statuses:
            runs = [run for run in runs if run.status in filters.statuses]
        if not ascending:
            runs.reverse()
        records = [SimpleNamespace(dagster_run=run, storage_id=index) for index, run in enumerate(runs)]
        return records[:limit] if limit else records


@pytest.fixture
def fake_worker(monkeypatch, tmp_path):
    monkeypatch.setenv("DAGSTER_HOME", str(tmp_path))
    instance = FakeInstance()
    cleanup = []
    worker = WarmWorker(instance, epoch="test-owner", executor=lambda run: None)
    monkeypatch.setattr(worker, "_cleanup", lambda: cleanup.append("clean"))
    return instance, worker, cleanup


def ready_worker(monkeypatch, tmp_path):
    monkeypatch.setenv("DAGSTER_HOME", str(tmp_path))
    lock = acquire_worker_lock()
    write_heartbeat(tmp_path / "dagster_storage" / "warm_worker" / "state.json", ready=True, epoch="ready")
    return lock


def launcher_for(instance):
    launcher = ReverseEtlWarmRunLauncher()
    launcher.register_instance(instance)
    return launcher


def launch_context(run):
    return LaunchRunContext(dagster_run=run, workspace=None)


def test_readiness_requires_a_live_lock_and_fresh_heartbeat(monkeypatch, tmp_path):
    monkeypatch.setenv("DAGSTER_HOME", str(tmp_path))
    assert not worker_is_ready()
    lock = acquire_worker_lock()
    try:
        path = tmp_path / "dagster_storage" / "warm_worker" / "state.json"
        write_heartbeat(path, ready=False, epoch="boot")
        assert not worker_is_ready()
        write_heartbeat(path, ready=True, epoch="boot")
        assert worker_is_ready()
        assert not worker_is_ready(now=time.time() + 10)
    finally:
        lock.close()
    assert not worker_is_ready()


def test_duplicate_worker_cannot_acquire_the_singleton_lock(monkeypatch, tmp_path):
    monkeypatch.setenv("DAGSTER_HOME", str(tmp_path))
    lock = acquire_worker_lock()
    with pytest.raises(RuntimeError, match="already holds"):
        acquire_worker_lock()
    lock.close()
    acquire_worker_lock().close()


def test_launcher_routes_only_tagged_lean_runs(monkeypatch, tmp_path):
    lock = ready_worker(monkeypatch, tmp_path)
    monkeypatch.setenv("DAGSTER_CODE_LOCATION", "orchestration.reverse_etl_definitions")
    monkeypatch.setenv("REVERSE_ETL_WARM_ENABLED", "1")
    delegated = []
    monkeypatch.setattr(DefaultRunLauncher, "launch_run", lambda self, context: delegated.append(context.dagster_run.run_id))
    try:
        instance = FakeInstance()
        plain = instance.add("plain")
        plain.tags = {}
        launcher_for(instance).launch_run(launch_context(plain))
        assert delegated == ["plain"]

        full = instance.add("full")
        full.tags = {INTERACTIVE_TAG: "true"}
        monkeypatch.setenv("DAGSTER_CODE_LOCATION", "orchestration.definitions")
        launcher_for(instance).launch_run(launch_context(full))
        assert delegated == ["plain", "full"]
        assert WARM_PROTOCOL_TAG not in full.tags

        monkeypatch.setenv("DAGSTER_CODE_LOCATION", "orchestration.reverse_etl_definitions")
        warm = instance.add("warm")
        warm.tags = {INTERACTIVE_TAG: "true"}
        launcher = launcher_for(instance)
        launcher.launch_run(launch_context(warm))
        assert delegated == ["plain", "full"]
        assert warm.tags[WARM_STATE_TAG] == ACCEPTED
        assert warm.run_id in launcher._run_ids

        warm.tags[WARM_STATE_TAG] = CLAIMED
        launcher.launch_run(launch_context(warm))
        assert warm.tags[WARM_STATE_TAG] == CLAIMED
        assert delegated == ["plain", "full"]
    finally:
        lock.close()


def test_unready_worker_falls_back_before_acceptance(monkeypatch, tmp_path):
    monkeypatch.setenv("DAGSTER_HOME", str(tmp_path))
    monkeypatch.setenv("DAGSTER_CODE_LOCATION", "orchestration.reverse_etl_definitions")
    monkeypatch.setenv("REVERSE_ETL_WARM_ENABLED", "1")
    delegated = []
    monkeypatch.setattr(DefaultRunLauncher, "launch_run", lambda self, context: delegated.append(context.dagster_run.run_id))
    instance = FakeInstance()
    run = instance.add("fallback")
    run.tags = {INTERACTIVE_TAG: "true"}
    launcher_for(instance).launch_run(launch_context(run))
    assert delegated == ["fallback"]
    assert WARM_PROTOCOL_TAG not in run.tags


def test_acceptance_must_be_confirmed_without_fallback(monkeypatch):
    delegated = []
    monkeypatch.setattr(DefaultRunLauncher, "launch_run", lambda self, context: delegated.append(context.dagster_run.run_id))
    monkeypatch.setattr("orchestration.reverse_etl_run_launcher.worker_is_ready", lambda: True)
    monkeypatch.setenv("DAGSTER_CODE_LOCATION", "orchestration.reverse_etl_definitions")
    monkeypatch.setenv("REVERSE_ETL_WARM_ENABLED", "1")
    instance = FakeInstance()
    run = instance.add("accepted")
    run.tags = {INTERACTIVE_TAG: "true"}
    monkeypatch.setattr(instance, "add_run_tags", lambda *args: None)
    with pytest.raises(RuntimeError, match="could not be confirmed"):
        launcher_for(instance).launch_run(launch_context(run))
    assert delegated == []


def test_warm_termination_uses_run_status_not_grpc(monkeypatch):
    instance = FakeInstance()
    warm = instance.add("warm")
    cold = instance.add("cold")
    cold.tags = {}
    delegated = []
    monkeypatch.setattr(DefaultRunLauncher, "terminate", lambda self, run_id: delegated.append(run_id) or True)
    launcher = launcher_for(instance)
    assert launcher.terminate(warm.run_id)
    assert warm.status == DagsterRunStatus.CANCELING
    assert delegated == []
    assert launcher.terminate(cold.run_id)
    assert delegated == ["cold"]


def test_fifo_execution_is_serial_and_cleans_between_runs(fake_worker):
    instance, worker, cleanup = fake_worker
    instance.add("first")
    instance.add("second")
    executing = []

    def execute(run):
        assert worker._active_state() == (run.run_id, True)
        executing.append(run.run_id)
        run.status = DagsterRunStatus.SUCCESS

    worker.executor = execute
    assert worker.run_next()
    assert worker.run_next()
    assert executing == ["first", "second"]
    assert [instance.runs[run_id].tags[WARM_STATE_TAG] for run_id in executing] == [SUCCEEDED, SUCCEEDED]
    assert len(cleanup) == 4  # before and after each run
    assert worker._active_state() == (None, False)


def test_cancel_before_claim_never_executes(fake_worker):
    instance, worker, _ = fake_worker
    run = instance.add("queued")
    instance.report_run_canceling(run)
    worker.executor = lambda run: pytest.fail("canceled queued run executed")
    worker.run_next()
    assert run.status == DagsterRunStatus.CANCELED
    assert run.tags[WARM_STATE_TAG] == CANCELED


def test_cancel_after_claim_never_executes(fake_worker):
    instance, worker, _ = fake_worker
    run = instance.add("claimed-cancel")

    def cancel_on_claim(run_id, tags):
        if tags.get(WARM_STATE_TAG) == CLAIMED:
            instance.report_run_canceling(run)

    instance.tag_hook = cancel_on_claim
    worker.executor = lambda run: pytest.fail("canceled claimed run executed")
    worker.run_one(run)
    assert run.status == DagsterRunStatus.CANCELED
    assert run.tags[WARM_STATE_TAG] == CANCELED
    assert run.tags[WARM_OWNER_TAG] == "test-owner"


def test_active_interrupt_becomes_canceled(fake_worker):
    instance, worker, _ = fake_worker
    run = instance.add("active-cancel")

    def interrupt(run):
        instance.report_run_canceling(run)
        raise KeyboardInterrupt

    worker.executor = interrupt
    worker.run_one(run)
    assert run.status == DagsterRunStatus.CANCELED
    assert run.tags[WARM_STATE_TAG] == CANCELED


def test_control_thread_interrupts_main_only_for_active_cancellation(fake_worker):
    instance, worker, _ = fake_worker
    run = instance.add("control")
    interrupted = threading.Event()
    worker.interrupt = interrupted.set
    worker.cancel_grace_seconds = 100
    instance.report_run_canceling(run)
    worker._set_active(run.run_id, executing=True)
    worker.start()
    try:
        assert interrupted.wait(1)
    finally:
        worker.stop()


def test_recovery_dispatches_only_unclaimed_work(fake_worker):
    instance, worker, _ = fake_worker
    accepted = instance.add("accepted")
    claimed = instance.add("claimed", CLAIMED)
    active = instance.add("active", ACTIVE, DagsterRunStatus.STARTED)
    canceling = instance.add("canceling", CLAIMED, DagsterRunStatus.CANCELING)
    canceled = instance.add("canceled", ACTIVE, DagsterRunStatus.CANCELED)
    worker.recover()
    assert accepted.status == DagsterRunStatus.STARTING
    assert claimed.status == DagsterRunStatus.FAILURE
    assert claimed.tags[WARM_STATE_TAG] == FAILED
    assert active.status == DagsterRunStatus.FAILURE
    assert active.tags[WARM_STATE_TAG] == FAILED
    assert canceling.status == DagsterRunStatus.CANCELED
    assert canceling.tags[WARM_STATE_TAG] == CANCELED
    assert canceled.tags[WARM_STATE_TAG] == CANCELED
    executed = []
    worker.executor = lambda run: executed.append(run.run_id)
    worker.run_next()
    assert executed == ["accepted"]


def test_persistent_credentials_meters_and_environment_are_cleared(monkeypatch, tmp_path):
    monkeypatch.setenv("DAGSTER_HOME", str(tmp_path))
    from kaizen_dagster_reverse_etl.core import delta_reader, warehouse_meter
    from orchestration.assets import databricks_cost_meter

    worker = WarmWorker(FakeInstance(), executor=lambda run: None)
    baseline = os.environ.get("REVERSE_ETL_TEST_BASELINE")
    delta_reader.set_vended_credential({"account_name": "test", "sas_token": "dummy"})
    warehouse_meter.record(4)
    databricks_cost_meter.record(3)
    os.environ["REVERSE_ETL_TEST_BASELINE"] = "changed"
    os.environ["REVERSE_ETL_TEST_ADDED"] = "remove-me"
    worker._cleanup()
    assert delta_reader._vended_credential is None
    assert warehouse_meter.snapshot()["warehouse_seconds"] == 0
    assert databricks_cost_meter.snapshot()["warehouse_seconds"] == 0
    assert os.environ.get("REVERSE_ETL_TEST_BASELINE") == baseline
    assert "REVERSE_ETL_TEST_ADDED" not in os.environ


@dg.op
def warm_worker_test_op():
    yield dg.AssetMaterialization(asset_key="warm_worker_test_asset")
    yield dg.Output(1)


@dg.op
def warm_worker_failure_op():
    raise ValueError("intentional test failure")


@dg.job(name="warm_worker_success_job", executor_def=dg.in_process_executor)
def _warm_success_job():
    warm_worker_test_op()


@dg.job(name="warm_worker_failure_job", executor_def=dg.in_process_executor)
def _warm_failure_job():
    warm_worker_failure_op()


def warm_success_job_definition():
    return _warm_success_job


def warm_failure_job_definition():
    return _warm_failure_job


@pytest.mark.parametrize(
    ("function_name", "expected_status", "expected_materializations"),
    [
        ("warm_success_job_definition", DagsterRunStatus.SUCCESS, 1),
        ("warm_failure_job_definition", DagsterRunStatus.FAILURE, 0),
    ],
)
def test_real_core_execution_preserves_same_run_history(monkeypatch, tmp_path, function_name, expected_status, expected_materializations):
    monkeypatch.setenv("DAGSTER_HOME", str(tmp_path))
    recon_job = ReconstructableJob.for_file(str(Path(__file__).resolve()), function_name)
    with DagsterInstance.ephemeral() as instance:
        run = instance.create_run_for_job(
            recon_job.get_definition(),
            status=DagsterRunStatus.STARTING,
            tags={WARM_PROTOCOL_TAG: WARM_PROTOCOL, WARM_STATE_TAG: ACCEPTED},
            job_code_origin=recon_job.get_python_origin(),
        )
        WarmWorker(instance, epoch="integration").run_one(run)
        stored = instance.get_run_by_id(run.run_id)
        assert stored.status == expected_status
        expected_warm_state = SUCCEEDED if expected_status == DagsterRunStatus.SUCCESS else FAILED
        assert stored.tags[WARM_STATE_TAG] == expected_warm_state
        events = [entry.dagster_event for entry in instance.all_logs(run.run_id) if entry.dagster_event]
        assert sum(event.event_type == DagsterEventType.RUN_START for event in events) == 1
        assert sum(event.event_type == DagsterEventType.ASSET_MATERIALIZATION for event in events) == expected_materializations
        assert all(entry.run_id == run.run_id for entry in instance.all_logs(run.run_id))
