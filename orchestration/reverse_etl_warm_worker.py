"""Persistent run worker for interactive jobs in the lean reverse-ETL demo."""

from __future__ import annotations

import _thread
import fcntl
import json
import logging
import os
import signal
import threading
import time
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import TextIO

from dagster import DagsterInstance
from dagster._core.errors import DagsterExecutionInterruptedError
from dagster._core.storage.dagster_run import DagsterRun, DagsterRunStatus, RunsFilter
from dagster._grpc.impl import core_execute_run
from dagster._utils.hosted_user_process import recon_job_from_origin

from orchestration.reverse_etl_run_launcher import (
    ACCEPTED,
    ACTIVE,
    CANCELED,
    CLAIMED,
    FAILED,
    SUCCEEDED,
    WARM_OWNER_TAG,
    WARM_PID_TAG,
    WARM_PROTOCOL,
    WARM_PROTOCOL_TAG,
    WARM_STATE_TAG,
    warm_state_dir,
)

_LOG = logging.getLogger("reverse_etl.warm_worker")
_UNFINISHED = (DagsterRunStatus.STARTING, DagsterRunStatus.STARTED, DagsterRunStatus.CANCELING)


def acquire_worker_lock() -> TextIO:
    warm_state_dir().mkdir(parents=True, exist_ok=True)
    lock_file = (warm_state_dir() / "worker.lock").open("a+")
    try:
        fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        lock_file.close()
        raise RuntimeError("Another reverse-ETL warm worker already holds the lock") from None
    return lock_file


def write_heartbeat(path: Path, *, ready: bool, epoch: str, active_run_id: str | None = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "ready": ready,
        "epoch": epoch,
        "pid": os.getpid(),
        "pgid": os.getpgid(0),
        "active_run_id": active_run_id,
        "heartbeat_at": time.time(),
    }
    temporary = path.with_name(f"state.{os.getpid()}.tmp")
    temporary.write_text(json.dumps(payload))
    os.replace(temporary, path)


class WarmWorker:
    def __init__(
        self,
        instance: DagsterInstance,
        *,
        epoch: str | None = None,
        executor: Callable[[DagsterRun], None] | None = None,
        interrupt: Callable[[], None] = _thread.interrupt_main,
        force_stop: Callable[[], None] | None = None,
        poll_interval: float = 0.1,
        cancel_grace_seconds: float = 30.0,
    ) -> None:
        self.instance = instance
        self.epoch = epoch or uuid.uuid4().hex
        self.executor = executor or self._execute_run
        self.interrupt = interrupt
        self.force_stop = force_stop or (lambda: os.kill(os.getpid(), signal.SIGKILL))
        self.poll_interval = poll_interval
        self.cancel_grace_seconds = cancel_grace_seconds
        self.heartbeat_path = warm_state_dir() / "state.json"
        self._baseline_env = dict(os.environ)
        self._state_lock = threading.Lock()
        self._active_run_id: str | None = None
        self._executing = False
        self._ready = False
        self._stop = threading.Event()
        self._control_thread: threading.Thread | None = None

    def _execute_run(self, run: DagsterRun) -> None:
        recon_job = recon_job_from_origin(run.job_code_origin)
        for _event in core_execute_run(recon_job, run, self.instance, inject_env_vars=True):
            pass

    def _set_active(self, run_id: str | None, executing: bool = False) -> None:
        with self._state_lock:
            self._active_run_id = run_id
            self._executing = executing

    def _set_executing(self, executing: bool) -> None:
        with self._state_lock:
            self._executing = executing

    def _active_state(self) -> tuple[str | None, bool]:
        with self._state_lock:
            return self._active_run_id, self._executing

    def _cleanup(self) -> None:
        """Replace the cleanup a fresh Dagster process would normally provide."""
        from kaizen_dagster_reverse_etl.core.delta_reader import set_vended_credential
        from kaizen_dagster_reverse_etl.core.warehouse_meter import reset as reset_warehouse_meter
        from orchestration.assets.databricks_cost_meter import reset as reset_demo_meter

        for cleanup in (lambda: set_vended_credential(None), reset_warehouse_meter, reset_demo_meter):
            try:
                cleanup()
            except Exception:
                _LOG.exception("Warm worker state cleanup failed")
        for key in set(os.environ) - self._baseline_env.keys():
            os.environ.pop(key, None)
        for key, value in self._baseline_env.items():
            if os.environ.get(key) != value:
                os.environ[key] = value

    def _resolve_interrupted(self, run_id: str) -> None:
        run = self.instance.get_run_by_id(run_id)
        if not run or run.is_finished:
            return
        if run.status == DagsterRunStatus.CANCELING:
            self.instance.report_run_canceled(run, "Warm worker execution was canceled")
        else:
            self.instance.report_run_failed(run, "Warm worker execution was interrupted")

    def _resolve_error(self, run_id: str) -> None:
        run = self.instance.get_run_by_id(run_id)
        if not run or run.is_finished:
            return
        if run.status == DagsterRunStatus.CANCELING:
            self.instance.report_run_canceled(run, "Warm worker stopped after cancellation was requested")
        else:
            self.instance.report_run_failed(run, "Warm worker execution failed; see the run event log")

    def _cancel_before_execution(self, run: DagsterRun) -> bool:
        if run.status == DagsterRunStatus.CANCELING:
            self.instance.report_run_canceled(run, "Warm run was canceled before execution")
            return True
        return run.is_finished

    def _record_terminal(self, run_id: str) -> None:
        """Keep warm bookkeeping consistent with Dagster's authoritative status."""
        run = self.instance.get_run_by_id(run_id)
        if not run:
            return
        state = {
            DagsterRunStatus.SUCCESS: SUCCEEDED,
            DagsterRunStatus.FAILURE: FAILED,
            DagsterRunStatus.CANCELED: CANCELED,
        }.get(run.status)
        if state and run.tags.get(WARM_STATE_TAG) != state:
            self.instance.add_run_tags(run_id, {WARM_STATE_TAG: state})

    def run_one(self, candidate: DagsterRun) -> None:
        run_id = candidate.run_id
        self._set_active(run_id)
        try:
            run = self.instance.get_run_by_id(run_id)
            if not run or self._cancel_before_execution(run):
                return
            if run.status != DagsterRunStatus.STARTING or run.tags.get(WARM_STATE_TAG) != ACCEPTED:
                return

            self.instance.add_run_tags(
                run_id,
                {WARM_STATE_TAG: CLAIMED, WARM_OWNER_TAG: self.epoch, WARM_PID_TAG: str(os.getpid())},
            )
            run = self.instance.get_run_by_id(run_id)
            if not run:
                return
            if run.tags.get(WARM_STATE_TAG) != CLAIMED or run.tags.get(WARM_OWNER_TAG) != self.epoch:
                raise RuntimeError("Warm worker lost its durable claim")
            if self._cancel_before_execution(run):
                return

            self.instance.add_run_tags(run_id, {WARM_STATE_TAG: ACTIVE})
            run = self.instance.get_run_by_id(run_id)
            if not run:
                return
            if run.tags.get(WARM_STATE_TAG) != ACTIVE or run.tags.get(WARM_OWNER_TAG) != self.epoch:
                raise RuntimeError("Warm worker lost its active ownership")
            if self._cancel_before_execution(run):
                return
            if run.status != DagsterRunStatus.STARTING:
                raise RuntimeError(f"Warm run {run_id} entered an unexpected state: {run.status}")

            self._cleanup()
            self._set_executing(True)
            try:
                self.executor(run)
            finally:
                self._set_executing(False)
        except (KeyboardInterrupt, DagsterExecutionInterruptedError):
            self._resolve_interrupted(run_id)
        except Exception:
            _LOG.exception("Warm run %s failed", run_id)
            self._resolve_error(run_id)
        finally:
            self._set_active(None)
            try:
                self._record_terminal(run_id)
            except Exception:
                _LOG.exception("Could not record terminal warm state for run %s", run_id)
            self._cleanup()

    def run_next(self) -> bool:
        records = self.instance.get_run_records(
            filters=RunsFilter(
                tags={WARM_PROTOCOL_TAG: WARM_PROTOCOL, WARM_STATE_TAG: ACCEPTED},
                statuses=[DagsterRunStatus.STARTING, DagsterRunStatus.CANCELING],
            ),
            order_by="id",
            ascending=True,
            limit=100,
        )
        if not records:
            return False
        self.run_one(records[0].dagster_run)
        return True

    def recover(self) -> None:
        """Resolve interrupted claims conservatively; never replay their effects."""
        records = self.instance.get_run_records(
            filters=RunsFilter(
                tags={WARM_PROTOCOL_TAG: WARM_PROTOCOL},
                statuses=[
                    DagsterRunStatus.STARTING,
                    DagsterRunStatus.STARTED,
                    DagsterRunStatus.CANCELING,
                    DagsterRunStatus.CANCELED,
                ],
            ),
            order_by="id",
            ascending=True,
            limit=1000,
        )
        for record in records:
            run = record.dagster_run
            state = run.tags.get(WARM_STATE_TAG)
            if run.status == DagsterRunStatus.CANCELED:
                self._record_terminal(run.run_id)
                continue
            if run.status == DagsterRunStatus.CANCELING:
                self.instance.report_run_canceled(run, "Warm worker restarted after cancellation")
                self._record_terminal(run.run_id)
            elif state == ACCEPTED and run.status == DagsterRunStatus.STARTING:
                continue
            else:
                self.instance.report_run_failed(
                    run,
                    f"Warm worker restarted after run ownership state {state!r}; not replaying the run",
                )
                self._record_terminal(run.run_id)

    def _heartbeat(self) -> None:
        write_heartbeat(
            self.heartbeat_path,
            ready=self._ready,
            epoch=self.epoch,
            active_run_id=self._active_state()[0],
        )

    def _control_loop(self) -> None:
        last_heartbeat = 0.0
        interrupted_run: str | None = None
        interrupted_at = 0.0
        while not self._stop.wait(0.05):
            now = time.monotonic()
            if now - last_heartbeat >= 0.5:
                try:
                    self._heartbeat()
                except OSError:
                    _LOG.warning("Warm worker heartbeat write failed", exc_info=True)
                last_heartbeat = now

            run_id, executing = self._active_state()
            if run_id != interrupted_run:
                interrupted_run = None
            if not run_id or not executing:
                continue
            try:
                run = self.instance.get_run_by_id(run_id)
            except Exception:
                continue
            if not run or run.status not in (DagsterRunStatus.CANCELING, DagsterRunStatus.CANCELED):
                continue
            if interrupted_run != run_id:
                self.interrupt()
                interrupted_run = run_id
                interrupted_at = now
            elif now - interrupted_at >= self.cancel_grace_seconds:
                _LOG.error("Warm run %s ignored cancellation; stopping the worker", run_id)
                self.force_stop()

    def _control_main(self) -> None:
        try:
            self._control_loop()
        except BaseException:
            _LOG.exception("Warm worker control loop failed; stopping the worker")
            self.force_stop()

    def start(self) -> None:
        self._ready = True
        self._heartbeat()
        self._control_thread = threading.Thread(target=self._control_main, name="reverse-etl-warm-control", daemon=True)
        self._control_thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._control_thread:
            self._control_thread.join(timeout=2)
        self._ready = False
        self._heartbeat()

    def run_forever(self) -> None:
        while not self._stop.is_set():
            try:
                did_work = self.run_next()
            except KeyboardInterrupt:
                run_id, _ = self._active_state()
                if run_id:
                    self._resolve_interrupted(run_id)
                self._set_active(None)
                self._cleanup()
                did_work = True
            except Exception:
                _LOG.exception("Warm worker poll failed")
                self._stop.wait(1.0)
                continue
            if not did_work:
                self._stop.wait(self.poll_interval)


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    if os.environ.get("REVERSE_ETL_WARM_ENABLED") != "1":
        _LOG.info("Warm worker is disabled")
        return 0

    epoch = uuid.uuid4().hex
    lock_file = acquire_worker_lock()
    heartbeat_path = warm_state_dir() / "state.json"
    write_heartbeat(heartbeat_path, ready=False, epoch=epoch)
    try:
        # Keep the constructed definitions and all lean imports in this process.
        from orchestration.reverse_etl_definitions import defs

        defs.get_repository_def()
        with DagsterInstance.get() as instance:
            worker = WarmWorker(instance, epoch=epoch)
            worker.recover()
            worker.start()
            _LOG.info("Warm worker ready (pid=%s, epoch=%s)", os.getpid(), epoch)
            try:
                worker.run_forever()
            finally:
                worker.stop()
    finally:
        lock_file.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
