"""Demo-only routing to the persistent lean reverse-ETL run worker."""

from __future__ import annotations

import fcntl
import json
import os
import time
from pathlib import Path

from dagster._core.launcher.base import LaunchRunContext
from dagster._core.launcher.default_run_launcher import DefaultRunLauncher

INTERACTIVE_TAG = "reverse_etl/interactive"
WARM_PROTOCOL_TAG = "reverse_etl/warm/protocol"
WARM_STATE_TAG = "reverse_etl/warm/state"
WARM_OWNER_TAG = "reverse_etl/warm/owner"
WARM_PID_TAG = "reverse_etl/warm/pid"
WARM_PROTOCOL = "1"
ACCEPTED = "accepted"
CLAIMED = "claimed"
ACTIVE = "active"
SUCCEEDED = "succeeded"
FAILED = "failed"
CANCELED = "canceled"
LEAN_LOCATION = "orchestration.reverse_etl_definitions"
HEARTBEAT_MAX_AGE_SECONDS = 2.0


def warm_state_dir() -> Path:
    return Path(os.environ.get("DAGSTER_HOME", ".")) / "dagster_storage" / "warm_worker"


def _lock_is_held() -> bool:
    try:
        with (warm_state_dir() / "worker.lock").open("r") as lock_file:
            try:
                fcntl.flock(lock_file, fcntl.LOCK_SH | fcntl.LOCK_NB)
            except BlockingIOError:
                return True
            fcntl.flock(lock_file, fcntl.LOCK_UN)
            return False
    except OSError:
        return False


def worker_is_ready(now: float | None = None) -> bool:
    """A fresh heartbeat is insufficient without the live singleton lock."""
    if not _lock_is_held():
        return False
    try:
        state = json.loads((warm_state_dir() / "state.json").read_text())
        heartbeat = float(state["heartbeat_at"])
        age = (time.time() if now is None else now) - heartbeat
        return state.get("ready") is True and bool(state.get("epoch")) and -1.0 <= age <= HEARTBEAT_MAX_AGE_SECONDS
    except (OSError, ValueError, TypeError, KeyError, json.JSONDecodeError):
        return False


class ReverseEtlWarmRunLauncher(DefaultRunLauncher):
    """Use the warm queue only after durable acceptance; delegate everything else."""

    def launch_run(self, context: LaunchRunContext) -> None:
        run = context.dagster_run
        eligible = (
            os.environ.get("DAGSTER_CODE_LOCATION") == LEAN_LOCATION
            and os.environ.get("REVERSE_ETL_WARM_ENABLED") == "1"
            and run.tags.get(INTERACTIVE_TAG) == "true"
        )
        if not eligible or not worker_is_ready():
            super().launch_run(context)
            return

        # A repeated launcher invocation must not regress a worker's claim.
        current = self._instance.get_run_by_id(run.run_id)
        if current and current.tags.get(WARM_PROTOCOL_TAG) == WARM_PROTOCOL:
            self._run_ids.add(run.run_id)
            return

        self._instance.add_run_tags(
            run.run_id,
            {WARM_PROTOCOL_TAG: WARM_PROTOCOL, WARM_STATE_TAG: ACCEPTED},
        )
        # Acceptance is the point of no return. Never fall back after it, even
        # if confirming the write fails: a second launch could duplicate effects.
        accepted = self._instance.get_run_by_id(run.run_id)
        if not accepted or (
            accepted.tags.get(WARM_PROTOCOL_TAG) != WARM_PROTOCOL
            or accepted.tags.get(WARM_STATE_TAG) != ACCEPTED
        ):
            raise RuntimeError(f"Warm worker acceptance could not be confirmed for run {run.run_id}")
        self._run_ids.add(run.run_id)

    def terminate(self, run_id: str) -> bool:
        if not self.has_instance:
            return False
        run = self._instance.get_run_by_id(run_id)
        if not run or run.is_finished:
            return False
        if run.tags.get(WARM_PROTOCOL_TAG) != WARM_PROTOCOL:
            return super().terminate(run_id)
        # The worker notices this durable status whether the run is queued or
        # active. It owns the terminal event and any main-thread interruption.
        self._instance.report_run_canceling(run)
        return True
