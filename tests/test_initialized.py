"""The setup/rebuild readiness gate: the snapshot must be visible everywhere,
not merely produced to Kafka. All clocks and connections are faked.

Run from the repo root:  .venv/bin/python -m pytest
"""

from threading import Barrier
from unittest import mock

import dagster as dg
import psycopg2
import pytest

from orchestration.assets import reverse_etl_initialized as initialized_module
from orchestration.assets.reverse_etl_initialized import build_initialized_asset
from tests.fakes import FakeKafka, bind_connections, error_text, make_config


@pytest.fixture(autouse=True)
def no_waiting(monkeypatch):
    monkeypatch.setattr(initialized_module.time, "sleep", lambda seconds: None)


def run_gate(cfg, resources, monkeypatch, lag=0, counts=None, routine_load=None):
    bind_connections(
        monkeypatch, resources(lag=lag, starrocks_routine_load=routine_load)
    )
    counts = (
        counts
        if counts is not None
        else {
            cfg.postgres_table: 2,
            cfg.risingwave_table: 2,
            cfg.starrocks_table: 2,
        }
    )
    monkeypatch.setattr(
        initialized_module,
        "_count",
        lambda _connection, table, quote='"': counts[table],
    )
    if "starrocks" in cfg.targets:
        starrocks = mock.MagicMock()
        cursor = (
            starrocks.connect.return_value.cursor.return_value.__enter__.return_value
        )
        cursor.fetchone.return_value = (counts[cfg.starrocks_table],)
        monkeypatch.setattr(
            initialized_module.connections, "starrocks", lambda: starrocks
        )

    @dg.asset(name=cfg.sync_asset)
    def snapshot() -> int:
        return 2

    return dg.materialize(
        [snapshot, build_initialized_asset(cfg)], raise_on_error=False
    )


def test_correct_counts_and_zero_jdbc_lag_succeed(resources, monkeypatch):
    cfg = make_config(targets=["postgres", "risingwave"])
    result = run_gate(cfg, resources, monkeypatch)
    assert result.success
    event = next(
        event
        for event in result.all_events
        if event.is_step_materialization
        and event.asset_key == dg.AssetKey(cfg.sync_name + "_initialized")
    )
    assert (
        event.step_materialization_data.materialization.metadata["expected_rows"].value
        == 2
    )


@pytest.mark.parametrize("target", ["risingwave", "postgres"])
def test_a_transient_missing_target_table_is_retried(target, resources, monkeypatch):
    cfg = make_config(targets=[target])
    bind_connections(monkeypatch, resources())
    attempts = iter([psycopg2.errors.UndefinedTable(), 2])

    def eventually_visible(connection, table, quote='"'):
        result = next(attempts)
        if isinstance(result, Exception):
            raise result
        return result

    monkeypatch.setattr(initialized_module, "_count", eventually_visible)

    @dg.asset(name=cfg.sync_asset)
    def snapshot() -> int:
        return 2

    result = dg.materialize(
        [snapshot, build_initialized_asset(cfg)], raise_on_error=False
    )
    assert result.success


def test_readiness_reuses_and_closes_kafka_clients(resources, monkeypatch):
    class CountingKafka(FakeKafka):
        def __init__(self):
            super().__init__([])
            self.consumer_calls = 0
            self.admin_calls = 0
            self.close_calls = 0

        def consumer(self, group_id, extra=None):
            self.consumer_calls += 1
            consumer = super().consumer(group_id, extra)
            close = consumer.close

            def counted_close():
                self.close_calls += 1
                close()

            consumer.close = counted_close
            return consumer

        def output_admin_client(self):
            self.admin_calls += 1
            return super().output_admin_client()

    cfg = make_config(targets=["postgres"])
    kafka = CountingKafka()
    bind_connections(monkeypatch, resources())
    monkeypatch.setattr(initialized_module.connections, "kafka", lambda: kafka)
    counts = iter([0, 2])
    monkeypatch.setattr(
        initialized_module,
        "_count",
        lambda connection, table, quote='"': next(counts),
    )
    sleeps = []
    monkeypatch.setattr(initialized_module.time, "sleep", sleeps.append)

    @dg.asset(name=cfg.sync_asset)
    def snapshot() -> int:
        return 2

    result = dg.materialize(
        [snapshot, build_initialized_asset(cfg)], raise_on_error=False
    )
    assert result.success
    assert (kafka.consumer_calls, kafka.admin_calls, kafka.close_calls) == (1, 1, 1)
    assert sleeps == [0.25]


def test_readiness_checks_run_concurrently(resources, monkeypatch):
    cfg = make_config(targets=["postgres", "risingwave"])
    bind_connections(monkeypatch, resources())
    barrier = Barrier(2)

    def no_lag(consumer, admin, config):
        return 0

    def two_rows(connection, table, quote='"'):
        barrier.wait(timeout=2)
        return 2

    monkeypatch.setattr(initialized_module, "_consumer_lag_with_clients", no_lag)
    monkeypatch.setattr(initialized_module, "_count", two_rows)

    @dg.asset(name=cfg.sync_asset)
    def snapshot() -> int:
        return 2

    result = dg.materialize(
        [snapshot, build_initialized_asset(cfg)], raise_on_error=False
    )
    assert result.success


def test_a_wrong_target_count_times_out_instead_of_starting_empty(
    resources, monkeypatch
):
    cfg = make_config(targets=["postgres"])
    clock = iter(range(0, 400, 40))
    monkeypatch.setattr(initialized_module.time, "monotonic", lambda: next(clock))
    result = run_gate(
        cfg,
        resources,
        monkeypatch,
        counts={cfg.postgres_table: 0},
    )
    assert not result.success
    assert "target rows" in error_text(result)
    assert "expected 2" in error_text(result)


def test_jdbc_lag_blocks_success_even_when_the_row_count_is_right(
    resources, monkeypatch
):
    cfg = make_config(targets=["postgres"])
    clock = iter(range(0, 400, 40))
    monkeypatch.setattr(initialized_module.time, "monotonic", lambda: next(clock))
    result = run_gate(cfg, resources, monkeypatch, lag=1)
    assert not result.success
    assert "JDBC lag=1" in error_text(result)


def caught_up_load() -> dict:
    # Live SR 4.2.0 shape: empty partitions are OFFSET_ZERO; partition 1 has
    # consumed offset 1 and the broker's next write offset is 2 (two rows).
    return {
        "State": "RUNNING",
        "Progress": '{"0": "OFFSET_ZERO", "1": "1"}',
        "LatestSourcePosition": '{"0": "0", "1": "2"}',
    }


def test_starrocks_must_be_caught_up_as_well_as_row_complete(resources, monkeypatch):
    cfg = make_config(
        targets=["starrocks"],
        starrocks_table="reverse_etl_unittest_target",
        encoding="avro",
        schema_registry_url="http://registry.invalid",
    )
    catching_up = {
        **caught_up_load(),
        "Progress": '{"0": "0"}',
    }
    clock = iter(range(0, 400, 40))
    monkeypatch.setattr(initialized_module.time, "monotonic", lambda: next(clock))
    monkeypatch.setattr(
        initialized_module,
        "_routine_load_state",
        lambda cursor, sr_cfg: catching_up,
    )
    result = run_gate(
        cfg,
        resources,
        monkeypatch,
        routine_load=catching_up,
    )
    assert not result.success
    assert "Routine Load" in error_text(result)


def test_a_running_starrocks_load_at_the_latest_offset_succeeds(resources, monkeypatch):
    cfg = make_config(
        targets=["starrocks"],
        starrocks_table="reverse_etl_unittest_target",
        encoding="avro",
        schema_registry_url="http://registry.invalid",
    )
    monkeypatch.setattr(
        initialized_module,
        "_routine_load_state",
        lambda cursor, sr_cfg: caught_up_load(),
    )
    result = run_gate(
        cfg,
        resources,
        monkeypatch,
        routine_load=caught_up_load(),
    )
    assert result.success


def test_starrocks_readiness_reuses_and_closes_its_connection(resources, monkeypatch):
    cfg = make_config(
        targets=["starrocks"],
        starrocks_table="reverse_etl_unittest_target",
        encoding="avro",
        schema_registry_url="http://registry.invalid",
    )
    bind_connections(monkeypatch, resources())
    starrocks = mock.MagicMock()
    cursor = starrocks.connect.return_value.cursor.return_value.__enter__.return_value
    cursor.fetchone.side_effect = [(0,), (2,)]
    catching_up = {**caught_up_load(), "Progress": '{"0": "0"}'}
    states = iter([catching_up, caught_up_load()])
    monkeypatch.setattr(initialized_module.connections, "starrocks", lambda: starrocks)
    monkeypatch.setattr(
        initialized_module, "_routine_load_state", lambda cursor, sr_cfg: next(states)
    )

    @dg.asset(name=cfg.sync_asset)
    def snapshot() -> int:
        return 2

    result = dg.materialize(
        [snapshot, build_initialized_asset(cfg)], raise_on_error=False
    )
    assert result.success
    assert starrocks.connect.call_count == 1
    assert starrocks.connect.return_value.close.call_count == 1


@pytest.mark.parametrize(
    "job",
    [
        {},
        {"State": "PAUSED", "Progress": "{}", "LatestSourcePosition": "{}"},
        {
            "State": "RUNNING",
            "Progress": "not-json",
            "LatestSourcePosition": "{}",
        },
    ],
)
def test_routine_load_caught_up_rejects_absent_paused_and_invalid_jobs(job):
    assert not initialized_module._routine_load_caught_up(job, 2)
