"""The Debezium sink asset and its health check, run through Dagster with fake resources.

Run from the repo root:  .venv/bin/python -m pytest
"""

import types

import dagster as dg
import pytest
from confluent_kafka import TopicPartition

from orchestration.assets import reverse_etl_debezium_sink as sink_module
from orchestration.assets import reverse_etl_health as health_module
from orchestration.assets.reverse_etl_config import postgres_target_config
from tests.fakes import bind_connections, error_text, make_config


@pytest.fixture(autouse=True)
def kafka_env(monkeypatch):
    """The connector config needs the Kafka bootstrap; do not depend on a .env another test happened to load."""
    monkeypatch.setenv("KAFKA_OUTPUT_BOOTSTRAP", "kafka.invalid:9093")


def run_sink(cfg, monkeypatch, resources, **options):
    """The builder takes the slim postgres config (release design step 4): the test composes it
    through the demo bridge, the same path the demo's builder uses."""
    bind_connections(monkeypatch, resources(**options))
    return dg.materialize(
        [sink_module.build_debezium_sink_asset(postgres_target_config(cfg.targets_config()))],
        raise_on_error=False,
    )


def test_the_connector_config_is_put_and_awaited_until_running(calls, monkeypatch, resources):
    cfg = make_config()
    assert run_sink(cfg, monkeypatch, resources).success
    url = f"{sink_module.CONNECT_URL}/connectors/{cfg.connector_name}"
    assert calls.count(("http", f"PUT {url}/config")) == 1
    assert ("http", f"GET {url}/status") in calls


def test_running_status_is_rechecked_after_one_second(monkeypatch):
    cfg = postgres_target_config(make_config().targets_config())

    class Http:
        def __init__(self):
            self.calls = 0

        def get(self, url, timeout):
            self.calls += 1
            state = "STARTING" if self.calls == 1 else "RUNNING"
            return types.SimpleNamespace(
                ok=True,
                json=lambda: {
                    "connector": {"state": state},
                    "tasks": [{"state": state}],
                },
            )

    sleeps = []
    monkeypatch.setattr(sink_module.time, "sleep", sleeps.append)
    context = types.SimpleNamespace(log=types.SimpleNamespace(info=lambda message: None))
    status = sink_module._wait_for_running(Http(), context, cfg)
    assert status["connector"]["state"] == "RUNNING"
    assert sleeps == [1]


def test_a_failed_connector_fails_the_asset_with_its_trace(monkeypatch, resources):
    result = run_sink(make_config(), monkeypatch, resources, connector_state="FAILED")
    assert not result.success
    assert "FAILED" in error_text(result)


@pytest.fixture
def run_check(defs_with_fakes):
    def run(**options):
        cfg = make_config()
        job = defs_with_fakes(cfg, **options).resolve_job_def(f"{cfg.sync_name}_sink_health_job")
        return job.execute_in_process(raise_on_error=False).get_asset_check_evaluations()[0]

    return run


def test_a_running_connector_with_no_lag_passes(run_check):
    assert run_check().passed


def test_a_failed_connector_fails_the_check(run_check):
    evaluation = run_check(connector_state="FAILED")
    assert not evaluation.passed
    assert "FAILED" in evaluation.description


def test_a_large_lag_warns(run_check):
    evaluation = run_check(lag=50_000)
    assert not evaluation.passed
    assert "lag" in evaluation.description


def test_consumer_lag_batches_watermarks_and_handles_missing_commits():
    cfg = postgres_target_config(make_config().targets_config())
    committed = [
        TopicPartition(cfg.kafka_topic, 0, 2),
        TopicPartition(cfg.kafka_topic, 1, -1001),
    ]

    class Consumer:
        closed = False

        def list_topics(self, topic, timeout):
            metadata = types.SimpleNamespace(partitions={0: None, 1: None})
            return types.SimpleNamespace(topics={topic: metadata})

        def committed(self, partitions, timeout):
            return committed

        def get_watermark_offsets(self, tp, timeout):
            raise AssertionError("per-partition watermark lookup was used")

        def close(self):
            self.closed = True

    class OffsetAdmin:
        def __init__(self):
            self.requests = []

        def list_offsets(self, requests, request_timeout):
            self.requests.append(requests)
            offsets = {0: 10, 1: 7} if len(self.requests) == 1 else {1: 3}
            return {
                tp: types.SimpleNamespace(
                    result=lambda timeout, offset=offsets[tp.partition]: types.SimpleNamespace(offset=offset)
                )
                for tp in requests
            }

    consumer, admin = Consumer(), OffsetAdmin()
    kafka = types.SimpleNamespace(
        consumer=lambda group_id: consumer,
        output_admin_client=lambda: admin,
    )
    assert health_module._consumer_lag(kafka, cfg) == 12
    assert len(admin.requests) == 2
    assert {tp.partition for tp in admin.requests[0]} == {0, 1}
    assert {tp.partition for tp in admin.requests[1]} == {1}
    assert consumer.closed


def test_consumer_lag_skips_earliest_offsets_when_every_partition_is_committed():
    cfg = postgres_target_config(make_config().targets_config())
    committed = [TopicPartition(cfg.kafka_topic, 0, 2)]
    consumer = types.SimpleNamespace(
        list_topics=lambda topic, timeout: types.SimpleNamespace(
            topics={topic: types.SimpleNamespace(partitions={0: None})}
        ),
        committed=lambda partitions, timeout: committed,
        close=lambda: None,
    )

    class OffsetAdmin:
        calls = 0

        def list_offsets(self, requests, request_timeout):
            self.calls += 1
            return {
                tp: types.SimpleNamespace(
                    result=lambda timeout: types.SimpleNamespace(offset=2)
                )
                for tp in requests
            }

    admin = OffsetAdmin()
    kafka = types.SimpleNamespace(
        consumer=lambda group_id: consumer,
        output_admin_client=lambda: admin,
    )
    assert health_module._consumer_lag(kafka, cfg) == 0
    assert admin.calls == 1
