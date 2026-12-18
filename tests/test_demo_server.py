"""The demo server's Jobotron launch path (scripts/reverse_etl_demo_server.py):
the shapes of the GraphQL params it builds for the demo UI's buttons.

Found live (2026-11-11): the publish run config was keyed by the BARE asset
name, but the library asset's op name folds the prefix in with a double
underscore (jobotron__unverified_customers) — Dagster accepted the
run anyway and silently ignored the per-run dry_run switch, so a "real"
publish ran as a dry run.

Run from the repo root:  .venv/bin/python -m pytest
"""

import copy
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from scripts import reverse_etl_demo_server as server


@pytest.fixture
def launched(monkeypatch):
    """Capture the params launch_jobotron hands to _launch_run."""
    calls: dict = {}
    monkeypatch.setattr(
        server,
        "gql",
        lambda *a, **k: {
            "repositoriesOrError": {"nodes": [{"name": "__repository__", "location": {"name": "orchestration.definitions"}}]}
        },
    )

    def record(params, _retried=False):
        calls["params"] = params
        return {"runId": "run-1"}

    monkeypatch.setattr(server, "_launch_run", record)
    return calls


@pytest.fixture
def topic_factory(monkeypatch):
    """Fake the publish preflight's Kafka admin; parameterize topic presence."""

    def factory(*topics: str):
        monkeypatch.setattr(server, "_kafka_inspect_conf", lambda: {"bootstrap.servers": "x:9092"})

        class FakeAdmin:
            def __init__(self, conf):
                pass

            def list_topics(self, timeout=None):
                return SimpleNamespace(topics=set(topics))

        monkeypatch.setattr("confluent_kafka.admin.AdminClient", FakeAdmin)

    return factory


@pytest.fixture
def topic_exists(topic_factory):
    return topic_factory(*[f"jobotron_unverified_customers_{m}" for m in server.MARKETS])


class TestLaunchJobotron:
    def test_publish_targets_the_fan_out_asset_with_the_market_partition(self, launched, topic_exists):
        # One fan-out instance for all three markets; a market maps to its exact
        # comCode partition via the dagster/partition run tag (what
        # context.partition_key reads).
        server.launch_jobotron("publish", "cy", False)
        selector = launched["params"]["selector"]
        assert selector["assetSelection"] == [{"path": ["jobotron", "unverified_customers"]}]
        assert launched["params"]["executionMetadata"] == {"tags": [{"key": "dagster/partition", "value": "CYSTX"}]}
        # The prefix folds into the op name with a DOUBLE underscore; keyed by
        # the bare name, Dagster silently drops the config.
        assert launched["params"]["runConfigData"]["ops"] == {"jobotron__unverified_customers": {"config": {"dry_run": False}}}

    def test_each_market_selects_its_own_partition(self, launched, topic_exists):
        server.launch_jobotron("publish", "gr", True)
        assert launched["params"]["executionMetadata"] == {"tags": [{"key": "dagster/partition", "value": "GRSTX"}]}
        server.launch_jobotron("publish", "ro", True)
        assert launched["params"]["executionMetadata"] == {"tags": [{"key": "dagster/partition", "value": "ROBTN"}]}

    def test_publish_with_an_omitted_mode_is_a_dry_run(self, launched, topic_exists):
        # bool(None) was False: a bare publish published FOR REAL while the
        # docstring promises the YAML default (true). Omission now means dry.
        server.launch_jobotron("publish", "cy", None)
        assert launched["params"]["runConfigData"]["ops"] == {"jobotron__unverified_customers": {"config": {"dry_run": True}}}

    def test_real_publish_preflights_the_topic(self, launched, topic_factory):
        # The library's producer would retry UNKNOWN_TOPIC_OR_PART for 120s;
        # the server fails fast instead, before any launch.
        topic_factory()  # no topics exist
        with pytest.raises(ValueError, match="run setup first"):
            server.launch_jobotron("publish", "cy", False)
        assert "params" not in launched

    def test_publish_honours_dry_run_true(self, launched):
        server.launch_jobotron("publish", "cy", True)
        assert launched["params"]["runConfigData"]["ops"] == {"jobotron__unverified_customers": {"config": {"dry_run": True}}}

    def test_setup_config_keyed_by_its_own_asset_name(self, launched):
        # The local plumbing assets have no prefix: the op key is the name itself.
        server.launch_jobotron("setup", "cy", False)
        assert launched["params"]["runConfigData"]["ops"] == {"jobotron_unverified_customers_cy_setup": {"config": {"dry_run": False}}}

    def test_consume_sends_no_config(self, launched):
        server.launch_jobotron("consume", "cy", None)
        assert "runConfigData" not in launched["params"]

    def test_reset_runs_the_instance_job(self, launched):
        server.launch_jobotron("reset", "cy", None)
        params = launched["params"]
        assert params["selector"]["jobName"] == "jobotron_unverified_customers_cy_reset_job"
        assert "runConfigData" not in params


def test_launch_run_marks_interactive_without_mutating_or_dropping_tags(monkeypatch):
    calls = []

    def launch_success(*args):
        calls.append(args[1]["p"])
        return {"launchRun": {"__typename": "LaunchRunSuccess", "run": {"runId": "run-1"}}}

    monkeypatch.setattr(server, "gql", launch_success)
    original = {
        "selector": {"jobName": "job"},
        "executionMetadata": {"tags": [{"key": "dagster/partition", "value": "CYSTX"}]},
    }
    snapshot = copy.deepcopy(original)
    server._launch_run(original)
    server._launch_run(original)
    assert original == snapshot
    for params in calls:
        tags = params["executionMetadata"]["tags"]
        assert {"key": "dagster/partition", "value": "CYSTX"} in tags
        assert sum(tag["key"] == "reverse_etl/interactive" and tag["value"] == "true" for tag in tags) == 1


def test_launch_retry_does_not_duplicate_the_interactive_tag(monkeypatch):
    calls = []

    def unreachable_then_success(*args):
        calls.append(args[1]["p"])
        if len(calls) == 1:
            return {"launchRun": {"__typename": "InvalidSubsetError", "message": "unreachable"}}
        return {"launchRun": {"__typename": "LaunchRunSuccess", "run": {"runId": "run-1"}}}

    monkeypatch.setattr(server, "gql", unreachable_then_success)
    monkeypatch.setattr(server, "_dagster_unreachable", lambda message: True)
    monkeypatch.setattr(server, "_restart_dagster", lambda: None)
    server._launch_run({"selector": {"jobName": "job"}})
    assert len(calls) == 2
    for params in calls:
        assert sum(tag["key"] == "reverse_etl/interactive" for tag in params["executionMetadata"]["tags"]) == 1


RUN_ID = "00000000-0000-0000-0000-000000000001"


def message_event(message, timestamp="1760000000123"):
    return {"message": message, "stepKey": "reverse_etl_delta_to_kafka", "timestamp": timestamp}


def test_animation_event_parses_exact_batch_versions_and_counts():
    event = server._animation_event(RUN_ID, message_event(
        "Chunk 2/6: table versions 2-4 of 9, 200 rows, 100 events (total 150)"
    ))
    assert event == {
        "id": f"{RUN_ID}:batch:2",
        "type": "batch",
        "batch": 2,
        "batch_count": 6,
        "version_from": 2,
        "version_to": 4,
        "version_target": 9,
        "rows": 200,
        "events": 100,
        "total_events": 150,
        "recorded_at": 1760000000.123,
        "step_key": "reverse_etl_delta_to_kafka",
    }
    single = server._animation_event(RUN_ID, message_event(
        "Chunk 1/1: table version 3 of 3, 1 row, 1 event (total 1)"
    ))
    assert single["version_from"] == single["version_to"] == 3
    assert server._animation_event(RUN_ID, message_event("arbitrary payload")) is None


def test_animation_event_recognizes_the_watermark_read_boundary():
    event = server._animation_event(RUN_ID, message_event(
        "Watermark read confirmed: startup state lookup completed"
    ))
    assert event["type"] == "watermark_read"
    assert event["id"] == f"{RUN_ID}:watermark-read"


def test_animation_event_recognizes_the_source_read_boundary():
    event = server._animation_event(RUN_ID, message_event(
        "Reading table versions 260-262 of 262 (reverse_etl_delta_source)"
    ))
    assert event["type"] == "source_read"
    assert event["version_from"] == 260
    assert event["version_to"] == 262
    snapshot = server._animation_event(RUN_ID, message_event(
        "First run for reverse_etl_delta -- reading reverse_etl_delta_source's current snapshot (4) as inserts; the watermark baselines at that version"
    ))
    assert snapshot["type"] == "source_read"
    assert snapshot["version_from"] == snapshot["version_to"] == 4
    forced = server._animation_event(RUN_ID, message_event(
        "Forced fresh-start snapshot for reverse_etl_delta -- reading reverse_etl_delta_source at version 7 as inserts; no historical CDF is replayed"
    ))
    assert forced["type"] == "source_read"
    assert forced["version_from"] == forced["version_to"] == forced["version_target"] == 7


def test_animation_event_recognizes_seed_completion():
    event = server._animation_event(RUN_ID, message_event(
        "Ran 1 seed statement(s) against de_dev.risingwave_poc.reverse_etl_delta_source"
    ))
    assert event == {
        "id": f"{RUN_ID}:source-seeded",
        "type": "source_seeded",
        "statements": 1,
        "recorded_at": 1760000000.123,
        "step_key": "reverse_etl_delta_to_kafka",
    }


def test_animation_event_separates_delivery_and_initialization():
    delivery = server._animation_event(RUN_ID, message_event(
        "Kafka delivery confirmed: final producer flush completed"
    ))
    assert delivery["type"] == "kafka_delivery"
    initialized = server._animation_event(RUN_ID, message_event(
        "Initialization verified: {'postgres': 2, 'risingwave': 2}, JDBC lag 0"
    ))
    assert initialized["target_rows"] == {"postgres": 2, "risingwave": 2}
    assert initialized["jdbc_lag"] == 0


def test_animation_feed_paginates_and_adoption_skips_historical_events(monkeypatch):
    calls = []

    def pages(query, variables):
        cursor = variables["c"]
        calls.append(cursor)
        if cursor is None:
            connection = {
                "cursor": "page-1", "hasMore": True,
                "events": [message_event("Chunk 1/1: table version 2 of 2, 2 rows, 2 events (total 2)")],
            }
        elif cursor == "page-1":
            connection = {
                "cursor": "page-2", "hasMore": False,
                "events": [message_event("Kafka delivery confirmed: final producer flush completed")],
            }
        else:
            raise AssertionError(cursor)
        return {"runOrError": {"eventConnection": connection}}

    monkeypatch.setattr(server, "gql", pages)
    feed = server._animation_feed(RUN_ID)
    assert [event["type"] for event in feed["telemetry"]] == ["batch", "kafka_delivery"]
    assert feed["telemetry_cursor"] == "page-2"
    adopted = server._animation_feed(RUN_ID, adopt=True)
    assert adopted == {"telemetry": [], "telemetry_cursor": "page-2"}
    assert calls == [None, "page-1", None, "page-1"]


def test_run_status_drains_terminal_telemetry_and_returns_configured_targets(monkeypatch):
    info = {
        "status": "SUCCESS", "startTime": 10.0, "endTime": 12.0,
        "assetMaterializations": [],
    }
    monkeypatch.setattr(server, "gql", lambda *args: {"runOrError": info})
    monkeypatch.setattr(server, "_ACTIVE_RUNS", {
        RUN_ID: {"sync": "delta", "targets": ["risingwave", "postgres", "starrocks"]}
    })
    monkeypatch.setattr(server, "_COSTED_RUNS", {RUN_ID})
    seen = []

    def feed(run_id, cursor, adopt):
        seen.append((run_id, cursor, adopt))
        return {"telemetry": [{"id": "late", "type": "kafka_delivery"}], "telemetry_cursor": "last"}

    monkeypatch.setattr(server, "_animation_feed", feed)
    result = server.run_status(RUN_ID, telemetry_cursor="cursor", telemetry=True)
    assert seen == [(RUN_ID, "cursor", False)]
    assert result["telemetry"][0]["id"] == "late"
    assert result["telemetry_cursor"] == "last"
    assert result["targets"] == ["risingwave", "postgres", "starrocks"]


def test_run_status_counts_source_at_seed_boundary_before_source_read(monkeypatch):
    info = {
        "status": "RUNNING", "startTime": 10.0, "endTime": None,
        "assetMaterializations": [],
    }
    monkeypatch.setattr(server, "gql", lambda *args: {"runOrError": info})
    monkeypatch.setattr(server, "_ACTIVE_RUNS", {RUN_ID: {"sync": "delta"}})
    monkeypatch.setattr(server, "_animation_feed", lambda *args: {
        "telemetry": [
            {"id": "seeded", "type": "source_seeded"},
            {"id": "read", "type": "source_read"},
        ],
        "telemetry_cursor": "last",
    })
    monkeypatch.setattr(server, "_demo_sync_config", lambda sync: "source-config")
    calls = []
    monkeypatch.setattr(server, "_source_row_count", lambda cfg: calls.append(cfg) or 2)
    result = server.run_status(RUN_ID, telemetry=True)
    assert [event["type"] for event in result["telemetry"]] == ["source_seeded", "source_read"]
    assert result["telemetry"][0]["source_rows"] == 2
    assert "source_rows" not in result["telemetry"][1]
    assert calls == ["source-config"]


@pytest.mark.parametrize(
    "status,change,expected",
    [
        ("SUCCESS", {"sql": ["INSERT INTO source VALUES (1)"]}, 11),
        ("SUCCESS", {"skipped": "no-op"}, None),
        ("FAILURE", {"sql": ["INSERT INTO source VALUES (1)"]}, None),
    ],
)
def test_run_status_counts_the_source_after_a_successful_change(monkeypatch, status, change, expected):
    info = {
        "status": status, "startTime": 10.0, "endTime": 12.0,
        "assetMaterializations": [{"metadataEntries": [{
            "label": "databricks_change_sql", "jsonString": json.dumps(change),
        }]}],
    }
    calls = []
    monkeypatch.setattr(server, "gql", lambda *args: {"runOrError": info})
    monkeypatch.setattr(server, "_ACTIVE_RUNS", {RUN_ID: {"sync": "delta"}})
    monkeypatch.setattr(server, "_COSTED_RUNS", {RUN_ID})
    monkeypatch.setattr(server, "_demo_sync_config", lambda sync: "source-config")
    monkeypatch.setattr(server, "_source_row_count", lambda cfg: calls.append(cfg) or 11)
    result = server.run_status(RUN_ID)
    assert result.get("source_rows") == expected
    assert calls == (["source-config"] if expected is not None else [])


def test_target_selection_comes_from_the_real_yaml():
    assert server._configured_targets("delta") == ["risingwave", "postgres", "starrocks"]
    assert server._configured_targets("company") == ["risingwave", "postgres", "starrocks"]
    assert server._configured_targets("avro") == ["risingwave", "postgres"]


def test_starrocks_mv_demo_wording_does_not_deny_company_target():
    result = server.check_starrocks("company")
    assert "MV rewrite demo" in result["error"]
    assert "no StarRocks target" not in result["error"]


@pytest.mark.parametrize("sync", server.SYNCS)
def test_yaml_info_returns_the_exact_selected_file(sync):
    root = Path(server.__file__).resolve().parent.parent
    relative = f"orchestration/defs/reverse_etl_{sync}/defs.yaml"
    assert server.yaml_info(sync) == {
        "sync": sync,
        "path": relative,
        "yaml": (root / relative).read_text(),
    }


@pytest.mark.parametrize(
    "sync",
    ["unknown", "../delta", "delta/../company", "delta%2F..%2Fcompany", "company_drt", "jobotron", "avro.yaml"],
)
def test_yaml_info_rejects_names_outside_the_allowlist_before_reading(monkeypatch, sync):
    def unexpected_read(*args, **kwargs):
        raise AssertionError("an unapproved YAML path was read")

    monkeypatch.setattr(Path, "read_text", unexpected_read)
    with pytest.raises(ValueError, match="unknown sync"):
        server.yaml_info(sync)


def test_yaml_info_propagates_read_failures(monkeypatch):
    def unreadable(*args, **kwargs):
        raise OSError("configuration unreadable")

    monkeypatch.setattr(Path, "read_text", unreadable)
    with pytest.raises(OSError, match="configuration unreadable"):
        server.yaml_info("avro")


def test_yaml_info_preserves_raw_blocks_without_run_or_config_side_effects(monkeypatch):
    raw = "# literal <topic>-key & markup\nattributes:\n  seed_sql: |\n    INSERT INTO demo\n    VALUES (1);\n"
    monkeypatch.setattr(Path, "read_text", lambda *args, **kwargs: raw)
    history = [{"runId": "existing", "status": "SUCCESS"}]
    active = {"existing": {"sync": "delta"}}
    cost = {"runs": 1, "dbu": 0.25}
    monkeypatch.setattr(server, "OPS_LOG", history)
    monkeypatch.setattr(server, "_ACTIVE_RUNS", active)
    monkeypatch.setattr(server, "SESSION_COST", cost)

    def unexpected_side_effect(*args, **kwargs):
        raise AssertionError("YAML viewing touched run or component state")

    monkeypatch.setattr(server, "_demo_sync_config", unexpected_side_effect)
    monkeypatch.setattr(server, "gql", unexpected_side_effect)
    before = copy.deepcopy((history, active, cost))
    assert server.yaml_info("avro")["yaml"] == raw
    assert (history, active, cost) == before


def test_row_counts_return_each_table_independently(monkeypatch):
    from tests.fakes import make_config

    cfg = make_config(
        targets=["postgres", "risingwave", "starrocks"],
        starrocks_table="reverse_etl_unittest_target",
        encoding="avro",
        schema_registry_url="http://registry.invalid",
    )
    monkeypatch.setattr(server, "_demo_sync_config", lambda sync: cfg)
    monkeypatch.setattr(server, "_source_row_count", lambda cfg: 10)

    def target_count(cfg, target):
        if target == "risingwave":
            raise RuntimeError("target unavailable")
        return {"postgres": 9, "starrocks": 10}[target]

    monkeypatch.setattr(server, "_target_row_count", target_count)
    result = server.row_counts("delta")
    assert result["source"] == {"rows": 10}
    assert result["targets"] == {
        "postgres": {"rows": 9},
        "risingwave": {"error": "RuntimeError"},
        "starrocks": {"rows": 10},
    }


def test_row_counts_omit_unconfigured_targets(monkeypatch):
    from tests.fakes import make_config

    monkeypatch.setattr(server, "_demo_sync_config", lambda sync: make_config(targets=["postgres"]))
    monkeypatch.setattr(server, "_source_row_count", lambda cfg: 3)
    monkeypatch.setattr(server, "_target_row_count", lambda cfg, target: 2)
    result = server.row_counts("avro")
    assert result["source"] == {"rows": 3}
    assert result["targets"] == {"postgres": {"rows": 2}}


def test_demo_config_restores_the_script_entrypoints_repo_import_path(monkeypatch):
    root = Path(server.__file__).resolve().parent.parent
    monkeypatch.setattr(sys, "path", [p for p in sys.path if p not in ("", str(root))])
    cfg = server._demo_sync_config("delta")
    assert str(root) in sys.path
    assert cfg.kafka_topic == "reverse_etl_delta_topic"


def test_host_delivery_check_rewrites_the_container_connect_url(monkeypatch):
    seen = []
    monkeypatch.setattr(server, "CONNECT_URL", "http://localhost:8083")
    monkeypatch.setattr(server.requests, "get", lambda url, timeout: seen.append((url, timeout)) or {"ok": True})
    result = server._connect_get("http://kafka-connect:8083/connectors/delta/status", 5)
    assert result == {"ok": True}
    assert seen == [("http://localhost:8083/connectors/delta/status", 5)]


class FakeConsumer:
    def __init__(self):
        self.closed = False

    def close(self):
        self.closed = True


class FakeKafka:
    def __init__(self):
        self.fake_consumer = FakeConsumer()

    def consumer(self, group):
        return self.fake_consumer

    def output_admin_client(self):
        return object()


@pytest.mark.parametrize(
    "lag,target_count,expected",
    [(0, 10, "delivered"), (0, 9, "catching_up"), (4, 10, "catching_up")],
)
def test_postgres_delivery_requires_zero_lag_and_matching_row_count(
    monkeypatch, lag, target_count, expected
):
    from orchestration.assets import reverse_etl_connections as connections
    from orchestration.assets import reverse_etl_health as health
    from tests.fakes import make_config

    cfg = make_config(targets=["postgres"], postgres_table="reverse_etl_unittest_target")
    kafka = FakeKafka()
    connection = FakeCountConnection(target_count)
    databricks = SimpleNamespace(
        cached_token=lambda: "fake-token",
        run_sql=lambda token, statement: {"result": {"data_array": [["10"]]}},
    )
    monkeypatch.setattr(server, "_demo_sync_config", lambda sync: cfg)
    monkeypatch.setattr(health, "_connector_problems", lambda http, cfg: ([], {"connector": "RUNNING"}))
    monkeypatch.setattr(health, "_consumer_lag_with_clients", lambda consumer, admin, cfg: lag)
    monkeypatch.setattr(connections, "kafka", lambda: kafka)
    monkeypatch.setattr(connections, "databricks", lambda: databricks)
    monkeypatch.setattr(server.psycopg2, "connect", lambda **kwargs: connection)
    result = server.check_delivery("delta", "postgres")
    assert result["state"] == expected
    assert result["lag"] == lag
    assert kafka.fake_consumer.closed
    if lag == 0:
        assert result["verification"] == "row_count"
        assert result["source_rows"] == 10
        assert result["target_rows"] == target_count
        assert connection.count_cursor.statement == "SELECT COUNT(*) FROM reverse_etl_unittest_target"
        assert connection.closed
    else:
        assert result["verification"] == "consumer_lag"
        assert "source_rows" not in result


class FakeCountCursor:
    def __init__(self, count):
        self.count = count

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return None

    def execute(self, statement):
        self.statement = statement

    def fetchall(self):
        return [[str(self.count)]]


class FakeCountConnection:
    def __init__(self, count):
        self.count_cursor = FakeCountCursor(count)
        self.closed = False

    def cursor(self):
        return self.count_cursor

    def close(self):
        self.closed = True


@pytest.mark.parametrize("target_count,expected", [(10, "delivered"), (9, "catching_up")])
def test_risingwave_delivery_compares_source_and_target_counts(monkeypatch, target_count, expected):
    from orchestration.assets import reverse_etl_connections as connections
    from tests.fakes import make_config

    cfg = make_config(targets=["risingwave"], risingwave_table="reverse_etl_unittest_target")
    statements = []

    class FakeDatabricks:
        def cached_token(self):
            return "fake-token"

        def run_sql(self, token, statement):
            statements.append(statement)
            return {"result": {"data_array": [["10"]]}}

    connection = FakeCountConnection(target_count)
    monkeypatch.setattr(server, "_demo_sync_config", lambda sync: cfg)
    monkeypatch.setattr(connections, "databricks", FakeDatabricks)
    monkeypatch.setattr(server.psycopg2, "connect", lambda **kwargs: connection)
    result = server.check_delivery("delta", "risingwave")
    assert result["state"] == expected
    assert result["verification"] == "row_count"
    assert result["source_rows"] == 10
    assert result["target_rows"] == target_count
    assert statements == [f"SELECT COUNT(*) FROM {cfg.source_fqn}"]
    assert connection.count_cursor.statement == "SELECT COUNT(*) FROM reverse_etl_unittest_target"
    assert connection.closed


@pytest.mark.parametrize(
    "job_state,target_count,expected",
    [("RUNNING", 10, "delivered"), ("RUNNING", 9, "catching_up"), ("PAUSED", 10, "failed")],
)
def test_starrocks_delivery_requires_catch_up_and_matching_row_count(
    monkeypatch, job_state, target_count, expected
):
    import pymysql
    from orchestration.assets import reverse_etl_connections as connections
    from orchestration.assets import reverse_etl_starrocks_target as target
    from tests.fakes import make_config

    cfg = make_config(
        targets=["starrocks"], starrocks_table="reverse_etl_unittest_target",
        encoding="avro", schema_registry_url="http://registry.invalid",
    )
    connection = FakeCountConnection(target_count)
    databricks = SimpleNamespace(
        cached_token=lambda: "fake-token",
        run_sql=lambda token, statement: {"result": {"data_array": [["10"]]}},
    )
    monkeypatch.setattr(server, "_demo_sync_config", lambda sync: cfg)
    monkeypatch.setattr(connections, "databricks", lambda: databricks)
    monkeypatch.setattr(pymysql, "connect", lambda **kwargs: connection)
    monkeypatch.setattr(target, "_routine_load_state", lambda cursor, sr_cfg: {
        "State": job_state,
        "Progress": '{"0": "1"}',
        "LatestSourcePosition": '{"0": "2"}',
    })
    result = server.check_delivery("delta", "starrocks")
    assert result["state"] == expected
    assert result["progress"] == {"0": "1"}
    assert connection.closed
    if job_state == "RUNNING":
        assert result["verification"] == "row_count"
        assert result["source_rows"] == 10
        assert result["target_rows"] == target_count
        assert connection.count_cursor.statement == "SELECT COUNT(*) FROM reverse_etl_unittest_target"
    else:
        assert result["verification"] == "routine_load"
        assert "source_rows" not in result


class TestShareCheck:
    """The 'DuckDB reads the share' card: DuckDB SQL over one load_as_arrow
    call, the recipient profile as the only credential (found live
    2026-12-18; the funnel typewidening and pushdown boundaries are probed
    facts baked into the card text)."""

    def test_the_report_runs_duckdb_over_the_arrow_table(self, tmp_path):
        import pyarrow as pa

        table = pa.table({
            "Company_ID": pa.array([1, 2, 3], pa.int64()),
            "Company_Brand": pa.array(["BTN", "BTN", "EUR"]),
            "Company_CountryCode": pa.array(["GR", "DE", "GR"]),
        })
        report = server._share_duckdb_report(
            lambda uri: table,
            f"{tmp_path}/p.share#open_sharing_test.s.reverse_etl_company_source",
            f"{tmp_path}/p.share",
        )
        assert report["rows"] == 3
        assert report["table"] == "reverse_etl_company_source"
        assert report["profile"] == f"{tmp_path}/p.share"
        # discovery: the integer column keys, the first string column buckets
        assert report["makeup"]["columns"] == ["bucket", "rows"]
        assert report["makeup"]["rows"] == [["BTN", "2"], ["EUR", "1"]]
        assert report["stats"]["columns"] == ["rows", "distinct_ids", "distinct_buckets"]
        assert report["stats"]["rows"][0] == ["3", "3", "2"]
        assert report["seconds"] >= 0

    def test_the_trio_syncs_get_the_generic_shape_and_the_time_cut(self, tmp_path):
        import pyarrow as pa

        ts = pa.timestamp("us", tz="UTC")
        table = pa.table({
            "id": pa.array([1, 2, 3, 4], pa.int64()),
            "value": pa.array(["a", "a", "b", None]),
            "updated_at": pa.array([datetime(2026, 12, 18, 9, 0, i, tzinfo=timezone.utc) for i in range(4)], ts),
        })
        report = server._share_duckdb_report(
            lambda uri: table,
            f"{tmp_path}/p.share#open_sharing_test.s.reverse_etl_avro_source",
            f"{tmp_path}/p.share",
        )
        assert report["table"] == "reverse_etl_avro_source"
        # None buckets as '(none)'; '(none)' sorts before 'b' in ASCII.
        assert report["makeup"]["rows"] == [["a", "2"], ["(none)", "1"], ["b", "1"]]
        assert report["stats"]["columns"] == ["rows", "distinct_ids", "first_updated", "last_updated"]
        assert report["stats"]["rows"][0] == ["4", "4", "2026-12-18T09:00:00Z", "2026-12-18T09:00:03Z"]

    def test_the_delta_source_shape_discovers_its_own_columns(self, tmp_path):
        """The live break: the delta source's string column is `description`,
        not `value` — the discovered schema must follow the table, not a
        per-sync assumption."""
        import pyarrow as pa

        ts = pa.timestamp("us", tz="UTC")
        table = pa.table({
            "id": pa.array([1, 2], pa.int64()),
            "description": pa.array(["alpha", "beta"]),
            "updated_at": pa.array([datetime(2026, 12, 18, 9, 0, i, tzinfo=timezone.utc) for i in range(2)], ts),
        })
        report = server._share_duckdb_report(
            lambda uri: table,
            f"{tmp_path}/p.share#open_sharing_test.s.reverse_etl_delta_source",
            f"{tmp_path}/p.share",
        )
        assert report["makeup"]["rows"] == [["alpha", "1"], ["beta", "1"]]
        assert report["stats"]["rows"][0] == ["2", "2", "2026-12-18T09:00:00Z", "2026-12-18T09:00:01Z"]

    def test_check_share_targets_the_selected_syncs_source_and_carries_the_expiry(self, monkeypatch, tmp_path):
        import delta_sharing
        import pyarrow as pa

        profile = tmp_path / "p.share"
        profile.write_text(json.dumps({"expirationTime": "2099-01-17T00:00:00Z"}))
        monkeypatch.setenv("DATABRICKS_SHARING_PROFILE", str(profile))
        seen = {}

        def fake_load(uri):
            seen["uri"] = uri
            return pa.table({"id": pa.array([1], pa.int64()), "value": pa.array(["x"]), "updated_at": pa.array(["2026-12-18 09:00:00"])})

        monkeypatch.setattr(delta_sharing, "load_as_arrow", fake_load)
        result = server.check_share("orders")
        assert seen["uri"].endswith("#open_sharing_test.sr_poc_vented_test2.reverse_etl_orders_source")
        assert result["table"] == "reverse_etl_orders_source"
        assert result["expires_at"] == "2099-01-17"
        assert result["days_left"] > 0

    def test_the_token_expiry_is_best_effort(self, monkeypatch):
        monkeypatch.setenv("DATABRICKS_SHARING_PROFILE", "/nonexistent/p.share")
        assert server._share_token_expiry() == {}

    def test_a_missing_profile_hints_at_the_activation_link(self, monkeypatch):
        monkeypatch.setenv("DATABRICKS_SHARING_PROFILE", "/nonexistent/p.share")
        result = server.check_share("avro")
        assert "activation link" in result["error"]
        assert "/nonexistent/p.share" in result["error"]

    def test_a_rejected_credential_names_the_fix(self, monkeypatch, tmp_path):
        import delta_sharing

        profile = tmp_path / "p.share"
        profile.write_text("{}")
        monkeypatch.setenv("DATABRICKS_SHARING_PROFILE", str(profile))

        def reject(uri):
            raise RuntimeError("REST error: 401 unauthorized")

        monkeypatch.setattr(delta_sharing, "load_as_arrow", reject)
        result = server.check_share("avro")
        assert "fresh profile" in result["error"]


def test_the_delta_syncs_rw_count_builds_the_target_config_with_sharing_fields():
    """Found live 2026-12-18 (RW 'rows unavailable' after a 100k bulk insert):
    _target_row_count built risingwave_target_config WITHOUT the sharing
    fields, and the config's own validation (delta_sharing requires them)
    raised — the counts code surfaces only the exception type, so the UI
    showed a bare 'ValueError' while RisingWave actually held every row."""
    cfg = server._demo_sync_config("delta")
    assert cfg.read_engine == "delta_sharing"
    calls = {}

    class FakeConn:
        closed = False

        def close(self):
            self.closed = True

    def fake_rows(conn, sql):
        calls["sql"] = sql
        return [(110003,)]

    orig_connect = server.psycopg2.connect
    server.psycopg2.connect = lambda **kwargs: calls.setdefault("conn", FakeConn())
    orig_rows = server._rows
    server._rows = fake_rows
    try:
        assert server._target_row_count(cfg, "risingwave") == 110003
    finally:
        server.psycopg2.connect = orig_connect
        server._rows = orig_rows
    assert calls["sql"] == "SELECT COUNT(*) FROM reverse_etl_delta_target"
    assert calls["conn"].closed
