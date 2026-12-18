"""The StarRocks target's schema-change care: the before_produce branch that keeps the table
ahead of the messages (add_missing_columns_to_starrocks, the SR counterpart of the
RisingWave one) and the after_delivery propagation (propagate_schema_changes_to_starrocks,
whose hooks-level behaviour tests/test_propagation.py covers through the fakes).

Run from the repo root:  .venv/bin/python -m pytest
"""

import json
import re
from dataclasses import replace
from pathlib import Path

import pymysql
import pytest

from orchestration.assets.reverse_etl_config import StarrocksTargetConfig
from orchestration.assets.reverse_etl_starrocks_target import (
    _stop_and_drop,
    add_missing_columns_to_starrocks,
    propagate_schema_changes_to_starrocks,
)
from tests.fakes import FakeStarrocks

ROW_FIELDS = [("rid", "int64", False), ("keep", "string", True), ("new", "string", True)]

RUNNING_LOAD = {
    "State": "RUNNING",
    "Progress": json.dumps({"0": "7"}),
    "DataSourceProperties": json.dumps({"currentKafkaPartitions": "0,1,2"}),
}


@pytest.fixture
def sr_env(monkeypatch):
    """The load DDL reads the producer's connection env."""
    monkeypatch.setenv("KAFKA_OUTPUT_BOOTSTRAP", "broker:9096")
    monkeypatch.setenv("KAFKA_OUTPUT_SASL_USERNAME", "user")
    monkeypatch.setenv("KAFKA_OUTPUT_SASL_PASSWORD", "pw")


def cfg(encoding="avro") -> StarrocksTargetConfig:
    return StarrocksTargetConfig(
        label="unittest", sync_name="reverse_etl_unittest", kafka_topic="reverse_etl_unittest_topic",
        key_column="rid", schema_registry_url="http://registry.invalid",
        starrocks_table="reverse_etl_unittest_target", encoding=encoding,
        source_fqn="de_dev.sr_poc_external.reverse_etl_unittest_source",
    )


def statements(calls) -> list:
    return [text for kind, text in calls if kind == "starrocks"]


class TestRoutineLoadDdl:
    def test_the_timestamp_derivation_preserves_micros(self, sr_env):
        """The wire's epoch microseconds must land with their fraction: SR 4.1.7's bare
        from_unixtime(micros / 1e6) truncates (verified live 2026-12-12), so the
        derivation is whole seconds + INTERVAL remainder MICROSECOND."""
        from orchestration.assets.reverse_etl_starrocks_target import (
            ZONED_TIMESTAMP,
            _routine_load_ddl,
        )

        ddl = _routine_load_ddl(cfg(), [("rid", "int64", False), ("updated_at", ZONED_TIMESTAMP, True)])
        assert (
            "`updated_at` = from_unixtime(`updated_at_raw` div 1000000) + interval (`updated_at_raw` % 1000000) microsecond"
            in ddl
        )
        assert "$.after.updated_at" in ddl
        assert '"max_batch_interval" = "5"' in ddl
        assert '"task_consume_second" = "3"' in ddl
        assert "`rid` = if(`rid_a` IS NULL, `rid_b`, `rid_a`)" in ddl
        assert '"format" = "avro"' in ddl
        assert '"confluent.schema.registry.url"' in ddl
        assert "$.payload" not in ddl

    def test_json_uses_payload_paths_and_temporal_conversions(self, sr_env):
        from orchestration.assets.reverse_etl_starrocks_target import (
            DATE,
            ZONED_TIMESTAMP,
            _routine_load_ddl,
        )

        json_cfg = StarrocksTargetConfig(
            label="company", sync_name="reverse_etl_company", kafka_topic="reverse_etl_company_topic",
            key_column="Company_ID", starrocks_table="reverse_etl_company_target", encoding="json",
            source_fqn="de_dev.sr_poc_vented_test2.reverse_etl_company_source",
        )
        fields = [
            ("Company_ID", "int64", False),
            ("Company_ReleaseDate", DATE, True),
            ("seen", ZONED_TIMESTAMP, True),
            ("note", "string", True),
        ]
        ddl = _routine_load_ddl(json_cfg, fields, partitions="0,1", offsets="4,5")
        paths = json.loads(re.search(r'"jsonpaths" = \'([^\']*)\'', ddl).group(1))
        assert paths == [
            "$.payload.after.Company_ID",
            "$.payload.after.Company_ReleaseDate",
            "$.payload.after.seen",
            "$.payload.after.note",
            "$.payload.op",
            "$.payload.before.Company_ID",
        ]
        assert '"format" = "json"' in ddl
        assert '"confluent.schema.registry.url"' not in ddl
        assert '"kafka_partitions" = \'0,1\'' in ddl
        assert '"kafka_offsets" = \'4,5\'' in ddl
        assert "`Company_ReleaseDate` = date_add('1970-01-01', INTERVAL `Company_ReleaseDate_raw` DAY)" in ddl
        assert "`seen` = str_to_date(`seen_raw`, '%Y-%m-%dT%H:%i:%s.%fZ')" in ddl
        assert "`Company_ID` = if(`Company_ID_a` IS NULL, `Company_ID_b`, `Company_ID_a`)" in ddl
        assert "`__op` = if(`op` = 'd', 1, 0)" in ddl

    def test_json_paths_resolve_the_real_connect_golden_envelopes(self, sr_env):
        from orchestration.assets.reverse_etl_starrocks_target import _routine_load_ddl

        ddl = _routine_load_ddl(replace(cfg("json"), key_column="id"), [("id", "int64", False), ("name", "string", True)])
        paths = json.loads(re.search(r'"jsonpaths" = \'([^\']*)\'', ddl).group(1))

        def resolve(document, path):
            value = document
            for part in path.removeprefix("$.").split("."):
                if value is None:
                    return None
                value = value[part]
            return value

        keys = []
        names = []
        operations = []
        for operation in ("insert", "update", "delete"):
            document = json.loads(Path(f"tests/golden/connect_json/{operation}.value.json").read_text())
            after_key = resolve(document, paths[0])
            keys.append(after_key if after_key is not None else resolve(document, paths[-1]))
            names.append(resolve(document, paths[1]))
            operations.append(resolve(document, paths[-2]))
        assert keys == [1, 1, 1]
        assert names == ["a", "b", None]
        assert operations == ["c", "u", "d"]

    def test_unknown_encodings_are_rejected(self):
        with pytest.raises(ValueError, match="json.*avro"):
            cfg("protobuf")


@pytest.mark.parametrize("encoding,path_root", [("avro", "$.after"), ("json", "$.payload.after")])
def test_a_new_column_is_added_and_the_load_rebuilt_from_the_beginning(calls, sr_env, encoding, path_root):
    res = FakeStarrocks(calls, columns=["rid", "keep"], routine_load=RUNNING_LOAD)
    added = add_missing_columns_to_starrocks(res, cfg(encoding), ROW_FIELDS)
    assert added == ["new"]
    sql = statements(calls)
    assert [s for s in sql if "ADD COLUMN `new` VARCHAR(65533)" in s]
    create = [s for s in sql if s.startswith("CREATE ROUTINE LOAD")]
    assert len(create) == 1 and '"kafka_offsets" = \'0,0,0\'' in create[0]  # beginning: the replay lands missed events
    assert f'{path_root}.new' in create[0]


def test_nothing_is_touched_when_the_table_already_mirrors_the_source(calls, sr_env):
    res = FakeStarrocks(calls, columns=["rid", "keep", "new"], routine_load=RUNNING_LOAD)
    assert add_missing_columns_to_starrocks(res, cfg(), ROW_FIELDS) == []
    sql = statements(calls)
    assert not [s for s in sql if "ADD COLUMN" in s]
    assert not [s for s in sql if s.startswith(("DROP ROUTINE LOAD", "CREATE ROUTINE LOAD"))]


@pytest.mark.parametrize("encoding,path_root", [("avro", "$.after"), ("json", "$.payload.after")])
def test_a_rename_preserves_data_and_the_load_resumes_at_its_progress(calls, sr_env, encoding, path_root):
    res = FakeStarrocks(calls, columns=["rid", "keep", "old"], routine_load=RUNNING_LOAD)
    applied = propagate_schema_changes_to_starrocks(res, cfg(encoding), [("old", "new")], [], ROW_FIELDS)
    assert applied == {"renamed": ["old -> new"], "dropped": []}
    sql = statements(calls)
    assert [s for s in sql if "RENAME COLUMN `old` TO `new`" in s]
    create = [s for s in sql if s.startswith("CREATE ROUTINE LOAD")]
    assert len(create) == 1 and '"kafka_offsets" = \'7,0,0\'' in create[0]  # progress: nothing replays
    assert f'{path_root}.new' in create[0]


def test_an_applied_rename_is_skipped_and_touches_no_load(calls, sr_env):
    res = FakeStarrocks(calls, columns=["rid", "keep", "new"], routine_load=RUNNING_LOAD)
    applied = propagate_schema_changes_to_starrocks(res, cfg(), [("old", "new")], [], ROW_FIELDS)
    assert applied == {"renamed": ["old -> new"], "dropped": []}
    sql = statements(calls)
    assert not [s for s in sql if "RENAME COLUMN" in s]
    assert not [s for s in sql if s.startswith(("DROP ROUTINE LOAD", "CREATE ROUTINE LOAD"))]


def test_a_drop_removes_the_column_and_the_key_is_anchored(calls, sr_env):
    res = FakeStarrocks(calls, columns=["rid", "keep", "gone"], routine_load=RUNNING_LOAD)
    applied = propagate_schema_changes_to_starrocks(res, cfg(), [], ["gone", "rid"], ROW_FIELDS)
    assert applied == {"renamed": [], "dropped": ["gone"]}
    sql = statements(calls)
    assert [s for s in sql if "DROP COLUMN `gone`" in s]
    assert not [s for s in sql if "DROP COLUMN `rid`" in s]


class _RaisingCursor:
    """A cursor whose STOP/DROP ROUTINE LOAD raise the given exception (SR 4.1.7's
    absent-job shape); SHOW after the drop says the job is gone."""

    def __init__(self, error: Exception):
        self.error = error
        self.description = None
        self._rows: list = []

    def execute(self, sql, params=None):
        text = " ".join(str(sql).split())
        if text.startswith(("STOP ROUTINE LOAD", "DROP ROUTINE LOAD")):
            raise self.error
        self._rows = []

    def fetchall(self):
        return list(self._rows)

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


class TestStopAndDrop:
    def test_a_5089_for_an_absent_job_is_cosmetic_and_the_drop_still_runs(self):
        # SR 4.1.7 on an absent job (the reset->setup shape): STOP/DROP raise
        # 5089 OperationalError. The rebuild must proceed past them.
        cursor = _RaisingCursor(
            pymysql.err.OperationalError(
                5089, "Getting analyzing error. Detail message: Routine load job "
                "[reverse_etl_delta_rl] not found when checking privilege."
            )
        )
        _stop_and_drop(cursor, cfg())

    def test_any_other_operational_error_is_real_and_propagates(self):
        cursor = _RaisingCursor(pymysql.err.OperationalError(2003, "Can't connect to MySQL server"))
        with pytest.raises(pymysql.err.OperationalError) as excinfo:
            _stop_and_drop(cursor, cfg())
        assert 2003 in excinfo.value.args[:2]
