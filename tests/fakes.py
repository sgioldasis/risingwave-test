"""Fakes for the reverse-ETL tests, shaped like the connection surfaces in
orchestration/assets/reverse_etl_connections.py (postgres, risingwave, databricks, kafka, http,
registry — the env contract). Each fake records what it was asked to do in one shared `calls`
list of (kind, detail) tuples, so a test can assert what happened and in which order. The tests
bind them by patching the connection functions (bind_connections), not by registering Dagster
resources: the assets declare none."""

import dataclasses
import types
from unittest import mock

import pyarrow.fs as pafs
from confluent_kafka import TopicPartition
from confluent_kafka.schema_registry import SchemaRegistryClient
from deltalake import DeltaTable

from orchestration.assets.reverse_etl_config import ReverseEtlSyncConfig


def make_config(source_columns=("description STRING",), key_column="id", **overrides) -> ReverseEtlSyncConfig:
    cfg = ReverseEtlSyncConfig.for_name(
        "unittest", catalog="de_dev", schema="sr_poc_external", source_columns=source_columns, key_column=key_column
    )
    # The test helper pins postgres unless a test names another backend: the fakes were
    # built for it, while the demo config's default is delta (every demo sync opted in).
    overrides.setdefault("state_backend", "postgres")
    return dataclasses.replace(cfg, **overrides)


class FakeDatabase:
    """Stands in for the connections module's Postgres/RisingWave connectables: records each statement under `kind`.
    `columns` is what an information_schema.columns query returns (the table's current columns).
    `state_rows` is the sync's watermark table, a list of (last_commit_version, last_schema): the sync's state
    read returns it freshest first and its state write appends to it. `state_table_exists` is what the
    sync's to_regclass precondition sees (the core never creates the table, so a test turns it off to
    get the precondition failure). `state_identities` is the (sync_name, source_fqn, label) recorded per
    written row — the watermark guard's lookup reads it; a state_rows entry without one is a legacy
    pre-guard row, which matches any read (a NULL source matches nothing, but a legacy row has no
    identity at all). `state_guard_columns=False` is the pre-guard table the guard's column check
    rejects, until create()'s migration flips it back."""

    def __init__(
        self, calls: list, kind: str, columns: list | None = None, state_rows: list | None = None,
        state_table_exists: bool = True, state_guard_columns: bool = True, state_identities: list | None = None,
    ):
        self.calls, self.kind, self.columns = calls, kind, columns or []
        self.state_rows = state_rows if state_rows is not None else []
        self.state_table_exists = state_table_exists
        self.state_guard_columns = state_guard_columns
        self.state_identities = state_identities if state_identities is not None else []

    def connect(self):
        cursor = mock.MagicMock()
        result: list = []

        def execute(sql, params=None):
            text = " ".join(str(sql).split())
            self.calls.append((self.kind, text))
            result.clear()
            if text.startswith("SELECT last_commit_version, last_schema FROM reverse_etl_sync_state"):
                wanted = params[0] if params else None
                rows = [
                    state_row
                    for index, state_row in enumerate(self.state_rows)
                    if index >= len(self.state_identities) or self.state_identities[index][0] == wanted
                ]
                result.extend(sorted(rows, key=lambda row: -row[0]))
            elif text.startswith("SELECT sync_name, label FROM reverse_etl_sync_state"):
                result.extend(
                    (identity[0], identity[2])
                    for identity in self.state_identities
                    if identity[1] == (params[0] if params else None)
                )
            elif text.startswith("SELECT to_regclass("):
                # to_regclass returns one row whose value is NULL for a missing relation
                result.extend([("reverse_etl_sync_state",)] if self.state_table_exists else [(None,)])
            elif text.startswith("INSERT INTO reverse_etl_sync_state"):
                self.state_rows.append((params[1], params[2]))
                self.state_identities.append((params[0], params[3], params[4]))
            elif text.startswith("SELECT column_name FROM information_schema.columns WHERE table_name"):
                names = ["sync_name", "last_commit_version", "last_schema"] + (
                    ["source_fqn", "label"] if self.state_guard_columns else []
                )
                result.extend([(name,) for name in names])
            elif text.startswith("ALTER TABLE reverse_etl_sync_state"):
                self.state_guard_columns = True  # the migration ran
            else:
                result.extend((name, "character varying") for name in self.columns)

        cursor.execute.side_effect = execute
        cursor.fetchall.side_effect = lambda: list(result)
        connection = mock.MagicMock()
        connection.__enter__.return_value = connection
        connection.cursor.return_value.__enter__.return_value = cursor
        return connection


class FakeStarrocks:
    """Stands in for the connections module's starrocks connectable: records each statement
    under the "starrocks" kind. `columns` is what the information_schema.columns query
    returns (the table's current columns); `routine_load` is the SHOW ROUTINE LOAD row as a
    {column name: value} dict (None means the job is absent — the 1064 path)."""

    def __init__(self, calls: list, columns: list | None = None, routine_load: dict | None = None):
        self.calls, self.kind, self.columns = calls, "starrocks", columns or []
        self.routine_load = routine_load

    def connect(self):
        cursor = mock.MagicMock()
        result: list = []

        def execute(sql, params=None):
            text = " ".join(str(sql).split())
            self.calls.append((self.kind, text))
            result.clear()
            if text.startswith("SELECT column_name FROM information_schema.columns WHERE table_schema"):
                result.extend([(name,) for name in self.columns])
            elif text.startswith("DROP ROUTINE LOAD"):
                self.routine_load = None
            elif text.startswith("SHOW ROUTINE LOAD FOR"):
                if self.routine_load is not None:
                    names = list(self.routine_load)
                    result.append(tuple(self.routine_load[name] for name in names))
                    cursor.description = [(name,) for name in names]

        cursor.execute.side_effect = execute
        cursor.fetchall.side_effect = lambda: list(result)
        connection = mock.MagicMock()
        connection.__enter__.return_value = connection
        connection.cursor.return_value.__enter__.return_value = cursor
        return connection


class FakeDatabricks:
    def __init__(
        self, calls: list, sql_error=None, location_error=None, table_location="abfss://x", table_columns=(),
        state_location=None, state_fqn=None, metadata=None, metadata_by_fqn=None,
    ):
        self.calls, self.sql_error, self.location_error = calls, sql_error, location_error
        self.location = table_location
        # What the UC lookup returns for the state fqn (the delta state backend); None keeps
        # every lookup answering with `table_location`, the pre-delta behaviour. The fqn comes
        # either from the cfg argument (the demo wrapper's (token, cfg, fqn) calls) or from
        # state_fqn (the library sync's (token, fqn) calls, which pass no cfg).
        self.state_location = state_location
        self.state_fqn = state_fqn
        self.metadata = metadata
        self.metadata_by_fqn = metadata_by_fqn or {}
        self.table_columns = table_columns  # what DESCRIBE TABLE reports
        # Version lookups share this client; tests that care pin the value, the
        # rest just see the call recorded.
        self.workspace_url = "https://fake-databricks"
        self.table_version_value = 7

    def require_env(self):
        self.calls.append(("env", ""))

    def token(self):
        return "token"

    def cached_token(self):
        return "token"

    def reset_meter(self):
        pass

    def run_sql(self, token, statement):
        self.calls.append(("databricks", " ".join(statement.split())))
        if self.sql_error:
            raise self.sql_error
        if statement.startswith("DESCRIBE TABLE"):
            return {
                "manifest": {"schema": {"columns": [{"name": "col_name"}]}},
                "result": {"data_array": [[name] for name in self.table_columns]},
            }
        return {}

    def table_metadata(self, token, cfg=None, fqn=None, **_):
        if self.location_error:
            raise self.location_error
        fqn = fqn if fqn is not None else cfg
        self.calls.append(("metadata", fqn))
        return self.metadata_by_fqn.get(fqn, self.metadata)

    def table_location(self, token, cfg=None, fqn=None, **_):
        if self.location_error:
            raise self.location_error
        fqn = fqn if fqn is not None else cfg
        self.calls.append(("location", fqn))
        return self.location

    def table_location_cached(self, token, cfg=None, fqn=None, **_):
        # Two callers, two shapes: the demo wrapper passes (token, cfg, fqn); the library's
        # sync passes (token, fqn) -- there cfg lands in the `cfg` slot and IS the fqn.
        if self.location_error:
            raise self.location_error
        fqn = fqn if fqn is not None else cfg
        self.calls.append(("location", fqn))
        state_fqn = self.state_fqn if self.state_fqn is not None else getattr(cfg, "state_fqn", None)
        if self.state_location is not None and fqn == state_fqn:
            return self.state_location
        return self.location

    def clear_location_cache(self):
        self.calls.append(("cache", "cleared"))

    def table_version(self, token, fqn=None, cfg=None, **_):
        fqn = fqn if fqn is not None else cfg
        self.calls.append(("version", fqn))
        return self.table_version_value

    def table_version_cached(self, token, fqn=None, cfg=None, **_):
        return self.table_version(token, fqn, cfg)


class FakeSchemaRegistry:
    """An in-memory registry (confluent-kafka's mock client), so Avro serializers and deserializers really work
    against it. Hand the same instance to several runs to keep its subjects between them. With `calls`, every
    registration request is recorded as ("registry", subject), in order with the other fakes' calls."""

    def __init__(self, calls: list | None = None):
        self.mock_client = SchemaRegistryClient.new_client({"url": "mock://reverse-etl-tests"})
        if calls is not None:
            register = self.mock_client.register_schema_full_response

            def recording(subject_name, schema, normalize_schemas=False):
                calls.append(("registry", subject_name))
                return register(subject_name, schema, normalize_schemas)

            self.mock_client.register_schema_full_response = recording

    def client(self, url):
        return self.mock_client


class RecordingProducer:
    """A Kafka producer that keeps what it was given. With `fail`, every delivery is reported as rejected."""

    def __init__(self, fail: bool = False):
        self.fail, self.messages, self.flushes = fail, [], 0

    def produce(self, topic, key, value, on_delivery=None):
        self.messages.append((topic, key, value))
        if on_delivery is not None and self.fail:
            on_delivery("broker unavailable", None)

    def poll(self, timeout=0):
        return 0

    def flush(self, timeout=None):
        self.flushes += 1
        return 0


class FakeAdmin:
    """A Kafka admin client with topics and consumer groups. `group_failures` is used up one per attempt to delete a
    consumer group (an exception to raise, or None to succeed); once it runs out, deletes succeed. With
    `topics_linger`, a deleted topic stays listed, as one still being removed on the broker does."""

    def __init__(self, topics=(), group_failures=(), topics_linger=False):
        self.topics, self.topics_linger = set(topics), topics_linger
        self.created, self.created_configs, self.deleted = [], [], []
        self.group_failures, self.group_attempts = list(group_failures), 0

    def list_topics(self, timeout=0):
        return types.SimpleNamespace(topics={topic: None for topic in self.topics})

    def create_topics(self, new_topics):
        self.created += [new_topic.topic for new_topic in new_topics]
        self.created_configs += [dict(new_topic.config or {}) for new_topic in new_topics]
        self.topics |= {new_topic.topic for new_topic in new_topics}
        # The real admin returns a per-topic future; the delete path mirrors that shape below.
        return {new_topic.topic: types.SimpleNamespace(result=lambda: None) for new_topic in new_topics}

    def delete_topics(self, topics, operation_timeout=0):
        self.deleted += topics
        if not self.topics_linger:
            self.topics -= set(topics)
        return {topic: types.SimpleNamespace(result=lambda: None) for topic in topics}

    def delete_consumer_groups(self, groups):
        self.group_attempts += 1
        failure = self.group_failures.pop(0) if self.group_failures else None

        def result():
            if failure is not None:
                raise failure

        return {group: types.SimpleNamespace(result=result) for group in groups}


class FakeKafka:
    """With `admin`, admin_client() returns it; without, a FakeAdmin listing `admin_topics` (the
    sync's precondition asks it for the sync's topic, so tests that run the sync pass it)."""

    def __init__(
        self, calls: list, lag: int = 0, producer_fails: bool = False, admin: FakeAdmin | None = None,
        admin_topics: tuple = (),
    ):
        self.calls, self.lag, self.admin, self.admin_topics = calls, lag, admin, tuple(admin_topics)
        self.recording_producer = RecordingProducer(fail=producer_fails)

    def consumer(self, group_id, extra=None):
        def topic_meta(topic):
            return types.SimpleNamespace(topics={topic: types.SimpleNamespace(partitions={0: None})})

        return types.SimpleNamespace(
            list_topics=lambda topic, timeout=0: topic_meta(topic),
            committed=lambda partitions, timeout=0: [TopicPartition(tp.topic, tp.partition, 0) for tp in partitions],
            get_watermark_offsets=lambda tp, timeout=0: (0, self.lag),
            close=lambda: None,
        )

    def output_admin_client(self):
        lag = self.lag

        class OffsetAdmin:
            def list_offsets(self, requests, request_timeout):
                return {
                    tp: types.SimpleNamespace(
                        result=lambda timeout: types.SimpleNamespace(offset=lag)
                    )
                    for tp in requests
                }

        return OffsetAdmin()

    def admin_client(self):
        self.calls.append(("kafka", "admin"))
        return self.admin if self.admin is not None else FakeAdmin(topics=self.admin_topics)

    def producer(self):
        self.calls.append(("kafka", "producer"))
        return self.recording_producer


class FakeHttp:
    """Kafka Connect and the registry: every call succeeds; Connect reports `connector_state`."""

    def __init__(self, calls: list, connector_state: str = "RUNNING"):
        self.calls, self.connector_state = calls, connector_state

    def _response(self, payload=None):
        return mock.MagicMock(status_code=200, ok=True, json=lambda: payload or {}, text="")

    def get(self, url, timeout=10, **kwargs):
        self.calls.append(("http", f"GET {url}"))
        state = self.connector_state
        status = {"connector": {"state": state}, "tasks": [{"id": 0, "state": state, "trace": "boom" if state == "FAILED" else ""}]}
        return self._response(status if url.endswith("/status") else {})

    def put(self, url, timeout=30, **kwargs):
        self.calls.append(("http", f"PUT {url}"))
        return self._response()

    def post(self, url, timeout=30, **kwargs):
        self.calls.append(("http", f"POST {url}"))
        return self._response()

    def delete(self, url, params=None, timeout=30):
        self.calls.append(("http", url))
        return self._response()


def fake_resources(
    calls: list,
    connector_state="RUNNING",
    lag=0,
    postgres_columns=None,
    risingwave_columns=None,
    starrocks_columns=None,
    starrocks_routine_load=None,
    state_rows=None,
    state_table_exists=True,
    state_guard_columns=True,
    state_identities=None,
    producer_fails=False,
    table_location="abfss://x",
    registry=None,
    kafka=None,
    kafka_admin_topics=None,
    **databricks_errors,
) -> dict:
    return {
        "postgres": FakeDatabase(
            calls, "postgres", postgres_columns, state_rows, state_table_exists, state_guard_columns, state_identities
        ),
        "risingwave": FakeDatabase(calls, "risingwave", risingwave_columns),
        "starrocks": FakeStarrocks(calls, starrocks_columns, starrocks_routine_load),
        "databricks": FakeDatabricks(calls, table_location=table_location, **databricks_errors),
        "kafka": (
            kafka if kafka is not None else FakeKafka(calls, lag, producer_fails, admin_topics=kafka_admin_topics or ())
        ),
        "registry": registry or FakeSchemaRegistry(),
        "http": FakeHttp(calls, connector_state),
    }


def kinds(calls: list) -> list:
    return [kind for kind, _ in calls]


def bind_connections(monkeypatch, res: dict) -> None:
    """Point every env-direct connection function (reverse_etl_connections) at the fakes: the
    tests' replacement for binding fake resources under Dagster keys, which the assets no longer
    declare. Each connection function takes no arguments and returns the fake object whose
    methods the assets then call."""
    from orchestration.assets import reverse_etl_connections as connections

    monkeypatch.setattr(connections, "state_postgres", lambda: res["postgres"])
    monkeypatch.setattr(connections, "schema_postgres", lambda: res["postgres"])
    monkeypatch.setattr(connections, "risingwave", lambda: res["risingwave"])
    monkeypatch.setattr(connections, "databricks", lambda: res["databricks"])
    monkeypatch.setattr(connections, "kafka", lambda: res["kafka"])
    monkeypatch.setattr(connections, "registry", lambda: res["registry"])
    monkeypatch.setattr(connections, "http", lambda: res["http"])
    monkeypatch.setattr(connections, "starrocks", lambda: res["starrocks"])
    # The vendored library's sync asset resolves its connections through its own
    # connections module (core/connections.py); the same fakes serve both — its
    # databricks() takes the workspace URL, which the fake ignores.
    from kaizen_dagster_reverse_etl.core import connections as library_connections

    monkeypatch.setattr(library_connections, "state_postgres", lambda: res["postgres"])
    monkeypatch.setattr(library_connections, "databricks", lambda workspace_url: res["databricks"])
    monkeypatch.setattr(library_connections, "kafka", lambda: res["kafka"])
    monkeypatch.setattr(library_connections, "registry", lambda: res["registry"])


def error_text(result) -> str:
    """The text of every step failure of a Dagster run result (including the causes)."""
    return " ".join(str(event.step_failure_data.error) for event in result.get_step_failure_events())


# --- Delta storage ----------------------------------------------------------------------------------------------------

AZURE_CREDENTIALS = {"account_name": "testaccount", "client_id": "id", "tenant_id": "tenant", "client_secret": "secret"}


def use_local_paths(monkeypatch, modules) -> None:
    """Read Delta tables from plain local paths: no storage options, so the reader finds no Azure filesystem and takes
    its snapshot-diff fallback. The library modules carry the name without the fork's leading
    underscore; both spellings are patched so repo A modules keep working too."""
    for module in modules:
        monkeypatch.setattr(module, "azure_storage_options", lambda location: {}, raising=False)
        monkeypatch.setattr(module, "_azure_storage_options", lambda location: {}, raising=False)


def use_local_azure(monkeypatch, root, modules) -> None:
    """Make abfss:// locations resolve to `root`/testcontainer/<path> on local disk, with fake credentials and a local
    stand-in for pyarrow's AzureFileSystem: the reader's production fast path, without Azure. The caller creates the
    `testcontainer` directory under `root`."""

    def local_table(location, storage_options=None, version=None):
        return DeltaTable(str(root / "testcontainer" / location.split(".dfs.core.windows.net/", 1)[1]), version=version)

    for module in modules:
        monkeypatch.setattr(module, "DeltaTable", local_table, raising=False)
        monkeypatch.setattr(module, "azure_storage_options", lambda location: AZURE_CREDENTIALS, raising=False)
        monkeypatch.setattr(module, "_azure_storage_options", lambda location: AZURE_CREDENTIALS, raising=False)
    monkeypatch.setattr(pafs, "AzureFileSystem", lambda **options: pafs.SubTreeFileSystem(str(root), pafs.LocalFileSystem()))
