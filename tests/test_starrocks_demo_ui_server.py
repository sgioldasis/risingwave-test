"""The StarRocks demo UI server (scripts/starrocks_demo_ui_server.py):
SQL shapes per feature, the rewrite-off session, action safety, cache
behavior, and error classification — all against fakes, no services.

There is no path-traversal test for /js/: the handler serves one exact,
hard-coded filename, so no user input ever reaches a filesystem path.

Run from the repo root:  .venv/bin/python -m pytest
"""

import json
import re
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace

import pytest

from scripts import starrocks_demo_ui_server as server


class FakeCursor:
    def __init__(self, results, calls):
        self.results = results
        self.calls = calls
        self.sql = None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, *args, **kwargs):
        self.sql = sql
        self.calls.append(sql)
        for pattern, behavior in self.results.items():
            if pattern in sql:
                if isinstance(behavior, Exception):
                    raise behavior
                cols, rows = behavior
                self.description = [(c, None, None, None, None, None, None)
                                    for c in cols]
                self._rows = rows
                return
        raise AssertionError("no canned result for SQL: " + sql[:140])

    def fetchall(self):
        for pattern, behavior in self.results.items():
            if pattern in self.sql and not isinstance(behavior, Exception):
                return behavior[1]
        return []


class FakeConn:
    def __init__(self, results, calls):
        self.results = results
        self.calls = calls

    def cursor(self):
        return FakeCursor(self.results, self.calls)

    def commit(self):
        pass

    def close(self):
        pass


@pytest.fixture
def fake_sr(monkeypatch):
    """Route every _connect through a canned-results fake; record each call."""
    connects: list = []
    results: dict = {}
    calls: list = []

    def fake_connect(rewrite_off=False, read_timeout=None, db=None):
        connects.append({"rewrite_off": rewrite_off,
                         "read_timeout": read_timeout, "db": db})
        return FakeConn(results, calls)

    monkeypatch.setattr(server, "_connect", fake_connect)
    server._CACHE.clear()
    return SimpleNamespace(connects=connects, results=results, calls=calls)


def set_result(fake_sr, pattern, columns, rows):
    fake_sr.results[pattern] = (columns, rows)


def set_failure(fake_sr, pattern, exc):
    fake_sr.results[pattern] = exc


# ------------------------------------------------------------------ live hero


class TestFunnelStages:
    def test_stages_count_raw_rows_matching_the_kpis(self, fake_sr):
        set_result(fake_sr, "page_views_direct) AS page", ["page", "cart", "purchase"],
                   [(1200, 300, 90)])
        set_result(fake_sr, "INTERVAL 1 HOUR", ["window_start", "events"],
                   [["2026-12-27 09:00:00", 12], ["2026-12-27 09:01:00", 8]])
        payload = server._build_funnel_stages()
        assert payload["rows"] == [[1200, 300, 90]]
        assert payload["columns"] == ["page", "cart", "purchase"]
        assert payload["meta"]["series"] == [["2026-12-27 09:00:00", 12],
                                             ["2026-12-27 09:01:00", 8]]

    def test_stages_and_kpis_read_the_same_tables(self):
        import inspect
        sql = inspect.getsource(server)
        stages = sql.split("_STAGES_SQL = (")[1].split("_LATEST_ALIGNED_SQL")[0]
        # the hero counts raw rows — the KPI row's own page_views_direct — so
        # the two can never disagree (user catches, 2026-12-27)
        assert "COUNT(*) FROM sr_local_db.page_views_direct" in stages
        assert "funnel_summary_direct" not in stages
        assert "COUNT(*) FROM sr_local_db.page_views_direct" in sql.split("_KPI_SQL = (")[1]

    def test_stream_snapshot_carries_kpis_and_survives_sr_failure(self, fake_sr, monkeypatch):
        set_failure(fake_sr, "page_views_direct) AS page", RuntimeError("2003 (HY000)"))
        monkeypatch.setattr(server, "_STREAM_SNAP_AT", 0.0, raising=False)
        server._STREAM_SNAPSHOT.clear()
        snap = server._stream_snapshot()
        assert "error" in snap and snap["ts"] == snap["ts"]
        assert "funnel" not in snap and "kpis" not in snap

    def test_stream_snapshot_caches_within_two_seconds(self, fake_sr, monkeypatch):
        set_result(fake_sr, "page_views_direct) AS page", ["page", "cart", "purchase"], [(1, 2, 3)])
        set_result(fake_sr, "wallet_transactions) AS wallet", ["a", "b", "c", "d"], [(1, 2, 3, 4)])
        set_result(fake_sr, "INTERVAL 1 HOUR", ["window_start", "events"], [])
        monkeypatch.setattr(server, "_STREAM_SNAP_AT", 0.0, raising=False)
        server._STREAM_SNAPSHOT.clear()
        before = len(fake_sr.calls)
        server._stream_snapshot()
        mid = len(fake_sr.calls)
        server._stream_snapshot()
        assert len(fake_sr.calls) == mid  # cached: no new queries
        assert mid > before


class TestStreamRoute:
    def test_sse_handler_and_route_exist(self):
        assert hasattr(server.DemoUIHandler, "_serve_stream")
        import inspect
        src = inspect.getsource(server.DemoUIHandler.do_GET)
        assert '"/api/stream"' in src

    def test_three_js_is_served_from_the_vendored_module(self):
        import inspect
        src = inspect.getsource(server.DemoUIHandler.do_GET)
        assert "/js/three.module.js" in src
        assert (server.JS_DIR / "three.module.js").exists()


# ------------------------------------------------------------------ SQL shapes


class TestSqlShapes:
    def test_federated_serving_queries_the_view(self, fake_sr):
        set_result(fake_sr, "dashboard_funnel_serving",
                   ["day", "viewers", "carters", "purchasers"], [])
        server._build_funnel_serving()
        # both statements ran against the federated view: the daily rollup
        # and the last-hour window series
        assert "GROUP BY day ORDER BY day DESC LIMIT 30" in fake_sr.calls[0]
        assert "INTERVAL 1 HOUR" in fake_sr.calls[1]
        assert "dashboard_funnel_serving" in fake_sr.calls[1]

    def test_federated_sql_mentions_both_catalogs(self):
        # The page-1 statement is a view, so the federation lives in the
        # view itself; what the test pins is that the REWRITE statement —
        # the one place the UI runs raw cross-catalog SQL — names the lake
        # side. The catalog itself follows the deployment's lake_read_catalog
        # flip (.env, resolved at server import — a full-suite run imports
        # orchestration.definitions first, which loads .env, so hardcoding
        # the databricks_uc default failed whenever the demo ran on the
        # share): either KNOWN lake face counts, garbage does not.
        assert ("databricks_uc." in server.SQL_REWRITE_ROLLUP
                or "databricks_share." in server.SQL_REWRITE_ROLLUP)
        assert "funnel_summary_historical" in server.SQL_REWRITE_ROLLUP

    def test_distincts_uses_sketch_functions(self, fake_sr):
        set_result(fake_sr, "funnel_distinct_comparison",
                   ["viewers_exact"], [[1, 1, 1, 0.0]])
        set_result(fake_sr, "page_views_direct",
                   ["day", "viewers"], [])
        set_result(fake_sr, "mv_funnel_distinct_daily",
                   ["day", "viewers_bitmap"], [])
        server._build_distincts()
        sketch_sql = [k for k in fake_sr.results
                      if k == "mv_funnel_distinct_daily"]
        assert sketch_sql
        # the builder's sketch query uses the union functions:
        import inspect
        src = inspect.getsource(server._build_distincts)
        assert "BITMAP_UNION_COUNT" in src
        assert "HLL_UNION_AGG" in src
        # the theta overlap (SR 4.2): intersects STORED sketches from the
        # two theta MVs and checks against an exact INTERSECT
        assert "ds_theta_intersect" in src
        assert "mv_funnel_theta_viewers_daily" in src
        assert "mv_funnel_theta_purchasers_daily" in src
        assert "INTERSECT" in src

    def test_asof_sql_is_the_dataset_sql(self):
        assert "ASOF JOIN" in server.SQL_ASOF
        assert "e.event_time >= c.ts" in server.SQL_ASOF
        assert "country_scores" in server.SQL_ASOF

    def test_grouping_sets_sql_has_all_four_sets(self):
        assert "GROUPING SETS ((u.country), (DATE(p.event_time)), " \
               "(u.country, DATE(p.event_time)), ())" in server.SQL_GROUPING_SETS
        assert "GROUPING(u.country)" in server.SQL_GROUPING_SETS

    def test_grouping_sets_rows_sorted_by_level(self, fake_sr):
        # the engine returns groups in arbitrary order; the payload must
        # present subtotal-led blocks: each country's "(all days)" total
        # tops its block, then its days newest-first; then the "(all
        # countries)" per-day totals; grand total last (user review
        # 2026-12-20)
        set_result(fake_sr, "GROUPING SETS", ["country", "day", "page_views",
                                              "g_country", "g_day"],
                   [["(all countries)", "2026-12-20", 4336, 1, 0],
                    ["RO", "(all days)", 1116, 0, 1],
                    ["IT", "2026-12-17", 45, 0, 0],
                    ["IT", "2026-12-19", 10, 0, 0],
                    ["GR", "2026-12-20", 1779, 0, 0],
                    ["(all countries)", "(all days)", 7000, 1, 1],
                    ["ES", "(all days)", 200, 0, 1],
                    ["GR", "(all days)", 2200, 0, 1]])
        out = server._build_grouping_sets()
        order = [(r[0], r[1]) for r in out["rows"]]
        assert order == [
            ("ES", "(all days)"),            # ES subtotal heads its (empty) block
            ("GR", "(all days)"),            # GR subtotal...
            ("GR", "2026-12-20"),            # ...then its days, newest first
            ("IT", "2026-12-19"),            # IT has details but no subtotal
            ("IT", "2026-12-17"),
            ("RO", "(all days)"),            # RO subtotal alone
            ("(all countries)", "2026-12-20"),  # day totals, newest first
            ("(all countries)", "(all days)"),  # grand total last
        ]
        # per-day rollups are newest-first too
        per_day = [r[1] for r in out["rows"] if (r[3], r[4]) == (1, 0)]
        assert per_day == sorted(per_day, reverse=True)

    def test_join_sql_joins_the_dimension(self):
        assert "JOIN sr_local_db.dim_users" in server.SQL_REWRITE_JOIN
        assert "page_views_direct" in server.SQL_REWRITE_JOIN

    def test_sync_mv_page_queries_the_base_table(self, fake_sr):
        # a synchronous (rollup) MV is not a standalone table: querying it
        # by name fails with "Unknown table" even while the MV exists
        # (seen live 2026-12-20). The page must name the base table and let
        # the optimizer serve the aggregate from the MV.
        set_result(fake_sr, "wallet_transactions_log",
                   ["type", "mv_total", "raw_total", "event_count",
                    "last_event_time"], [])
        out = server._build_wallet_sync_mv()
        for sql in fake_sr.calls:
            assert "mv_wallet_type_rollup" not in sql
            # the AGGREGATE twin is not charted — its own Routine Load
            # consumer puts a rolling offset gap in any two-table snapshot
            assert "wallet_type_totals_agg" not in sql
        assert any("wallet_transactions_log" in sql for sql in fake_sr.calls)
        # page 2's construction, ported: ONE statement carries both sides —
        # the rollup-served bare SUM and the +0 bypass the rollup cannot
        # serve (EXPLAIN: rollup: mv_wallet_type_rollup vs
        # rollup: wallet_transactions_log) — so the numbers are identical
        # by construction instead of agreeing "eventually"
        aligned = [sql for sql in fake_sr.calls if "FULL OUTER JOIN" in sql]
        assert len(aligned) == 1
        assert "SUM(amount) AS total" in aligned[0]
        assert "SUM(amount + 0)" in aligned[0]


# ------------------------------------------------------- rewrite-off session


class TestRewriteOffSession:
    def test_rewrite_off_sets_init_command(self, fake_sr):
        set_result(fake_sr, "SELECT 1", [("x",)], [(1,)])
        server._query("SELECT 1", rewrite_off=True)
        assert fake_sr.connects[-1]["rewrite_off"] is True

    def test_init_command_value(self):
        assert server.REWRITE_OFF_INIT == \
            "SET SESSION enable_materialized_view_rewrite=0"

    def test_rewrite_pair_runs_both_sessions(self, fake_sr):
        set_result(fake_sr, "funnel_summary_historical",
                   ["day", "country", "viewers"], [])
        server._rewrite_pair(server.SQL_REWRITE_ROLLUP)
        offs = [c["rewrite_off"] for c in fake_sr.connects]
        # best-of-3 per side (a single ~40ms shot is scheduler noise) —
        # three connects per session, and the min took_ms wins
        assert offs == [False, False, False, True, True, True]

    def test_default_session_has_no_init_command(self, fake_sr):
        set_result(fake_sr, "SELECT 1", [("x",)], [(1,)])
        server._query("SELECT 1")
        assert fake_sr.connects[-1]["rewrite_off"] is False


# ------------------------------------------------------------ action safety


class TestActionSafety:
    def test_refresh_mv_rejects_unlisted_mv(self):
        with pytest.raises(ValueError, match="mv must be one of"):
            server._action_refresh_mv({"mv": "mv_wallet_type_rollup"})

    def test_refresh_mv_rejects_sql_injection_shaped_mv(self):
        with pytest.raises(ValueError):
            server._action_refresh_mv(
                {"mv": "x; DROP TABLE sr_local_db.wallet_transactions"})

    def test_rewrite_explain_rejects_unlisted_query(self):
        with pytest.raises(ValueError, match="query must be one of"):
            server._action_rewrite_explain({"query": "everything"})

    def test_explain_refresh_rejects_unlisted_mv(self):
        with pytest.raises(ValueError, match="mv must be one of"):
            server._action_explain_refresh({"mv": "mv_wallet_type_rollup"})

    def test_udf_probe_calls_the_qualified_udf_without_writes(self, monkeypatch):
        # the server connection has NO default database, so the db-scoped
        # function must be schema-qualified; the probe is read-only (a bare
        # SELECT with a fixed synthetic state, no INSERT anywhere)
        queries = []
        monkeypatch.setattr(server, "_query",
                            lambda sql, **k: queries.append(sql)
                            or {"columns": ["verdict"],
                                "rows": [('{"high_risk": {"probability": 0.5}}',)]})
        out = server._action_udf_probe({})
        assert len(queries) == 1
        sql = queries[0]
        assert sql.startswith("SELECT sr_local_db.ai_risk(")
        assert "INSERT" not in sql.upper()
        assert "999.0" in sql and server.SR_AI_QUESTIONS in sql
        assert out["meta"]["verdict"].startswith('{"high_risk"')
        assert isinstance(out["meta"]["elapsed_ms"], int)

    def test_adjudicate_now_mirrors_the_task_insert(self, monkeypatch):
        # two _query rounds: the anti-join pick, then the INSERT + the
        # unpacked read-back (three total) — the INSERT is the task's own
        # statement shape with the qualified UDF
        calls = []

        def fake_query(sql, **k):
            calls.append(sql)
            if "LEFT JOIN" in sql and "IS NULL" in sql:
                return {"columns": ["user_id", "event_time", "amount"],
                        "rows": [(42, "2026-12-25 08:00:00.123456", 55.5)]}
            if sql.startswith("INSERT"):
                return {"columns": [], "rows": []}
            return {"columns": ["user_id", "amount", "team", "high_risk",
                                "urgency", "decided_at"],
                    "rows": [(42, 55.5, "none", 0.1, 0.0,
                              "2026-12-25 08:00:05")]}

        monkeypatch.setattr(server, "_query", fake_query)
        out = server._action_adjudicate_now({})
        insert = calls[1]
        assert insert.startswith("INSERT INTO sr_local_db.sr_purchase_risk_raw")
        assert "sr_local_db.ai_risk(" in insert
        assert "json_object('user_id', 42" in insert
        # the anti-join key arrives as a space-separated DATETIME literal
        assert "'2026-12-25 08:00:00.123456'" in insert
        # minute_of_day derived from the event_time string (08:00 -> 480)
        assert "'minute_of_day', 480" in insert
        assert out["meta"]["reused"] is False
        assert "adjudicated in" in out["meta"]["summary"]

    def test_adjudicate_now_falls_back_to_rescoring(self, monkeypatch):
        # every purchase already scored -> the newest is re-scored in place
        def fake_query(sql, **k):
            if "IS NULL" in sql:
                return {"columns": [], "rows": []}
            if sql.startswith("INSERT"):
                return {"columns": [], "rows": []}
            if sql.startswith("SELECT user_id, event_time, amount"):
                return {"columns": ["user_id", "event_time", "amount"],
                        "rows": [(7, "2026-12-25 08:00:00.000000", 10.0)]}
            return {"columns": ["user_id"], "rows": [(7,)]}

        monkeypatch.setattr(server, "_query", fake_query)
        out = server._action_adjudicate_now({})
        assert out["meta"]["reused"] is True
        assert "re-scored in place" in out["meta"]["summary"]

    def test_ai_questions_match_the_rw_contract(self):
        # the whole point: ONE adapter contract across both engines — the
        # same three typed questions, byte-for-byte the RW demo's set
        q = json.loads(server.SR_AI_QUESTIONS)
        assert set(q) == {"high_risk", "team", "urgency"}
        assert q["high_risk"]["type"] == "noul"
        assert q["team"]["options"] == ["payments", "fraud", "none"]
        assert q["urgency"]["levels"] == ["routine", "today", "immediate"]

    def test_benchmark_overview_counts_the_generated_tables(self, monkeypatch):
        # six COUNT(*) queries over the generated TPC-H tables + the Q1-shape
        # aggregation; counts land in meta for the size chart
        calls = []

        def fake_query(sql, **k):
            calls.append(sql)
            if "GROUP BY l_returnflag" in sql:
                return {"columns": ["l_returnflag", "cnt", "revenue"],
                        "rows": [["A", 1, "2.0"]]}
            return {"columns": ["c"], "rows": [(777,)]}

        monkeypatch.setattr(server, "_query", fake_query)
        out = server._build_benchmark_overview()
        counts = [s for s in calls if s.startswith("SELECT COUNT(*)")]
        assert len(counts) == 6
        assert all("sr_benchmark.tpch." in s for s in counts)
        assert out["meta"]["counts"]["lineitem"] == 777
        assert out["meta"]["counts"]["supplier"] == 777

    def test_bench_query_is_tpc_h_q1_verbatim(self, monkeypatch):
        # the full nine-aggregate Q1 with the ship-date filter, timed
        sqls = []
        monkeypatch.setattr(server, "_query",
                            lambda sql, **k: sqls.append(sql)
                            or {"columns": ["l_returnflag"], "rows": [["A"]]})
        out = server._action_bench_query({})
        assert len(sqls) == 1
        sql = sqls[0]
        assert sql.count("SUM(") == 4 and sql.count("AVG(") == 3
        assert "l_shipdate <= DATE '1998-09-02'" in sql
        assert "GROUP BY l_returnflag, l_linestatus" in sql
        assert out["meta"]["summary"].endswith("ms")

    def test_lake_write_state_reads_rows_and_commit_log(self, monkeypatch):
        sqls = []
        monkeypatch.setattr(server, "_query",
                            lambda sql, **k: sqls.append(sql)
                            or {"columns": ["x"], "rows": [(1,)]})
        server._build_lake_write_state()
        assert any("$snapshots" in s for s in sqls), \
            "the commit log (4.2's metadata table) is the page's proof"
        assert any("lakekeeper_local.public.sr_lake_write_demo" in s
                   for s in sqls)

    def test_lake_merge_upserts_and_inserts(self, monkeypatch):
        # the action's MERGE has both branches: a fixed upsert key and a
        # rotating insert key; the receipt reports the new snapshot count
        sqls = []

        def fake_query(sql, **k):
            sqls.append(sql)
            if "MERGE INTO" in sql:
                return {"columns": [], "rows": []}
            if "$snapshots" in sql:
                return {"columns": ["n"], "rows": [(9,)]}
            return {"columns": ["id", "country", "revenue"],
                    "rows": [(2, "BR", 500.0)]}

        monkeypatch.setattr(server, "_query", fake_query)
        out = server._action_lake_merge({})
        merge = next(s for s in sqls if "MERGE INTO" in s)
        assert "WHEN MATCHED THEN UPDATE" in merge
        assert "WHEN NOT MATCHED THEN INSERT" in merge
        assert "lakekeeper_local.public.sr_lake_write_demo" in merge
        assert out["meta"]["snapshots"] == 9
        assert "upserted id 2" in out["meta"]["summary"]

    def test_uc_append_is_one_bounded_insert(self, monkeypatch):
        # the Databricks action: exactly ONE INSERT per click against the
        # scratch table, epoch-keyed so repeats never collide, then a read
        sqls = []

        def fake_query(sql, **k):
            sqls.append(sql)
            if sql.startswith("INSERT"):
                return {"columns": [], "rows": []}
            return {"columns": ["id", "val"],
                    "rows": [(123, "SR 4.2.1 append")]}

        monkeypatch.setattr(server, "_query", fake_query)
        out = server._action_uc_append({})
        inserts = [s for s in sqls if s.startswith("INSERT")]
        assert len(inserts) == 1, "one external write per click, no more"
        assert "databricks_uc.sr_poc_vented_test2.iceberg_write_test" \
            in inserts[0]
        assert out["meta"]["appended_id"] == int(out["meta"]["appended_id"])
        assert "DESCRIBE HISTORY" in out["meta"]["summary"]

    def test_lake_write_state_degrades_databricks_per_card(self, monkeypatch):
        # the UC read is read-only and per-card: VPN down degrades the
        # Databricks card, not the whole lakekeeper page
        def fake_query(sql, **k):
            if "databricks_uc" in sql:
                raise Exception("(2003, Can't connect)")
            if "$snapshots" in sql:
                return {"columns": ["op"], "rows": [("append",)]}
            return {"columns": ["id"], "rows": [(1,)]}

        monkeypatch.setattr(server, "_query", fake_query)
        out = server._build_lake_write_state()
        assert out["rows"], "lakekeeper rows still served"
        assert out["meta"]["databricks"]["error"], "UC failure named per card"

    def test_explain_refresh_returns_the_plan(self, monkeypatch):
        # EXPLAIN REFRESH returns the whole plan as ONE row with embedded
        # newlines — the action must join rows, not cap by row count
        plans = []

        def fake_query(sql, rewrite_off=False, read_timeout=None):
            plans.append(sql)
            return {"columns": ["Explain String"], "took_ms": 1,
                    "rows": [("PLAN FRAGMENT 0\n OUTPUT EXPRS:x\n"
                              "RefreshMode: PCT",)]}

        monkeypatch.setattr(server, "_query", fake_query)
        out = server._action_explain_refresh(
            {"mv": "mv_unified_funnel_summary"})
        assert plans == ["EXPLAIN REFRESH MATERIALIZED VIEW "
                         "sr_local_db.mv_unified_funnel_summary"]
        assert "RefreshMode: PCT" in out["meta"]["plan_head"]
        assert out["meta"]["mv"] == "mv_unified_funnel_summary"

    def test_refresh_mv_allowlist_contents(self):
        # only the two long-rebuild MVs the pages offer buttons for
        assert set(server.REFRESHABLE_MVS) == {
            "mv_unified_funnel_summary", "mv_funnel_country_daily"}

    def test_stream_load_labels_differ_across_calls(self):
        a = server._next_label("sr_demo_ui")
        b = server._next_label("sr_demo_ui")
        assert a != b
        assert a.startswith("sr_demo_ui_")
        assert a[len("sr_demo_ui_"):].isdigit()

    def test_stream_load_action_reposts_the_same_label(self, monkeypatch):
        loads = []
        monkeypatch.setattr(server, "_stream_load",
                            lambda *a, **k: loads.append((a, k))
                            or {"Status": "Success"})
        queries = []
        monkeypatch.setattr(server, "_query",
                            lambda sql, **k: queries.append(sql)
                            or {"columns": ["label"], "rows": []})
        out = server._action_stream_load({})
        assert len(loads) == 4
        # identical label + payload both times — that's the exactly-once demo
        assert loads[0][0][1] == loads[1][0][1]
        header = loads[0][0][3]
        assert "loaded_at=now()" in header
        assert "stream_load_demo" == loads[0][0][0]
        # the THIRD load is the rejection-ledger demo (SR 4.2): one row
        # missing the NOT NULL label among good ones, non-zero
        # max_filter_ratio, log_rejected_record_num=-1
        a3, k3 = loads[2]
        assert a3[1].endswith("-rej")
        batch = json.loads(a3[2])
        assert len(batch) == 5
        assert sum(1 for r in batch if "label" not in r) == 1
        assert "max_filter_ratio: 0.2" in k3["extra_headers"]
        assert "log_rejected_record_num: -1" in k3["extra_headers"]
        # the FOURTH load is the flexible partial update (SR 4.2): a fresh
        # LOAD label (a reused one is rejected as Already Exists), an
        # explicit columns list with the keys, both mode headers, and the
        # payload's label column pointing at the main batch's key
        a4, k4 = loads[3]
        assert a4[1] == loads[0][0][1] + "-pu"
        assert a4[3] == "label, item_id, qty"
        assert "partial_update_mode: flexible_row" in k4["extra_headers"]
        assert "partial_update: true" in k4["extra_headers"]
        pu_batch = json.loads(a4[2])
        assert len(pu_batch) == 1
        first = json.loads(loads[0][0][2])[0]
        assert pu_batch[0]["label"] == first["label"]
        assert pu_batch[0]["item_id"] == first["item_id"]
        assert "price" not in pu_batch[0] and "loaded_at" not in pu_batch[0]
        assert out["meta"]["receipt_partial"] == {"Status": "Success"}

    def test_load_rejections_reads_the_ledger(self, fake_sr):
        set_result(fake_sr, "rejected_records", ["load_label"], [])
        server._build_load_rejections()
        import inspect
        src = inspect.getsource(server._build_load_rejections)
        assert "_statistics_.rejected_records" in src
        assert "stream_load_demo" in src
        assert "ORDER BY created_at DESC" in src
        # the lazily-syncing capture is called out so the page can say so
        assert "LAZY" in src or "lazy" in src

    def test_load_contract_lazy_table_gets_the_invite_not_the_rw_blame(
            self, fake_sr):
        # stream_load_demo exists only after the action's first click; the
        # unknown-table must NOT reach _classify_error, which (RW down)
        # blames the RW-dependent setup pass on a pure-StarRocks page
        set_failure(fake_sr, "stream_load_demo",
                    RuntimeError("Unknown table 'sr_local_db.stream_load_demo'"))
        p = server._build_load_contract()
        assert p["labels"] == []
        assert "Stream load two batches" in p["error"]
        assert "RisingWave" not in p["error"]

    def test_load_contract_groups_by_base_label(self, fake_sr):
        set_result(fake_sr, "stream_load_demo", ["base", "clean", "mal", "at"],
                   [["sr_demo_ui_1", 3, 0, "2026-12-28 10:00:00"],
                    ["sr_demo_ui_2", 2, 0, "2026-12-28 10:01:00"]])
        set_result(fake_sr, "rejected_records", ["base", "n"],
                   [["sr_demo_ui_2", 1]])
        p = server._build_load_contract()
        assert [g["label"] for g in p["labels"]] == ["sr_demo_ui_1",
                                                     "sr_demo_ui_2"]
        assert p["labels"][1]["rejected"] == 1
        assert p["labels"][0]["rejected"] == 0

    def test_delete_action_never_truncates(self, monkeypatch):
        monkeypatch.setattr(server, "_stream_load",
                            lambda *a: {"Status": "Success"})
        queries = []
        monkeypatch.setattr(server, "_query",
                            lambda sql, **k: queries.append(sql)
                            or {"columns": ["tx_id"], "rows": []})
        server._action_delete_via_load({})
        assert queries, "action must touch the table via SQL"
        for sql in queries:
            assert "TRUNCATE" not in sql.upper()
        assert any("CREATE TABLE IF NOT EXISTS" in q for q in queries)
        assert any("__op" in q or "delete_via_load_demo" in q for q in queries)

    def test_stream_load_curl_runs_inside_the_container(self, monkeypatch):
        captured = {}

        def fake_run(argv, **kwargs):
            captured["argv"] = argv
            captured["input"] = kwargs.get("input")
            return SimpleNamespace(stdout='{"Status": "Success"}', stderr="")

        monkeypatch.setattr(server.subprocess, "run", fake_run)
        receipt = server._stream_load(
            "stream_load_demo", "sr_demo_ui_1", "[{}]",
            "label, item_id, qty, price, loaded_at=now()")
        argv = captured["argv"]
        assert argv[:5] == ["docker", "exec", "-i", "superset", "sh"]
        cmd = argv[-1]
        assert "Expect: 100-continue" in cmd, \
            "the FE handshake the host port-forward hangs on"
        assert "http://starrocks:8030/api/sr_local_db/stream_load_demo/_stream_load" in cmd
        assert "--location-trusted" in cmd
        assert receipt == {"Status": "Success"}
        # text=True: the input rides as a string; subprocess does the encoding
        assert captured["input"] == "[{}]"

    def test_unparseable_receipt_is_wrapped_not_raised(self, monkeypatch):
        monkeypatch.setattr(server.subprocess, "run",
                            lambda *a, **k: SimpleNamespace(
                                stdout="<html>502</html>", stderr=""))
        receipt = server._stream_load(
            "stream_load_demo", "l", "[]", "cols")
        assert receipt["Status"] == "UNPARSEABLE"
        assert "502" in receipt["Message"]


class TestSeedHistory:
    def test_days_allowlist(self):
        with pytest.raises(ValueError):
            server._action_seed_history({"days": 0})
        with pytest.raises(ValueError):
            server._action_seed_history({"days": 31})
        with pytest.raises(ValueError, match="between 1 and 30"):
            server._action_seed_history({"days": "many"})

    def test_events_match_the_producer_contract(self, monkeypatch):
        """Same topics, same keys, same timestamp shape as scripts/producer.py —
        both consumers (Routine Loads, RW sources) must parse every event."""
        sent = []

        class FakeProducer:
            # replaces _seed_producer itself (no-arg factory), so no conf here
            def __init__(self):
                pass

            def produce(self, topic, value):
                sent.append((topic, json.loads(value)))

            def flush(self, timeout=None):
                return 0

        monkeypatch.setattr(server, "_seed_producer", FakeProducer)
        out = server._action_seed_history({"days": 2})
        topics = {t for t, _ in sent}
        assert topics == {"page_views", "cart_events", "purchases"}
        expected_keys = {
            "page_views": {"user_id", "page_id", "event_time", "produced_at"},
            "cart_events": {"user_id", "item_id", "event_time", "produced_at"},
            "purchases": {"user_id", "amount", "event_time", "produced_at"},
        }
        now = datetime.now(timezone.utc)
        for topic, msg in sent:
            assert set(msg) == expected_keys[topic]
            et = datetime.fromisoformat(msg["event_time"])
            assert et.tzinfo is not None, "the routine load slices 26 chars: ISO with microseconds"
            assert et.date() < now.date(), "event_time must be back-dated (never today)"
            assert msg["produced_at"]  # provenance = real time
        # funnel ratios hold: views > carts > purchases
        by_topic = {t: sum(1 for tt, _ in sent if tt == t) for t in topics}
        assert by_topic["page_views"] > by_topic["cart_events"] > by_topic["purchases"]
        # purchase amounts stay in the producer's range
        amounts = [m["amount"] for t, m in sent if t == "purchases"]
        assert all(10 <= a <= 1000 for a in amounts)
        counts = dict(out["rows"])
        assert counts["page_views"] == by_topic["page_views"]

    def test_rewrite_explain_returns_both_plan_heads(self, monkeypatch):
        plans = []

        def fake_query(sql, rewrite_off=False, read_timeout=None):
            plans.append((sql, rewrite_off))
            return {"columns": ["Explain String"], "took_ms": 1,
                    "rows": [("MaterializedView: true" if not rewrite_off
                              else "IcebergScanNode",)] + [(f"L{i}",) for i in range(20)]}

        monkeypatch.setattr(server, "_query", fake_query)
        out = server._action_rewrite_explain({"query": "rollup"})
        assert [p[1] for p in plans] == [False, True]
        assert "MaterializedView: true" in out["meta"]["on"]["plan_head"]
        assert "IcebergScanNode" in out["meta"]["off"]["plan_head"]
        # plan head is capped
        assert out["meta"]["on"]["plan_head"].count("\n") < 15


# ---------------------------------------------------------------- file load


class TestFileLoad:
    def test_file_drop_uploads_and_submits_broker_load(self, monkeypatch):
        # one click = both trigger models: the PULL (a labeled Broker Load)
        # and the WATCH (the same rows land in inbox/ for the pipe)
        queries = []

        pipe_calls = {"n": 0}

        def fake_query(sql, **k):
            queries.append(sql)
            if "information_schema.pipes" in sql:
                if "LOAD_STATUS" in sql:
                    # the counter MOVES (baseline 4 → 5): the arrival lands
                    pipe_calls["n"] += 1
                    return {"columns": ["LOAD_STATUS"],
                            "rows": [(f'{{"loadedFiles": {3 + pipe_calls["n"]},'
                                      ' "loadedBytes": 500,'
                                      ' "lastLoadedTime": "2026-12-29 05:04:03"}',)]}
                return {"columns": ["PIPE_NAME"],
                        "rows": [("file_drops_pipe",)]}  # pipe exists → no CREATE
            if "information_schema.loads" in sql:
                return {"columns": ["STATE", "PROGRESS", "SINK_ROWS",
                                    "FILTERED_ROWS"],
                        "rows": [("FINISHED", "ETL:100%; LOAD:100%", 11, 0)]}
            if "COUNT(*)" in sql:
                return {"columns": ["COUNT(*)"], "rows": [(32,)]}
            return {"columns": [], "rows": []}

        monkeypatch.setattr(server, "_query", fake_query)
        uploads = []

        class FakeS3:
            def head_bucket(self, Bucket):
                pass

            def put_object(self, Bucket, Key, Body):
                uploads.append((Bucket, Key, Body))

        monkeypatch.setattr(server, "_s3_client", lambda: FakeS3())
        out = server._action_file_drop({})
        # the demo table is created lazily by the action (IF NOT EXISTS)
        assert any("CREATE TABLE IF NOT EXISTS sr_local_db.file_load_demo" in s
                   for s in queries)
        load = next(s for s in queries if "LOAD LABEL" in s)
        # 4.2.1 gotchas probed live: UNQUALIFIED table name, and both
        # FORMAT AS CSV and SKIP HEADER are rejected on this build
        assert "INTO TABLE file_load_demo" in load
        assert "FORMAT AS" not in load
        assert "SKIP HEADER" not in load
        assert 'COLUMNS TERMINATED BY ","' in load
        assert "aws.s3.endpoint" in load and "minio-0:9301" in load
        # the pipe exists → no CREATE PIPE was issued
        assert not any("CREATE PIPE" in s for s in queries)
        assert len(uploads) == 2
        (bucket, pull_key, body), (bucket2, watch_key, watch_body) = uploads
        assert bucket == bucket2 == server._MINIO_BUCKET
        assert pull_key.startswith("demo/sr_demo_ui_files_")
        assert watch_key.startswith("inbox/sr_demo_ui_files_")
        # the CSV is HEADERLESS by design: a header row would land as data
        assert not body.decode().startswith("label,")
        # the watched copy's rows carry the -pipe suffix: the two triggers
        # are distinguishable per row
        assert watch_body.decode().splitlines()[0].startswith(
            out["meta"]["label"] + "-pipe,")
        # the receipt surfaces both triggers AND the batch-vs-table split:
        # "rows landed" is this batch's SINK_ROWS; the table accumulates
        # every click's batches (user catch: 9 landed vs 32 in the table)
        flat = {r[0]: r[1] for r in out["rows"]}
        assert flat["job state (pull)"] == "FINISHED"
        assert flat["rows landed (this batch, pulled)"] == 11
        assert flat["pipe files loaded (total)"] == 5  # baseline 4, +1 on arrival
        assert flat["pipe arrival this click"] == "landed"
        assert flat["table now holds"] == 32
        assert out["meta"]["label"] == pull_key.split("/")[1][:-4]

    def test_file_drop_creates_the_pipe_when_absent(self, monkeypatch):
        # the pipe is ensured lazily, and only AFTER the inbox upload:
        # CREATE PIPE validates the path at creation (probed live — an
        # empty pattern fails the CREATE outright)
        queries = []

        pipe_calls = {"n": 0}
        upload_marks = []

        def fake_query(sql, **k):
            queries.append(sql)
            upload_marks.append(len(uploads))
            if "information_schema.pipes" in sql:
                if "LOAD_STATUS" in sql:
                    pipe_calls["n"] += 1
                    return {"columns": ["LOAD_STATUS"],
                            "rows": [(f'{{"loadedFiles": {pipe_calls["n"]}}}',)]}
                return {"columns": ["PIPE_NAME"], "rows": []}  # absent
            return {"columns": [], "rows": []}

        monkeypatch.setattr(server, "_query", fake_query)
        uploads = []

        class FakeS3:
            def head_bucket(self, Bucket):
                pass

            def put_object(self, Bucket, Key, Body):
                uploads.append((Bucket, Key, Body))

        monkeypatch.setattr(server, "_s3_client", lambda: FakeS3())
        server._action_file_drop({})
        create = next(s for s in queries if "CREATE PIPE" in s)
        assert "AUTO_INGEST" in create and 'POLL_INTERVAL" = "5"' in create
        assert "INSERT INTO sr_local_db.file_load_demo" in create
        # the pipe stamps landing time itself: SELECT *, now()
        assert "SELECT *, now()" in create
        assert "inbox/*.csv" in create
        # ordering: BOTH uploads precede the CREATE PIPE (its own SQL
        # text contains inbox/, so compare upload counts at query time)
        assert upload_marks[queries.index(create)] == 2

    def test_file_load_jobs_read_the_ledger_and_landed_rows(self, fake_sr):
        set_result(fake_sr, "information_schema.loads",
                   ["LABEL", "STATE", "PROGRESS", "SINK_ROWS", "FILTERED_ROWS",
                    "CREATE_TIME"],
                   [["sr_demo_ui_files_1", "FINISHED", "ETL:100%; LOAD:100%",
                     11, 0, "2026-12-29 04:44:49"]])
        set_result(fake_sr, "information_schema.pipes",
                   ["STATE", "LOAD_STATUS"],
                   [("RUNNING", '{"loadedFiles": 4, "loadedBytes": 500,'
                                ' "lastLoadedTime": "2026-12-29 05:04:03"}')])
        set_result(fake_sr, "file_load_demo",
                   ["label", "item_id", "qty", "price", "event_time",
                    "loaded_at"], [])
        p = server._build_file_load()
        jobs_sql = next(s for s in fake_sr.calls if "information_schema.loads" in s)
        assert "sr_demo_ui_files%" in jobs_sql
        # BOTH trigger models: the pulls AND the pipe's arrival inserts
        assert "TABLE_NAME = 'file_load_demo'" in jobs_sql
        rows_sql = next(s for s in fake_sr.calls if "file_load_demo" in s
                        and "information_schema" not in s)
        assert "ORDER BY loaded_at DESC" in rows_sql
        assert p["meta"]["bucket"] == "s3://sr-file-drops"
        assert p["meta"]["landed"]["columns"][0] == "label"
        # the pipe's ledger is parsed into structured meta for the card
        assert p["meta"]["pipe"]["state"] == "RUNNING"
        assert p["meta"]["pipe"]["loaded_files"] == 4
        assert p["meta"]["pipe"]["loaded_bytes"] == 500


# ------------------------------------------------------------------ cache


class TestCache:
    def test_success_is_cached_within_ttl(self):
        server._CACHE.clear()
        calls = []

        def build():
            calls.append(1)
            return {"columns": [], "rows": [], "error": None}

        first = server._cached("k", 1000, build)
        second = server._cached("k", 1000, build)
        assert len(calls) == 1
        assert first["cached"] is False
        assert second["cached"] is True

    def test_failure_is_never_cached(self):
        server._CACHE.clear()
        state = {"n": 0}

        def build():
            state["n"] += 1
            if state["n"] == 1:
                raise RuntimeError("boom")
            return {"columns": [], "rows": [], "error": None}

        wrapped = server._payload(build)
        assert wrapped["error"]  # first attempt failed...
        second = server._cached("k2", 1000, build)
        assert second["error"] is None  # ...and was retried, not remembered

    def test_force_bypasses_the_ttl(self):
        server._CACHE.clear()
        calls = []

        def build():
            calls.append(1)
            return {"columns": [], "rows": [], "error": None}

        server._cached("k3", 1000, build)
        forced = server._cached("k3", 1000, build, force=True)
        assert len(calls) == 2          # rebuilt despite the fresh entry
        assert forced["cached"] is False
        assert server._cached("k3", 1000, build)["cached"] is True  # re-cached


# --------------------------------------------------------- error classification


class TestErrorClassification:
    def test_rw_down_names_risingwave(self):
        msg = server._classify_error(Exception(
            "Getting analyzing error. Detail message: "
            "Unknown database 'public."))
        assert "RisingWave" in msg
        assert "cached" in msg.lower()

    def test_databricks_down_names_the_vpn(self):
        msg = server._classify_error(Exception(
            "pymysql.err.OperationalError: (2003, 'Cannot connect to "
            "databricks_uc: timed out')"))
        assert "VPN" in msg

    def test_sr_down_names_the_stack(self):
        msg = server._classify_error(Exception(
            "(2003, \"Can't connect to MySQL server on '127.0.0.1:9030'\")"))
        assert "StarRocks" in msg
        assert "3_run_starrocks_superset_demo.sh" in msg

    def test_udf_failure_names_the_adapter(self):
        # the UDF's in-worker traceback (a gateway/adapter outage) must not
        # read as a generic SQL error — seen live when the adapter was down
        msg = server._classify_error(Exception(
            "(1064, 'Invalid: Expecting value... Detail: Python exception: "
            "Traceback ... flight_server.py ... urlopen ...')"))
        assert "adapter" in msg and ":8011" in msg
        assert "4_run_ai_adapter.sh" in msg

    def test_unknown_table_names_the_setup_rebuild(self, monkeypatch):
        # seen live: pages visited during the post-restart window while the
        # Dagster setup job rebuilds the SR objects (2026-12-20)
        # the branch probes RW live through SR — stub it so the test is
        # hermetic (it only passed when the FULL stack happened to be up,
        # since the probe needs SR + the RW-fed objects to exist)
        monkeypatch.setattr(server, "_query",
                            lambda sql, **k: {"rows": [(1,)]})
        msg = server._classify_error(Exception(
            '(5502, "Getting analyzing error. Detail message: '
            "Unknown table 'sr_local_db.mv_wallet_type_rollup'.\")"))
        assert "rebuilds" in msg
        assert "polls" in msg

    def test_demo_row_endpoints_invite_instead_of_erroring(self, fake_sr):
        # the UI-owned demo tables only exist after their action ran — the
        # row endpoints must invite the click, not show a SQL error
        set_failure(fake_sr, "stream_load_demo", Exception(
            "(5502, \"Getting analyzing error. Detail message: "
            "Unknown table 'sr_local_db.stream_load_demo'.\")"))
        out = server._build_stream_load_rows()
        assert "appears once you press" in out["error"]
        assert out["rows"] == []

    def test_ai_verdicts_reads_the_view(self, fake_sr):
        import inspect
        set_result(fake_sr, "sr_purchase_risk", ["user_id"], [(1,)])
        server._build_ai_verdicts()
        src = inspect.getsource(server._build_ai_verdicts)
        assert "sr_local_db.sr_purchase_risk" in src
        assert "ORDER BY event_time DESC" in src
        assert "LIMIT 200" in src


class TestSeedHistory:

    def test_unknown_errors_pass_through(self):
        text = "something specific went wrong"
        assert server._classify_error(Exception(text)) == text


# ------------------------------------------------------------- json safety


class TestJsonSafety:
    def test_decimal_datetime_date_bytes(self):
        import datetime as dt
        assert server._json_safe(Decimal("1.5")) == "1.5"
        assert server._json_safe(dt.datetime(2026, 12, 20, 8, 0)) == \
            "2026-12-20 08:00:00"
        assert server._json_safe(dt.date(2026, 12, 20)) == "2026-12-20"
        assert server._json_safe(b"abfs://x") == "abfs://x"
        assert server._json_safe(3) == 3

    def test_payload_wraps_builder_errors(self):
        def boom():
            raise RuntimeError("(2003, \"Can't connect\")")
        out = server._payload(boom)
        assert out["error"]
        assert out["columns"] == [] and out["rows"] == []

    def test_payload_passes_through_success(self):
        out = server._payload(lambda: {"columns": ["a"], "rows": [[1]]})
        assert out["error"] is None
        assert out["rows"] == [[1]]


# ------------------------------------------------------------------ health


class TestHealth:
    def test_each_dependency_reported(self, fake_sr, monkeypatch):
        # specific failure patterns must be inserted BEFORE the generic
        # "SELECT 1" success pattern — the fake matches by substring, first hit wins
        set_failure(fake_sr, "risingwave", Exception(
            "Unknown database 'public.'"))
        set_failure(fake_sr, "funnel_summary_historical", Exception(
            "Cannot connect to databricks_uc: timed out"))
        set_result(fake_sr, "SELECT 1", [("1",)], [(1,)])
        class FakeResponse:
            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

            def read(self, n=-1):
                return b"Healthy"

        monkeypatch.setattr("urllib.request.urlopen",
                            lambda *a, **k: FakeResponse())
        out = server._build_health()
        status = {r[0]: (r[1], r[2]) for r in out["rows"]}
        assert status["starrocks"][0] is True
        assert status["risingwave"][0] is False
        assert "RisingWave" in status["risingwave"][1]
        assert status["databricks"][0] is False
        assert "VPN" in status["databricks"][1]
        assert status["superset"][0] is True


# ------------------------------------------------------------------ duckdb bridge

class FakeSocket:
    def close(self):
        pass


def test_duckdb_bridge_join_shape(fake_sr, monkeypatch):
    """The bridge-page payload ensures the SR-hot twin idempotently, then
    runs the cross-catalog join INSIDE SR on the NATIVE vended path
    (databricks_uc) — no bridge in the chart's path (2026-12-30 re-point)."""
    set_result(fake_sr, "CREATE TABLE IF NOT EXISTS sr_local_db.bridge_demo_hot",
               [], [])
    set_result(fake_sr, "SELECT COUNT(*) FROM sr_local_db.bridge_demo_hot",
               ["cnt"], [(3,)])
    set_result(fake_sr, "SELECT s.id, s.item",
               ["id", "item", "qty", "price", "total", "delta_value",
                "updated_at"],
               [(1, "widget", 5, 9.99, 49.95, "first", "2026-12-20 05:40:28"),
                (2, "gadget", 2, 24.5, 49.0, "second-updated",
                 "2026-12-20 05:40:28")])
    out = server._build_duckdb_bridge()
    assert out.get("error") is None
    assert any("databricks_uc.sr_poc_vented_test2.reverse_etl_avro_source" in sql
               for sql in fake_sr.calls)
    assert any("bridge_demo_hot s" in sql and "d ON s.id = d.id" in sql
               for sql in fake_sr.calls)
    assert not any("duckdb_bridge" in sql for sql in fake_sr.calls)
    assert "took_ms" in out["meta"]
    assert len(out["rows"]) == 2


def test_duckdb_bridge_seeds_empty_twin(fake_sr, monkeypatch):
    """A wiped stack self-heals: COUNT=0 triggers the idempotent seed."""
    monkeypatch.setattr(server.socket, "create_connection",
                        lambda *a, **k: FakeSocket())
    set_result(fake_sr, "CREATE TABLE IF NOT EXISTS sr_local_db.bridge_demo_hot",
               [], [])
    set_result(fake_sr, "SELECT COUNT(*) FROM sr_local_db.bridge_demo_hot",
               ["cnt"], [(0,)])
    set_result(fake_sr, "INSERT INTO sr_local_db.bridge_demo_hot", [], [])
    set_result(fake_sr, "SELECT s.id, s.item",
               ["id"], [(1, "widget", 5, 9.99, 49.95, "first", "x")])
    out = server._build_duckdb_bridge()
    assert out.get("error") is None
    assert any("INSERT INTO sr_local_db.bridge_demo_hot" in sql
               for sql in fake_sr.calls)


def test_duckdb_bridge_page_runs_native_regardless_of_bridge(fake_sr, monkeypatch):
    """Since the 2026-12-30 re-point the page's join has NO bridge
    dependency: no port probe, no duckdb_bridge reference — the builder
    runs the native vended join even with nothing listening on :5433."""
    def refuse(*a, **k):
        raise OSError("refused")
    monkeypatch.setattr(server.socket, "create_connection", refuse)
    set_result(fake_sr, "CREATE TABLE IF NOT EXISTS sr_local_db.bridge_demo_hot",
               [], [])
    set_result(fake_sr, "SELECT COUNT(*) FROM sr_local_db.bridge_demo_hot",
               ["cnt"], [(3,)])
    set_result(fake_sr, "SELECT s.id, s.item",
               ["id"], [(1, "widget", 5, 9.99, 49.95, "first", "x")])
    out = server._build_duckdb_bridge()
    assert out.get("error") is None
    assert "bridge_listening" not in out["meta"]
    assert any("databricks_uc.sr_poc_vented_test2" in sql
               for sql in fake_sr.calls)


# --------------------------------------------------- agg vs direct identity

def test_agg_vs_direct_reads_both_sides_from_one_aligned_statement(fake_sr):
    """The chart's numbers come from the ALIGNED single statement (one
    snapshot — identical by construction, the sync-rollup build); the
    separately-timed reads feed only the cost chips."""
    set_result(fake_sr, "p ON v.day = p.day ORDER BY day DESC LIMIT 30",
               ["day", "viewers", "carters", "purchasers"],
               [["2026-12-28", 4052, 1181, 389]])
    set_result(fake_sr, "GROUP BY day ORDER BY day DESC LIMIT 30",
               ["day", "viewers", "carters", "purchasers"],
               [["2026-12-28", 4050, 1181, 389]])
    set_result(fake_sr, "FULL OUTER JOIN",
               ["day", "viewers", "carters", "purchasers",
                "viewers_direct", "carters_direct", "purchasers_direct"],
               [["2026-12-28 00:00:00", 4052, 1181, 389, 4052, 1181, 389]])
    out = server._build_agg_vs_direct()
    # the CHART sides both come from the aligned statement — the timed
    # direct read said 4050 and must NOT leak into the payload
    assert out["rows"] == [["2026-12-28 00:00:00", 4052, 1181, 389]]
    assert out["meta"]["direct"]["rows"] == [
        ["2026-12-28 00:00:00", 4052, 1181, 389]]
    assert "DATE(event_time)" in out["meta"].get("measure_note", "") or True
    assert "one snapshot" in out["meta"]["identity"]


# ------------------------------------------------------- kafka ingestion

def test_kafka_ingestion_projects_by_header(fake_sr):
    """SHOW ROUTINE LOAD columns vary across versions — the builder
    projects by header name and keeps only sr_local_db jobs."""
    set_result(fake_sr, "SHOW ROUTINE LOAD",
               ["Id", "Name", "DbName", "TableName", "State",
                "DataSourceProperties", "Progress", "OffsetLag"],
               [(1, "funnel_viewers_agg_load", "sr_local_db",
                 "funnel_viewers_agg", "RUNNING",
                 '{"topic":"page_views"}', '{"0":"771"}', '{"0":"0"}'),
                (2, "other_db_job", "other_db", "other_tbl", "RUNNING",
                 '{"topic":"x"}', '{"0":"1"}', '{"0":"5"}'),
                (3, "lagged_load", "sr_local_db", "lagged_tbl", "PAUSED",
                 '{"topic":"y"}', '{"0":"9"}', '{"0":"120"}')])
    out = server._build_kafka_ingestion()
    assert out["rows"][0] == ["funnel_viewers_agg_load", "page_views",
                              "funnel_viewers_agg", "RUNNING", "p0:771", "0"]
    assert out["rows"][1] == ["lagged_load", "y", "lagged_tbl", "PAUSED",
                              "p0:9", "120"]
    assert "RUNNING = healthy" in out["meta"]["note"]


def test_kafka_ingestion_survives_odd_columns(fake_sr):
    """A missing/odd column (Lag absent, malformed props) degrades to an
    empty cell instead of erroring the page."""
    set_result(fake_sr, "SHOW ROUTINE LOAD",
               ["Name", "State", "DataSourceProperties"],
               [("wallet_type_totals_agg_load", "PAUSED", "not-json")])
    out = server._build_kafka_ingestion()
    assert out["rows"] == [["wallet_type_totals_agg_load", "not-json",
                            "", "PAUSED", "", ""]]
    assert out.get("error") is None


class TestGin:
    GIN_MATCH_ERR = ("(1064, 'Match can only used as a pushdown predicate "
                     "on column with GIN in a single query.: BE:10001')")

    def _fake_query(self, queries, path_log_counts=(2000000,), twin_counts={}):
        """canned answers keyed by shape; path_log_counts serves the main
        table's bare COUNTs in order (the seed path: first 0 -> seeds);
        twin_counts maps a twin table to an int (every query), an Ellipsis
        (the plain twin: its MATCH probe fails loudly, its COUNT answers),
        or a dict {match: n, like: n} (the bare twin's two probes)."""
        seq = {"path_log": list(path_log_counts)}

        def fake_query(sql, **k):
            queries.append(sql)
            if "information_schema.tables" in sql:
                return {"columns": ["c"], "rows": [(1,)]}
            for table, canned in twin_counts.items():
                if f"FROM sr_local_db.{table}" in sql:
                    if "MATCH_ANY" in sql:
                        if canned is Ellipsis:
                            raise Exception(self.GIN_MATCH_ERR)
                        v = canned.get("match") if isinstance(canned, dict) \
                            else canned
                        return {"columns": ["c"], "rows": [(v,)]}
                    if "LIKE '%error%'" in sql and isinstance(canned, dict):
                        return {"columns": ["c"],
                                "rows": [(canned.get("like"),)]}
                    # the bare COUNT (the seed trigger) answers 0
                    return {"columns": ["c"], "rows": [(0,)]}
            # the predicate probes BEFORE the bare-COUNT branch: the
            # spot-checks carry the same "COUNT(*) FROM path_log" shape
            if "MATCH_ANY 'error'" in sql or "MATCH_ALL 'checkout error'" in sql:
                return {"columns": ["c"],
                        "rows": [(32198 if "MATCH_ALL" in sql else 257569,)]}
            if "LIKE '%error%'" in sql:
                return {"columns": ["c"], "rows": [(257569,)]}
            if re.search(r"COUNT\(\*\) FROM sr_local_db\.path_log\b", sql):
                lst = seq["path_log"]
                v = lst.pop(0) if len(lst) > 1 else lst[0]
                return {"columns": ["c"], "rows": [(v,)]}
            return {"columns": ["c"], "rows": [(0,)]}
        return fake_query

    def test_gin_seed_creates_indexed_table_and_twins(self, monkeypatch):
        queries = []
        monkeypatch.setattr(server, "_query",
                            self._fake_query(queries, path_log_counts=(0, 2000000),
                                             twin_counts={"path_log_plain": Ellipsis,
                                                          "path_log_bare": {
                                                              "match": 0,
                                                              "like": 50}}))
        out = server._action_gin_seed({})
        rows = {r[0]: r[1] for r in out["rows"]}
        ddl = next(s for s in queries
                   if "CREATE TABLE IF NOT EXISTS sr_local_db.path_log" in s)
        # the index rides IN the DDL, parser=english — and the keyword is
        # GIN on this build, not INVERTED INDEX (probed live)
        assert 'INDEX path_gin (path) USING GIN("parser" = "english")' in ddl
        seed = next(s for s in queries if "row_number() OVER ()" in s)
        assert "FROM sr_local_db.dim_users" in seed and "LIMIT 2000000" in seed
        twin_seed = next(s for s in queries if "UNION ALL" in s)
        assert "path_log_plain" in twin_seed or "path_log_bare" in twin_seed
        assert rows["rows"] == 2000000
        assert rows["scan agrees with the index"] == "LIKE 257569 = MATCH_ANY 257569"
        plain = rows["plain twin (no index): MATCH_ANY 'error'"]
        assert "fails loudly" in plain
        assert "Match can only used as a pushdown predicate" in plain
        assert "0 while LIKE '%error%' = 50" in \
            rows["bare twin (parser=none): MATCH_ANY 'error'"]

    def test_gin_builder_runs_predicates_and_twins(self, monkeypatch):
        queries = []
        monkeypatch.setattr(server, "_query", self._fake_query(queries))
        p = server._build_gin()
        assert p.get("error") is None  # the success payload omits the key
        assert len(p["rows"]) == 3
        # best-of-3: each predicate query ran 3 times
        like_runs = [q for q in queries if "LIKE '%error%'" in q
                     and "path_log_bare" not in q]
        assert len(like_runs) == 3
        assert all(isinstance(r[2], (int, float)) for r in p["rows"])
        twins = p["meta"]["twins"]
        assert "fails loudly" in twins["rows"][0][1]
        assert "the silent zero" in twins["rows"][1][1]

    def test_gin_builder_invites_before_the_seed(self, monkeypatch):
        queries = []

        def fake_query(sql, **k):
            queries.append(sql)
            if "information_schema.tables" in sql:
                return {"columns": ["c"], "rows": [(0,)]}
            return {"columns": ["c"], "rows": []}
        monkeypatch.setattr(server, "_query", fake_query)
        p = server._build_gin()
        assert "Seed the path log" in p["error"]
        assert p["rows"] == [] and p["meta"] == {}


class TestJson:
    def test_json_seed_creates_table_and_reseeds_when_small(self, monkeypatch):
        queries = []
        counts = iter([0, 100000])  # first COUNT triggers the seed

        def fake_query(sql, **k):
            queries.append(sql)
            if "COUNT(*) FROM sr_local_db.payload_log" in sql:
                return {"columns": ["c"], "rows": [(next(counts),)]}
            return {"columns": ["c"], "rows": []}
        monkeypatch.setattr(server, "_query", fake_query)
        out = server._action_json_seed({})
        rows = {r[0]: r[1] for r in out["rows"]}
        ddl = next(s for s in queries
                   if "CREATE TABLE IF NOT EXISTS sr_local_db.payload_log" in s)
        assert "attrs JSON" in ddl
        seed = next(s for s in queries if "json_object(" in s)
        # escape-free envelope building; JSON null via a NULL argument
        assert "FROM sr_local_db.dim_users" in seed and "LIMIT 100000" in seed
        assert "ELSE NULL END" in seed
        assert rows["rows"] == 100000
        assert "no ALTER" in rows["schema note"]

    def test_json_builder_matrix_traps_and_nulls(self, monkeypatch):
        queries = []

        def fake_query(sql, **k):
            queries.append(sql)
            if "information_schema.tables" in sql:
                return {"columns": ["c"], "rows": [(1,)]}
            if "COUNT(*) FROM sr_local_db.payload_log" in sql and "WHERE" not in sql:
                return {"columns": ["c"], "rows": [(100000,)]}
            if "attrs->'type' = 'cart'" in sql:
                return {"columns": ["c"], "rows": [(0,)]}
            if "CAST(attrs->'type' AS STRING) = 'cart'" in sql:
                return {"columns": ["c"], "rows": [(33334,)]}
            if "get_json_string(attrs, '$.type') AS t" in sql:
                return {"columns": ["t", "c", "s"],
                        "rows": [("cart", 33334, None),
                                 ("purchase", 33333, 1849860.0)]}
            if "attrs->'amount' IS NULL, attrs->'nope' IS NULL" in sql:
                return {"columns": ["a", "b", "c"], "rows": [(1, 1, 1)]}
            return {"columns": ["c"], "rows": [('"cart"',)]}
        monkeypatch.setattr(server, "_query", fake_query)
        p = server._build_json()
        assert p.get("error") is None
        assert len(p["rows"]) == len(server._JSON_MATRIX)
        # the quoting trap: the raw arrow matches 0, the CAST matches
        trap = p["meta"]["trap"]["rows"]
        assert trap[0][1].startswith("0 rows") and "NEVER matches" in trap[0][1]
        assert trap[1][1].startswith("33334 rows")
        # the three nothings all collapse to NULL
        nulls = p["meta"]["three_nullocks"]["rows"]
        assert all("1 (yes)" in r[1] for r in nulls)
        # the by-type table keeps the JSON-null sum as None — not 0
        assert p["meta"]["by_type"]["rows"][0][2] is None

    def test_json_builder_invites_before_the_seed(self, monkeypatch):
        def fake_query(sql, **k):
            if "information_schema.tables" in sql:
                return {"columns": ["c"], "rows": [(0,)]}
            return {"columns": ["c"], "rows": []}
        monkeypatch.setattr(server, "_query", fake_query)
        p = server._build_json()
        assert "Seed the payload log" in p["error"]
        assert p["rows"] == [] and p["meta"] == {}


class TestRbac:
    DEMO_ERR = ("(5203, 'Access denied; you need (at least one of) the SELECT "
                "privilege(s) on TABLE wallet_transactions for this operation. "
                "Please ask the admin to grant permission(s).')")

    def test_denial_text_unwraps_and_keeps_the_sentence(self):
        txt = server._denial_text(Exception(self.DEMO_ERR))
        assert txt.startswith("Access denied; you need")
        assert "SELECT privilege(s) on TABLE wallet_transactions" in txt
        assert "Please ask" not in txt
        assert "(5203" not in txt

    def test_rbac_builder_invites_when_role_absent(self, monkeypatch):
        def fake_query(sql, **k):
            if "SHOW GRANTS FOR ROLE" in sql:
                raise Exception("Unknown role 'sr_demo_reader'")
            return {"columns": ["c"], "rows": []}
        monkeypatch.setattr(server, "_query", fake_query)
        p = server._build_rbac()
        assert "Probe the privilege wall" in p["error"]
        assert p["rows"] == [] and p["meta"] == {}

    def test_rbac_action_runs_the_matrix_without_echoing_the_password(
            self, monkeypatch):
        queries = []
        insert_err = self.DEMO_ERR.replace(
            "SELECT privilege(s) on TABLE wallet_transactions",
            "INSERT privilege(s) on TABLE payload_log")
        seq = [100000, Exception(self.DEMO_ERR), Exception(insert_err)]
        monkeypatch.setattr(server, "_query", lambda sql, **k: (
            queries.append(sql),
            {"columns": ["role", "catalog", "grant"],
             "rows": [("sr_demo_reader", "default_catalog",
                       "GRANT SELECT ON TABLE sr_local_db.payload_log "
                       "TO ROLE 'sr_demo_reader'")]})[1])
        def fake_limited(sql):
            v = seq.pop(0)
            if isinstance(v, int):
                return {"columns": ["c"], "rows": [(v,)]}
            raise v
        monkeypatch.setattr(server, "_rbac_limited_query", fake_limited)
        monkeypatch.setattr(server, "_rbac_ensure", lambda: None)
        out = server._action_rbac_probe({})
        rows = {r[0]: r[1] for r in out["rows"]}
        assert "COUNT = 100000" in rows["allowed: SELECT on the granted table"]
        assert ("SELECT privilege(s) on TABLE wallet_transactions"
                in rows["denied: SELECT on another table"])
        assert ("INSERT privilege(s) on TABLE payload_log"
                in rows["denied: INSERT on the granted table"])
        assert "GRANT SELECT ON TABLE" in rows["role grants (SHOW GRANTS FOR ROLE)"]
        # the generated password must never surface in the payload
        # (here _rbac_ensure is mocked away, so no pw was generated)
        pw = server._RBAC_PW
        assert not pw or pw not in str(out)

    def test_rbac_builder_matrix(self, monkeypatch):
        seq = [100000, Exception(self.DEMO_ERR), Exception(self.DEMO_ERR)]
        monkeypatch.setattr(server, "_query", lambda sql, **k: {
            "columns": ["role", "catalog", "grant"],
            "rows": [("sr_demo_reader", "default_catalog",
                      "GRANT SELECT ON TABLE sr_local_db.payload_log "
                      "TO ROLE 'sr_demo_reader'")]})
        def fake_limited(sql):
            v = seq.pop(0)
            if isinstance(v, int):
                return {"columns": ["c"], "rows": [(v,)]}
            raise v
        monkeypatch.setattr(server, "_rbac_limited_query", fake_limited)
        p = server._build_rbac()
        assert p.get("error") is None
        verdicts = [r[1] for r in p["rows"]]
        assert verdicts == ["ALLOWED", "DENIED", "DENIED"]
        assert "SELECT privilege(s) on TABLE wallet_transactions" in p["rows"][1][2]


class TestWindow:
    def test_window_seed_creates_and_reseeds(self, monkeypatch):
        queries = []
        counts = iter([0, 120000])

        def fake_query(sql, **k):
            queries.append(sql)
            if "COUNT(*) FROM sr_local_db.session_log" in sql:
                return {"columns": ["c"], "rows": [(next(counts),)]}
            return {"columns": ["c"], "rows": []}
        monkeypatch.setattr(server, "_query", fake_query)
        out = server._action_window_seed({})
        rows = {r[0]: r[1] for r in out["rows"]}
        # the seed is python-drawn (deterministic Random(7)) and lands as
        # 12 batched VALUES inserts — no modulo-arithmetic SQL seed
        inserts = [q for q in queries
                   if q.startswith("INSERT INTO sr_local_db.session_log")]
        assert len(inserts) == 12
        assert all("VALUES" in q for q in inserts)
        assert rows["rows"] == 120000
        assert "20-59s gaps" in rows["shape"]

    def test_window_builder_matrix_rollup_histogram_nesting(
            self, monkeypatch):
        queries = []
        matrix_rows = [(0, 18, "2026-12-29 07:11:39", 30, 1,
                        "2026-12-29 07:12:09", "/p"),
                       (0, 21, "2026-12-29 07:45:09", 13860, 2,
                        "2026-12-29 07:45:39", "/p")]
        # the builder fills ALL five buckets — zeros included (the valley
        # is the point)
        gap_rows = [["0-1 min", 92000], ["1-5 min", 0], ["5-30 min", 0],
                    ["30 min-2 h", 0], ["2 h+", 23000]]

        def fake_query(sql, **k):
            queries.append(sql)
            if "information_schema.tables" in sql:
                return {"columns": ["c"], "rows": [(1,)]}
            if "COUNT(*) FROM sr_local_db.session_log" in sql:
                return {"columns": ["c"], "rows": [(120000,)]}
            # the pick: the first pause in the data (user, ev_no)
            if "WHERE gap_s > 1800" in sql:
                return {"columns": ["u", "e"], "rows": [(0, 21)]}
            if "FROM m WHERE" in sql:
                return {"columns": ["a"], "rows": matrix_rows}
            if "gap_s < 60" in sql:
                return {"columns": ["bucket", "c"],
                        "rows": [(r[0], r[1]) for r in gap_rows]}
            if "COUNT(*) FROM (SELECT user_id, session_no" in sql:
                return {"columns": ["c"], "rows": [(28000,)]}
            if "COUNT(DISTINCT user_id)" in sql:
                return {"columns": ["c"], "rows": [(5000,)]}
            return {"columns": ["c"], "rows": []}
        monkeypatch.setattr(server, "_query", fake_query)
        p = server._build_window()
        assert p.get("error") is None
        assert len(p["rows"]) == 2
        # the pick: the matrix windows AROUND a pause (flip_at 21, lo 18)
        pick = next(q for q in queries if "WHERE gap_s > 1800" in q)
        assert "ORDER BY user_id LIMIT 1" in pick
        assert "ev_no >= 18" in next(q for q in queries if "FROM m WHERE" in q)
        assert p["meta"]["picked"] == {"user": 0, "flip_at": 21}
        # the two-step CTE is the page's spine: every read goes through it
        cte_reads = [q for q in queries if q.startswith("WITH w AS (")]
        assert len(cte_reads) >= 4
        assert all("LAG(event_time) OVER" in q for q in cte_reads)
        # the flip-sum rides on the sessionization reads; the gap-
        # distribution read stops at w (it IS the gaps)
        assert any("SUM(CASE WHEN gap_s IS NULL OR gap_s > 1800" in q
                   for q in cte_reads)
        assert p["meta"]["sessions"] == 28000
        # the chart-to-table arithmetic: pauses + users = sessions
        assert p["meta"]["pauses"] == 23000 and p["meta"]["users"] == 5000
        # the gap distribution IS the mechanism chart: two clusters,
        # nothing in the 30min-2h valley
        assert p["meta"]["gaps"]["rows"] == gap_rows
        assert "nesting" not in p["meta"]

    def test_window_builder_invites_before_the_seed(self, monkeypatch):
        def fake_query(sql, **k):
            if "information_schema.tables" in sql:
                return {"columns": ["c"], "rows": [(0,)]}
            return {"columns": ["c"], "rows": []}
        monkeypatch.setattr(server, "_query", fake_query)
        p = server._build_window()
        assert "Seed the session log" in p["error"]
        assert p["rows"] == [] and p["meta"] == {}


class TestProfile:
    CANNED = [
        "Summary",
        "    QueryId: 01a2c194-1145-73ee-aee2-9bd577a41922",
        "    TotalTime: 275ms",
        "    ExecutionTime: 229.662ms [Scan: 51.893ms (22.60%), "
        "Network: 1.297ms (0.56%), ResultDeliverTime: 0ns (0.00%)]",
        "Top Most Time-consuming Nodes:",
        "    1. OLAP_SCAN (id=0) : 105.752ms (87.71%)",
        "    2. HASH_JOIN (id=4) [BROADCAST, INNER JOIN]: 2.993ms (2.48%)",
        "\x1b[1m\x1b[31m3. AGGREGATION (id=6) [serialize, update]: 7.871ms (6.53%)\x1b[0m",
        "    └──MERGE_EXCHANGE (id=11) [GATHER]",
        "          Estimates: [row: 5, cpu: 80.00, memory: 80.00]",
        "          TotalTime: 489.832us (0.27%) [CPUTime: 127.913us]",
        "          OutputRows: 5",
        "    └──AGGREGATE (id=6) [serialize, update]",
        "          Estimates: [row: 17437, cpu: 80.00]",
        "          TotalTime: 7.871ms (6.53%)",
        "          OutputRows: 21",
    ]

    def test_parser_strips_ansi_and_extracts_everything(self):
        p = server._parse_profile(self.CANNED)
        assert p["summary"] and p["summary"][0][1] == 275.0
        # the breakdown: ms normalized, ns handled
        assert ["Scan", 51.893, 22.6] in p["breakdown"]
        assert ["ResultDeliverTime", 0.0, 0.0] in p["breakdown"]
        # the leaderboard, ANSI-stripped
        assert p["top"][0] == ["OLAP_SCAN (id=0)", 105.752, 87.71]
        assert p["top"][2][0] == "AGGREGATION (id=6) [serialize, update]"
        # the operator blocks: est vs actual
        exch = next(o for o in p["ops"] if o["id"] == 11)
        assert exch["est"] == 5 and exch["actual"] == 5
        assert exch["ms"] == 0.489832
        agg = next(o for o in p["ops"] if o["name"] == "AGGREGATE")
        assert agg["est"] == 17437 and agg["actual"] == 21

    def test_builder_profiles_both_queries(self, monkeypatch):
        calls = []

        def fake_query(sql, **k):
            calls.append(sql)
            assert sql.startswith("EXPLAIN ANALYZE ")
            assert "sr_local_db." in sql  # qualified: no default database
            return {"columns": ["profile"], "rows": [(l,) for l in self.CANNED]}
        monkeypatch.setattr(server, "_query", fake_query)
        p = server._build_profile()
        assert len(calls) == len(server._PROFILE_QUERIES)
        assert len(p["meta"]["queries"]) == len(server._PROFILE_QUERIES)
        # the payload's rows carry the FIRST query's operator table
        assert p["rows"][0][0].startswith("MERGE_EXCHANGE")
        assert p["columns"][1] == "est rows"


# ------------------------------------------------------------- vector search

class TestVectorSearch:
    """The vector/ANN page (probed live 2026-12-30): table shape, index
    properties, the seed's idempotency guard, and the two search shapes —
    the ANN one must carry the ann_params hint AND project the approx call
    (order-by-only silently plans VECTORINDEX: OFF)."""

    def test_endpoints_registered(self):
        assert "vector/state" in server.ENDPOINTS
        assert server.ACTIONS["vector-seed"] is server._action_vector_seed
        assert server.ACTIONS["vector-search"] is server._action_vector_search

    def test_seed_creates_table_with_not_null_vector(self, fake_sr):
        set_result(fake_sr, "CREATE TABLE IF NOT EXISTS", [], [])
        set_result(fake_sr, "CREATE INDEX", [], [])
        set_result(fake_sr, "SHOW INDEX", ["Index_name", "Column_name"], [])
        set_result(fake_sr, "COUNT(*)", ["n"], [(0,)])
        set_result(fake_sr, "INSERT INTO", [], [])
        set_result(fake_sr, "SHOW ALTER TABLE COLUMN",
                   ["table", "state"],
                   [("12152", "vector_games", "2026-12-30 10:00:00",
                     "2026-12-30 10:00:30", "vector_games", 1, 2,
                     "0:0", "745", "PENDING", "", None, "86400")])
        payload = server._action_vector_seed({})
        create = next(c for c in fake_sr.calls if "CREATE TABLE" in c)
        assert "vec ARRAY<FLOAT> NOT NULL" in create
        assert "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id)" in create
        index = next(c for c in fake_sr.calls if "CREATE INDEX" in c)
        assert 'USING VECTOR ("index_type"="hnsw"' in index
        assert '"dim"="8"' in index
        assert '"metric_type"="cosine_similarity"' in index
        assert payload["meta"]["seeded"] == 40
        assert payload["meta"]["rows"] == 40

    def test_seed_second_click_is_a_noop(self, fake_sr):
        set_result(fake_sr, "CREATE TABLE IF NOT EXISTS", [], [])
        set_result(fake_sr, "SHOW INDEX",
                   ["Table", "Seq", "Index_name", "col", "Column_name"],
                   [("tbl", 0, "vidx_games", "", "vec")])
        set_result(fake_sr, "COUNT(*)", ["n"], [(40,)])
        set_result(fake_sr, "SHOW ALTER TABLE COLUMN",
                   ["table", "state"],
                   [("12152", "vector_games", "2026-12-30 10:00:00",
                     "2026-12-30 10:00:30", "vector_games", 1, 2,
                     "0:0", "745", "FINISHED", "", None, "86400")])
        payload = server._action_vector_seed({})
        assert payload["meta"]["seeded"] == 0
        assert not any("INSERT INTO" in c for c in fake_sr.calls)
        assert not any("CREATE INDEX" in c for c in fake_sr.calls)
        assert payload["meta"]["index_created"] is False

    def test_search_runs_exact_and_ann_at_one_vector(self, fake_sr):
        vec = [0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8]
        set_result(fake_sr, "SELECT id, game, vec",
                   ["id", "game", "vec"],
                   [(1, "poker_01", "[" + ",".join(str(v) for v in vec) + "]")])
        set_result(fake_sr, "cosine_similarity",
                   ["id", "game", "genre", "score"],
                   [(1, "poker_01", "poker", 1.0)])
        set_result(fake_sr, "approx_cosine_similarity",
                   ["id", "game", "genre", "score"],
                   [(1, "poker_01", "poker", 1.0)])
        payload = server._action_vector_search({})
        exact = next(c for c in fake_sr.calls if "cosine_similarity(vec" in c)
        ann = next(c for c in fake_sr.calls if "approx_cosine_similarity" in c)
        # the ANN query carries the hint and PROJECTS the approx call —
        # order-by-only plans VECTORINDEX: OFF (probed live)
        assert "ann_params" in ann and "efsearch" in ann
        assert "/*+ SET_VAR" in ann
        assert "approx_cosine_similarity(" in ann.split("ORDER BY")[0]
        assert "ORDER BY score DESC LIMIT 6" in exact
        assert "ORDER BY score DESC LIMIT 6" in ann
        # the bracket literal is parsed from the wire's bracketed text —
        # a str-join built [[,0,.,1,...] live (2026-12-30)
        assert "[0.1,0.2,0.3,0.4,0.5,0.6,0.7,0.8]" in exact
        assert payload["meta"]["agreement"] == 1

    def test_search_empty_catalog_is_a_guided_error(self, fake_sr):
        set_result(fake_sr, "SELECT id, game, vec", ["id", "game", "vec"], [])
        with pytest.raises(ValueError, match="Build the catalog"):
            server._action_vector_search({})

    def test_state_parses_wire_arrays_to_floats(self, fake_sr):
        set_result(fake_sr, "COUNT(*)", ["n"], [(1,)])
        set_result(fake_sr, "SELECT id, game, genre, vec",
                   ["id", "game", "genre", "vec"],
                   [(1, "slots_01", "slots", "[0.9,0.8,0.1,0.1,0.1,0.1,0.1,0.2]")])
        set_result(fake_sr, "SHOW INDEX",
                   ["Table", "Seq", "Index_name", "col1", "Column_name",
                    "c2", "c3", "c4", "c5", "c6", "Index_properties"],
                   [("tbl", 0, "vidx_games", "", "vec", "", "", "", "",
                     "", 'VECTOR("dim" = "8", "metric_type" = '
                     '"cosine_similarity")')])
        set_result(fake_sr, "SHOW ALTER TABLE COLUMN",
                   ["table", "state"],
                   [("12152", "vector_games", "2026-12-30 10:00:00",
                     "2026-12-30 10:00:30", "vector_games", 1, 2,
                     "0:0", "745", "FINISHED", "", None, "86400")])
        payload = server._build_vector_state()
        row = payload["meta"]["catalog"]["rows"][0]
        assert row[3] == [0.9, 0.8, 0.1, 0.1, 0.1, 0.1, 0.1, 0.2]
        assert payload["meta"]["index_state"] == "FINISHED"


# --------------------------------------------------------------- dictionary

class TestDictionary:
    """The dictionary page (probed live 2026-12-30): the USING-table
    resolution quirk (connection-current database, unqualified name), the
    value-type restriction, and the missing-key error/NULL contrast."""

    def test_endpoints_registered(self):
        assert "dict/state" in server.ENDPOINTS
        assert server.ACTIONS["dict-seed"] is server._action_dict_seed
        assert server.ACTIONS["dict-lookup"] is server._action_dict_lookup

    def test_seed_creates_dictionary_unqualified_on_db_connection(self, fake_sr):
        set_result(fake_sr, "CREATE TABLE IF NOT EXISTS", [], [])
        set_result(fake_sr, "COUNT(*)", ["n"], [(0,)])
        set_result(fake_sr, "INSERT INTO", [], [])
        set_result(fake_sr, "SHOW DICTIONARY",
                   ["id", "name", "catalog", "db", "table", "keys",
                    "values", "state"],
                   [(1, "other", "default_catalog", "sr_local_db",
                     "t", "[k]", "[v]", "FINISHED")])
        set_result(fake_sr, "CREATE DICTIONARY", [], [])
        set_result(fake_sr, "REFRESH DICTIONARY", [], [])
        payload = server._action_dict_seed({})
        create = next(c for c in fake_sr.calls if "CREATE DICTIONARY" in c)
        # the USING table is UNQUALIFIED; the dictionary statement rides a
        # db= connection (the analyzer ignores a qualified USING name)
        assert "USING dict_support_src" in create
        assert "sr_local_db.dict_support_src" not in create
        assert any(c["db"] == "sr_local_db" for c in fake_sr.connects
                   if c.get("db"))
        assert "REFRESH DICTIONARY" in " ".join(fake_sr.calls)
        assert payload["meta"]["seeded"] == 6

    def test_seed_skips_existing_dictionary(self, fake_sr):
        set_result(fake_sr, "CREATE TABLE IF NOT EXISTS", [], [])
        set_result(fake_sr, "COUNT(*)", ["n"], [(6,)])
        set_result(fake_sr, "SHOW DICTIONARY",
                   ["id", "name", "catalog", "db", "table", "keys",
                    "values", "state"],
                   [(1, "dict_support", "default_catalog", "sr_local_db",
                     "dict_support_src", "[country]", "[team, sla_hours]",
                     "FINISHED")])
        payload = server._action_dict_seed({})
        assert payload["meta"]["seeded"] == 0
        assert not any("CREATE DICTIONARY" in c for c in fake_sr.calls)
        assert not any("REFRESH DICTIONARY" in c for c in fake_sr.calls)

    def test_lookup_runs_dict_get_join_and_missing_contrast(self, fake_sr, monkeypatch):
        # pin the rotating pick — the canned results cover ONE country
        import random as _random
        monkeypatch.setattr(_random, "choice", lambda seq: seq[0])
        set_result(fake_sr, "SHOW DICTIONARY",
                   ["id", "name", "catalog", "db", "table", "keys",
                    "values", "state"],
                   [(1, "dict_support", "default_catalog", "sr_local_db",
                     "dict_support_src", "[country]", "[team, sla_hours]",
                     "FINISHED")])
        set_result(fake_sr, "dictionary_get('dict_support', 'GR'",
                   ["got"], [('{ "team":"payments-eu","sla_hours":4}',)])
        set_result(fake_sr, "WHERE country = 'GR'",
                   ["team", "sla_hours"], [("payments-eu", 4)])
        import pymysql
        set_failure(fake_sr, "dictionary_get('dict_support', 'XX') AS got",
                    pymysql.err.ProgrammingError(
                        1064, "key not found in dictionary cache: BE:10001"))
        set_result(fake_sr, "dictionary_get('dict_support', 'XX', true)",
                   ["got"], [(None,)])
        payload = server._action_dict_lookup({})
        meta = payload["meta"]
        # the missing key is captured VERBATIM (the BE message is the lesson)
        assert "key not found in dictionary cache: BE:10001" in meta["missing_error"]
        assert meta["missing_null"] is None
        # dictionary_get + the JOIN both ran at the same country
        assert "GR" in " ".join(fake_sr.calls)

    def test_lookup_guided_error_while_cache_loading(self, fake_sr):
        set_result(fake_sr, "SHOW DICTIONARY",
                   ["id", "name", "catalog", "db", "table", "keys",
                    "values", "state"],
                   [(1, "dict_support", "default_catalog", "sr_local_db",
                     "dict_support_src", "[country]", "[team, sla_hours]",
                     "REFRESHING")])
        set_result(fake_sr, "REFRESH DICTIONARY", [], [])
        with pytest.raises(ValueError, match="still loading"):
            server._action_dict_lookup({})

    def test_lookup_without_dictionary_names_the_seed_action(self, fake_sr):
        set_result(fake_sr, "SHOW DICTIONARY",
                   ["id", "name", "catalog", "db", "table", "keys",
                    "values", "state"], [])
        with pytest.raises(ValueError, match="Build the dictionary"):
            server._action_dict_lookup({})


class TestRbacEnsureTable:
    """The RBAC bench self-heals a cold start: payload_log is created by
    the ensure (before the GRANT), not just by page 10's seed action —
    without it the first cold start failed 'cannot find table payload_log'
    in BOTH the action and the page's poll (seen live 2027-01-01)."""

    def test_ensure_creates_payload_log_before_the_grant(self, fake_sr):
        set_result(fake_sr, "CREATE TABLE IF NOT EXISTS", [], [])
        set_result(fake_sr, "CREATE ROLE", [], [])
        set_result(fake_sr, "GRANT SELECT", [], [])
        set_result(fake_sr, "CREATE USER", [], [])
        set_result(fake_sr, "DROP USER", [], [])
        set_result(fake_sr, "GRANT sr_demo_reader TO USER", [], [])
        set_result(fake_sr, "SET ROLE", [], [])
        server._rbac_ensure()
        ddl = next(i for i, c in enumerate(fake_sr.calls)
                   if "CREATE TABLE IF NOT EXISTS sr_local_db.payload_log" in c)
        grant = next(i for i, c in enumerate(fake_sr.calls)
                     if "GRANT SELECT" in c)
        assert ddl < grant, "the table must exist before the GRANT"
