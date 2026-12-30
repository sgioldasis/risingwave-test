{#
  Macro: create_checkpoint_task
  Purpose: the INCREMENTAL checkpoint for the live-vs-cached serving view —
  an SR-local PRIMARY KEY table that the same closed-window pipeline the
  watermark task uses keeps up to date every minute. Where the async MV
  (mv_unified_funnel_summary) re-reads the FULL Databricks table on every
  refresh (13-117s, latency-bound), this table absorbs each closed window
  as an upsert — zero Databricks reads, the edge moves every minute.

  Three idempotent steps, every dbt run:
  1. CREATE TABLE IF NOT EXISTS — PK (window_start, country): the key IS
     the dedup, so re-runs and retries are no-ops.
  2. Backfill from the MV (SR-local, never Databricks): the MV already
     holds the lake's deduplicated history + its refresh-time tail — the
     cheapest seed for a fresh checkpoint. NOT EXISTS per row, so it only
     ever adds windows the checkpoint lacks.
  3. SUBMIT TASK (every 1 minute) — upserts closed windows from
     funnel_summary_direct, the same source and cutoff the watermark task
     uses for the lake. PK upsert = idempotent; the MAX watermark keeps
     each tick cheap.

  The task lives in the FE (same rationale as create_watermark_task): the
  checkpoint keeps updating even with Dagster down, and demo resets
  self-heal on the next dbt run.
#}

{% macro create_checkpoint_table() %}
    {# The table ONLY — dependency-free and idempotent, so on-run-start can
       call it BEFORE the models build: dashboard_funnel_serving_cached_direct
       references this table and SR validates referenced tables at CREATE
       VIEW, while the task/backfill hook fires on-run-end. On a cold stack
       that ordering killed the whole unified-asset step ("Unknown table
       'sr_local_db.funnel_serving_checkpoint'", live 2026-12-30). #}
    {% set create_sql %}
        {# SR's PK rule: the key columns must be FIRST in the schema, in
           the key's order — hence window_start, country leading #}
        CREATE TABLE IF NOT EXISTS sr_local_db.funnel_serving_checkpoint (
            window_start DATETIME NOT NULL,
            country VARCHAR(2) NOT NULL,
            window_end DATETIME,
            viewers BIGINT,
            carters BIGINT,
            purchasers BIGINT,
            view_to_cart_rate DOUBLE,
            cart_to_buy_rate DOUBLE
        ) PRIMARY KEY (window_start, country)
        DISTRIBUTED BY HASH(window_start)
    {% endset %}
    {% do run_query(create_sql) %}
{% endmacro %}

{% macro create_checkpoint_task() %}
    {% set task_name = 'sr_local_db.funnel_serving_checkpoint_refresh' %}
    {% set table = 'sr_local_db.funnel_serving_checkpoint' %}
    {% set source_view = 'sr_local_db.funnel_summary_direct' %}
    {% set mv = 'sr_local_db.mv_unified_funnel_summary' %}

    {% if execute %}
        {# the task's body reads source_view — skip on fresh/reordered runs
           (same SHOW TABLES guard as create_watermark_task) #}
        {% set exists_result = run_query("SHOW TABLES FROM sr_local_db LIKE 'funnel_summary_direct'") %}
        {% set view_exists = exists_result | length > 0 %}

        {% if view_exists %}
    {# the table exists by now (on-run-start created it) — call again as
       belt-and-braces (idempotent) #}
    {% do create_checkpoint_table() %}

    {# seed from the MV (SR-local) when it exists — one NOT EXISTS-guarded
       pass, so it backfills a fresh checkpoint and no-ops afterwards #}
    {% set mv_result = run_query("SHOW TABLES FROM sr_local_db LIKE 'mv_unified_funnel_summary'") %}
    {% set mv_exists = mv_result | length > 0 %}
    {% if mv_exists %}
    {% set backfill_sql %}
        INSERT INTO {{ table }}
        SELECT m.window_start, m.country, m.window_end, m.viewers,
               m.carters, m.purchasers, m.view_to_cart_rate, m.cart_to_buy_rate
        FROM {{ mv }} m
        WHERE NOT EXISTS (
            SELECT 1 FROM {{ table }} t
            WHERE t.window_start = m.window_start AND t.country = m.country)
    {% endset %}
    {% do run_query(backfill_sql) %}
    {% endif %}

    {% set drop_sql %}
        DROP TASK IF EXISTS {{ task_name }}
    {% endset %}
    {% do run_query(drop_sql) %}

    {% set submit_sql %}
        SUBMIT TASK {{ task_name }} SCHEDULE EVERY(INTERVAL 1 MINUTE) AS
        INSERT INTO {{ table }}
        SELECT
            v.window_start,
            v.country,
            v.window_end,
            v.viewers,
            v.carters,
            v.purchasers,
            v.view_to_cart_rate,
            v.cart_to_buy_rate
        FROM {{ source_view }} v
        WHERE v.window_start > COALESCE(
                (SELECT MAX(window_start) FROM {{ table }}),
                TIMESTAMP('1970-01-01 00:00:00'))
          AND v.window_start < DATE_SUB(CURRENT_TIMESTAMP(), INTERVAL 3 MINUTE)
    {% endset %}
    {% do run_query(submit_sql) %}

    {{ log("✓ checkpoint task 'funnel_serving_checkpoint_refresh' recreated (every 1 minute)", info=True) }}
        {% else %}
    {{ log("⚠ view sr_local_db.funnel_summary_direct does not exist yet -- checkpoint task not (re)created this run", info=True) }}
        {% endif %}
    {% endif %}
{% endmacro %}
