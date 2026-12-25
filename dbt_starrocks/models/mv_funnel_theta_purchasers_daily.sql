{{
  config(
    materialized='materialized_view',
    distributed_by=['day'],
    refresh_method="ASYNC EVERY (INTERVAL 1 MINUTE)",
    post_hook="REFRESH MATERIALIZED VIEW {{ this }} WITH SYNC MODE;"
  )
}}

-- Approximate-aggregates demo, THETA side (2026-12-25, SR 4.2.1): daily
-- purchasers as a DataSketches THETA sketch -- the second half of the
-- funnel-overlap story (see mv_funnel_theta_viewers_daily.sql for why
-- theta exists alongside BITMAP/HLL: only theta sketches can INTERSECT,
-- which is what "viewed AND bought" needs).
SELECT
  DATE(event_time) AS day,
  ds_theta_accumulate(user_id) AS purchasers_theta
FROM {{ ref('purchases_direct') }}
WHERE user_id IS NOT NULL
GROUP BY day
