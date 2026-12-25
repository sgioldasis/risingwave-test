{{
  config(
    materialized='materialized_view',
    distributed_by=['day'],
    refresh_method="ASYNC EVERY (INTERVAL 1 MINUTE)",
    post_hook="REFRESH MATERIALIZED VIEW {{ this }} WITH SYNC MODE;"
  )
}}

-- Approximate-aggregates demo, THETA side (2026-12-25, SR 4.2.1): daily
-- viewers of the direct-Kafka hot path as a DataSketches THETA sketch.
--
-- Why a third sketch: BITMAP and HLL answer "how many DISTINCT" but only
-- BITMAP can INTERSECT two sets exactly (and its memory grows with
-- cardinality), while HLL sketches cannot be intersected at all -- union
-- is the only merge HLL supports. Theta sketches are fixed-size like HLL
-- AND support INTERSECT, so the funnel overlap ("users who viewed AND
-- bought") becomes estimable from stored sketches: per-day viewer and
-- purchaser sketches (this MV + mv_funnel_theta_purchasers_daily),
-- intersected at query time with ds_theta_intersect and sized with
-- ds_theta_estimate.
--
-- These are SR 4.2's DataSketches Theta functions (ds_theta_accumulate as
-- an MV-able aggregate, confirmed live on 4.2.1) -- the reason the
-- approximate-distincts page can grow this story at all.
SELECT
  DATE(event_time) AS day,
  ds_theta_accumulate(user_id) AS viewers_theta
FROM {{ ref('page_views_direct') }}
WHERE user_id IS NOT NULL
GROUP BY day
