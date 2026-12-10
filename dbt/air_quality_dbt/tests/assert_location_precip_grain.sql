-- stg_location_precip_daily must have exactly one row per location and date.
-- A repeat would multiply rows in fct_location_daily. The test passes when no rows return.

SELECT
    location_id,
    measurement_date,
    COUNT(*) AS row_count
FROM {{ ref('stg_location_precip_daily') }}
GROUP BY 1, 2
HAVING COUNT(*) > 1