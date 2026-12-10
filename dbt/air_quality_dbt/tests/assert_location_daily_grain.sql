-- fct_location_daily must have exactly one row per location and date.
-- The test passes when this query returns no rows.

SELECT
    location_id,
    measurement_date,
    COUNT(*) AS row_count
FROM {{ ref('fct_location_daily') }}
GROUP BY 1, 2
HAVING COUNT(*) > 1
