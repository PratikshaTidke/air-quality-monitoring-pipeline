
SELECT
    sensor_id,
    period_start_utc,
    COUNT(*) AS record_count
FROM {{ ref('fct_air_quality_daily') }}
GROUP BY sensor_id, period_start_utc
HAVING COUNT(*) > 1
