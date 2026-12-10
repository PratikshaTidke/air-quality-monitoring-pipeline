-- Fails (returns rows) when fct_location_daily is missing any pollution column.
-- "dbt run" and the grain test still pass if a Jinja loop renders no columns, so this test
-- checks the real table schema in BigQuery. The test passes when it returns no rows.

WITH expected AS (

    SELECT column_name
    FROM UNNEST([
        'pm25_avg', 'pm25_max_hourly', 'pm25_hours',
        'pm10_avg', 'pm10_max_hourly', 'pm10_hours',
        'no2_avg', 'no2_max', 'no2_hours',
        'co_avg', 'co_max', 'co_hours',
        'o3_avg', 'o3_max', 'o3_hours',
        'so2_avg', 'so2_max', 'so2_hours',
        'no_avg', 'no_max', 'no_hours',
        'nox_avg', 'nox_max', 'nox_hours',
        'wind_direction_mean_deg',
        'precipitation_mm', 'precipitation_grid_cell_id'
    ]) AS column_name

),

actual AS (

    SELECT column_name
    FROM `{{ ref('fct_location_daily').database }}.{{ ref('fct_location_daily').schema }}`.INFORMATION_SCHEMA.COLUMNS
    WHERE table_name = 'fct_location_daily'

)

SELECT e.column_name AS missing_column
FROM expected AS e
LEFT JOIN actual AS a
    ON e.column_name = a.column_name
WHERE a.column_name IS NULL