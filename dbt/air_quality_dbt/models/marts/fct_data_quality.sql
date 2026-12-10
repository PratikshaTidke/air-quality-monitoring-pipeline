
-- Fact table for OpenAQ sensor and Open-Meteo precipitation data quality.
-- Detects missing records within each entity's observed date range.
-- Tracks missing values and physically implausible readings.

WITH observed_hourly AS (

    SELECT
        sensor_id,
        measurement_date_local AS measurement_date,
        COUNT(*) AS total_records,
        COUNTIF(is_value_missing) AS missing_value_records,
        COUNTIF(NOT is_value_missing) AS valid_value_records,
        COUNTIF(is_physically_implausible) AS implausible_value_records,
        AVG(percent_coverage) AS avg_percent_coverage

    FROM {{ ref('fct_air_quality_hourly') }}

    GROUP BY 1, 2

),

observed_daily AS (

    SELECT
        sensor_id,
        measurement_date_local AS measurement_date,
        COUNT(*) AS total_records,
        COUNTIF(is_value_missing) AS missing_value_records,
        COUNTIF(NOT is_value_missing) AS valid_value_records,
        COUNTIF(is_physically_implausible) AS implausible_value_records,
        AVG(percent_coverage) AS avg_percent_coverage

    FROM {{ ref('fct_air_quality_daily') }}

    GROUP BY 1, 2

),

observed AS (

    SELECT * FROM observed_hourly

    UNION ALL

    SELECT * FROM observed_daily

),

sensor_bounds AS (

    SELECT
        sensor_id,
        MIN(measurement_date) AS first_observed_date,
        MAX(measurement_date) AS last_observed_date

    FROM observed

    GROUP BY 1

),

sensor_days AS (

    SELECT
        s.sensor_id,
        s.location_id,
        s.category,
        s.parameter AS parameter_name,
        s.granularity,
        d.measurement_date

    FROM {{ ref('dim_sensors') }} AS s

    CROSS JOIN {{ ref('dim_date') }} AS d

),

sensor_quality AS (

    SELECT
        IF(sd.granularity = 'hourly', 'openaq_hourly', 'openaq_daily')
            AS data_source,

        sd.measurement_date,
        CAST(sd.sensor_id AS STRING) AS entity_id,
        sd.location_id,
        sd.category AS sensor_category,
        sd.parameter_name,

        IF(sd.granularity = 'hourly', 24, 1) AS expected_records,

        COALESCE(o.total_records, 0) AS total_records,

        GREATEST(
            IF(sd.granularity = 'hourly', 24, 1)
                - COALESCE(o.total_records, 0),
            0
        ) AS missing_period_records,

        COALESCE(o.missing_value_records, 0) AS missing_value_records,

        COALESCE(o.valid_value_records, 0) AS valid_value_records,

        COALESCE(o.implausible_value_records, 0)
            AS implausible_value_records,

        o.avg_percent_coverage,

        COALESCE(
            sd.measurement_date BETWEEN b.first_observed_date
                AND b.last_observed_date,
            FALSE
        ) AS is_within_sensor_active_range

    FROM sensor_days AS sd

    LEFT JOIN observed AS o
        ON sd.sensor_id = o.sensor_id
        AND sd.measurement_date = o.measurement_date

    LEFT JOIN sensor_bounds AS b
        ON sd.sensor_id = b.sensor_id

),

-- Find the observed date range for each precipitation grid cell.
precipitation_bounds AS (

    SELECT
        grid_cell_id,
        MIN(measurement_date) AS first_observed_date,
        MAX(measurement_date) AS last_observed_date

    FROM {{ ref('stg_openmeteo_precip_daily') }}

    GROUP BY 1

),

-- Generate one expected row per grid cell and date
-- within that grid cell's observed date range.
precipitation_spine AS (

    SELECT
        b.grid_cell_id,
        d.measurement_date

    FROM precipitation_bounds AS b

    CROSS JOIN {{ ref('dim_date') }} AS d

    WHERE d.measurement_date BETWEEN b.first_observed_date
        AND b.last_observed_date

),

precipitation_quality AS (

    SELECT
        'openmeteo_precipitation' AS data_source,

        s.measurement_date,
        CAST(s.grid_cell_id AS STRING) AS entity_id,
        CAST(NULL AS INT64) AS location_id,

        'weather' AS sensor_category,
        'precipitation' AS parameter_name,

        1 AS expected_records,

        IF(p.grid_cell_id IS NULL, 0, 1) AS total_records,

        IF(p.grid_cell_id IS NULL, 1, 0) AS missing_period_records,

        IF(
            p.grid_cell_id IS NOT NULL
                AND p.is_precipitation_missing,
            1,
            0
        ) AS missing_value_records,

        IF(
            p.grid_cell_id IS NOT NULL
                AND NOT p.is_precipitation_missing,
            1,
            0
        ) AS valid_value_records,

        CAST(0 AS INT64) AS implausible_value_records,

        CAST(NULL AS FLOAT64) AS avg_percent_coverage,

        TRUE AS is_within_sensor_active_range

    FROM precipitation_spine AS s

    LEFT JOIN {{ ref('stg_openmeteo_precip_daily') }} AS p
        ON s.grid_cell_id = p.grid_cell_id
        AND s.measurement_date = p.measurement_date

)

SELECT * FROM sensor_quality

UNION ALL

SELECT * FROM precipitation_quality
