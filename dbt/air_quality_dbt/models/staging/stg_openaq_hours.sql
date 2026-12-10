
-- Staging model for raw_openaq_hours.
-- Keeps the latest extracted row per sensor and hourly period.
-- Adds physical plausibility checks using parameter-level ranges.
-- Original measurement values are not modified.

WITH source_rows AS (

    SELECT *
    FROM {{ source('air_quality', 'raw_openaq_hours') }}

),

deduplicated AS (

    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY sensor_id, datetime_from_utc
            ORDER BY extraction_timestamp DESC, run_id DESC
        ) AS row_rank
    FROM source_rows

),

validated AS (

    SELECT
        d.*,
        r.min_value,
        r.max_value

    FROM deduplicated AS d

    LEFT JOIN {{ ref('parameter_plausible_ranges') }} AS r
        ON LOWER(d.parameter_name) = LOWER(r.parameter_name)

    WHERE d.row_rank = 1

),

flagged AS (

    SELECT
        *,

        CASE
            WHEN min_value IS NULL OR max_value IS NULL
                THEN NULL

            WHEN value IS NOT NULL
                AND value < min_value
                THEN 'measurement_value_below_minimum'

            WHEN value IS NOT NULL
                AND value > max_value
                THEN 'measurement_value_above_maximum'

            WHEN summary_avg IS NOT NULL
                AND summary_avg < min_value
                THEN 'summary_average_below_minimum'

            WHEN summary_avg IS NOT NULL
                AND summary_avg > max_value
                THEN 'summary_average_above_maximum'

            WHEN summary_max IS NOT NULL
                AND summary_max < min_value
                THEN 'summary_maximum_below_minimum'

            WHEN summary_max IS NOT NULL
                AND summary_max > max_value
                THEN 'summary_maximum_above_maximum'

            WHEN summary_min IS NOT NULL
                AND summary_min < min_value
                THEN 'summary_minimum_below_minimum'

            WHEN summary_min IS NOT NULL
                AND summary_min > max_value
                THEN 'summary_minimum_above_maximum'

            ELSE NULL
        END AS implausible_reason

    FROM validated

)

SELECT

    sensor_id,
    location_id,
    parameter_id,
    parameter_name,
    unit AS measurement_unit,

    value AS measurement_value,
    value IS NULL AS is_value_missing,

    COALESCE(
        implausible_reason IS NOT NULL,
        FALSE
    ) AS is_physically_implausible,

    implausible_reason,

    period_label,
    period_interval,

    datetime_from_utc AS period_start_utc,
    datetime_from_local AS period_start_local,

    datetime_to_utc AS period_end_utc,
    datetime_to_local AS period_end_local,

    CAST(
        SUBSTR(datetime_from_local, 1, 10) AS DATE
    ) AS measurement_date_local,

    CAST(
        SUBSTR(datetime_from_local, 12, 2) AS INT64
    ) AS measurement_hour_local,

    summary_min,
    summary_q02,
    summary_q25,
    summary_median,
    summary_q75,
    summary_q98,
    summary_max,
    summary_avg,
    summary_sd,

    expected_count,
    expected_interval,
    observed_count,
    observed_interval,

    percent_complete,
    percent_coverage,

    coverage_from_utc,
    coverage_from_local,
    coverage_to_utc,
    coverage_to_local,

    has_flags,
    run_id,
    extraction_timestamp

FROM flagged
