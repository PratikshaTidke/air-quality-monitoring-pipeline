
-- Optimized rolling 90-day hourly air quality fact table for Power BI.
-- Original historical fact table remains unchanged.
-- Includes physical plausibility flags from the hourly fact table.

{{
    config(
        materialized='table',
        partition_by={
            "field": "measurement_date_local",
            "data_type": "date",
            "granularity": "day"
        },
        cluster_by=["location_id", "parameter_id"]
    )
}}

SELECT
    sensor_id,
    location_id,
    parameter_id,
    parameter_name,
    measurement_unit,

    ROUND(measurement_value, 2) AS measurement_value,
    is_value_missing,

    is_physically_implausible,
    implausible_reason,

    measurement_date_local,
    CAST(measurement_hour_local AS INT64) AS measurement_hour_local,

    ROUND(summary_min, 2) AS summary_min,
    ROUND(summary_q02, 2) AS summary_q02,
    ROUND(summary_q25, 2) AS summary_q25,
    ROUND(summary_median, 2) AS summary_median,
    ROUND(summary_q75, 2) AS summary_q75,
    ROUND(summary_q98, 2) AS summary_q98,
    ROUND(summary_max, 2) AS summary_max,
    ROUND(summary_avg, 2) AS summary_avg,
    ROUND(summary_sd, 2) AS summary_sd,

    expected_count,
    observed_count,
    percent_complete,
    ROUND(percent_coverage, 1) AS percent_coverage,

    has_flags

FROM {{ ref('fct_air_quality_hourly') }}

WHERE measurement_date_local >=
    DATE_SUB(CURRENT_DATE('Asia/Kolkata'), INTERVAL 89 DAY)

    AND measurement_date_local <= CURRENT_DATE('Asia/Kolkata')
