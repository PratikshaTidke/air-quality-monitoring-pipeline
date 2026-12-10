
-- Fact table for hourly air quality measurements.
-- Includes physical plausibility flags from the staging model.

SELECT
    sensor_id,
    location_id,
    parameter_id,
    parameter_name,
    measurement_unit,
    measurement_value,
    is_value_missing,

    is_physically_implausible,
    implausible_reason,

    period_start_utc,
    period_start_local,
    period_end_utc,
    period_end_local,

    measurement_date_local,
    measurement_hour_local,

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
    observed_count,
    percent_complete,
    percent_coverage,

    has_flags,
    run_id,
    extraction_timestamp

FROM {{ ref('stg_openaq_hours') }}
