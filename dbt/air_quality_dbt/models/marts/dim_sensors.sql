
-- Dimension table for pollution and weather sensors.

SELECT
    sensor_id,
    location_id,
    city,
    location_name,
    category,
    parameter,
    parameter_api_name,
    measurement_unit,
    granularity,
    n_candidate_sensors,
    records_2025,
    records_2026,
    total_records,
    first_local_date,
    last_local_date,
    selection_status,
    selection_rule,
    discovery_source

FROM {{ ref('stg_sensors') }}
