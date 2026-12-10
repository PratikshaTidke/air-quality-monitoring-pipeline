
-- Staging model for raw_sensors.
-- Preserves pollution and weather sensor metadata.

SELECT
    sensor_id,
    location_id,
    city,
    location_name,

    category,
    parameter,
    parameter_api_name,
    unit AS measurement_unit,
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

FROM {{ source('air_quality', 'raw_sensors') }}
