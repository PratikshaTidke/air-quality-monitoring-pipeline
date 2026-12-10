
-- Staging model for raw_openmeteo_precip_daily.
-- Keeps the latest extracted record per grid cell and date.

WITH source_rows AS (

    SELECT *
    FROM {{ source('air_quality', 'raw_openmeteo_precip_daily') }}

),

deduplicated AS (

    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY grid_cell_id, date
            ORDER BY extraction_timestamp DESC, run_id DESC
        ) AS row_rank
    FROM source_rows

)

SELECT
    grid_cell_id,
    cell_lat,
    cell_lon,

    date AS measurement_date,
    precipitation_mm,
    precipitation_mm IS NULL AS is_precipitation_missing,

    unit AS measurement_unit,
    model AS weather_model,
    timezone,

    rep_location_id,
    requested_lat,
    requested_lon,

    request_start,
    request_end,

    run_id,
    extraction_timestamp

FROM deduplicated
WHERE row_rank = 1
