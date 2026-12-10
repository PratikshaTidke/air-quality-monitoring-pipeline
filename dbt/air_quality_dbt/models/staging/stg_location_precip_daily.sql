-- Daily ERA5 precipitation for every LOCATION (one row per location and local date).
--
-- raw_openmeteo_precip_daily holds one row per grid cell x date x model. This model keeps one row per
-- cell and date, then attaches the cell to every location that uses it (raw_location_grid_cells), so
-- locations that share a grid cell share the same rain value (the grid is ~25 km, rain is NOT measured
-- at the station).
--
-- De-duplication: a later extraction may fill a value that was still null earlier (ERA5 publishes a few
-- days late), so a row WITH a value is preferred over a null one, then the most recent extraction.
-- Dates that ERA5 has not published yet are simply absent here and show as NULL in the marts.

WITH precipitation_rows AS (

    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY grid_cell_id, `date`, model
            ORDER BY
                precipitation_mm IS NULL,
                extraction_timestamp DESC,
                run_id DESC
        ) AS row_rank
    FROM {{ source('air_quality', 'raw_openmeteo_precip_daily') }}

),

latest_precipitation AS (

    SELECT *
    FROM precipitation_rows
    WHERE row_rank = 1

),

location_cells AS (

    SELECT
        location_id,
        grid_cell_id
    FROM {{ source('air_quality', 'raw_location_grid_cells') }}

)

SELECT
    c.location_id,
    p.grid_cell_id,
    p.`date` AS measurement_date,
    p.precipitation_mm,
    p.precipitation_mm IS NULL AS is_precipitation_missing,
    p.model AS weather_model

FROM location_cells AS c
INNER JOIN latest_precipitation AS p
    ON c.grid_cell_id = p.grid_cell_id