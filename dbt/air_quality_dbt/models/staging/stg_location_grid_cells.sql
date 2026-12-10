
-- Staging model for raw_location_grid_cells.
-- Maps each location to its corresponding ERA5 grid cell.

SELECT
    location_id,

    requested_lat,
    requested_lon,

    grid_cell_id,
    cell_lat,
    cell_lon,

    model AS weather_model,
    distance_km

FROM {{ source('air_quality', 'raw_location_grid_cells') }}
