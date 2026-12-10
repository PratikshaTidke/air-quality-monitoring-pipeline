
-- Staging model for raw_locations.
-- One record per location.

SELECT
    location_id,
    city,
    location_name,
    locality_raw,
    city_source,
    provider,
    timezone,
    latitude,
    longitude,
    datetime_last_utc,
    n_sensors_listed

FROM {{ source('air_quality', 'raw_locations') }}
