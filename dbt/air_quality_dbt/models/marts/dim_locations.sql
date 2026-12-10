WITH weather AS (

    SELECT
        location_id,
        COUNT(DISTINCT parameter) AS weather_parameters_available
    FROM {{ ref('dim_sensors') }}
    WHERE category = 'weather'
    GROUP BY 1

)

SELECT
    l.location_id,
    l.city,
    l.location_name,
    l.locality_raw,
    l.city_source,
    l.provider,
    l.timezone,
    l.latitude,
    l.longitude,
    l.datetime_last_utc,
    l.n_sensors_listed,

    COALESCE(w.weather_parameters_available, 0) AS weather_parameters_available,
    CASE
        WHEN COALESCE(w.weather_parameters_available, 0) >= 4 THEN 'full'
        WHEN COALESCE(w.weather_parameters_available, 0) > 0 THEN 'partial'
        ELSE 'none'
    END AS weather_coverage

FROM {{ ref('stg_locations') }} AS l
LEFT JOIN weather AS w
    ON l.location_id = w.location_id
