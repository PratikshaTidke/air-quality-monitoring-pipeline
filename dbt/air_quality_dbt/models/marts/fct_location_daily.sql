
-- Analysis-ready table: ONE ROW PER LOCATION AND LOCAL DATE.
--
-- Built on a location x date spine so missing data remains visible.
-- Hourly PM and weather aggregates exclude physically implausible readings.
-- PM and weather *_hours count distinct valid local hours.
-- Daily gas and weather aggregates exclude physically implausible records.
-- Implausible records are counted separately and never silently hidden.
-- Wind direction uses a circular mean.
-- Precipitation is the ERA5 daily total mapped to each location's grid cell.
-- NULL precipitation means the value is unavailable or not yet published.

{% set pm_parameters = ['pm25', 'pm10'] %}
{% set gas_parameters = ['no2', 'co', 'o3', 'so2', 'no', 'nox'] %}

{% if pm_parameters | length == 0 or gas_parameters | length == 0 %}
    {{ exceptions.raise_compiler_error("Define pm_parameters and gas_parameters with set at the top of fct_location_daily.sql") }}
{% endif %}

WITH hourly_aggregated AS (

    SELECT
        location_id,
        measurement_date_local AS measurement_date,

        {% for p in pm_parameters %}
        AVG(
            IF(
                parameter_name = '{{ p }}'
                AND NOT is_value_missing
                AND NOT is_physically_implausible,
                measurement_value,
                NULL
            )
        ) AS {{ p }}_avg,

        MAX(
            IF(
                parameter_name = '{{ p }}'
                AND NOT is_value_missing
                AND NOT is_physically_implausible,
                measurement_value,
                NULL
            )
        ) AS {{ p }}_max_hourly,

        COUNT(
            DISTINCT IF(
                parameter_name = '{{ p }}'
                AND NOT is_value_missing
                AND NOT is_physically_implausible,
                measurement_hour_local,
                NULL
            )
        ) AS {{ p }}_hours,
        {% endfor %}

        AVG(
            IF(
                parameter_name = 'wind_speed'
                AND NOT is_value_missing
                AND NOT is_physically_implausible,
                measurement_value,
                NULL
            )
        ) AS wind_speed_avg_ms,

        COUNT(
            DISTINCT IF(
                parameter_name = 'wind_speed'
                AND NOT is_value_missing
                AND NOT is_physically_implausible,
                measurement_hour_local,
                NULL
            )
        ) AS wind_speed_hours,

        AVG(
            IF(
                parameter_name = 'wind_direction'
                AND NOT is_value_missing
                AND NOT is_physically_implausible,
                SIN(measurement_value * ACOS(-1) / 180),
                NULL
            )
        ) AS wind_direction_sin_avg,

        AVG(
            IF(
                parameter_name = 'wind_direction'
                AND NOT is_value_missing
                AND NOT is_physically_implausible,
                COS(measurement_value * ACOS(-1) / 180),
                NULL
            )
        ) AS wind_direction_cos_avg,

        COUNT(
            DISTINCT IF(
                parameter_name = 'wind_direction'
                AND NOT is_value_missing
                AND NOT is_physically_implausible,
                measurement_hour_local,
                NULL
            )
        ) AS wind_direction_hours,

        COUNTIF(is_physically_implausible) AS hourly_implausible_rows

    FROM {{ ref('fct_air_quality_hourly') }}

    GROUP BY 1, 2

),

hourly AS (

    SELECT
        *,

        IF(
            wind_direction_hours > 0,
            ROUND(
                ATAN2(wind_direction_sin_avg, wind_direction_cos_avg)
                    * 180 / ACOS(-1),
                6
            ),
            NULL
        ) AS wind_direction_signed_deg

    FROM hourly_aggregated

),

daily AS (

    SELECT
        location_id,
        measurement_date_local AS measurement_date,

        {% for g in gas_parameters %}
        AVG(
            IF(
                parameter_name = '{{ g }}'
                AND NOT is_physically_implausible,
                summary_avg,
                NULL
            )
        ) AS {{ g }}_avg,

        MAX(
            IF(
                parameter_name = '{{ g }}'
                AND NOT is_physically_implausible,
                summary_max,
                NULL
            )
        ) AS {{ g }}_max,

        MAX(
            IF(
                parameter_name = '{{ g }}'
                AND NOT is_physically_implausible,
                observed_count,
                NULL
            )
        ) AS {{ g }}_hours,
        {% endfor %}

        AVG(
            IF(
                parameter_name = 'temperature'
                AND NOT is_physically_implausible,
                summary_avg,
                NULL
            )
        ) AS temperature_avg_c,

        MIN(
            IF(
                parameter_name = 'temperature'
                AND NOT is_physically_implausible,
                summary_min,
                NULL
            )
        ) AS temperature_min_c,

        MAX(
            IF(
                parameter_name = 'temperature'
                AND NOT is_physically_implausible,
                summary_max,
                NULL
            )
        ) AS temperature_max_c,

        MAX(
            IF(
                parameter_name = 'temperature'
                AND NOT is_physically_implausible,
                observed_count,
                NULL
            )
        ) AS temperature_hours,

        AVG(
            IF(
                parameter_name = 'relativehumidity'
                AND NOT is_physically_implausible,
                summary_avg,
                NULL
            )
        ) AS relative_humidity_avg_pct,

        MAX(
            IF(
                parameter_name = 'relativehumidity'
                AND NOT is_physically_implausible,
                observed_count,
                NULL
            )
        ) AS relative_humidity_hours,

        COUNTIF(is_physically_implausible) AS daily_implausible_rows

    FROM {{ ref('fct_air_quality_daily') }}

    GROUP BY 1, 2

),

precipitation AS (

    SELECT
        location_id,
        measurement_date,
        precipitation_mm,
        grid_cell_id AS precipitation_grid_cell_id

    FROM {{ ref('stg_location_precip_daily') }}

)

SELECT
    l.location_id,
    l.city,
    l.location_name,
    l.weather_coverage,

    d.measurement_date,
    d.year,
    d.month,
    d.is_weekend,

    {% for p in pm_parameters %}
    h.{{ p }}_avg,
    h.{{ p }}_max_hourly,
    h.{{ p }}_hours,
    {% endfor %}

    {% for g in gas_parameters %}
    dd.{{ g }}_avg,
    dd.{{ g }}_max,
    dd.{{ g }}_hours,
    {% endfor %}

    dd.temperature_avg_c,
    dd.temperature_min_c,
    dd.temperature_max_c,
    dd.temperature_hours,

    dd.relative_humidity_avg_pct,
    dd.relative_humidity_hours,

    h.wind_speed_avg_ms,
    h.wind_speed_hours,

    -- Convert negative angles to the 0-360 degree range.
    -- "+ 0.0" turns negative zero into plain zero.
    IF(
        h.wind_direction_signed_deg < 0,
        h.wind_direction_signed_deg + 360,
        h.wind_direction_signed_deg + 0.0
    ) AS wind_direction_mean_deg,

    h.wind_direction_hours,

    COALESCE(h.hourly_implausible_rows, 0) AS hourly_implausible_rows,
    COALESCE(dd.daily_implausible_rows, 0) AS daily_implausible_rows,

    p.precipitation_mm,
    p.precipitation_grid_cell_id

FROM {{ ref('dim_locations') }} AS l

CROSS JOIN {{ ref('dim_date') }} AS d

LEFT JOIN hourly AS h
    ON l.location_id = h.location_id
    AND d.measurement_date = h.measurement_date

LEFT JOIN daily AS dd
    ON l.location_id = dd.location_id
    AND d.measurement_date = dd.measurement_date

LEFT JOIN precipitation AS p
    ON l.location_id = p.location_id
    AND d.measurement_date = p.measurement_date
