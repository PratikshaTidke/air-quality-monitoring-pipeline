
-- Calendar dimension covering all available measurement dates.

WITH all_dates AS (

    SELECT measurement_date_local AS measurement_date
    FROM {{ ref('stg_openaq_hours') }}

    UNION DISTINCT

    SELECT measurement_date_local
    FROM {{ ref('stg_openaq_days') }}

    UNION DISTINCT

    SELECT measurement_date
    FROM {{ ref('stg_openmeteo_precip_daily') }}

),

date_bounds AS (
    SELECT
        MIN(measurement_date) AS min_date,
        MAX(measurement_date) AS max_date
    FROM all_dates
),

calendar AS (
    SELECT measurement_date
    FROM date_bounds,
    UNNEST(
        GENERATE_DATE_ARRAY(min_date, max_date)
    ) AS measurement_date
)

SELECT
    measurement_date,
    EXTRACT(YEAR FROM measurement_date) AS year,
    EXTRACT(QUARTER FROM measurement_date) AS quarter,
    EXTRACT(MONTH FROM measurement_date) AS month,
    FORMAT_DATE('%B', measurement_date) AS month_name,
    EXTRACT(DAY FROM measurement_date) AS day,
    EXTRACT(DAYOFWEEK FROM measurement_date) AS day_of_week,
    FORMAT_DATE('%A', measurement_date) AS day_name,
    EXTRACT(WEEK FROM measurement_date) AS week_of_year,
    EXTRACT(DAYOFYEAR FROM measurement_date) AS day_of_year,
    EXTRACT(DAYOFWEEK FROM measurement_date) IN (1, 7) AS is_weekend

FROM calendar
