
-- Singular dbt test:
-- Every parameter present in OpenAQ daily/hourly staging data
-- must have a corresponding entry in parameter_plausible_ranges.

WITH observed_parameters AS (

    SELECT DISTINCT
        LOWER(TRIM(parameter_name)) AS parameter_name
    FROM {{ ref('stg_openaq_days') }}
    WHERE parameter_name IS NOT NULL

    UNION DISTINCT

    SELECT DISTINCT
        LOWER(TRIM(parameter_name)) AS parameter_name
    FROM {{ ref('stg_openaq_hours') }}
    WHERE parameter_name IS NOT NULL

),

missing_ranges AS (

    SELECT
        p.parameter_name

    FROM observed_parameters AS p

    LEFT JOIN {{ ref('parameter_plausible_ranges') }} AS r
        ON p.parameter_name = LOWER(TRIM(r.parameter_name))

    WHERE r.parameter_name IS NULL

)

SELECT *
FROM missing_ranges
