
SELECT
    data_source,
    measurement_date,
    entity_id,
    COUNT(*) AS record_count
FROM {{ ref('fct_data_quality') }}
GROUP BY data_source, measurement_date, entity_id
HAVING COUNT(*) > 1
