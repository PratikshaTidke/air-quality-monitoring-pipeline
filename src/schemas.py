# (name, type, mode, description)
REQUIRED = "REQUIRED"
NULLABLE = "NULLABLE"
 
 
def _f(name, field_type, mode=NULLABLE, description=""):
    return (name, field_type, mode, description)
 
 
# ----------------------------------------------------------------------------
# Shared by raw_openaq_hours and raw_openaq_days (same API response shape)
# ----------------------------------------------------------------------------
OPENAQ_MEASUREMENT_FIELDS = [
    # identity
    _f("sensor_id", "INT64", REQUIRED, "OpenAQ sensor id"),
    _f("location_id", "INT64", REQUIRED, "Stamped from config; not in the API response"),
    _f("parameter_id", "INT64", NULLABLE, "OpenAQ parameter id"),
    _f("parameter_name", "STRING", NULLABLE, "e.g. pm25, no2, wind_speed (as returned)"),
    _f("unit", "STRING", NULLABLE, "Unit as returned by the API"),
    # value
    _f("value", "FLOAT64", NULLABLE, "Hourly mean or daily value as returned (daily is rounded; use summary_avg)"),
    # period
    _f("period_label", "STRING", NULLABLE, "1hour or 1day"),
    _f("period_interval", "STRING", NULLABLE, "01:00:00 or 24:00:00"),
    _f("datetime_from_utc", "TIMESTAMP", REQUIRED, "Period start, UTC"),
    _f("datetime_from_local", "STRING", NULLABLE, "Period start, local with offset, as returned"),
    _f("datetime_to_utc", "TIMESTAMP", NULLABLE, "Period end, UTC"),
    _f("datetime_to_local", "STRING", NULLABLE, "Period end, local with offset, as returned"),
    # summary statistics of the readings inside the period
    _f("summary_min", "FLOAT64"),
    _f("summary_q02", "FLOAT64"),
    _f("summary_q25", "FLOAT64"),
    _f("summary_median", "FLOAT64"),
    _f("summary_q75", "FLOAT64"),
    _f("summary_q98", "FLOAT64"),
    _f("summary_max", "FLOAT64"),
    _f("summary_avg", "FLOAT64"),
    _f("summary_sd", "FLOAT64", NULLABLE, "Null when the period has a single reading"),
    # coverage inside the period (NOT the same as missing hours)
    _f("expected_count", "INT64"),
    _f("expected_interval", "STRING"),
    _f("observed_count", "INT64"),
    _f("observed_interval", "STRING"),
    _f("percent_complete", "FLOAT64"),
    _f("percent_coverage", "FLOAT64"),
    _f("coverage_from_utc", "TIMESTAMP"),
    _f("coverage_from_local", "STRING"),
    _f("coverage_to_utc", "TIMESTAMP"),
    _f("coverage_to_local", "STRING"),
    # flags
    _f("has_flags", "BOOL", NULLABLE, "flagInfo.hasFlags as returned"),
    # audit
    _f("run_id", "STRING", REQUIRED, "Extraction run id"),
    _f("extraction_timestamp", "TIMESTAMP", REQUIRED, "When this row was fetched, UTC"),
    _f("source_endpoint", "STRING", NULLABLE, "e.g. /v3/sensors/123/hours"),
    _f("request_from", "STRING", NULLABLE, "datetime_from / date_from sent to the API"),
    _f("request_to", "STRING", NULLABLE, "datetime_to / date_to sent to the API"),
    _f("page_number", "INT64", NULLABLE, "API page this row came from"),
    _f("source_file", "STRING", NULLABLE, "Local CSV file name this row was written to"),
]
 
# ----------------------------------------------------------------------------
# Open-Meteo daily precipitation: grain = grid cell x date x model
# ----------------------------------------------------------------------------
PRECIP_FIELDS = [
    _f("grid_cell_id", "STRING", REQUIRED, "e.g. era5_19_73 (from API-returned cell coordinates)"),
    _f("cell_lat", "FLOAT64", REQUIRED, "Grid-cell centre latitude returned by the API"),
    _f("cell_lon", "FLOAT64", REQUIRED, "Grid-cell centre longitude returned by the API"),
    _f("date", "DATE", REQUIRED, "Local (IST) date"),
    _f("precipitation_mm", "FLOAT64", NULLABLE, "precipitation_sum as returned; null when ERA5 has not published it yet"),
    _f("unit", "STRING", NULLABLE, "mm"),
    _f("model", "STRING", REQUIRED, "era5"),
    _f("timezone", "STRING", NULLABLE, "Asia/Kolkata"),
    _f("rep_location_id", "INT64", NULLABLE, "Representative location whose coordinates were requested"),
    _f("requested_lat", "FLOAT64"),
    _f("requested_lon", "FLOAT64"),
    _f("request_start", "STRING"),
    _f("request_end", "STRING"),
    _f("run_id", "STRING", REQUIRED),
    _f("extraction_timestamp", "TIMESTAMP", REQUIRED),
    _f("source_endpoint", "STRING"),
    _f("source_file", "STRING"),
]
 
# ----------------------------------------------------------------------------
# Config tables (loaded once from the frozen config files, WRITE_TRUNCATE)
# ----------------------------------------------------------------------------
LOCATION_FIELDS = [   # same columns, same order as config/locations.csv
    _f("location_id", "INT64", REQUIRED),
    _f("city", "STRING"),
    _f("location_name", "STRING"),
    _f("locality_raw", "STRING"),
    _f("city_source", "STRING", NULLABLE, "locality or name: where the city came from"),
    _f("provider", "STRING"),
    _f("timezone", "STRING"),
    _f("latitude", "FLOAT64"),
    _f("longitude", "FLOAT64"),
    _f("datetime_last_utc", "TIMESTAMP"),
    _f("n_sensors_listed", "INT64"),
]
 
SENSOR_FIELDS = [   # pollution_sensors.csv + weather_sensors.csv combined by the load step
    _f("sensor_id", "INT64", REQUIRED),
    _f("location_id", "INT64", REQUIRED),
    _f("city", "STRING"),
    _f("location_name", "STRING"),
    _f("category", "STRING", REQUIRED, "pollution or weather"),
    _f("parameter", "STRING", REQUIRED, "pm25, pm10, no2, ... temperature, wind_speed ..."),
    _f("parameter_api_name", "STRING"),
    _f("unit", "STRING"),
    _f("granularity", "STRING", NULLABLE, "hourly or daily"),
    _f("n_candidate_sensors", "INT64"),
    _f("records_2025", "INT64", NULLABLE, "Pollution sensors only"),
    _f("records_2026", "INT64", NULLABLE, "Pollution sensors only"),
    _f("total_records", "INT64", NULLABLE, "Pollution sensors only"),
    _f("first_local_date", "STRING", NULLABLE, "Pollution sensors only"),
    _f("last_local_date", "STRING", NULLABLE, "Pollution sensors only"),
    _f("selection_status", "STRING", NULLABLE, "Pollution sensors only"),
    _f("selection_rule", "STRING", NULLABLE, "Pollution sensors only"),
    _f("discovery_source", "STRING", NULLABLE, "Weather sensors only"),
]
 
LOCATION_GRID_CELL_FIELDS = [   # same columns, same order as config/location_grid_cells.csv
    _f("location_id", "INT64", REQUIRED),
    _f("requested_lat", "FLOAT64"),
    _f("requested_lon", "FLOAT64"),
    _f("grid_cell_id", "STRING", REQUIRED),
    _f("cell_lat", "FLOAT64"),
    _f("cell_lon", "FLOAT64"),
    _f("model", "STRING"),
    _f("distance_km", "FLOAT64", NULLABLE, "Distance between the location and the cell centre"),
]
 
LOAD_LOG_FIELDS = [
    _f("run_id", "STRING", REQUIRED),
    _f("target_table", "STRING", REQUIRED),
    _f("gcs_uri", "STRING", REQUIRED),
    _f("rows_loaded", "INT64"),
    _f("load_job_id", "STRING"),
    _f("status", "STRING", REQUIRED, "success or failed"),
    _f("error_message", "STRING"),
    _f("loaded_at", "TIMESTAMP", REQUIRED),
]
 
# ----------------------------------------------------------------------------
# Table registry
# ----------------------------------------------------------------------------
TABLES = {
    "raw_openaq_hours": {
        "fields": OPENAQ_MEASUREMENT_FIELDS,
        "partition_field": "datetime_from_utc",
        "clustering_fields": ["sensor_id"],
        "description": "OpenAQ /hours: PM2.5, PM10, wind speed, wind direction. Grain: sensor x hour. Append-only; duplicates are removed in dbt.",
    },
    "raw_openaq_days": {
        "fields": OPENAQ_MEASUREMENT_FIELDS,
        "partition_field": None,
        "clustering_fields": ["sensor_id"],
        "description": "OpenAQ /days: NO2, CO, O3, SO2, NO, NOx, temperature, humidity. Grain: sensor x day. Append-only.",
    },
    "raw_openmeteo_precip_daily": {
        "fields": PRECIP_FIELDS,
        "partition_field": None,
        "clustering_fields": ["grid_cell_id"],
        "description": "Open-Meteo ERA5 daily precipitation. Grain: grid cell x date x model. Append-only.",
    },
    "raw_locations": {
        "fields": LOCATION_FIELDS,
        "partition_field": None,
        "clustering_fields": [],
        "description": "Frozen location config (134 locations). Reloaded with WRITE_TRUNCATE.",
    },
    "raw_sensors": {
        "fields": SENSOR_FIELDS,
        "partition_field": None,
        "clustering_fields": [],
        "description": "Frozen sensor config: pollution and weather sensors (category column).",
    },
    "raw_location_grid_cells": {
        "fields": LOCATION_GRID_CELL_FIELDS,
        "partition_field": None,
        "clustering_fields": [],
        "description": "Location to Open-Meteo ERA5 grid-cell mapping (134 rows, 33 cells).",
    },
    "raw_load_log": {
        "fields": LOAD_LOG_FIELDS,
        "partition_field": None,
        "clustering_fields": [],
        "description": "One row per GCS file loaded into BigQuery (prevents double loads).",
    },
}
 
 
# ----------------------------------------------------------------------------
# Helpers used by other scripts
# ----------------------------------------------------------------------------
def csv_columns(table_name):
    """Column names in the exact order CSV files must be written."""
    return [name for name, _, _, _ in TABLES[table_name]["fields"]]
 
 
def bq_schema(table_name):
    """List of google.cloud.bigquery.SchemaField for the table."""
    from google.cloud import bigquery  # imported here so schemas.py loads without the library
 
    return [
        bigquery.SchemaField(name, field_type, mode=mode, description=description)
        for name, field_type, mode, description in TABLES[table_name]["fields"]
    ]
 
 
def check_csv_columns(table_name, actual_columns):
    """Raise if a CSV's header does not match the schema exactly (names AND order)."""
    expected = csv_columns(table_name)
    actual = list(actual_columns)
    if actual != expected:
        missing = [c for c in expected if c not in actual]
        extra = [c for c in actual if c not in expected]
        raise ValueError(
            f"CSV columns do not match schema for {table_name}. "
            f"missing={missing} extra={extra} "
            f"order_ok={[c for c in actual if c in expected] == [c for c in expected if c in actual]}"
        )
 