import os
from datetime import datetime, timezone
from pathlib import Path
 
from dotenv import load_dotenv
 
# ----------------------------------------------------------------------------
# Project paths
# ----------------------------------------------------------------------------
PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")
 
CONFIG_DIR = PROJECT_ROOT / "config"          # frozen location / sensor config
DATA_DIR = PROJECT_ROOT / "data"
RAW_DIR = DATA_DIR / "raw"                    # extracted CSV files (not in git)
METADATA_DIR = DATA_DIR / "metadata"          # summaries, audits (in git)
 
RAW_SUBDIRS = {
    "openaq_hours": RAW_DIR / "openaq_hours",
    "openaq_days": RAW_DIR / "openaq_days",
    "openmeteo_precip_daily": RAW_DIR / "openmeteo_precip_daily",
    "config_tables": RAW_DIR / "config_tables",
    "logs": RAW_DIR / "_logs",
}
 
# Frozen config files (produced by build_config.py and build_grid_cells.py)
LOCATIONS_CSV = CONFIG_DIR / "locations.csv"
POLLUTION_SENSORS_CSV = CONFIG_DIR / "pollution_sensors.csv"
WEATHER_SENSORS_CSV = CONFIG_DIR / "weather_sensors.csv"
LOCATION_GRID_CELLS_CSV = CONFIG_DIR / "location_grid_cells.csv"
GRID_CELLS_CSV = CONFIG_DIR / "grid_cells.csv"
 
# ----------------------------------------------------------------------------
# Historical extraction window (frozen scope)
# ----------------------------------------------------------------------------
PROJECT_START_DATE = "2025-02-19"             # first date with data
RAW_END_DATE = "2026-10-29"                   # last full day (inclusive) in the raw layer
 
# OpenAQ /hours filters on the END of each hour, so datetime_to is the next midnight
HOURLY_REQUEST_FROM = "2025-02-19T00:00:00+05:30"
HOURLY_REQUEST_TO = "2026-10-30T00:00:00+05:30"
 
# OpenAQ /days uses plain dates, both inclusive
DAILY_REQUEST_FROM = PROJECT_START_DATE
DAILY_REQUEST_TO = RAW_END_DATE
 
# ERA5 is ~5-7 days behind; this was the last date with data when scope was frozen.
# Later dates are fetched by the incremental run once ERA5 publishes them.
PRECIP_START_DATE = PROJECT_START_DATE
PRECIP_END_DATE = "2026-10-24"
 
# ----------------------------------------------------------------------------
# API settings
# ----------------------------------------------------------------------------
OPENAQ_BASE_URL = "https://api.openaq.org/v3"
OPENAQ_PAGE_LIMIT = 1000
OPENAQ_MIN_SECONDS_BETWEEN_CALLS = 1.05       # ~57 calls/min (limit is 60/min, 2000/hour)
OPENAQ_HOURLY_EXTRACTION_MIN_SECONDS = 1.9
 
OPENMETEO_ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
OPENMETEO_MODEL = "era5"
OPENMETEO_TIMEZONE = "Asia/Kolkata"
OPENMETEO_MIN_SECONDS_BETWEEN_CALLS = 1.05
 
REQUEST_TIMEOUT_SECONDS = 30
MAX_RETRIES = 6
 
# ----------------------------------------------------------------------------
# What is fetched at which granularity (frozen scope)
# ----------------------------------------------------------------------------
HOURLY_PARAMETERS = {"pm25", "pm10", "wind_speed", "wind_direction"}
DAILY_PARAMETERS = {"no2", "co", "o3", "so2", "no", "nox", "temperature", "relativehumidity"}
 
# ----------------------------------------------------------------------------
# BigQuery raw tables and GCS locations
# ----------------------------------------------------------------------------
RAW_TABLES = {
    "hours": "raw_openaq_hours",
    "days": "raw_openaq_days",
    "precip": "raw_openmeteo_precip_daily",
    "locations": "raw_locations",
    "sensors": "raw_sensors",
    "location_grid_cells": "raw_location_grid_cells",
    "load_log": "raw_load_log",
}
 
GCS_PREFIXES = {
    "raw_openaq_hours": "raw/openaq_hours",
    "raw_openaq_days": "raw/openaq_days",
    "raw_openmeteo_precip_daily": "raw/openmeteo_precip_daily",
    "raw_locations": "raw/config_tables/locations",
    "raw_sensors": "raw/config_tables/sensors",
    "raw_location_grid_cells": "raw/config_tables/location_grid_cells",
}
 
 
# ----------------------------------------------------------------------------
# Environment helpers
# ----------------------------------------------------------------------------
def get_env(name, required=True):
    """Read a variable from .env / the environment. Never prints the value."""
    value = os.getenv(name)
    value = value.strip() if value else None
    if required and not value:
        raise EnvironmentError(f"Missing {name} in .env")
    return value
 
 
def setup_gcp_credentials():
    """Use local service-account key when configured; otherwise use ADC."""
    credentials_path = get_env(
        "GOOGLE_APPLICATION_CREDENTIALS",
        required=False
    )

    # Cloud Run: use the attached service account through ADC.
    if not credentials_path:
        return

    # Local development: use the configured JSON key file.
    key = Path(credentials_path)
    if not key.is_absolute():
        key = PROJECT_ROOT / key

    if not key.exists():
        raise FileNotFoundError(
            f"Service-account key file not found: {key}"
        )

    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = str(key)
 
 
def full_table_id(table_name):
    """project.dataset.table"""
    return f"{get_env('GCP_PROJECT_ID')}.{get_env('BIGQUERY_DATASET_ID')}.{table_name}"
 
 
def new_run_id():
    """Unique id stamped on every extracted row, e.g. run_20261104T101500Z."""
    return "run_" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
 
 
def ensure_directories():
    for path in (CONFIG_DIR, METADATA_DIR, RAW_DIR, *RAW_SUBDIRS.values()):
        path.mkdir(parents=True, exist_ok=True)
 