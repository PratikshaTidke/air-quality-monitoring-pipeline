import argparse
import csv
import sys
from datetime import datetime, timezone
 
import pandas as pd
from google.cloud import bigquery, storage
 
from config import (
    GCS_PREFIXES,
    LOCATION_GRID_CELLS_CSV,
    LOCATIONS_CSV,
    POLLUTION_SENSORS_CSV,
    RAW_SUBDIRS,
    RAW_TABLES,
    WEATHER_SENSORS_CSV,
    ensure_directories,
    full_table_id,
    get_env,
    new_run_id,
    setup_gcp_credentials,
)
from load_to_bigquery import write_load_log
from schemas import TABLES, bq_schema, check_csv_columns, csv_columns
 
POLLUTION_ONLY_COLUMNS = [
    "records_2025", "records_2026", "total_records",
    "first_local_date", "last_local_date", "selection_status", "selection_rule",
]
 
 
# ----------------------------------------------------------------------------
# Build the three frames from the frozen config files
# ----------------------------------------------------------------------------
def build_frames():
    locations = pd.read_csv(LOCATIONS_CSV)
    pollution = pd.read_csv(POLLUTION_SENSORS_CSV)
    weather = pd.read_csv(WEATHER_SENSORS_CSV)
    grid = pd.read_csv(LOCATION_GRID_CELLS_CSV)
 
    pol = pollution.copy()
    pol["category"] = "pollution"
    pol["parameter"] = pol["pollutant"]
    pol["discovery_source"] = None
 
    wea = weather.copy()
    wea["category"] = "weather"
    wea["parameter_api_name"] = wea["parameter"]
    for column in POLLUTION_ONLY_COLUMNS:
        wea[column] = None
 
    sensors = pd.concat([pol, wea], ignore_index=True)
 
    return {
        RAW_TABLES["locations"]: locations,
        RAW_TABLES["sensors"]: sensors,
        RAW_TABLES["location_grid_cells"]: grid,
    }
 
 
def prepare(table_name, frame):
    """Select the schema's columns in the schema's order and make integers print as integers
    (a column with empty cells would otherwise be written as 12.0, which BigQuery rejects
    for an INT64 column)."""
    fields = TABLES[table_name]["fields"]
    missing = [name for name, _, _, _ in fields if name not in frame.columns]
    if missing:
        raise ValueError(f"{table_name}: source data is missing columns {missing}")
 
    out = frame[[name for name, _, _, _ in fields]].copy()
    for name, field_type, _, _ in fields:
        if field_type == "INT64":
            out[name] = pd.to_numeric(out[name], errors="raise").astype("Int64")
    return out
 
 
# ----------------------------------------------------------------------------
# Integrity checks
# ----------------------------------------------------------------------------
def validate(frames):
    problems = []
    locations = frames[RAW_TABLES["locations"]]
    sensors = frames[RAW_TABLES["sensors"]]
    grid = frames[RAW_TABLES["location_grid_cells"]]
 
    if locations["location_id"].duplicated().any():
        problems.append("duplicate location_id in locations")
    if sensors["sensor_id"].duplicated().any():
        dup = sensors.loc[sensors["sensor_id"].duplicated(), "sensor_id"].tolist()[:5]
        problems.append(f"duplicate sensor_id in sensors, e.g. {dup}")
    if grid["location_id"].duplicated().any():
        problems.append("duplicate location_id in location_grid_cells")
 
    known = set(locations["location_id"])
    unknown_sensor_locs = sorted(set(sensors["location_id"]) - known)
    if unknown_sensor_locs:
        problems.append(f"sensors point to unknown locations: {unknown_sensor_locs[:5]}")
    unknown_grid_locs = sorted(set(grid["location_id"]) - known)
    if unknown_grid_locs:
        problems.append(f"grid-cell mapping has unknown locations: {unknown_grid_locs[:5]}")
    unmapped = sorted(known - set(grid["location_id"]))
    if unmapped:
        problems.append(f"locations without a grid-cell mapping: {unmapped[:5]}")
 
    bad_category = sorted(set(sensors["category"]) - {"pollution", "weather"})
    if bad_category:
        problems.append(f"unexpected sensor category values: {bad_category}")
 
    for table_name, frame in frames.items():
        for name, _, mode, _ in TABLES[table_name]["fields"]:
            if mode == "REQUIRED" and frame[name].isna().any():
                problems.append(f"{table_name}.{name} (REQUIRED) has {int(frame[name].isna().sum())} empty values")
 
    if problems:
        raise ValueError("Integrity check failed:\n  - " + "\n  - ".join(problems))
 
 
# ----------------------------------------------------------------------------
# Main
# ----------------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser(description="Load the frozen config tables into BigQuery.")
    parser.add_argument("--dry-run", action="store_true", help="build and validate only; no cloud calls")
    args = parser.parse_args()
 
    ensure_directories()
    load_id = new_run_id()
 
    print("\nStep 1: build tables from the frozen config files")
    frames = build_frames()
    validate(frames)
    prepared = {name: prepare(name, frame) for name, frame in frames.items()}
 
    sensors = frames[RAW_TABLES["sensors"]]
    print(f"  {RAW_TABLES['locations']:26s}: {len(prepared[RAW_TABLES['locations']])} rows")
    print(f"  {RAW_TABLES['location_grid_cells']:26s}: {len(prepared[RAW_TABLES['location_grid_cells']])} rows")
    print(f"  {RAW_TABLES['sensors']:26s}: {len(sensors)} rows "
          f"({(sensors['category'] == 'pollution').sum()} pollution + {(sensors['category'] == 'weather').sum()} weather)")
    print("  integrity checks passed: unique ids, every sensor and grid-cell row maps to a known location")
 
    files = {}
    for table_name, frame in prepared.items():
        path = RAW_SUBDIRS["config_tables"] / f"{table_name}_{load_id}.csv"
        frame.to_csv(path, index=False, na_rep="", columns=csv_columns(table_name))
        with path.open("r", encoding="utf-8", newline="") as fh:
            check_csv_columns(table_name, next(csv.reader(fh)))
        files[table_name] = (path, len(frame))
    print(f"  CSV files written to {RAW_SUBDIRS['config_tables']} (headers match the schema)")
 
    if args.dry_run:
        print("\nDry run finished. Nothing was uploaded or loaded.")
        return
 
    setup_gcp_credentials()
    project_id = get_env("GCP_PROJECT_ID")
    bucket = storage.Client(project=project_id).bucket(get_env("GCS_BUCKET_NAME"))
    client = bigquery.Client(project=project_id)
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
 
    log_rows = []
    for table_name, (path, n_rows) in files.items():
        print(f"\nStep 2: {table_name}")
        blob = bucket.blob(f"{GCS_PREFIXES[table_name]}/load_id={load_id}/{path.name}")
        blob.upload_from_filename(str(path))
        uri = f"gs://{bucket.name}/{blob.name}"
        print(f"  uploaded {uri}")
 
        job_config = bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.CSV,
            skip_leading_rows=1,
            schema=bq_schema(table_name),
            autodetect=False,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,   # frozen table: replace, never append
            create_disposition=bigquery.CreateDisposition.CREATE_NEVER,
            max_bad_records=0,
        )
        try:
            job = client.load_table_from_uri(uri, full_table_id(table_name), job_config=job_config)
            job.result()
        except Exception as exc:
            print("  LOAD FAILED:", str(exc)[:600])
            sys.exit(1)
 
        print(f"  job {job.job_id}: rows loaded {job.output_rows}, expected {n_rows}")
        if job.output_rows != n_rows:
            print("  ERROR: loaded row count differs from the CSV.")
            sys.exit(1)
 
        log_rows.append({
            "run_id": load_id, "target_table": table_name, "gcs_uri": uri, "rows_loaded": n_rows,
            "load_job_id": job.job_id, "status": "success", "error_message": None, "loaded_at": now,
        })
 
    write_load_log(client, log_rows)
    print(f"\nraw_load_log: {len(log_rows)} rows written")
 
    print("\nStep 3: verify row counts in BigQuery")
    all_ok = True
    for table_name, (_, n_rows) in files.items():
        in_bq = list(client.query(f"SELECT COUNT(*) AS n FROM `{full_table_id(table_name)}`").result())[0]["n"]
        flag = "ok" if in_bq == n_rows else "MISMATCH"
        all_ok &= in_bq == n_rows
        print(f"  {table_name:26s}: BigQuery {in_bq}   CSV {n_rows}   {flag}")
    if not all_ok:
        sys.exit(1)
    print("\nConfig tables loaded and verified.")
 
 
if __name__ == "__main__":
    main()
 