import argparse
import csv
import sys
from datetime import datetime, timezone
 
from google.cloud import bigquery, storage
 
from config import (
    GCS_PREFIXES,
    RAW_SUBDIRS,
    RAW_TABLES,
    full_table_id,
    get_env,
    setup_gcp_credentials,
)
from schemas import bq_schema, check_csv_columns
 
TARGETS = {
    "days": (RAW_TABLES["days"], RAW_SUBDIRS["openaq_days"]),
    "hours": (RAW_TABLES["hours"], RAW_SUBDIRS["openaq_hours"]),
    "precip": (RAW_TABLES["precip"], RAW_SUBDIRS["openmeteo_precip_daily"]),
}
 
 
# ----------------------------------------------------------------------------
# Local files
# ----------------------------------------------------------------------------
def inspect_files(table_name, directory, run_id):
    """Validate each CSV header and count its data rows."""
    files = [
        path for path in sorted(directory.glob(f"*_{run_id}.csv"))
        # a real run must never pick up files of a pilot run
        if run_id.startswith("pilot_") or not path.name.endswith(f"_pilot_{run_id}.csv")
    ]
    if not files:
        sys.exit(f"No CSV files found for run {run_id} in {directory}")
 
    info = []
    for path in files:
        with path.open("r", encoding="utf-8", newline="") as fh:
            reader = csv.reader(fh)
            header = next(reader, None)
            check_csv_columns(table_name, header or [])
            rows = sum(1 for _ in reader)
        info.append({"path": path, "rows": rows, "size": path.stat().st_size})
    return info
 
 
# ----------------------------------------------------------------------------
# GCS upload
# ----------------------------------------------------------------------------
def upload_files(bucket, prefix, info):
    """Upload files that are not yet in the bucket (same name and size). Returns gcs uris."""
    uploaded = skipped = 0
    uris = []
    for item in info:
        blob_name = f"{prefix}/{item['path'].name}"
        blob = bucket.blob(blob_name)
        if blob.exists():
            blob.reload()
            if blob.size == item["size"]:
                skipped += 1
                uris.append(f"gs://{bucket.name}/{blob_name}")
                continue
        blob.upload_from_filename(str(item["path"]))
        uploaded += 1
        uris.append(f"gs://{bucket.name}/{blob_name}")
 
    existing = {b.name for b in bucket.list_blobs(prefix=prefix + "/")}
    missing = [i["path"].name for i in info if f"{prefix}/{i['path'].name}" not in existing]
    if missing:
        raise RuntimeError(f"{len(missing)} file(s) missing in GCS after upload, e.g. {missing[:3]}")
    print(f"  GCS upload: {uploaded} uploaded, {skipped} already present, {len(uris)} verified")
    return uris
 
 
# ----------------------------------------------------------------------------
# BigQuery helpers
# ----------------------------------------------------------------------------
def already_loaded_uris(client, table_name):
    log_table = full_table_id(RAW_TABLES["load_log"])
    query = f"SELECT gcs_uri FROM `{log_table}` WHERE target_table = @t AND status = 'success'"
    config = bigquery.QueryJobConfig(
        query_parameters=[bigquery.ScalarQueryParameter("t", "STRING", table_name)]
    )
    return {row["gcs_uri"] for row in client.query(query, job_config=config).result()}
 
 
def write_load_log(client, rows):
    config = bigquery.LoadJobConfig(
        schema=bq_schema(RAW_TABLES["load_log"]),
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
        create_disposition=bigquery.CreateDisposition.CREATE_NEVER,
    )
    client.load_table_from_json(rows, full_table_id(RAW_TABLES["load_log"]), job_config=config).result()
 
 
def count_rows_for_run(client, destination, run_id):
    query = f"SELECT COUNT(*) AS n FROM `{destination}` WHERE run_id = @r"
    config = bigquery.QueryJobConfig(
        query_parameters=[bigquery.ScalarQueryParameter("r", "STRING", run_id)]
    )
    return list(client.query(query, job_config=config).result())[0]["n"]
 
 
def drop_pilot_tables(client):
    for table_name in RAW_TABLES.values():
        pilot = f"{full_table_id(table_name)}_pilot"
        client.delete_table(pilot, not_found_ok=True)
        print(f"  dropped (if it existed): {pilot}")
 
 
# ----------------------------------------------------------------------------
# Main
# ----------------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser(description="Upload extracted CSV files to GCS and load them into BigQuery.")
    parser.add_argument("--table", choices=sorted(TARGETS), help="days, hours or precip")
    parser.add_argument("--run-id", help="run id printed by the extraction script")
    parser.add_argument("--dry-run", action="store_true", help="validate local files only; no cloud calls")
    parser.add_argument("--drop-pilot-tables", action="store_true", help="delete the scratch *_pilot tables")
    args = parser.parse_args()
 
    if args.drop_pilot_tables:
        setup_gcp_credentials()
        drop_pilot_tables(bigquery.Client(project=get_env("GCP_PROJECT_ID")))
        return
    if not args.table or not args.run_id:
        sys.exit("--table and --run-id are required (see --help).")
 
    table_name, directory = TARGETS[args.table]
    run_id = args.run_id
    is_pilot = run_id.startswith("pilot_")
 
    print(f"\nTable   : {table_name}{'  (PILOT -> scratch table, real table untouched)' if is_pilot else ''}")
    print(f"Run id  : {run_id}")
 
    info = inspect_files(table_name, directory, run_id)
    local_rows = sum(i["rows"] for i in info)
    print(f"Local   : {len(info)} files, {local_rows} data rows, headers match the schema")
 
    if args.dry_run:
        print("\nDry run finished. Nothing was uploaded or loaded.")
        return
 
    setup_gcp_credentials()
    project_id = get_env("GCP_PROJECT_ID")
    bucket = storage.Client(project=project_id).bucket(get_env("GCS_BUCKET_NAME"))
    client = bigquery.Client(project=project_id)
 
    prefix = f"{GCS_PREFIXES[table_name]}/run_id={run_id}"
    print("\nStep 1: upload to GCS")
    uris = upload_files(bucket, prefix, info)
    rows_by_uri = {u: i["rows"] for u, i in zip(uris, info)}
 
    destination = full_table_id(table_name + ("_pilot" if is_pilot else ""))
 
    if is_pilot:
        client.create_table(bigquery.Table(destination, schema=bq_schema(table_name)), exists_ok=True)
        pending = uris
    else:
        loaded = already_loaded_uris(client, table_name)
        pending = [u for u in uris if u not in loaded]
        print(f"  already loaded earlier: {len(uris) - len(pending)}   to load now: {len(pending)}")
        if not pending:
            print("\nNothing to load: every file of this run is already in BigQuery.")
            return
 
    print(f"\nStep 2: load {len(pending)} files into {destination}")
    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.CSV,
        skip_leading_rows=1,
        schema=bq_schema(table_name),
        autodetect=False,
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
        create_disposition=bigquery.CreateDisposition.CREATE_NEVER,
        max_bad_records=0,
    )
    expected_rows = sum(rows_by_uri[u] for u in pending)
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
 
    try:
        job = client.load_table_from_uri(pending, destination, job_config=job_config)
        job.result()
    except Exception as exc:
        print("\nLOAD FAILED:", str(exc)[:800])
        if not is_pilot:
            write_load_log(client, [{
                "run_id": run_id, "target_table": table_name, "gcs_uri": f"gs://{bucket.name}/{prefix}/",
                "rows_loaded": 0, "load_job_id": None, "status": "failed",
                "error_message": str(exc)[:1000], "loaded_at": now,
            }])
        sys.exit(1)
 
    print(f"  job {job.job_id} finished, rows loaded: {job.output_rows}, expected: {expected_rows}")
    if job.output_rows != expected_rows:
        print("\nERROR: loaded row count differs from the local CSV count. Not marking files as loaded.")
        sys.exit(1)
 
    if not is_pilot:
        write_load_log(client, [{
            "run_id": run_id, "target_table": table_name, "gcs_uri": u,
            "rows_loaded": rows_by_uri[u], "load_job_id": job.job_id, "status": "success",
            "error_message": None, "loaded_at": now,
        } for u in pending])
        print(f"  raw_load_log: {len(pending)} rows written")
 
    print("\nStep 3: verify")
    in_bq = count_rows_for_run(client, destination, run_id)
    print(f"  rows in BigQuery for this run_id: {in_bq}   (local rows of this run: {local_rows})")
    if is_pilot or in_bq == local_rows:
        print("\nLoad finished and verified.")
    else:
        print("\nWARNING: BigQuery count differs from the local count for this run_id.")
        sys.exit(1)
 
 
if __name__ == "__main__":
    main()
 