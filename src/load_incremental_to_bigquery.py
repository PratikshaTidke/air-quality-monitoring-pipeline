
"""
load_incremental_to_bigquery.py

Loads incremental OpenAQ daily, hourly and Open-Meteo precipitation CSV files:
Local CSV -> GCS -> existing BigQuery raw tables.

Uses the existing explicit schemas and raw_load_log.
Historical loader remains untouched.
"""

import argparse
import csv
import sys
from datetime import datetime, timezone
from pathlib import Path

from google.cloud import bigquery, storage

from config import (
    PROJECT_ROOT,
    GCS_PREFIXES,
    RAW_TABLES,
    full_table_id,
    get_env,
    setup_gcp_credentials,
)

from schemas import bq_schema, check_csv_columns


TARGETS = {
    "days": {
        "table": RAW_TABLES["days"],
        "directory": PROJECT_ROOT / "data" / "incremental" / "openaq_days",
    },
    "hours": {
        "table": RAW_TABLES["hours"],
        "directory": PROJECT_ROOT / "data" / "incremental" / "openaq_hours",
    },
    "precip": {
        "table": RAW_TABLES["precip"],
        "directory": PROJECT_ROOT / "data" / "incremental" / "openmeteo_precip_daily",
    },
}


# ---------------------------------------------------------
# 1. Inspect and validate local CSV files
# ---------------------------------------------------------

def inspect_files(table_name, directory, run_id):

    files = sorted(directory.glob(f"*_{run_id}.csv"))

    if not files:
        raise FileNotFoundError(
            f"No CSV files found for run {run_id} in {directory}"
        )

    info = []

    for path in files:

        with path.open("r", encoding="utf-8", newline="") as fh:

            reader = csv.reader(fh)

            header = next(reader, None)

            check_csv_columns(table_name, header or [])

            row_count = sum(1 for _ in reader)

        if row_count == 0:
            print(f"Skipping empty CSV: {path.name}")
            continue

        info.append({
            "path": path,
            "rows": row_count,
            "size": path.stat().st_size,
        })

    if not info:
        raise ValueError("All CSV files are empty.")

    return info


# ---------------------------------------------------------
# 2. Upload CSV files to GCS
# ---------------------------------------------------------

def upload_files(bucket, prefix, info):

    uploaded = 0
    skipped = 0
    uris = []

    for item in info:

        blob_name = f"{prefix}/{item['path'].name}"

        blob = bucket.blob(blob_name)

        if blob.exists():

            blob.reload()

            if blob.size != item["size"]:
                raise RuntimeError(
                    f"GCS object already exists with a different size: "
                    f"{blob_name}. Not overwriting it."
                )

            skipped += 1

        else:

            blob.upload_from_filename(str(item["path"]))
            uploaded += 1

        uris.append(f"gs://{bucket.name}/{blob_name}")

    # Verify uploaded objects
    existing = {
        blob.name
        for blob in bucket.list_blobs(prefix=prefix + "/")
    }

    missing = [
        uri.split(f"gs://{bucket.name}/", 1)[1]
        for uri in uris
        if uri.split(f"gs://{bucket.name}/", 1)[1] not in existing
    ]

    if missing:
        raise RuntimeError(
            f"GCS verification failed. Missing objects: {missing[:3]}"
        )

    print(
        f"GCS: {uploaded} uploaded, "
        f"{skipped} already present, "
        f"{len(uris)} verified."
    )

    return uris


# ---------------------------------------------------------
# 3. Find files already loaded into BigQuery
# ---------------------------------------------------------

def already_loaded_uris(client, table_name):

    log_table = full_table_id(RAW_TABLES["load_log"])

    query = f"""
        SELECT gcs_uri
        FROM `{log_table}`
        WHERE target_table = @table_name
          AND status = 'success'
    """

    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter(
                "table_name", "STRING", table_name
            )
        ]
    )

    result = client.query(
        query, job_config=job_config
    ).result()

    return {row["gcs_uri"] for row in result}


# ---------------------------------------------------------
# 4. Write successful load records
# ---------------------------------------------------------

def write_load_log(client, rows):

    job_config = bigquery.LoadJobConfig(
        schema=bq_schema(RAW_TABLES["load_log"]),
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
        create_disposition=bigquery.CreateDisposition.CREATE_NEVER,
    )

    job = client.load_table_from_json(
        rows,
        full_table_id(RAW_TABLES["load_log"]),
        job_config=job_config,
    )

    job.result()


# ---------------------------------------------------------
# 5. Verify rows in BigQuery
# ---------------------------------------------------------

def count_rows_for_run(client, destination, run_id):

    query = f"""
        SELECT COUNT(*) AS row_count
        FROM `{destination}`
        WHERE run_id = @run_id
    """

    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter(
                "run_id", "STRING", run_id
            )
        ]
    )

    result = list(
        client.query(query, job_config=job_config).result()
    )

    return result[0]["row_count"]


# ---------------------------------------------------------
# 6. Main loading workflow
# ---------------------------------------------------------

def main():

    parser = argparse.ArgumentParser(
        description="Load incremental OpenAQ and Open-Meteo data into GCS and BigQuery."
    )

    parser.add_argument(
        "--table",
        required=True,
        choices=["days", "hours", "precip"],
        help="Select daily, hourly, or daily precipitation data.",
    )

    parser.add_argument(
        "--run-id",
        required=True,
        help="Run ID generated by incremental extraction.",
    )

    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate CSV files without cloud operations.",
    )

    args = parser.parse_args()

    target = TARGETS[args.table]

    table_name = target["table"]
    directory = target["directory"]
    run_id = args.run_id

    print("\n========================================")
    print("INCREMENTAL BIGQUERY LOADER")
    print("========================================")

    print(f"Table      : {table_name}")
    print(f"Run ID     : {run_id}")
    print(f"Directory  : {directory}")

    # Step 1: Validate CSV files
    print("\nStep 1: Validating local CSV files")

    info = inspect_files(
        table_name,
        directory,
        run_id,
    )

    local_rows = sum(item["rows"] for item in info)

    print(f"Files      : {len(info)}")
    print(f"Local rows : {local_rows}")
    print("CSV headers match the existing BigQuery schema.")

    # Dry run stops here
    if args.dry_run:

        print("\nDRY RUN SUCCESSFUL.")
        print("No GCS upload or BigQuery operation performed.")

        return

    # Step 2: Authenticate
    print("\nStep 2: Connecting to GCP")

    setup_gcp_credentials()

    project_id = get_env("GCP_PROJECT_ID")
    bucket_name = get_env("GCS_BUCKET_NAME")

    storage_client = storage.Client(project=project_id)
    bq_client = bigquery.Client(project=project_id)

    bucket = storage_client.bucket(bucket_name)

    # Step 3: Upload to GCS
    prefix = (
        f"{GCS_PREFIXES[table_name]}/"
        f"run_id={run_id}"
    )

    print("\nStep 3: Uploading files to GCS")

    uris = upload_files(
        bucket,
        prefix,
        info,
    )

    rows_by_uri = {
        uri: item["rows"]
        for uri, item in zip(uris, info)
    }

    # Step 4: Identify already-loaded files
    print("\nStep 4: Checking raw_load_log")

    loaded_uris = already_loaded_uris(
        bq_client,
        table_name,
    )

    pending = [
        uri for uri in uris
        if uri not in loaded_uris
    ]

    print(f"Already loaded : {len(uris) - len(pending)}")
    print(f"Pending        : {len(pending)}")

    destination = full_table_id(table_name)

    # If everything was previously loaded, verify and stop
    if not pending:

        existing_rows = count_rows_for_run(
            bq_client,
            destination,
            run_id,
        )

        print(f"\nExisting BigQuery rows for run: {existing_rows}")

        if existing_rows == local_rows:
            print("This run is already loaded and verified.")
            return

        raise RuntimeError(
            "Load log says files were loaded, but BigQuery "
            "row count does not match the local CSV count."
        )

    # Step 5: Load into existing BigQuery table
    print("\nStep 5: Loading into BigQuery")
    print(f"Destination: {destination}")

    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.CSV,
        skip_leading_rows=1,
        schema=bq_schema(table_name),
        autodetect=False,
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
        create_disposition=bigquery.CreateDisposition.CREATE_NEVER,
        max_bad_records=0,
    )

    expected_rows = sum(
        rows_by_uri[uri] for uri in pending
    )

    now = datetime.now(timezone.utc).isoformat()

    job = bq_client.load_table_from_uri(
        pending,
        destination,
        job_config=job_config,
    )

    job.result()

    print(f"Load job ID : {job.job_id}")
    print(f"Rows loaded : {job.output_rows}")
    print(f"Expected    : {expected_rows}")

    if job.output_rows != expected_rows:

        raise RuntimeError(
            "BigQuery loaded row count differs from expected count. "
            "Load log will not mark these files successful."
        )

    # Step 6: Record successful files
    print("\nStep 6: Writing raw_load_log")

    log_rows = [
        {
            "run_id": run_id,
            "target_table": table_name,
            "gcs_uri": uri,
            "rows_loaded": rows_by_uri[uri],
            "load_job_id": job.job_id,
            "status": "success",
            "error_message": None,
            "loaded_at": now,
        }
        for uri in pending
    ]

    write_load_log(
        bq_client,
        log_rows,
    )

    print(f"Load log records written: {len(log_rows)}")

    # Step 7: Final verification
    print("\nStep 7: Verifying BigQuery row count")

    actual_rows = count_rows_for_run(
        bq_client,
        destination,
        run_id,
    )

    print(f"Local rows      : {local_rows}")
    print(f"BigQuery rows   : {actual_rows}")

    if actual_rows != local_rows:

        raise RuntimeError(
            "Final row count verification failed."
        )

    print("\n========================================")
    print("INCREMENTAL LOAD SUCCESSFUL")
    print("========================================")


if __name__ == "__main__":
    main()
