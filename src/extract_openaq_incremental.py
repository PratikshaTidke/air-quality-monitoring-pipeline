
"""
Incremental OpenAQ extraction
-----------------------------
Fetches the latest 3 completed days for daily and hourly sensors.

Historical extraction scripts and historical date constants remain untouched.
Output is stored separately under data/incremental/.
CSV columns match the existing raw_openaq_days and raw_openaq_hours schemas.
"""

import argparse
import csv
import json
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd

from config import (
    OPENAQ_MIN_SECONDS_BETWEEN_CALLS,
    OPENAQ_HOURLY_EXTRACTION_MIN_SECONDS,
    POLLUTION_SENSORS_CSV,
    WEATHER_SENSORS_CSV,
    RAW_TABLES,
    ensure_directories,
    new_run_id,
)
from openaq_client import OpenAQClient, flatten_record
from schemas import TABLES, check_csv_columns, csv_columns


# ---------------------------------------------------------------------
# Paths: intentionally separate from historical extraction directories
# ---------------------------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parent.parent
INCREMENTAL_ROOT = PROJECT_ROOT / "data" / "incremental"
LOG_DIR = INCREMENTAL_ROOT / "_logs"

OUTPUTS = {
    "daily": {
        "table": RAW_TABLES["days"],
        "endpoint": "days",
        "directory": INCREMENTAL_ROOT / "openaq_days",
        "manifest_prefix": "openaq_incremental_days",
        "pilot_parameters": ["no2", "temperature", "relativehumidity"],
    },
    "hourly": {
        "table": RAW_TABLES["hours"],
        "endpoint": "hours",
        "directory": INCREMENTAL_ROOT / "openaq_hours",
        "manifest_prefix": "openaq_incremental_hours",
        "pilot_parameters": ["pm25", "pm10", "wind_speed", "wind_direction"],
    },
}

LOCAL_TZ = ZoneInfo("Asia/Kolkata")
OVERLAP_DAYS = 3


# ---------------------------------------------------------------------
# Incremental date window
# ---------------------------------------------------------------------

def get_incremental_window():
    """
    Fetch the last 3 completed local calendar days.

    Example:
      If today is 2026-11-15:
        daily: 2026-11-12 through 2026-11-14 (inclusive)
        hourly: 2026-11-12 00:00 IST through 2026-11-15 00:00 IST
    """
    today = datetime.now(LOCAL_TZ).date()
    start_date = today - timedelta(days=OVERLAP_DAYS)
    end_date = today - timedelta(days=1)

    daily_from = start_date.isoformat()
    daily_to = end_date.isoformat()

    hourly_from = datetime.combine(
        start_date, datetime.min.time(), tzinfo=LOCAL_TZ
    ).isoformat()

    hourly_to = datetime.combine(
        today, datetime.min.time(), tzinfo=LOCAL_TZ
    ).isoformat()

    return {
        "daily": (daily_from, daily_to),
        "hourly": (hourly_from, hourly_to),
    }


# ---------------------------------------------------------------------
# Sensor task selection: same source CSVs and selection logic as history
# ---------------------------------------------------------------------

def load_tasks(granularity):
    pollution = pd.read_csv(POLLUTION_SENSORS_CSV)
    weather = pd.read_csv(WEATHER_SENSORS_CSV)

    pol = pollution[
        pollution["granularity"] == granularity
    ][["sensor_id", "location_id", "pollutant"]].copy()

    pol = pol.rename(columns={"pollutant": "parameter"})
    pol["category"] = "pollution"

    wea = weather[
        weather["granularity"] == granularity
    ][["sensor_id", "location_id", "parameter"]].copy()

    wea["category"] = "weather"

    tasks = pd.concat([pol, wea], ignore_index=True)
    tasks = (
        tasks.drop_duplicates("sensor_id")
        .sort_values(["parameter", "location_id"])
        .reset_index(drop=True)
    )

    tasks["sensor_id"] = tasks["sensor_id"].astype(int)
    tasks["location_id"] = tasks["location_id"].astype(int)

    return tasks


def pick_tasks(tasks, pilot=False, limit=None, pilot_parameters=None):
    if pilot:
        picked = []
        for parameter in pilot_parameters or []:
            subset = tasks[tasks["parameter"] == parameter]
            if not subset.empty:
                picked.append(subset.iloc[[0]])

        return (
            pd.concat(picked, ignore_index=True)
            if picked else tasks.head(0)
        )

    if limit is not None:
        if limit < 1:
            raise ValueError("--limit must be at least 1")

        return tasks.head(limit).reset_index(drop=True)

    return tasks


# ---------------------------------------------------------------------
# Manifest helpers
# ---------------------------------------------------------------------

def manifest_path(granularity, run_id):
    prefix = OUTPUTS[granularity]["manifest_prefix"]
    return LOG_DIR / f"{prefix}_{run_id}_manifest.jsonl"


def read_manifest(granularity, run_id):
    path = manifest_path(granularity, run_id)
    latest = {}

    if not path.exists():
        return latest

    with path.open("r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if line:
                row = json.loads(line)
                latest[int(row["sensor_id"])] = row

    return latest


def append_manifest(granularity, run_id, row):
    path = manifest_path(granularity, run_id)

    with path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(row) + "\n")


# ---------------------------------------------------------------------
# Extract one sensor
# ---------------------------------------------------------------------

def extract_sensor(client, granularity, task, run_id, request_from, request_to):
    config = OUTPUTS[granularity]
    table = config["table"]
    endpoint_name = config["endpoint"]

    sensor_id = int(task["sensor_id"])
    location_id = int(task["location_id"])

    endpoint = f"/v3/sensors/{sensor_id}/{endpoint_name}"

    file_name = (
        f"{endpoint_name}_sensor-{sensor_id}_{run_id}.csv"
    )

    output_dir = config["directory"]
    output_dir.mkdir(parents=True, exist_ok=True)

    final_path = output_dir / file_name
    part_path = output_dir / (file_name + ".part")

    columns = csv_columns(table)
    required_columns = [
        name
        for name, _, mode, _ in TABLES[table]["fields"]
        if mode == "REQUIRED"
    ]

    rows = 0
    pages = 0
    duplicates = 0
    first_period = None
    last_period = None
    seen_periods = set()
    units = set()

    # API parameter names differ between daily and hourly endpoints.
    if granularity == "daily":
        params = {
            "date_from": request_from,
            "date_to": request_to,
        }
    else:
        params = {
            "datetime_from": request_from,
            "datetime_to": request_to,
        }

    try:
        with part_path.open("w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(
                fh,
                fieldnames=columns,
                extrasaction="raise",
            )
            writer.writeheader()

            for page, results in client.pages(
                f"/sensors/{sensor_id}/{endpoint_name}",
                params,
            ):
                pages = page

                fetched_at = datetime.now(timezone.utc).isoformat(
                    timespec="seconds"
                )

                audit = {
                    "run_id": run_id,
                    "extraction_timestamp": fetched_at,
                    "source_endpoint": endpoint,
                    "request_from": request_from,
                    "request_to": request_to,
                    "page_number": page,
                    "source_file": file_name,
                }

                for record in results:
                    row = flatten_record(
                        record,
                        sensor_id,
                        location_id,
                        audit,
                    )

                    missing = [
                        column
                        for column in required_columns
                        if row.get(column) in (None, "")
                    ]

                    if missing:
                        raise ValueError(
                            f"Sensor {sensor_id}, page {page}: "
                            f"missing required fields {missing}"
                        )

                    period = row["datetime_from_utc"]

                    # Protect against repeated periods within this sensor's response.
                    if period in seen_periods:
                        duplicates += 1
                        continue

                    seen_periods.add(period)

                    writer.writerow(row)
                    rows += 1

                    first_period = (
                        period if first_period is None
                        else min(first_period, period)
                    )
                    last_period = (
                        period if last_period is None
                        else max(last_period, period)
                    )

                    if row.get("unit"):
                        units.add(row["unit"])

        if rows == 0:
            part_path.unlink(missing_ok=True)
            status = "empty"
            file_output = None
        else:
            part_path.replace(final_path)

            with final_path.open("r", encoding="utf-8") as fh:
                check_csv_columns(table, next(csv.reader(fh)))

            status = "ok"
            file_output = file_name

    except Exception:
        part_path.unlink(missing_ok=True)
        raise

    return {
        "run_id": run_id,
        "granularity": granularity,
        "sensor_id": sensor_id,
        "location_id": location_id,
        "parameter": task["parameter"],
        "category": task["category"],
        "status": status,
        "rows": rows,
        "pages": pages,
        "duplicate_periods_skipped": duplicates,
        "first_period_utc": first_period,
        "last_period_utc": last_period,
        "units": sorted(units),
        "file": file_output,
        "request_from": request_from,
        "request_to": request_to,
        "finished_at": datetime.now(timezone.utc).isoformat(
            timespec="seconds"
        ),
    }


# ---------------------------------------------------------------------
# Run one granularity
# ---------------------------------------------------------------------

def run_granularity(
    granularity,
    run_id,
    request_from,
    request_to,
    pilot=False,
    limit=None,
    resume=False,
):
    config = OUTPUTS[granularity]

    tasks = pick_tasks(
        load_tasks(granularity),
        pilot=pilot,
        limit=limit,
        pilot_parameters=config["pilot_parameters"],
    )

    if tasks.empty:
        print(f"No {granularity} sensors selected.")
        return 0

    previous = read_manifest(granularity, run_id) if resume else {}

    done = {
        sensor_id
        for sensor_id, result in previous.items()
        if result["status"] in ("ok", "empty")
    }

    pending = tasks[~tasks["sensor_id"].isin(done)]

    print(f"\n{'=' * 55}")
    print(f"Granularity : {granularity}")
    print(f"Raw table   : {config['table']}")
    print(f"Window      : {request_from} to {request_to}")
    print(f"Sensors     : {len(tasks)}")
    print(f"Already done: {len(done & set(tasks['sensor_id']))}")
    print(f"To fetch    : {len(pending)}")
    print(f"Output      : {config['directory']}")

    min_interval = (
        OPENAQ_MIN_SECONDS_BETWEEN_CALLS
        if granularity == "daily"
        else OPENAQ_HOURLY_EXTRACTION_MIN_SECONDS
    )

    client = OpenAQClient(min_interval=min_interval)
    started = time.monotonic()
    failed = []

    try:
        for index, (_, task) in enumerate(pending.iterrows(), 1):
            try:
                result = extract_sensor(
                    client,
                    granularity,
                    task,
                    run_id,
                    request_from,
                    request_to,
                )

            except PermissionError:
                raise

            except Exception as exc:
                result = {
                    "run_id": run_id,
                    "granularity": granularity,
                    "sensor_id": int(task["sensor_id"]),
                    "location_id": int(task["location_id"]),
                    "parameter": task["parameter"],
                    "category": task["category"],
                    "status": "failed",
                    "error": str(exc)[:500],
                    "finished_at": datetime.now(timezone.utc).isoformat(
                        timespec="seconds"
                    ),
                }
                failed.append(result)

            append_manifest(granularity, run_id, result)

            if index % 10 == 0 or index == len(pending):
                elapsed = (time.monotonic() - started) / 60
                print(
                    f"  {index}/{len(pending)} sensors processed | "
                    f"failed: {len(failed)} | elapsed: {elapsed:.1f} min"
                )

    except KeyboardInterrupt:
        print(
            f"\nInterrupted. Resume this run using:\n"
            f"python src/extract_openaq_incremental.py "
            f"--resume {run_id}"
        )
        raise

    # Build final summary from the manifest, including resumed sensors.
    wanted = set(tasks["sensor_id"])
    final = {
        sensor_id: result
        for sensor_id, result in read_manifest(granularity, run_id).items()
        if sensor_id in wanted
    }

    ok = [r for r in final.values() if r["status"] == "ok"]
    empty = [r for r in final.values() if r["status"] == "empty"]
    bad = [r for r in final.values() if r["status"] == "failed"]

    summary = {
        "run_id": run_id,
        "granularity": granularity,
        "table": config["table"],
        "window": [request_from, request_to],
        "sensors_requested": len(tasks),
        "ok": len(ok),
        "empty": len(empty),
        "failed": len(bad),
        "total_rows": sum(r["rows"] for r in ok),
        "duplicate_periods_skipped": sum(
            r.get("duplicate_periods_skipped", 0) for r in ok
        ),
        "failed_sensors": [
            {
                "sensor_id": r["sensor_id"],
                "error": r.get("error"),
            }
            for r in bad
        ],
        "api_calls_this_session": client.calls,
        "output_dir": str(config["directory"]),
    }

    summary_path = LOG_DIR / (
        f"{config['manifest_prefix']}_{run_id}_summary.json"
    )
    summary_path.write_text(
        json.dumps(summary, indent=2),
        encoding="utf-8",
    )

    print(f"\n{granularity.upper()} SUMMARY")
    print(json.dumps(summary, indent=2))

    return len(bad)


# ---------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(
        description="Incremental OpenAQ daily and hourly extraction."
    )

    parser.add_argument(
        "--granularity",
        choices=["daily", "hourly", "both"],
        default="both",
    )
    parser.add_argument("--pilot", action="store_true")
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--resume", metavar="RUN_ID", default=None)

    args = parser.parse_args()

    if args.pilot and args.limit is not None:
        parser.error("Use either --pilot or --limit, not both.")

    if args.limit is not None and args.limit < 1:
        parser.error("--limit must be at least 1.")

    ensure_directories()
    INCREMENTAL_ROOT.mkdir(parents=True, exist_ok=True)
    LOG_DIR.mkdir(parents=True, exist_ok=True)

    run_id = args.resume or f"incremental_{new_run_id()}"
    windows = get_incremental_window()

    granularities = (
        ["daily", "hourly"]
        if args.granularity == "both"
        else [args.granularity]
    )

    print(f"\nIncremental run ID: {run_id}")
    print(f"Overlap: {OVERLAP_DAYS} completed days")

    total_failures = 0

    for granularity in granularities:
        request_from, request_to = windows[granularity]

        total_failures += run_granularity(
            granularity=granularity,
            run_id=run_id,
            request_from=request_from,
            request_to=request_to,
            pilot=args.pilot,
            limit=args.limit,
            resume=bool(args.resume),
        )

    if total_failures:
        print(
            f"\nWARNING: {total_failures} sensor(s) failed. "
            f"Review the summary JSON and resume with run ID: {run_id}"
        )
        sys.exit(1)

    print("\nIncremental extraction completed successfully.")
    print(f"Run ID: {run_id}")
    print("Next step: incremental BigQuery loader (separate script).")


if __name__ == "__main__":
    main()
