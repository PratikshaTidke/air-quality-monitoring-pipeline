import argparse
import csv
import json
import sys
from datetime import datetime, timezone
 
import pandas as pd
 
from config import (
    DAILY_REQUEST_FROM,
    DAILY_REQUEST_TO,
    OPENAQ_MIN_SECONDS_BETWEEN_CALLS,
    POLLUTION_SENSORS_CSV,
    RAW_SUBDIRS,
    RAW_TABLES,
    WEATHER_SENSORS_CSV,
    ensure_directories,
    new_run_id,
)
from openaq_client import OpenAQClient, flatten_record
from schemas import TABLES, check_csv_columns, csv_columns
 
TABLE = RAW_TABLES["days"]                       # raw_openaq_days
OUT_DIR = RAW_SUBDIRS["openaq_days"]
LOG_DIR = RAW_SUBDIRS["logs"]
COLUMNS = csv_columns(TABLE)
REQUIRED_COLUMNS = [name for name, _, mode, _ in TABLES[TABLE]["fields"] if mode == "REQUIRED"]
 
PILOT_PARAMETERS = ["no2", "temperature", "relativehumidity"]
 
 
# ----------------------------------------------------------------------------
# Task list (which sensors to fetch)
# ----------------------------------------------------------------------------
def load_tasks():
    pollution = pd.read_csv(POLLUTION_SENSORS_CSV)
    weather = pd.read_csv(WEATHER_SENSORS_CSV)
 
    pol = pollution[pollution["granularity"] == "daily"][["sensor_id", "location_id", "pollutant"]]
    pol = pol.rename(columns={"pollutant": "parameter"})
    pol["category"] = "pollution"
 
    wea = weather[weather["granularity"] == "daily"][["sensor_id", "location_id", "parameter"]].copy()
    wea["category"] = "weather"
 
    tasks = pd.concat([pol, wea], ignore_index=True)
    tasks = tasks.drop_duplicates("sensor_id").sort_values(["parameter", "location_id"]).reset_index(drop=True)
    tasks["sensor_id"] = tasks["sensor_id"].astype(int)
    tasks["location_id"] = tasks["location_id"].astype(int)
    return tasks
 
 
def pick_tasks(tasks, pilot, limit):
    if pilot:
        picked = []
        for parameter in PILOT_PARAMETERS:
            subset = tasks[tasks["parameter"] == parameter]
            if not subset.empty:
                picked.append(subset.iloc[[0]])
        return pd.concat(picked, ignore_index=True) if picked else tasks.head(0)
    if limit:
        step = max(len(tasks) // limit, 1)
        return tasks.iloc[::step].head(limit).reset_index(drop=True)
    return tasks
 
 
# ----------------------------------------------------------------------------
# Manifest (one JSON line per sensor attempt)
# ----------------------------------------------------------------------------
def manifest_path(run_id):
    return LOG_DIR / f"openaq_days_{run_id}_manifest.jsonl"
 
 
def read_manifest(run_id):
    """Latest status per sensor for this run."""
    path = manifest_path(run_id)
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
 
 
def append_manifest(run_id, row):
    with manifest_path(run_id).open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(row) + "\n")
 
 
# ----------------------------------------------------------------------------
# One sensor
# ----------------------------------------------------------------------------
def extract_sensor(client, task, run_id):
    sensor_id = int(task["sensor_id"])
    location_id = int(task["location_id"])
    endpoint = f"/v3/sensors/{sensor_id}/days"
    file_name = f"days_sensor-{sensor_id}_{run_id}.csv"
    final_path = OUT_DIR / file_name
    part_path = OUT_DIR / (file_name + ".part")
 
    rows = pages = duplicates = 0
    first_utc = last_utc = None
    seen_periods, units = set(), set()
 
    try:
        with part_path.open("w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=COLUMNS, extrasaction="raise")
            writer.writeheader()
 
            for page, results in client.pages(
                f"/sensors/{sensor_id}/days",
                {"date_from": DAILY_REQUEST_FROM, "date_to": DAILY_REQUEST_TO},
            ):
                pages = page
                fetched_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
                audit = {
                    "run_id": run_id,
                    "extraction_timestamp": fetched_at,
                    "source_endpoint": endpoint,
                    "request_from": DAILY_REQUEST_FROM,
                    "request_to": DAILY_REQUEST_TO,
                    "page_number": page,
                    "source_file": file_name,
                }
                for rec in results:
                    row = flatten_record(rec, sensor_id, location_id, audit)
 
                    missing = [c for c in REQUIRED_COLUMNS if row.get(c) in (None, "")]
                    if missing:
                        raise ValueError(f"record missing required fields {missing}")
 
                    writer.writerow(row)
                    rows += 1
                    start = row["datetime_from_utc"]
                    first_utc = start if first_utc is None or start < first_utc else first_utc
                    last_utc = start if last_utc is None or start > last_utc else last_utc
                    if start in seen_periods:
                        duplicates += 1
                    seen_periods.add(start)
                    if row["unit"]:
                        units.add(row["unit"])
 
        if rows == 0:
            part_path.unlink(missing_ok=True)
            status, file_name_out = "empty", None
        else:
            part_path.replace(final_path)
            with final_path.open("r", encoding="utf-8") as fh:   # header must match the schema
                check_csv_columns(TABLE, next(csv.reader(fh)))
            status, file_name_out = "ok", file_name
 
    except Exception:
        part_path.unlink(missing_ok=True)
        raise
 
    return {
        "run_id": run_id, "sensor_id": sensor_id, "location_id": location_id,
        "parameter": task["parameter"], "category": task["category"],
        "status": status, "rows": rows, "pages": pages,
        "first_period_utc": first_utc, "last_period_utc": last_utc,
        "duplicate_periods": duplicates, "units": sorted(units), "file": file_name_out,
        "finished_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }
 
 
# ----------------------------------------------------------------------------
# Main
# ----------------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser(description="Extract daily OpenAQ data to local CSV files.")
    parser.add_argument("--pilot", action="store_true", help="3 sensors: no2, temperature, relativehumidity")
    parser.add_argument("--limit", type=int, default=None, help="only N sensors spread across the list")
    parser.add_argument("--resume", metavar="RUN_ID", default=None, help="continue an earlier run")
    args = parser.parse_args()
 
    ensure_directories()
    tasks = pick_tasks(load_tasks(), args.pilot, args.limit)
    if tasks.empty:
        sys.exit("No sensors to process (check config/pollution_sensors.csv and weather_sensors.csv).")
 
    if args.resume:
        run_id = args.resume
    else:
        run_id = ("pilot_" if args.pilot else "") + new_run_id()
 
    done = {sid for sid, row in read_manifest(run_id).items() if row["status"] in ("ok", "empty")}
    pending = tasks[~tasks["sensor_id"].isin(done)]
 
    print(f"\nRun id        : {run_id}")
    print(f"Window        : {DAILY_REQUEST_FROM} to {DAILY_REQUEST_TO}")
    print(f"Sensors total : {len(tasks)}   already done: {len(done & set(tasks['sensor_id']))}   to fetch: {len(pending)}")
    print(f"Estimated time: about {len(pending) * OPENAQ_MIN_SECONDS_BETWEEN_CALLS / 60:.0f} minutes\n")
 
    client = OpenAQClient()
    failed = []
 
    for i, (_, task) in enumerate(pending.iterrows(), 1):
        try:
            result = extract_sensor(client, task, run_id)
        except PermissionError:
            raise
        except Exception as exc:
            result = {
                "run_id": run_id, "sensor_id": int(task["sensor_id"]),
                "location_id": int(task["location_id"]), "parameter": task["parameter"],
                "category": task["category"], "status": "failed", "error": str(exc)[:300],
                "finished_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            }
            failed.append(result)
        append_manifest(run_id, result)
 
        if i % 25 == 0 or i == len(pending):
            print(f"  {i}/{len(pending)} sensors processed | failed so far: {len(failed)}")
 
    # ---- summary from the manifest (covers resumed runs too) ----
    final = {sid: row for sid, row in read_manifest(run_id).items() if sid in set(tasks["sensor_id"])}
    ok = [r for r in final.values() if r["status"] == "ok"]
    empty = [r for r in final.values() if r["status"] == "empty"]
    bad = [r for r in final.values() if r["status"] == "failed"]
    total_rows = sum(r["rows"] for r in ok)
 
    units = {}
    for r in ok:
        units.setdefault(r["parameter"], set()).update(r["units"])
 
    summary = {
        "run_id": run_id, "table": TABLE, "window": [DAILY_REQUEST_FROM, DAILY_REQUEST_TO],
        "sensors_requested": len(tasks), "ok": len(ok), "empty": len(empty), "failed": len(bad),
        "total_rows": total_rows,
        "sensors_with_duplicate_periods": sum(1 for r in ok if r["duplicate_periods"] > 0),
        "units_by_parameter": {k: sorted(v) for k, v in units.items()},
        "empty_sensor_ids": [r["sensor_id"] for r in empty],
        "failed_sensors": [{"sensor_id": r["sensor_id"], "error": r.get("error")} for r in bad],
        "api_calls_this_session": client.calls,
        "output_dir": str(OUT_DIR),
    }
    (LOG_DIR / f"openaq_days_{run_id}_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
 
    print("\n==================== SUMMARY ====================")
    print("  run id          :", run_id)
    print("  sensors ok      :", len(ok))
    print("  sensors empty   :", len(empty), "(no records returned)")
    print("  sensors failed  :", len(bad))
    print("  total rows      :", total_rows)
    print("  sensors with duplicate periods:", summary["sensors_with_duplicate_periods"])
    print("  units by parameter:")
    for parameter, unit_list in sorted(summary["units_by_parameter"].items()):
        print(f"    {parameter:17s} {unit_list}")
    print("  files in        :", OUT_DIR)
 
    if bad:
        print(f"\nWARNING: {len(bad)} sensor(s) failed. Rerun with:  --resume {run_id}")
        for r in bad[:10]:
            print(f"  {r['sensor_id']}: {r.get('error')}")
        sys.exit(1)
    if empty:
        print(f"\nNOTE: {len(empty)} sensor(s) returned no records (listed in the summary JSON).")
    print("\nNext: load the files to BigQuery:")
    print(f"  python src/load_to_bigquery.py --table days --run-id {run_id}")
 
 
if __name__ == "__main__":
    main()
 