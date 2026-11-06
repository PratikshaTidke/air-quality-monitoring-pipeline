import argparse
import csv
import json
import sys
import time
from datetime import datetime, timedelta, timezone

import pandas as pd

from config import (
    HOURLY_REQUEST_FROM,
    HOURLY_REQUEST_TO,
    OPENAQ_HOURLY_EXTRACTION_MIN_SECONDS,
    OPENAQ_PAGE_LIMIT,
    POLLUTION_SENSORS_CSV,
    RAW_SUBDIRS,
    RAW_TABLES,
    WEATHER_SENSORS_CSV,
    ensure_directories,
    new_run_id,
)
from openaq_client import OpenAQClient, flatten_record
from schemas import TABLES, check_csv_columns, csv_columns

TABLE = RAW_TABLES["hours"]                      # raw_openaq_hours
OUT_DIR = RAW_SUBDIRS["openaq_hours"]
LOG_DIR = RAW_SUBDIRS["logs"]
COLUMNS = csv_columns(TABLE)
REQUIRED_COLUMNS = [name for name, _, mode, _ in TABLES[TABLE]["fields"] if mode == "REQUIRED"]

PILOT_PARAMETERS = ["pm25", "pm10", "wind_speed", "wind_direction"]

WINDOW_HOURS = int(
    (datetime.fromisoformat(HOURLY_REQUEST_TO) - datetime.fromisoformat(HOURLY_REQUEST_FROM)).total_seconds() // 3600
)
EST_PAGES_PER_SENSOR = -(-WINDOW_HOURS // OPENAQ_PAGE_LIMIT)   # ceiling
WINDOW_START_UTC = datetime.fromisoformat(HOURLY_REQUEST_FROM).astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def build_windows(chunk_days):
    """(datetime_from, datetime_to) pairs that cover the whole extraction window.

    Without chunking this is the single full window. With chunking, each window is at most
    chunk_days long and starts ONE DAY EARLIER than the previous window ended, so a boundary
    hour can never be lost whatever the API's inclusive/exclusive rules are. Rows that appear
    in two windows are written once (the repeat is counted as overlap_skipped)."""
    start = datetime.fromisoformat(HOURLY_REQUEST_FROM)
    end = datetime.fromisoformat(HOURLY_REQUEST_TO)
    if not chunk_days:
        return [(HOURLY_REQUEST_FROM, HOURLY_REQUEST_TO)]
    windows, cursor = [], start
    while cursor < end:
        nxt = min(cursor + timedelta(days=chunk_days), end)
        # first window starts one hour early so the very first hour survives an exclusive 'from' filter
        window_from = start - timedelta(hours=1) if cursor == start else cursor - timedelta(days=1)
        windows.append((window_from.isoformat(), nxt.isoformat()))
        cursor = nxt
    return windows


# ----------------------------------------------------------------------------
# Task list
# ----------------------------------------------------------------------------
def load_tasks():
    pollution = pd.read_csv(POLLUTION_SENSORS_CSV)
    weather = pd.read_csv(WEATHER_SENSORS_CSV)

    pol = pollution[pollution["granularity"] == "hourly"][["sensor_id", "location_id", "pollutant"]]
    pol = pol.rename(columns={"pollutant": "parameter"})
    pol["category"] = "pollution"

    wea = weather[weather["granularity"] == "hourly"][["sensor_id", "location_id", "parameter"]].copy()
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
# Manifest
# ----------------------------------------------------------------------------
def manifest_path(run_id):
    return LOG_DIR / f"openaq_hours_{run_id}_manifest.jsonl"


def read_manifest(run_id):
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
def extract_sensor(client, task, run_id, windows):
    sensor_id = int(task["sensor_id"])
    location_id = int(task["location_id"])
    endpoint = f"/v3/sensors/{sensor_id}/hours"
    file_name = f"hours_sensor-{sensor_id}_{run_id}.csv"
    final_path = OUT_DIR / file_name
    part_path = OUT_DIR / (file_name + ".part")

    rows = pages = duplicates = overlap_skipped = 0
    first_utc = last_utc = None
    seen_periods, units = {}, set()   # period start -> index of the window that wrote it

    try:
        with part_path.open("w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=COLUMNS, extrasaction="raise")
            writer.writeheader()

            for window_index, (window_from, window_to) in enumerate(windows):
                for page, results in client.pages(
                    f"/sensors/{sensor_id}/hours",
                    {"datetime_from": window_from, "datetime_to": window_to},
                ):
                    pages += 1
                    fetched_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
                    audit = {
                        "run_id": run_id,
                        "extraction_timestamp": fetched_at,
                        "source_endpoint": endpoint,
                        "request_from": window_from,
                        "request_to": window_to,
                        "page_number": page,
                        "source_file": file_name,
                    }
                    for rec in results:
                        row = flatten_record(rec, sensor_id, location_id, audit)

                        missing = [c for c in REQUIRED_COLUMNS if row.get(c) in (None, "")]
                        if missing:
                            raise ValueError(f"record missing required fields {missing} (page {page})")

                        start = row["datetime_from_utc"]
                        if len(windows) > 1 and start < WINDOW_START_UTC:
                            continue                  # belongs before the project window
                        if start in seen_periods and seen_periods[start] != window_index:
                            overlap_skipped += 1          # same hour returned by two windows
                            continue
                        if start in seen_periods:
                            duplicates += 1               # a real duplicate inside one window
                        seen_periods[start] = window_index

                        writer.writerow(row)
                        rows += 1
                        first_utc = start if first_utc is None or start < first_utc else first_utc
                        last_utc = start if last_utc is None or start > last_utc else last_utc
                        if row["unit"]:
                            units.add(row["unit"])

        if rows == 0:
            part_path.unlink(missing_ok=True)
            status, file_name_out = "empty", None
        else:
            part_path.replace(final_path)
            with final_path.open("r", encoding="utf-8") as fh:
                check_csv_columns(TABLE, next(csv.reader(fh)))
            status, file_name_out = "ok", file_name

    except Exception:
        part_path.unlink(missing_ok=True)
        raise

    return {
        "run_id": run_id, "sensor_id": sensor_id, "location_id": location_id,
        "parameter": task["parameter"], "category": task["category"],
        "status": status, "rows": rows, "pages": pages,
        "windows": len(windows), "overlap_skipped": overlap_skipped,
        "pct_of_window_hours": round(100.0 * rows / WINDOW_HOURS, 1),
        "first_period_utc": first_utc, "last_period_utc": last_utc,
        "duplicate_periods": duplicates, "units": sorted(units), "file": file_name_out,
        "finished_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }


# ----------------------------------------------------------------------------
# Main
# ----------------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser(description="Extract hourly OpenAQ data to local CSV files.")
    parser.add_argument("--pilot", action="store_true", help="4 sensors: pm25, pm10, wind_speed, wind_direction")
    parser.add_argument("--limit", type=int, default=None, help="only N sensors spread across the list")
    parser.add_argument("--resume", metavar="RUN_ID", default=None, help="continue an earlier run")
    parser.add_argument("--chunk-days", type=int, default=None,
                        help="fetch each sensor in windows of N days (use when full-window requests time out)")
    args = parser.parse_args()

    ensure_directories()
    tasks = pick_tasks(load_tasks(), args.pilot, args.limit)
    if tasks.empty:
        sys.exit("No hourly sensors to process (check config/pollution_sensors.csv and weather_sensors.csv).")

    run_id = args.resume or (("pilot_" if args.pilot else "") + new_run_id())

    if args.chunk_days is not None and args.chunk_days < 7:
        sys.exit("--chunk-days must be at least 7.")
    windows = build_windows(args.chunk_days)

    done = {sid for sid, row in read_manifest(run_id).items() if row["status"] in ("ok", "empty")}
    pending = tasks[~tasks["sensor_id"].isin(done)]

    calls_per_sensor = EST_PAGES_PER_SENSOR + (len(windows) if args.chunk_days else 0)
    est_hours = len(pending) * calls_per_sensor * OPENAQ_HOURLY_EXTRACTION_MIN_SECONDS / 3600
    print(f"\nRun id        : {run_id}")
    print(f"Window        : {HOURLY_REQUEST_FROM} to {HOURLY_REQUEST_TO}  ({WINDOW_HOURS} hours per sensor)")
    print(f"Sensors total : {len(tasks)}   already done: {len(done & set(tasks['sensor_id']))}   to fetch: {len(pending)}")
    if args.chunk_days:
        print(f"Chunking      : {len(windows)} windows of {args.chunk_days} days per sensor (1-day overlap, repeats dropped)")
    print(f"Estimated time: up to about {est_hours:.1f} hours (about {calls_per_sensor} calls per sensor)")
    print("Keep the computer awake (Windows: Settings > Power > Screen and sleep > Never) and the terminal open.\n")

    client = OpenAQClient(min_interval=OPENAQ_HOURLY_EXTRACTION_MIN_SECONDS)
    failed = []
    started = time.monotonic()

    try:
        for i, (_, task) in enumerate(pending.iterrows(), 1):
            try:
                result = extract_sensor(client, task, run_id, windows)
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

            if i % 10 == 0 or i == len(pending):
                elapsed = (time.monotonic() - started) / 60
                eta = elapsed / i * (len(pending) - i)
                print(f"  {i}/{len(pending)} sensors | failed: {len(failed)} | "
                      f"elapsed {elapsed:.0f} min | about {eta:.0f} min left")
    except KeyboardInterrupt:
        print(f"\nInterrupted. Finished sensors are saved. Continue with:\n  python src/extract_openaq_hours.py --resume {run_id}")
        sys.exit(130)

    # ---- summary from the manifest (covers resumed runs too) ----
    wanted = set(tasks["sensor_id"])
    final = {sid: row for sid, row in read_manifest(run_id).items() if sid in wanted}
    ok = [r for r in final.values() if r["status"] == "ok"]
    empty = [r for r in final.values() if r["status"] == "empty"]
    bad = [r for r in final.values() if r["status"] == "failed"]
    total_rows = sum(r["rows"] for r in ok)

    units, availability = {}, {}
    for r in ok:
        units.setdefault(r["parameter"], set()).update(r["units"])
        availability.setdefault(r["parameter"], []).append(r["pct_of_window_hours"])

    summary = {
        "run_id": run_id, "table": TABLE, "window": [HOURLY_REQUEST_FROM, HOURLY_REQUEST_TO],
        "window_hours_per_sensor": WINDOW_HOURS,
        "chunk_days": args.chunk_days,
        "overlap_rows_skipped": sum(r.get("overlap_skipped", 0) for r in ok),
        "sensors_requested": len(tasks), "ok": len(ok), "empty": len(empty), "failed": len(bad),
        "total_rows": total_rows,
        "sensors_with_duplicate_periods": sum(1 for r in ok if r["duplicate_periods"] > 0),
        "units_by_parameter": {k: sorted(v) for k, v in units.items()},
        "availability_pct_of_window_by_parameter": {
            k: {"sensors": len(v), "mean": round(sum(v) / len(v), 1), "min": min(v), "max": max(v),
                "below_50pct": sum(1 for x in v if x < 50)}
            for k, v in availability.items()
        },
        "empty_sensor_ids": [r["sensor_id"] for r in empty],
        "failed_sensors": [{"sensor_id": r["sensor_id"], "error": r.get("error")} for r in bad],
        "api_calls_this_session": client.calls,
        "output_dir": str(OUT_DIR),
    }
    (LOG_DIR / f"openaq_hours_{run_id}_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")

    print("\n==================== SUMMARY ====================")
    print("  run id          :", run_id)
    print("  sensors ok      :", len(ok))
    print("  sensors empty   :", len(empty), "(no records returned)")
    print("  sensors failed  :", len(bad))
    print("  total rows      :", total_rows)
    print("  sensors with duplicate periods:", summary["sensors_with_duplicate_periods"])
    print("  units by parameter:")
    for parameter, unit_list in sorted(summary["units_by_parameter"].items()):
        print(f"    {parameter:15s} {unit_list}")
    print("  hours returned as % of the window (per sensor):")
    for parameter, stats in sorted(summary["availability_pct_of_window_by_parameter"].items()):
        print(f"    {parameter:15s} mean {stats['mean']}%  min {stats['min']}%  max {stats['max']}%  "
              f"sensors below 50%: {stats['below_50pct']}")
    print("  files in        :", OUT_DIR)

    if bad:
        print(f"\nWARNING: {len(bad)} sensor(s) failed. Rerun with:  --resume {run_id}")
        for r in bad[:10]:
            print(f"  {r['sensor_id']}: {r.get('error')}")
        sys.exit(1)
    if empty:
        print(f"\nNOTE: {len(empty)} sensor(s) returned no records (listed in the summary JSON).")
    print("\nNext: load the files to BigQuery:")
    print(f"  python src/load_to_bigquery.py --table hours --run-id {run_id}")


if __name__ == "__main__":
    main()
