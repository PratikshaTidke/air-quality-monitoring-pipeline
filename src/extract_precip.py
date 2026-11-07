import argparse
import csv
import json
import math
import sys
import time
from datetime import datetime, timezone
 
import pandas as pd
import requests
 
from config import (
    GRID_CELLS_CSV,
    MAX_RETRIES,
    OPENMETEO_ARCHIVE_URL,
    OPENMETEO_MIN_SECONDS_BETWEEN_CALLS,
    OPENMETEO_MODEL,
    OPENMETEO_TIMEZONE,
    PRECIP_END_DATE,
    PRECIP_START_DATE,
    RAW_SUBDIRS,
    RAW_TABLES,
    REQUEST_TIMEOUT_SECONDS,
    ensure_directories,
    new_run_id,
)
from schemas import TABLES, check_csv_columns, csv_columns
 
TABLE = RAW_TABLES["precip"]                     # raw_openmeteo_precip_daily
OUT_DIR = RAW_SUBDIRS["openmeteo_precip_daily"]
LOG_DIR = RAW_SUBDIRS["logs"]
COLUMNS = csv_columns(TABLE)
REQUIRED_COLUMNS = [name for name, _, mode, _ in TABLES[TABLE]["fields"] if mode == "REQUIRED"]
ENDPOINT = "/v1/archive"
 
 
# ----------------------------------------------------------------------------
# Open-Meteo client
# ----------------------------------------------------------------------------
class OpenMeteoClient:
    def __init__(self):
        self.session = requests.Session()
        self._last_call = 0.0
        self.calls = 0
 
    def get(self, params):
        last_error = "unknown"
        for attempt in range(1, MAX_RETRIES + 1):
            wait = OPENMETEO_MIN_SECONDS_BETWEEN_CALLS - (time.monotonic() - self._last_call)
            if wait > 0:
                time.sleep(wait)
            self._last_call = time.monotonic()
            self.calls += 1
            try:
                resp = self.session.get(OPENMETEO_ARCHIVE_URL, params=params, timeout=REQUEST_TIMEOUT_SECONDS)
            except requests.RequestException as exc:
                last_error = f"network error: {exc}"
                time.sleep(min(2 ** attempt, 60))
                continue
 
            if resp.status_code == 200:
                return resp.json()
            if resp.status_code == 429:
                last_error = "HTTP 429"
                try:
                    pause = int(float(resp.headers.get("Retry-After")))
                except (TypeError, ValueError):
                    pause = min(2 ** attempt, 60)
                time.sleep(pause + 1)
                continue
            if resp.status_code >= 500:
                last_error = f"HTTP {resp.status_code}"
                time.sleep(min(2 ** attempt, 60))
                continue
            try:
                reason = resp.json().get("reason")
            except ValueError:
                reason = None
            raise RuntimeError(f"HTTP {resp.status_code}: {reason or resp.text[:200]}")
        raise RuntimeError(f"request failed after {MAX_RETRIES} tries: {last_error}")
 
 
# ----------------------------------------------------------------------------
# Tasks and manifest
# ----------------------------------------------------------------------------
def load_cells():
    cells = pd.read_csv(GRID_CELLS_CSV)
    needed = ["grid_cell_id", "cell_lat", "cell_lon", "rep_location_id", "rep_lat", "rep_lon"]
    missing = [c for c in needed if c not in cells.columns]
    if missing:
        sys.exit(f"config/grid_cells.csv is missing columns {missing}. Rerun build_grid_cells.py (updated version).")
    return cells.sort_values("grid_cell_id").reset_index(drop=True)
 
 
def manifest_path(run_id):
    return LOG_DIR / f"openmeteo_precip_{run_id}_manifest.jsonl"
 
 
def read_manifest(run_id):
    path = manifest_path(run_id)
    latest = {}
    if path.exists():
        with path.open("r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if line:
                    row = json.loads(line)
                    latest[row["grid_cell_id"]] = row
    return latest
 
 
def append_manifest(run_id, row):
    with manifest_path(run_id).open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(row) + "\n")
 
 
# ----------------------------------------------------------------------------
# One cell
# ----------------------------------------------------------------------------
def extract_cell(client, cell, run_id):
    grid_cell_id = cell["grid_cell_id"]
    file_name = f"precip_cell-{grid_cell_id}_{run_id}.csv"
    final_path = OUT_DIR / file_name
    part_path = OUT_DIR / (file_name + ".part")
 
    body = client.get({
        "latitude": float(cell["rep_lat"]),
        "longitude": float(cell["rep_lon"]),
        "start_date": PRECIP_START_DATE,
        "end_date": PRECIP_END_DATE,
        "daily": "precipitation_sum",
        "timezone": OPENMETEO_TIMEZONE,
        "models": OPENMETEO_MODEL,
    })
 
    returned_lat, returned_lon = float(body["latitude"]), float(body["longitude"])
    if not (math.isclose(returned_lat, float(cell["cell_lat"]), abs_tol=1e-6)
            and math.isclose(returned_lon, float(cell["cell_lon"]), abs_tol=1e-6)):
        raise ValueError(
            f"API returned cell ({returned_lat}, {returned_lon}) but config expects "
            f"({cell['cell_lat']}, {cell['cell_lon']})"
        )
 
    daily = body.get("daily") or {}
    dates, values = daily.get("time"), daily.get("precipitation_sum")
    if not dates or values is None or len(dates) != len(values):
        raise ValueError("response has no usable daily precipitation_sum series")
 
    unit = (body.get("daily_units") or {}).get("precipitation_sum")
    timezone_name = body.get("timezone")
    fetched_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
 
    try:
        with part_path.open("w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=COLUMNS, extrasaction="raise")
            writer.writeheader()
            for day, value in zip(dates, values):
                row = {
                    "grid_cell_id": grid_cell_id, "cell_lat": returned_lat, "cell_lon": returned_lon,
                    "date": day, "precipitation_mm": value, "unit": unit,
                    "model": OPENMETEO_MODEL, "timezone": timezone_name,
                    "rep_location_id": int(cell["rep_location_id"]),
                    "requested_lat": float(cell["rep_lat"]), "requested_lon": float(cell["rep_lon"]),
                    "request_start": PRECIP_START_DATE, "request_end": PRECIP_END_DATE,
                    "run_id": run_id, "extraction_timestamp": fetched_at,
                    "source_endpoint": ENDPOINT, "source_file": file_name,
                }
                missing = [c for c in REQUIRED_COLUMNS if row.get(c) in (None, "")]
                if missing:
                    raise ValueError(f"row missing required fields {missing}")
                writer.writerow(row)
        part_path.replace(final_path)
        with final_path.open("r", encoding="utf-8") as fh:
            check_csv_columns(TABLE, next(csv.reader(fh)))
    except Exception:
        part_path.unlink(missing_ok=True)
        raise
 
    expected_dates = pd.date_range(PRECIP_START_DATE, PRECIP_END_DATE, freq="D").strftime("%Y-%m-%d")
    return {
        "run_id": run_id, "grid_cell_id": grid_cell_id, "status": "ok",
        "rows": len(dates), "expected_rows": len(expected_dates),
        "missing_dates": len(set(expected_dates) - set(dates)),
        "null_values": sum(1 for v in values if v is None),
        "max_mm": max((v for v in values if v is not None), default=None),
        "unit": unit, "file": file_name,
        "finished_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }
 
 
# ----------------------------------------------------------------------------
# Main
# ----------------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser(description="Extract ERA5 daily precipitation per grid cell.")
    parser.add_argument("--pilot", action="store_true", help="3 cells only")
    parser.add_argument("--resume", metavar="RUN_ID", default=None, help="retry failed cells of an earlier run")
    args = parser.parse_args()
 
    ensure_directories()
    cells = load_cells()
    if args.pilot:
        cells = cells.head(3).copy()
 
    run_id = args.resume or (("pilot_" if args.pilot else "") + new_run_id())
    done = {cid for cid, row in read_manifest(run_id).items() if row["status"] == "ok"}
    pending = cells[~cells["grid_cell_id"].isin(done)]
 
    print(f"\nRun id  : {run_id}")
    print(f"Window  : {PRECIP_START_DATE} to {PRECIP_END_DATE}   model: {OPENMETEO_MODEL}   timezone: {OPENMETEO_TIMEZONE}")
    print(f"Cells   : {len(cells)} total, {len(done & set(cells['grid_cell_id']))} done, {len(pending)} to fetch\n")
 
    client = OpenMeteoClient()
    for i, (_, cell) in enumerate(pending.iterrows(), 1):
        try:
            result = extract_cell(client, cell, run_id)
        except Exception as exc:
            result = {"run_id": run_id, "grid_cell_id": cell["grid_cell_id"], "status": "failed",
                      "error": str(exc)[:300],
                      "finished_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
        append_manifest(run_id, result)
        if i % 10 == 0 or i == len(pending):
            print(f"  {i}/{len(pending)} cells processed")
 
    wanted = set(cells["grid_cell_id"])
    final = {cid: row for cid, row in read_manifest(run_id).items() if cid in wanted}
    ok = [r for r in final.values() if r["status"] == "ok"]
    bad = [r for r in final.values() if r["status"] == "failed"]
    total_rows = sum(r["rows"] for r in ok)
    short = [r for r in ok if r["missing_dates"] > 0]
    with_nulls = [r for r in ok if r["null_values"] > 0]
 
    summary = {
        "run_id": run_id, "table": TABLE, "window": [PRECIP_START_DATE, PRECIP_END_DATE],
        "cells_requested": len(cells), "ok": len(ok), "failed": len(bad), "total_rows": total_rows,
        "cells_with_missing_dates": [r["grid_cell_id"] for r in short],
        "cells_with_null_values": [r["grid_cell_id"] for r in with_nulls],
        "units": sorted({r["unit"] for r in ok if r.get("unit")}),
        "max_daily_mm_overall": max((r["max_mm"] for r in ok if r["max_mm"] is not None), default=None),
        "failed_cells": [{"grid_cell_id": r["grid_cell_id"], "error": r.get("error")} for r in bad],
        "api_calls_this_session": client.calls,
    }
    (LOG_DIR / f"openmeteo_precip_{run_id}_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
 
    print("\n==================== SUMMARY ====================")
    print("  run id               :", run_id)
    print("  cells ok / failed    :", len(ok), "/", len(bad))
    print("  total rows           :", total_rows, f"(expected {len(cells)} x {ok[0]['expected_rows'] if ok else '?'})")
    print("  cells missing dates  :", len(short))
    print("  cells with null values:", len(with_nulls))
    print("  units                :", summary["units"])
    print("  largest single day (mm):", summary["max_daily_mm_overall"])
    print("  files in             :", OUT_DIR)
 
    if bad:
        print(f"\nWARNING: {len(bad)} cell(s) failed. Rerun with:  --resume {run_id}")
        for r in bad[:10]:
            print(f"  {r['grid_cell_id']}: {r.get('error')}")
        sys.exit(1)
    print("\nNext: load the files to BigQuery:")
    print(f"  python src/load_to_bigquery.py --table precip --run-id {run_id}")
 
 
if __name__ == "__main__":
    main()
 