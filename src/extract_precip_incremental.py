
"""
extract_precip_incremental.py
=============================
Incremental extraction of Open-Meteo ERA5 daily precipitation.

- One request per grid cell.
- 3-day overlap with the historical precipitation end date.
- Conservative 7-day publication delay.
- One CSV per grid cell.
- Supports pilot, full extraction and resume.
- Historical extraction script remains untouched.
"""

import argparse
import csv
import json
import math
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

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
    PROJECT_ROOT,
    RAW_TABLES,
    REQUEST_TIMEOUT_SECONDS,
    ensure_directories,
    new_run_id,
)

from schemas import TABLES, check_csv_columns, csv_columns


TABLE = RAW_TABLES["precip"]
OUT_DIR = PROJECT_ROOT / "data" / "incremental" / "openmeteo_precip_daily"
LOG_DIR = PROJECT_ROOT / "data" / "raw" / "_logs"

COLUMNS = csv_columns(TABLE)

REQUIRED_COLUMNS = [
    name
    for name, _, mode, _ in TABLES[TABLE]["fields"]
    if mode == "REQUIRED"
]

ENDPOINT = "/v1/archive"
PUBLICATION_DELAY_DAYS = 7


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

            wait = (
                OPENMETEO_MIN_SECONDS_BETWEEN_CALLS
                - (time.monotonic() - self._last_call)
            )

            if wait > 0:
                time.sleep(wait)

            self._last_call = time.monotonic()
            self.calls += 1

            try:
                response = self.session.get(
                    OPENMETEO_ARCHIVE_URL,
                    params=params,
                    timeout=REQUEST_TIMEOUT_SECONDS,
                )

            except requests.RequestException as exc:
                last_error = f"Network error: {exc}"
                time.sleep(min(2 ** attempt, 60))
                continue

            if response.status_code == 200:
                return response.json()

            if response.status_code == 429:
                last_error = "HTTP 429"

                try:
                    pause = int(float(response.headers.get("Retry-After")))
                except (TypeError, ValueError):
                    pause = min(2 ** attempt, 60)

                time.sleep(pause + 1)
                continue

            if response.status_code >= 500:
                last_error = f"HTTP {response.status_code}"
                time.sleep(min(2 ** attempt, 60))
                continue

            try:
                reason = response.json().get("reason")
            except ValueError:
                reason = None

            raise RuntimeError(
                f"HTTP {response.status_code}: "
                f"{reason or response.text[:200]}"
            )

        raise RuntimeError(
            f"Request failed after {MAX_RETRIES} attempts: {last_error}"
        )


# ----------------------------------------------------------------------------
# Date window
# ----------------------------------------------------------------------------

def build_window(overlap_days):

    historical_end = date.fromisoformat(PRECIP_END_DATE)

    # Re-fetch the last N historically loaded dates.
    start_date = historical_end - timedelta(days=overlap_days - 1)

    # ERA5 is generally several days behind.
    end_date = datetime.now(timezone.utc).date() - timedelta(
        days=PUBLICATION_DELAY_DAYS
    )

    if end_date < start_date:
        raise ValueError(
            f"Invalid incremental window: {start_date} to {end_date}"
        )

    return start_date.isoformat(), end_date.isoformat()


# ----------------------------------------------------------------------------
# Grid cells
# ----------------------------------------------------------------------------

def load_cells():

    cells = pd.read_csv(GRID_CELLS_CSV)

    required = [
        "grid_cell_id",
        "cell_lat",
        "cell_lon",
        "rep_location_id",
        "rep_lat",
        "rep_lon",
    ]

    missing = [col for col in required if col not in cells.columns]

    if missing:
        sys.exit(
            f"grid_cells.csv is missing columns: {missing}"
        )

    return (
        cells.sort_values("grid_cell_id")
        .reset_index(drop=True)
    )


# ----------------------------------------------------------------------------
# Manifest
# ----------------------------------------------------------------------------

def manifest_path(run_id):
    return LOG_DIR / f"openmeteo_precip_{run_id}_manifest.jsonl"


def read_manifest(run_id):

    path = manifest_path(run_id)
    latest = {}

    if not path.exists():
        return latest

    with path.open("r", encoding="utf-8") as file:

        for line in file:
            line = line.strip()

            if line:
                row = json.loads(line)
                latest[row["grid_cell_id"]] = row

    return latest


def append_manifest(run_id, row):

    with manifest_path(run_id).open(
        "a",
        encoding="utf-8",
    ) as file:

        file.write(json.dumps(row) + "\n")


# ----------------------------------------------------------------------------
# Extract one grid cell
# ----------------------------------------------------------------------------

def extract_cell(client, cell, run_id, start_date, end_date):

    grid_cell_id = cell["grid_cell_id"]

    file_name = (
        f"precip_cell-{grid_cell_id}_{run_id}.csv"
    )

    final_path = OUT_DIR / file_name
    part_path = OUT_DIR / (file_name + ".part")

    # Use representative location coordinates, exactly as historical script.
    body = client.get({
        "latitude": float(cell["rep_lat"]),
        "longitude": float(cell["rep_lon"]),
        "start_date": start_date,
        "end_date": end_date,
        "daily": "precipitation_sum",
        "timezone": OPENMETEO_TIMEZONE,
        "models": OPENMETEO_MODEL,
    })

    returned_lat = float(body["latitude"])
    returned_lon = float(body["longitude"])

    # Validate that Open-Meteo returned the expected grid cell.
    if not (
        math.isclose(
            returned_lat,
            float(cell["cell_lat"]),
            abs_tol=1e-6,
        )
        and math.isclose(
            returned_lon,
            float(cell["cell_lon"]),
            abs_tol=1e-6,
        )
    ):
        raise ValueError(
            f"API returned cell ({returned_lat}, {returned_lon}) "
            f"but configuration expects "
            f"({cell['cell_lat']}, {cell['cell_lon']})"
        )

    daily = body.get("daily") or {}

    dates = daily.get("time")
    values = daily.get("precipitation_sum")

    if not dates or values is None or len(dates) != len(values):
        raise ValueError(
            "Response has no usable daily precipitation series"
        )

    unit = (body.get("daily_units") or {}).get("precipitation_sum")
    timezone_name = body.get("timezone")

    fetched_at = datetime.now(timezone.utc).isoformat(
        timespec="seconds"
    )

    try:

        with part_path.open(
            "w",
            newline="",
            encoding="utf-8",
        ) as file:

            writer = csv.DictWriter(
                file,
                fieldnames=COLUMNS,
                extrasaction="raise",
            )

            writer.writeheader()

            for day, value in zip(dates, values):

                row = {
                    "grid_cell_id": grid_cell_id,
                    "cell_lat": returned_lat,
                    "cell_lon": returned_lon,
                    "date": day,
                    "precipitation_mm": value,
                    "unit": unit,
                    "model": OPENMETEO_MODEL,
                    "timezone": timezone_name,
                    "rep_location_id": int(cell["rep_location_id"]),
                    "requested_lat": float(cell["rep_lat"]),
                    "requested_lon": float(cell["rep_lon"]),
                    "request_start": start_date,
                    "request_end": end_date,
                    "run_id": run_id,
                    "extraction_timestamp": fetched_at,
                    "source_endpoint": ENDPOINT,
                    "source_file": file_name,
                }

                missing = [
                    col for col in REQUIRED_COLUMNS
                    if row.get(col) in (None, "")
                ]

                if missing:
                    raise ValueError(
                        f"Row missing required fields: {missing}"
                    )

                writer.writerow(row)

        part_path.replace(final_path)

        with final_path.open("r", encoding="utf-8") as file:
            check_csv_columns(TABLE, next(csv.reader(file)))

    except Exception:
        part_path.unlink(missing_ok=True)
        raise

    expected_dates = pd.date_range(
        start_date,
        end_date,
        freq="D",
    ).strftime("%Y-%m-%d")

    actual_dates = set(dates)

    non_null_values = [
        value for value in values
        if value is not None
    ]

    return {
        "run_id": run_id,
        "grid_cell_id": grid_cell_id,
        "status": "ok",
        "request_start": start_date,
        "request_end": end_date,
        "rows": len(dates),
        "expected_rows": len(expected_dates),
        "missing_dates": len(set(expected_dates) - actual_dates),
        "null_values": sum(value is None for value in values),
        "max_mm": max(non_null_values, default=None),
        "unit": unit,
        "file": file_name,
        "finished_at": datetime.now(timezone.utc).isoformat(
            timespec="seconds"
        ),
    }


# ----------------------------------------------------------------------------
# Main
# ----------------------------------------------------------------------------

def main():

    parser = argparse.ArgumentParser(
        description="Incremental ERA5 daily precipitation extraction"
    )

    parser.add_argument(
        "--pilot",
        action="store_true",
        help="Extract only the first 3 grid cells",
    )

    parser.add_argument(
        "--resume",
        metavar="RUN_ID",
        default=None,
        help="Resume failed cells from an earlier run",
    )

    parser.add_argument(
        "--overlap-days",
        type=int,
        default=3,
        help="Number of historical dates to re-fetch (default: 3)",
    )

    args = parser.parse_args()

    if args.overlap_days < 1:
        sys.exit("--overlap-days must be at least 1")

    ensure_directories()
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    LOG_DIR.mkdir(parents=True, exist_ok=True)

    cells = load_cells()

    if args.pilot:
        cells = cells.head(3).copy()

    run_id = args.resume or (
        "incremental_" + new_run_id()
    )

    # Keep the original date window when resuming on a later day.
    existing = read_manifest(run_id)

    if args.resume and existing:
        previous = next(iter(existing.values()))
        start_date = previous["request_start"]
        end_date = previous["request_end"]
    else:
        start_date, end_date = build_window(args.overlap_days)

    done = {
        grid_cell_id
        for grid_cell_id, row in existing.items()
        if row["status"] == "ok"
    }

    pending = cells[
        ~cells["grid_cell_id"].isin(done)
    ]

    print("\n========================================")
    print("ERA5 INCREMENTAL PRECIPITATION EXTRACTOR")
    print("========================================")
    print(f"Run ID       : {run_id}")
    print(f"Table        : {TABLE}")
    print(f"Date window  : {start_date} to {end_date}")
    print(f"Overlap      : {args.overlap_days} days")
    print(f"Model        : {OPENMETEO_MODEL}")
    print(f"Timezone     : {OPENMETEO_TIMEZONE}")
    print(f"Cells total  : {len(cells)}")
    print(f"Already done : {len(done & set(cells['grid_cell_id']))}")
    print(f"To fetch     : {len(pending)}")
    print(f"Output       : {OUT_DIR}")

    client = OpenMeteoClient()

    for i, (_, cell) in enumerate(pending.iterrows(), 1):

        try:
            result = extract_cell(
                client,
                cell,
                run_id,
                start_date,
                end_date,
            )

        except Exception as exc:

            result = {
                "run_id": run_id,
                "grid_cell_id": cell["grid_cell_id"],
                "status": "failed",
                "request_start": start_date,
                "request_end": end_date,
                "error": str(exc)[:300],
                "finished_at": datetime.now(timezone.utc).isoformat(
                    timespec="seconds"
                ),
            }

        append_manifest(run_id, result)

        print(
            f"  {i}/{len(pending)} | "
            f"{cell['grid_cell_id']} | "
            f"{result['status']}"
        )

    # Final summary
    final = read_manifest(run_id)

    wanted = set(cells["grid_cell_id"])

    final = {
        grid_cell_id: row
        for grid_cell_id, row in final.items()
        if grid_cell_id in wanted
    }

    ok = [
        row for row in final.values()
        if row["status"] == "ok"
    ]

    failed = [
        row for row in final.values()
        if row["status"] == "failed"
    ]

    total_rows = sum(row["rows"] for row in ok)

    missing_cells = [
        row["grid_cell_id"]
        for row in ok
        if row["missing_dates"] > 0
    ]

    null_cells = [
        row["grid_cell_id"]
        for row in ok
        if row["null_values"] > 0
    ]

    summary = {
        "run_id": run_id,
        "table": TABLE,
        "window": [start_date, end_date],
        "overlap_days": args.overlap_days,
        "publication_delay_days": PUBLICATION_DELAY_DAYS,
        "cells_requested": len(cells),
        "ok": len(ok),
        "failed": len(failed),
        "total_rows": total_rows,
        "cells_with_missing_dates": missing_cells,
        "cells_with_null_values": null_cells,
        "units": sorted({
            row["unit"] for row in ok if row.get("unit")
        }),
        "max_daily_mm_overall": max(
            (
                row["max_mm"]
                for row in ok
                if row["max_mm"] is not None
            ),
            default=None,
        ),
        "failed_cells": [
            {
                "grid_cell_id": row["grid_cell_id"],
                "error": row.get("error"),
            }
            for row in failed
        ],
        "api_calls_this_session": client.calls,
        "output_dir": str(OUT_DIR),
    }

    summary_path = (
        LOG_DIR / f"openmeteo_precip_{run_id}_summary.json"
    )

    summary_path.write_text(
        json.dumps(summary, indent=2),
        encoding="utf-8",
    )

    print("\n========================================")
    print("EXTRACTION SUMMARY")
    print("========================================")
    print(f"Cells successful : {len(ok)}")
    print(f"Cells failed     : {len(failed)}")
    print(f"Total rows       : {total_rows}")
    print(f"Cells missing dates : {len(missing_cells)}")
    print(f"Cells with null values: {len(null_cells)}")
    print(f"API calls        : {client.calls}")
    print(f"Summary          : {summary_path}")

    if failed:
        print(
            f"\nWARNING: Resume failed cells using:\n"
            f"python src/extract_precip_incremental.py "
            f"--resume {run_id}"
        )
        sys.exit(1)

    print("\nINCREMENTAL PRECIPITATION EXTRACTION SUCCESSFUL")


if __name__ == "__main__":
    main()
