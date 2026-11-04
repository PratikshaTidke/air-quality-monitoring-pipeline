import argparse
import json
import math
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
 
import pandas as pd
import requests
 
# ----------------------------------------------------------------------------
# Settings
# ----------------------------------------------------------------------------
PROJECT_ROOT = Path(__file__).resolve().parent.parent
INPUT_FILE = PROJECT_ROOT / "config" / "locations.csv"
 
BASE_URL = "https://archive-api.open-meteo.com/v1/archive"
MODEL = "era5"
TIMEZONE = "Asia/Kolkata"
 
# One historical day is enough to discover the cell. NOT the extraction range.
LOOKUP_DATE = "2025-02-19"
 
MIN_SECONDS_BETWEEN_CALLS = 1.05
REQUEST_TIMEOUT = 30
MAX_RETRIES = 6
 
LOCATION_OUTPUT_COLUMNS = [
    "location_id", "requested_lat", "requested_lon",
    "grid_cell_id", "cell_lat", "cell_lon", "model", "distance_km",
]
GRID_OUTPUT_COLUMNS = [
    "grid_cell_id", "cell_lat", "cell_lon", "n_locations", "cities",
    "rep_location_id", "rep_lat", "rep_lon", "max_distance_km",
]
 
 
# ----------------------------------------------------------------------------
# API client
# ----------------------------------------------------------------------------
class OpenMeteoClient:
    def __init__(self):
        self.session = requests.Session()
        self._last_call = 0.0
        self.calls = 0
 
    def get(self, params):
        last_error = "unknown"
        for attempt in range(1, MAX_RETRIES + 1):
            wait = MIN_SECONDS_BETWEEN_CALLS - (time.monotonic() - self._last_call)
            if wait > 0:
                time.sleep(wait)
            self._last_call = time.monotonic()
            self.calls += 1
 
            try:
                response = self.session.get(BASE_URL, params=params, timeout=REQUEST_TIMEOUT)
            except requests.RequestException as exc:
                last_error = f"Network error: {exc}"
                if attempt < MAX_RETRIES:
                    time.sleep(min(2 ** attempt, 60))
                    continue
                break
 
            if response.status_code == 200:
                return response.json()
 
            if response.status_code == 429:
                last_error = "HTTP 429: rate limited"
                try:
                    wait_seconds = int(float(response.headers.get("Retry-After")))
                except (TypeError, ValueError):
                    wait_seconds = min(2 ** attempt, 60)
                if attempt < MAX_RETRIES:
                    time.sleep(wait_seconds + 1)
                    continue
                break
 
            if response.status_code >= 500:
                last_error = f"HTTP {response.status_code}"
                if attempt < MAX_RETRIES:
                    time.sleep(min(2 ** attempt, 60))
                    continue
                break
 
            # Other 4xx errors are not retried; include the API's reason if present
            try:
                reason = response.json().get("reason")
            except ValueError:
                reason = None
            raise RuntimeError(f"HTTP {response.status_code}: {reason or response.text[:200]}")
 
        raise RuntimeError(f"Request failed after {MAX_RETRIES} attempts: {last_error}")
 
 
# ----------------------------------------------------------------------------
# Helpers
# ----------------------------------------------------------------------------
def haversine_km(lat1, lon1, lat2, lon2):
    radius = 6371.0
    lat1, lon1, lat2, lon2 = map(math.radians, [lat1, lon1, lat2, lon2])
    a = (math.sin((lat2 - lat1) / 2) ** 2
         + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2)
    return 2 * radius * math.asin(math.sqrt(a))
 
 
def make_grid_cell_id(lat, lon):
    """Stable ID built from the API-returned cell coordinates."""
    lat_text = f"{lat:.8f}".rstrip("0").rstrip(".")
    lon_text = f"{lon:.8f}".rstrip("0").rstrip(".")
    return f"{MODEL}_{lat_text}_{lon_text}"
 
 
def validate_coordinate(value, field_name):
    if value is None:
        raise ValueError(f"Missing returned {field_name}")
    value = float(value)
    if not math.isfinite(value):
        raise ValueError(f"Invalid returned {field_name}: {value}")
    return value
 
 
def fetch_grid_cell(client, location):
    requested_lat = float(location["latitude"])
    requested_lon = float(location["longitude"])
 
    body = client.get({
        "latitude": requested_lat,
        "longitude": requested_lon,
        "start_date": LOOKUP_DATE,
        "end_date": LOOKUP_DATE,
        "daily": "precipitation_sum",
        "timezone": TIMEZONE,
        "models": MODEL,
    })
 
    cell_lat = validate_coordinate(body.get("latitude"), "latitude")
    cell_lon = validate_coordinate(body.get("longitude"), "longitude")
 
    daily = body.get("daily")
    if not isinstance(daily, dict) or "time" not in daily:
        raise ValueError("Response does not contain the requested daily data")
 
    return {
        "location_id": int(location["location_id"]),
        "requested_lat": requested_lat,
        "requested_lon": requested_lon,
        "grid_cell_id": make_grid_cell_id(cell_lat, cell_lon),
        "cell_lat": cell_lat,
        "cell_lon": cell_lon,
        "model": MODEL,
        "distance_km": round(haversine_km(requested_lat, requested_lon, cell_lat, cell_lon), 3),
    }
 
 
# ----------------------------------------------------------------------------
# Resume cache (only successful lookups are stored)
# ----------------------------------------------------------------------------
class GridCellCache:
    def __init__(self, path, refresh=False):
        self.path = path
        self.data = {}
        if refresh and path.exists():
            path.unlink()
        if not path.exists():
            return
        with path.open("r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    row = json.loads(line)
                    if (row.get("status") == "ok" and row.get("model") == MODEL
                            and row.get("lookup_date") == LOOKUP_DATE
                            and row.get("timezone") == TIMEZONE):
                        self.data[int(row["location_id"])] = row
                except (json.JSONDecodeError, KeyError, ValueError):
                    continue
 
    def get(self, location):
        row = self.data.get(int(location["location_id"]))
        if row is None:
            return None
        # do not reuse a result if the input coordinates changed
        if (not math.isclose(float(row["requested_lat"]), float(location["latitude"]), abs_tol=1e-9)
                or not math.isclose(float(row["requested_lon"]), float(location["longitude"]), abs_tol=1e-9)):
            return None
        return row
 
    def add(self, row):
        cache_row = {**row, "status": "ok", "lookup_date": LOOKUP_DATE, "timezone": TIMEZONE,
                     "cached_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds")}
        self.data[int(row["location_id"])] = cache_row
        with self.path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(cache_row) + "\n")
 
 
# ----------------------------------------------------------------------------
# Unique grid-cell table
# ----------------------------------------------------------------------------
def build_grid_cells(mapping_df):
    rows = []
    for grid_cell_id, group in mapping_df.groupby("grid_cell_id"):
        group = group.sort_values("location_id")
        rep = group.iloc[0]  # smallest location_id = representative location
        rows.append({
            "grid_cell_id": grid_cell_id,
            "cell_lat": group["cell_lat"].iloc[0],
            "cell_lon": group["cell_lon"].iloc[0],
            "n_locations": int(group["location_id"].nunique()),
            "cities": "; ".join(sorted(group["city"].dropna().astype(str).unique())),
            "rep_location_id": int(rep["location_id"]),
            "rep_lat": float(rep["requested_lat"]),
            "rep_lon": float(rep["requested_lon"]),
            "max_distance_km": float(group["distance_km"].max()),
        })
    return pd.DataFrame(rows, columns=GRID_OUTPUT_COLUMNS).sort_values("grid_cell_id").reset_index(drop=True)
 
 
def evenly_spaced(df, n):
    """n rows spread across the file (so a dry run touches different cities)."""
    n = min(n, len(df))
    if n >= len(df):
        return df.copy()
    idx = sorted({round(i * (len(df) - 1) / max(n - 1, 1)) for i in range(n)})
    return df.iloc[idx].copy()
 
 
# ----------------------------------------------------------------------------
# Main
# ----------------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser(description="Build Open-Meteo ERA5 location-to-grid-cell mapping.")
    parser.add_argument("--limit", type=int, default=None,
                        help="dry run: N evenly spaced locations, written to config/_dryrun/")
    parser.add_argument("--refresh", action="store_true", help="ignore and rebuild the resume cache")
    args = parser.parse_args()
 
    if args.limit is not None and args.limit < 1:
        sys.exit("--limit must be greater than zero.")
    if not INPUT_FILE.exists():
        sys.exit(f"Input file not found: {INPUT_FILE}")
 
    is_dry_run = args.limit is not None
    if is_dry_run:
        output_dir = PROJECT_ROOT / "config" / "_dryrun"
        cache_path = output_dir / "grid_cell_cache.jsonl"
        summary_path = output_dir / "build_grid_cells_summary.json"
    else:
        output_dir = PROJECT_ROOT / "config"
        metadata_dir = PROJECT_ROOT / "data" / "metadata"
        metadata_dir.mkdir(parents=True, exist_ok=True)
        cache_path = metadata_dir / "grid_cell_cache.jsonl"
        summary_path = metadata_dir / "build_grid_cells_summary.json"
    output_dir.mkdir(parents=True, exist_ok=True)
 
    run_started = datetime.now(timezone.utc)
 
    # ---- Step 1: read locations ---------------------------------------------
    print("\nStep 1: Reading location configuration")
    locations = pd.read_csv(INPUT_FILE)
    missing = [c for c in ["location_id", "city", "latitude", "longitude"] if c not in locations.columns]
    if missing:
        sys.exit(f"Missing columns in locations.csv: {missing}")
    locations = locations.dropna(subset=["location_id", "latitude", "longitude"]).copy()
    if locations["location_id"].duplicated().any():
        sys.exit("Duplicate location_id values found in locations.csv.")
    if is_dry_run:
        locations = evenly_spaced(locations, args.limit)
        print(f"  DRY RUN: {len(locations)} evenly spaced locations")
    print(f"  locations to process: {len(locations)}")
 
    # ---- Step 2: cache --------------------------------------------------------
    cache = GridCellCache(cache_path, refresh=args.refresh)
    pending = [loc for _, loc in locations.iterrows() if cache.get(loc) is None]
    print(f"\nStep 2: Cache status\n  already cached: {len(locations) - len(pending)}\n  to process: {len(pending)}")
 
    # ---- Step 3: API requests -------------------------------------------------
    print("\nStep 3: Discovering ERA5 grid cells")
    client = OpenMeteoClient()
    failed = []
    for i, location in enumerate(pending, 1):
        try:
            cache.add(fetch_grid_cell(client, location))
        except Exception as exc:
            failed.append({
                "location_id": int(location["location_id"]),
                "city": location.get("city"),
                "location_name": location.get("location_name"),
                "error": str(exc)[:300],
            })
        if i % 10 == 0 or i == len(pending):
            print(f"  processed {i}/{len(pending)} | failures: {len(failed)}")
 
    # ---- Step 4: build mappings -----------------------------------------------
    print("\nStep 4: Building location and grid-cell mappings")
    rows = []
    for _, location in locations.iterrows():
        cached = cache.get(location)
        if cached is not None:
            rows.append({**{c: cached[c] for c in LOCATION_OUTPUT_COLUMNS},
                         "city": location["city"], "location_name": location.get("location_name")})
    mapping_df = pd.DataFrame(rows, columns=LOCATION_OUTPUT_COLUMNS + ["city", "location_name"])
    location_output = mapping_df[LOCATION_OUTPUT_COLUMNS].copy()
    grid_output = build_grid_cells(mapping_df) if not mapping_df.empty else pd.DataFrame(columns=GRID_OUTPUT_COLUMNS)
 
    complete = len(failed) == 0 and len(location_output) == len(locations)
 
    # ---- Step 5: write CSVs (a partial full run never overwrites config/) -----
    wrote_csvs = complete or is_dry_run
    if wrote_csvs:
        location_output.to_csv(output_dir / "location_grid_cells.csv", index=False)
        grid_output.to_csv(output_dir / "grid_cells.csv", index=False)
 
    # ---- Step 6: checks and summary --------------------------------------------
    shared_cells = []
    city_cell_counts = {}
    if not mapping_df.empty:
        for cell_id, group in mapping_df.groupby("grid_cell_id"):
            cities = sorted(group["city"].dropna().astype(str).unique())
            if len(cities) > 1:
                shared_cells.append({"grid_cell_id": cell_id, "cities": cities,
                                     "n_locations": int(group["location_id"].nunique())})
        city_cell_counts = mapping_df.groupby("city")["grid_cell_id"].nunique().astype(int).to_dict()
 
    tondare = []
    if not mapping_df.empty:
        mask = mapping_df["location_name"].fillna("").str.contains("Tondare-Taloja", case=False, regex=False)
        tondare = mapping_df.loc[mask, LOCATION_OUTPUT_COLUMNS + ["city", "location_name"]].to_dict(orient="records")
 
    far = []
    if not mapping_df.empty:
        far = (mapping_df.nlargest(5, "distance_km")[["location_id", "city", "location_name", "distance_km"]]
               .to_dict(orient="records"))
 
    summary = {
        "run_started_utc": run_started.isoformat(timespec="seconds"),
        "run_finished_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "dry_run": is_dry_run,
        "lookup": {"model": MODEL, "lookup_date": LOOKUP_DATE, "timezone": TIMEZONE, "endpoint": BASE_URL,
                   "purpose": "Grid-cell discovery only; not historical precipitation extraction"},
        "locations_requested": len(locations),
        "successful_locations": len(location_output),
        "failed_locations": len(failed),
        "unique_grid_cells": len(grid_output),
        "shared_cells_between_cities": shared_cells,
        "city_wise_unique_cell_counts": city_cell_counts,
        "sum_of_city_wise_cell_counts": sum(city_cell_counts.values()),
        "distance_km": ({"mean": round(float(mapping_df["distance_km"].mean()), 2),
                         "max": float(mapping_df["distance_km"].max())} if not mapping_df.empty else None),
        "farthest_locations": far,
        "tondare_taloja_mapping": tondare,
        "api_calls_this_run": client.calls,
        "failed_requests": failed,
        "complete": complete,
        "csv_files_written": wrote_csvs,
        "outputs": {"location_grid_cells": str(output_dir / "location_grid_cells.csv"),
                    "grid_cells": str(output_dir / "grid_cells.csv"), "cache": str(cache_path)},
    }
    summary_path.write_text(json.dumps(summary, indent=2, default=str), encoding="utf-8")
 
    # ---- Report ------------------------------------------------------------------
    print("\n==================== SUMMARY ====================")
    print("  locations requested   :", len(locations))
    print("  successful mappings   :", len(location_output))
    print("  failed locations      :", len(failed))
    print("  unique grid cells     :", len(grid_output))
    print("  shared across cities  :", len(shared_cells))
    print("  sum of city cell counts:", sum(city_cell_counts.values()))
    if summary["distance_km"]:
        print("  distance to cell centre: mean", summary["distance_km"]["mean"], "km | max", summary["distance_km"]["max"], "km")
    print("  API calls this run    :", client.calls)
 
    if shared_cells:
        print("\nShared grid cells:")
        for cell in shared_cells:
            print(f"  {cell['grid_cell_id']}: {', '.join(cell['cities'])} ({cell['n_locations']} locations)")
    if tondare:
        print("\nTondare-Taloja mapping:")
        for r in tondare:
            print(f"  location_id {r['location_id']} | cell {r['grid_cell_id']} | distance {r['distance_km']} km")
    elif not is_dry_run:
        print("\nTondare-Taloja location not found in locations.csv.")
 
    if failed:
        print(f"\nWARNING: {len(failed)} request(s) failed. Config CSVs were NOT written. "
              "Rerun the same command to retry only the failed locations.")
        for r in failed:
            print(f"  {r['location_id']} ({r['city']}): {r['error']}")
        print("\nOutput directory:", output_dir, "\nSummary:", summary_path)
        sys.exit(1)
 
    print("\nAll requested locations mapped successfully.")
    print("Output directory:", output_dir)
    print("Summary:", summary_path)
 
 
if __name__ == "__main__":
    main()
 