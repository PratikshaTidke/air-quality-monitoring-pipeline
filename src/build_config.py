import argparse
import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
 
import pandas as pd
import requests
from dotenv import load_dotenv
 
# ----------------------------------------------------------------------------
# Settings
# ----------------------------------------------------------------------------
PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")
 
BASE_URL = "https://api.openaq.org/v3"
COUNTRY_ISO = "IN"
PAGE_LIMIT = 1000
MIN_SECONDS_BETWEEN_CALLS = 1.05   # ~57 calls/minute, under the 60/min limit
REQUEST_TIMEOUT = 30
MAX_RETRIES = 6
 
ACTIVE_WITHIN_DAYS = 90
 
# Window used to check that a sensor really has data (inclusive dates)
CHECK_DATE_FROM = "2025-02-19"
CHECK_DATE_TO = "2026-10-29"
 
PROJECT_CITIES = [
    "Delhi", "Mumbai", "Hyderabad", "Bengaluru", "Ahmedabad", "Kolkata",
    "Chennai", "Jaipur", "Lucknow", "Navi Mumbai", "Indore", "Patna",
    "Nagpur", "Guwahati", "Pune",
]
CITY_ALIASES = {"New Delhi": "Delhi"}
 
# key -> aliases seen in the API's parameter.name, and how it will be fetched
POLLUTANTS = {
    "pm25": {"aliases": {"pm25", "pm2.5"}, "granularity": "hourly"},
    "pm10": {"aliases": {"pm10"}, "granularity": "hourly"},
    "no2":  {"aliases": {"no2"}, "granularity": "daily"},
    "co":   {"aliases": {"co"}, "granularity": "daily"},
    "o3":   {"aliases": {"o3"}, "granularity": "daily"},
    "so2":  {"aliases": {"so2"}, "granularity": "daily"},
    "no":   {"aliases": {"no"}, "granularity": "daily"},
    "nox":  {"aliases": {"nox"}, "granularity": "daily"},
}
 
WEATHER = {
    "temperature":      "daily",
    "relativehumidity": "daily",
    "wind_speed":       "hourly",
    "wind_direction":   "hourly",
}
 
 
# ----------------------------------------------------------------------------
# API client (throttling, retries, pagination)
# ----------------------------------------------------------------------------
class OpenAQClient:
    def __init__(self, api_key):
        self.session = requests.Session()
        self.session.headers.update({"X-API-Key": api_key})
        self._last_call = 0.0
        self.calls = 0
 
    def get(self, path, params=None):
        url = f"{BASE_URL}{path}"
        last_error = "unknown"
 
        for attempt in range(1, MAX_RETRIES + 1):
            wait = MIN_SECONDS_BETWEEN_CALLS - (time.monotonic() - self._last_call)
            if wait > 0:
                time.sleep(wait)
            self._last_call = time.monotonic()
 
            try:
                resp = self.session.get(url, params=params, timeout=REQUEST_TIMEOUT)
            except requests.RequestException as exc:
                last_error = f"network error: {exc}"
                time.sleep(min(2 ** attempt, 60))
                continue
 
            self.calls += 1
 
            if resp.status_code == 200:
                self._respect_rate_limit(resp)
                return resp.json()
 
            if resp.status_code == 429:
                last_error = "429 rate limited"
                time.sleep(self._seconds_until_reset(resp, default=30) + 1)
                continue
 
            if resp.status_code >= 500:
                last_error = f"HTTP {resp.status_code}"
                time.sleep(min(2 ** attempt, 60))
                continue
 
            if resp.status_code in (401, 403):
                raise PermissionError(
                    f"HTTP {resp.status_code}: check OPENAQ_API_KEY in .env"
                )
 
            resp.raise_for_status()  # other 4xx (404, 422, ...)
 
        raise RuntimeError(f"GET {path} failed after {MAX_RETRIES} tries: {last_error}")
 
    def paginate(self, path, params=None):
        """Page 1, 2, 3... until a page returns fewer rows than the limit.
        meta.found is NOT trusted (it can be a string like '>1000')."""
        params = dict(params or {})
        params["limit"] = PAGE_LIMIT
        rows, page = [], 1
        while True:
            params["page"] = page
            body = self.get(path, params)
            results = body.get("results") or []
            rows.extend(results)
            if len(results) < PAGE_LIMIT:
                return rows
            page += 1
 
    @staticmethod
    def _seconds_until_reset(resp, default):
        value = resp.headers.get("x-ratelimit-reset")
        try:
            return int(float(value))
        except (TypeError, ValueError):
            return default
 
    def _respect_rate_limit(self, resp):
        remaining = resp.headers.get("x-ratelimit-remaining")
        try:
            if remaining is not None and int(remaining) <= 2:
                time.sleep(self._seconds_until_reset(resp, default=10) + 1)
        except ValueError:
            pass
 
 
# ----------------------------------------------------------------------------
# Pure helpers (no API calls)
# ----------------------------------------------------------------------------
def parse_utc(value):
    if not value:
        return None
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
 
 
def derive_city(locality, name):
    """Exact rule from the earlier testing notebook.
    Returns (city_or_None, source_field_used)."""
    if locality is None:
        text, source = name, "name"
    else:
        text, source = locality, "locality"
    if not text:
        return None, source
    part = str(text).split(" - ")[0]
    part = part.split(",")[-1].strip()
    part = CITY_ALIASES.get(part, part)
    return (part if part in PROJECT_CITIES else None), source
 
 
def flatten_location(loc):
    coords = loc.get("coordinates") or {}
    sensors = []
    for order, s in enumerate(loc.get("sensors") or []):
        p = s.get("parameter") or {}
        if s.get("id") is None:
            continue
        sensors.append({
            "sensor_id": int(s["id"]),
            "param": str(p.get("name") or "").strip().lower(),
            "unit": p.get("units"),
            "order": order,
        })
    return {
        "location_id": int(loc["id"]),
        "location_name": loc.get("name"),
        "locality_raw": loc.get("locality"),
        "provider": (loc.get("provider") or {}).get("name"),
        "timezone": loc.get("timezone"),
        "latitude": coords.get("latitude"),
        "longitude": coords.get("longitude"),
        "datetime_last_utc": (loc.get("datetimeLast") or {}).get("utc"),
        "sensors": sensors,
    }
 
 
def pollutant_candidates(sensors, aliases):
    return [s for s in sensors if s["param"] in aliases]
 
 
def lists_all_pollutants(sensors):
    return all(pollutant_candidates(sensors, cfg["aliases"]) for cfg in POLLUTANTS.values())
 
 
def select_sensor(candidates, checks):
    """Option B: records in BOTH years; most total records wins; ties -> first listed.
 
    Only successfully checked sensors (status == "ok") are evaluated. A failed
    check never disqualifies a valid sensor, and never excludes a location by itself.
 
    Returns (chosen_candidate_or_None, status, reason_or_None) where status is:
      confirmed   a qualifying sensor exists and every candidate was checked
      provisional a qualifying sensor exists, but some other candidate's check failed
                  (the "most records" choice is not confirmed until a rerun)
      pending     no qualifying sensor among the checked ones AND some checks failed
                  -> cannot decide yet, retry on rerun (NOT an exclusion)
      excluded    every candidate was checked and none qualifies (reason given)
    """
    if not candidates:
        return None, "excluded", "no_sensor_listed"
 
    ok = [(c, checks[c["sensor_id"]]) for c in candidates
          if (checks.get(c["sensor_id"]) or {}).get("status") == "ok"]
    n_failed = len(candidates) - len(ok)
 
    both = [(c, r) for c, r in ok
            if r["records_2025"] > 0 and r["records_2026"] > 0]
    if both:
        best = max(both, key=lambda cr: (cr[1]["total_records"], -cr[0]["order"]))
        return best[0], ("provisional" if n_failed else "confirmed"), None
 
    if n_failed:
        return None, "pending", f"{n_failed}_of_{len(candidates)}_sensor_checks_failed"
 
    # every candidate was checked successfully and none has both years
    if all(r["total_records"] == 0 for _, r in ok):
        return None, "excluded", "no_records"
    if any(r["records_2025"] > 0 for _, r in ok) and \
       not any(r["records_2026"] > 0 for _, r in ok):
        return None, "excluded", "only_2025_records"
    if any(r["records_2026"] > 0 for _, r in ok) and \
       not any(r["records_2025"] > 0 for _, r in ok):
        return None, "excluded", "only_2026_records"
    return None, "excluded", "no_single_sensor_with_both_years"
 
 
# ----------------------------------------------------------------------------
# Resume cache for sensor /days checks
# ----------------------------------------------------------------------------
class CheckCache:
    def __init__(self, path, refresh):
        self.path = path
        self.data = {}
        if path.exists() and not refresh:
            with path.open("r", encoding="utf-8") as fh:
                for line in fh:
                    line = line.strip()
                    if not line:
                        continue
                    row = json.loads(line)
                    if row.get("date_from") == CHECK_DATE_FROM and \
                       row.get("date_to") == CHECK_DATE_TO and row.get("status") == "ok":
                        self.data[int(row["sensor_id"])] = row
        elif path.exists() and refresh:
            path.unlink()
 
    def add(self, row):
        self.data[int(row["sensor_id"])] = row
        with self.path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(row) + "\n")
 
 
def check_sensor_days(client, sensor_id):
    records = client.paginate(
        f"/sensors/{sensor_id}/days",
        {"date_from": CHECK_DATE_FROM, "date_to": CHECK_DATE_TO},
    )
    n25 = n26 = 0
    local_dates = []
    for rec in records:
        local = (((rec.get("period") or {}).get("datetimeFrom")) or {}).get("local")
        if not local:
            continue
        year = str(local)[:4]
        if year == "2025":
            n25 += 1
        elif year == "2026":
            n26 += 1
        local_dates.append(str(local)[:10])
    return {
        "sensor_id": int(sensor_id),
        "date_from": CHECK_DATE_FROM,
        "date_to": CHECK_DATE_TO,
        "status": "ok",
        "records_2025": n25,
        "records_2026": n26,
        "total_records": len(records),
        "first_local_date": min(local_dates) if local_dates else None,
        "last_local_date": max(local_dates) if local_dates else None,
        "checked_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }
 
 
# ----------------------------------------------------------------------------
# Main
# ----------------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    parser.add_argument("--limit", type=int, default=None,
                        help="dry run: only process the first N candidate locations")
    parser.add_argument("--refresh", action="store_true", help="ignore the resume cache")
    parser.add_argument("--skip-weather", action="store_true", help="skip weather sensor discovery")
    args = parser.parse_args()
 
    api_key = os.getenv("OPENAQ_API_KEY")
    if not api_key or not api_key.strip():
        sys.exit("OPENAQ_API_KEY is missing. Add  OPENAQ_API_KEY=...  to the .env file.")
 
    out_config = PROJECT_ROOT / "config" / ("_dryrun" if args.limit else "")
    out_meta = PROJECT_ROOT / "data" / "metadata"
    out_raw = PROJECT_ROOT / "data" / "raw" / "_config_build"
    for folder in (out_config, out_meta, out_raw):
        folder.mkdir(parents=True, exist_ok=True)
 
    run_started = datetime.now(timezone.utc)
    stamp = run_started.strftime("%Y%m%dT%H%M%SZ")
    cutoff = run_started - timedelta(days=ACTIVE_WITHIN_DAYS)
    client = OpenAQClient(api_key.strip())
    funnel = {}
 
    # ---- Step 1: all locations for India ------------------------------------
    print("Step 1: fetching locations for", COUNTRY_ISO)
    raw_locations = client.paginate("/locations", {"iso": COUNTRY_ISO})
    snapshot = out_raw / f"locations_{COUNTRY_ISO}_{stamp}.json"
    snapshot.write_text(json.dumps(raw_locations), encoding="utf-8")
    locations = [flatten_location(loc) for loc in raw_locations]
    funnel["1_india_locations"] = len(locations)
    print(f"  locations: {len(locations)}  (raw snapshot saved: {snapshot.name})")
 
    # ---- Steps 2-4: local filters ------------------------------------------
    all_eight = [l for l in locations if lists_all_pollutants(l["sensors"])]
    funnel["2_list_all_8_pollutants"] = len(all_eight)
 
    active = []
    for l in all_eight:
        last = parse_utc(l["datetime_last_utc"])
        if last is not None and last >= cutoff:
            active.append(l)
    funnel["3_active_last_90_days_and_all_8"] = len(active)
 
    candidates = []
    for l in active:
        city, source = derive_city(l["locality_raw"], l["location_name"])
        if city:
            l["city"], l["city_source"] = city, source
            candidates.append(l)
    funnel["4_in_15_project_cities"] = len(candidates)
    candidates.sort(key=lambda l: (l["city"], l["location_name"] or "", l["location_id"]))
 
    print("  all 8 pollutants listed :", funnel["2_list_all_8_pollutants"])
    print("  + active in last 90 days:", funnel["3_active_last_90_days_and_all_8"])
    print("  + in the 15 cities      :", funnel["4_in_15_project_cities"])
 
    if args.limit:
        candidates = candidates[: args.limit]
        print(f"  DRY RUN: using only the first {len(candidates)} locations")
 
    # ---- Step 5: verify every candidate sensor with /days -------------------
    cache = CheckCache(out_meta / "build_config_cache.jsonl", args.refresh)
    sensors_to_check = []
    seen = set()
    for l in candidates:
        for cfg in POLLUTANTS.values():
            for s in pollutant_candidates(l["sensors"], cfg["aliases"]):
                if s["sensor_id"] not in seen:
                    seen.add(s["sensor_id"])
                    sensors_to_check.append(s["sensor_id"])
    pending = [sid for sid in sensors_to_check if sid not in cache.data]
    print(f"\nStep 5: {len(sensors_to_check)} candidate sensors, "
          f"{len(sensors_to_check) - len(pending)} already cached, {len(pending)} to check "
          f"(about {len(pending) * MIN_SECONDS_BETWEEN_CALLS / 60:.0f} min)")
 
    failed_checks = {}
    for i, sid in enumerate(pending, 1):
        try:
            cache.add(check_sensor_days(client, sid))
        except PermissionError:
            raise
        except Exception as exc:  # keep going, report at the end
            failed_checks[sid] = str(exc)[:200]
        if i % 25 == 0 or i == len(pending):
            print(f"  checked {i}/{len(pending)}  (failed so far: {len(failed_checks)})")
 
    # ---- Step 5b: choose a sensor per (location, pollutant) -----------------
    pollution_rows, excluded_rows, pending_rows, final_locations = [], [], [], []
    for l in candidates:
        chosen, problems, pending_problems = {}, [], []
        for key, cfg in POLLUTANTS.items():
            cands = pollutant_candidates(l["sensors"], cfg["aliases"])
            checks = {c["sensor_id"]: cache.data.get(c["sensor_id"], {"status": "failed"}) for c in cands}
            sensor, status, reason = select_sensor(cands, checks)
            if status == "excluded":
                problems.append(f"{key}:{reason}")
            elif status == "pending":
                pending_problems.append(f"{key}:{reason}")
            else:  # confirmed or provisional
                chosen[key] = (sensor, len(cands), checks[sensor["sensor_id"]], status)
 
        # one pollutant that definitively fails excludes the location,
        # even if another pollutant is still pending
        if problems:
            excluded_rows.append({
                "location_id": l["location_id"], "city": l["city"],
                "location_name": l["location_name"], "reason": "; ".join(problems),
            })
            continue
 
        # cannot decide yet: keep out of the final config, retry on rerun
        if pending_problems:
            pending_rows.append({
                "location_id": l["location_id"], "city": l["city"],
                "location_name": l["location_name"], "reason": "; ".join(pending_problems),
            })
            continue
 
        final_locations.append(l)
        for key, (sensor, n_cands, chk, status) in chosen.items():
            pollution_rows.append({
                "location_id": l["location_id"], "city": l["city"],
                "location_name": l["location_name"], "pollutant": key,
                "parameter_api_name": sensor["param"], "sensor_id": sensor["sensor_id"],
                "unit": sensor["unit"], "granularity": POLLUTANTS[key]["granularity"],
                "n_candidate_sensors": n_cands,
                "records_2025": chk["records_2025"], "records_2026": chk["records_2026"],
                "total_records": chk["total_records"],
                "first_local_date": chk["first_local_date"], "last_local_date": chk["last_local_date"],
                "selection_status": status,
                "selection_rule": "both_years_most_records_then_first_listed",
            })
    n_provisional = sum(1 for r in pollution_rows if r["selection_status"] == "provisional")
    funnel["5_final_locations_all_8_pollutants_both_years"] = len(final_locations)
    funnel["5_excluded_locations"] = len(excluded_rows)
    funnel["5_pending_locations"] = len(pending_rows)
    funnel["5_provisional_sensor_selections"] = n_provisional
    print(f"\n  FINAL locations: {len(final_locations)}   excluded: {len(excluded_rows)}   "
          f"pending (retry needed): {len(pending_rows)}")
    print(f"  pollution sensor rows: {len(pollution_rows)}   provisional selections: {n_provisional}")
 
    # ---- Step 6: weather sensors for the final locations --------------------
    weather_rows, weather_failed = [], []
    if args.skip_weather:
        print("\nStep 6: skipped (--skip-weather)")
    else:
        print(f"\nStep 6: weather sensors for {len(final_locations)} locations")
        for i, l in enumerate(final_locations, 1):
            source = "location_sensors_endpoint"
            try:
                found = client.paginate(f"/locations/{l['location_id']}/sensors")
                sensors = []
                for order, s in enumerate(found):
                    p = s.get("parameter") or {}
                    if s.get("id") is not None:
                        sensors.append({"sensor_id": int(s["id"]),
                                        "param": str(p.get("name") or "").strip().lower(),
                                        "unit": p.get("units"), "order": order})
            except PermissionError:
                raise
            except Exception as exc:
                weather_failed.append({"location_id": l["location_id"], "error": str(exc)[:200]})
                sensors, source = l["sensors"], "location_list_fallback"
 
            for param, granularity in WEATHER.items():
                cands = [s for s in sensors if s["param"] == param]
                if not cands:
                    continue
                s = cands[0]
                weather_rows.append({
                    "location_id": l["location_id"], "city": l["city"],
                    "location_name": l["location_name"], "parameter": param,
                    "sensor_id": s["sensor_id"], "unit": s["unit"],
                    "granularity": granularity, "n_candidate_sensors": len(cands),
                    "discovery_source": source,
                })
            if i % 25 == 0 or i == len(final_locations):
                print(f"  {i}/{len(final_locations)} locations")
        funnel["6_weather_sensors"] = len(weather_rows)
 
    # ---- Write outputs ------------------------------------------------------
    loc_df = pd.DataFrame([{
        "location_id": l["location_id"], "city": l["city"], "location_name": l["location_name"],
        "locality_raw": l["locality_raw"], "city_source": l["city_source"],
        "provider": l["provider"], "timezone": l["timezone"],
        "latitude": l["latitude"], "longitude": l["longitude"],
        "datetime_last_utc": l["datetime_last_utc"], "n_sensors_listed": len(l["sensors"]),
    } for l in final_locations])
    loc_df.to_csv(out_config / "locations.csv", index=False)
    pd.DataFrame(pollution_rows).to_csv(out_config / "pollution_sensors.csv", index=False)
    if not args.skip_weather:
        pd.DataFrame(weather_rows).to_csv(out_config / "weather_sensors.csv", index=False)
 
    pd.DataFrame(excluded_rows, columns=["location_id", "city", "location_name", "reason"]) \
        .to_csv(out_meta / "config_excluded_locations.csv", index=False)
    pd.DataFrame(pending_rows, columns=["location_id", "city", "location_name", "reason"]) \
        .to_csv(out_meta / "config_pending_locations.csv", index=False)
    pd.DataFrame(list(cache.data.values())).to_csv(out_meta / "config_sensor_checks.csv", index=False)
 
    summary = {
        "run_started_utc": run_started.isoformat(timespec="seconds"),
        "run_finished_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "dry_run": bool(args.limit),
        "api_calls_this_run": client.calls,
        "funnel": funnel,
        "rules": {
            "country": COUNTRY_ISO,
            "active_within_days": ACTIVE_WITHIN_DAYS,
            "active_cutoff_utc": cutoff.isoformat(timespec="seconds"),
            "cities": PROJECT_CITIES,
            "city_aliases": CITY_ALIASES,
            "pollutants": {k: sorted(v["aliases"]) for k, v in POLLUTANTS.items()},
            "sensor_check_window": [CHECK_DATE_FROM, CHECK_DATE_TO],
            "sensor_selection": "records in both 2025 and 2026; most total records; ties -> first listed",
            "weather_parameters": list(WEATHER),
        },
        "config_complete": not failed_checks and not pending_rows and n_provisional == 0,
        "pending_location_ids": [r["location_id"] for r in pending_rows],
        "failed_sensor_checks": failed_checks,
        "failed_weather_discovery": weather_failed,
        "previous_testing_notebook_reference": {
            "india_locations": 775, "all_8_pollutants": 542,
            "active_and_all_8": 508, "in_15_cities": 143, "final_locations": 133,
            "pollution_sensors": 1064, "weather_sensors": 523,
            "note": "reference only, not assertions",
        },
    }
    (out_meta / "build_config_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
 
    # ---- Final report -------------------------------------------------------
    print("\n==================== SUMMARY ====================")
    for k, v in funnel.items():
        print(f"  {k}: {v}")
    print("  api calls this run:", client.calls)
    if failed_checks:
        print(f"\n  WARNING: {len(failed_checks)} sensor checks FAILED. Rerun the script "
              f"(the cache resumes and retries only the failed ones).")
    if pending_rows:
        print(f"  PENDING: {len(pending_rows)} location(s) could not be decided because of failed "
              f"checks (see data/metadata/config_pending_locations.csv). They are NOT in the config yet.")
    if n_provisional:
        print(f"  PROVISIONAL: {n_provisional} sensor selection(s) are eligible but unconfirmed "
              f"(selection_status column). Rerun to confirm.")
    if not failed_checks and not pending_rows and not n_provisional:
        print("\n  Config is COMPLETE: no failed checks, nothing pending.")
    if weather_failed:
        print(f"  WARNING: weather discovery failed for {len(weather_failed)} location(s) "
              f"(used list fallback): {[w['location_id'] for w in weather_failed]}")
    print(f"\nFiles written to: {out_config}")
    print("Details: data/metadata/build_config_summary.json")
 
 
if __name__ == "__main__":
    main()
 