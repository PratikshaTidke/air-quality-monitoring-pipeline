 
import time
 
import requests
 
from config import (
    MAX_RETRIES,
    OPENAQ_BASE_URL,
    OPENAQ_MIN_SECONDS_BETWEEN_CALLS,
    OPENAQ_PAGE_LIMIT,
    REQUEST_TIMEOUT_SECONDS,
    get_env,
)
 
 
class OpenAQClient:
    def __init__(self, api_key=None, min_interval=None):
        key = api_key or get_env("OPENAQ_API_KEY")
        self.session = requests.Session()
        self.session.headers.update({"X-API-Key": key})
        self._last_call = 0.0
        self.calls = 0

        self.min_interval = (
            OPENAQ_MIN_SECONDS_BETWEEN_CALLS
            if min_interval is None
            else float(min_interval)
    )
 
    # ------------------------------------------------------------------
    def get(self, path, params=None):
        url = f"{OPENAQ_BASE_URL}{path}"
        last_error = "unknown"
 
        for attempt in range(1, MAX_RETRIES + 1):
            wait = self.min_interval - (time.monotonic() - self._last_call)
            if wait > 0:
                time.sleep(wait)
            self._last_call = time.monotonic()
 
            try:
                resp = self.session.get(url, params=params, timeout=REQUEST_TIMEOUT_SECONDS)
            except requests.RequestException as exc:
                last_error = f"network error: {exc}"
                time.sleep(min(2 ** attempt, 60))
                continue
 
            self.calls += 1
 
            if resp.status_code == 200:
                self._respect_rate_limit(resp)
                return resp.json()
 
            if resp.status_code == 429:
                last_error = "HTTP 429 rate limited"
                time.sleep(self._seconds_until_reset(resp, default=30) + 1)
                continue
 
            if resp.status_code == 408 or resp.status_code >= 500:
                last_error = f"HTTP {resp.status_code}"
                time.sleep(min(2 ** attempt, 60))
                continue
 
            if resp.status_code in (401, 403):
                raise PermissionError(f"HTTP {resp.status_code}: check OPENAQ_API_KEY in .env")
 
            resp.raise_for_status()  # other 4xx errors
 
        raise RuntimeError(f"GET {path} failed after {MAX_RETRIES} tries: {last_error}")
 
    # ------------------------------------------------------------------
    def pages(self, path, params=None):
        """Yield (page_number, results) for page 1, 2, 3... until a page returns
        fewer rows than the limit. meta.found is NOT trusted (it can be '>1000')."""
        params = dict(params or {})
        params["limit"] = OPENAQ_PAGE_LIMIT
        page = 1
        while True:
            params["page"] = page
            body = self.get(path, params)
            results = body.get("results") or []
            yield page, results
            if len(results) < OPENAQ_PAGE_LIMIT:
                return
            page += 1
 
    # ------------------------------------------------------------------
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
# Flattening one API record into one raw row
# ----------------------------------------------------------------------------
def _dig(obj, *keys):
    for key in keys:
        if not isinstance(obj, dict):
            return None
        obj = obj.get(key)
    return obj
 
 
def flatten_record(rec, sensor_id, location_id, audit):
    """Map one /hours or /days record to the raw schema. Values are kept exactly as
    returned (no unit conversion, no rounding). `audit` supplies run_id,
    extraction_timestamp, source_endpoint, request_from, request_to, page_number,
    source_file."""
    parameter = rec.get("parameter") or {}
    period = rec.get("period") or {}
    summary = rec.get("summary") or {}
    coverage = rec.get("coverage") or {}
    flags = _dig(rec, "flagInfo", "hasFlags")
 
    row = {
        "sensor_id": sensor_id,
        "location_id": location_id,
        "parameter_id": parameter.get("id"),
        "parameter_name": parameter.get("name"),
        "unit": parameter.get("units"),
        "value": rec.get("value"),
        "period_label": period.get("label"),
        "period_interval": period.get("interval"),
        "datetime_from_utc": _dig(period, "datetimeFrom", "utc"),
        "datetime_from_local": _dig(period, "datetimeFrom", "local"),
        "datetime_to_utc": _dig(period, "datetimeTo", "utc"),
        "datetime_to_local": _dig(period, "datetimeTo", "local"),
        "summary_min": summary.get("min"),
        "summary_q02": summary.get("q02"),
        "summary_q25": summary.get("q25"),
        "summary_median": summary.get("median"),
        "summary_q75": summary.get("q75"),
        "summary_q98": summary.get("q98"),
        "summary_max": summary.get("max"),
        "summary_avg": summary.get("avg"),
        "summary_sd": summary.get("sd"),
        "expected_count": coverage.get("expectedCount"),
        "expected_interval": coverage.get("expectedInterval"),
        "observed_count": coverage.get("observedCount"),
        "observed_interval": coverage.get("observedInterval"),
        "percent_complete": coverage.get("percentComplete"),
        "percent_coverage": coverage.get("percentCoverage"),
        "coverage_from_utc": _dig(coverage, "datetimeFrom", "utc"),
        "coverage_from_local": _dig(coverage, "datetimeFrom", "local"),
        "coverage_to_utc": _dig(coverage, "datetimeTo", "utc"),
        "coverage_to_local": _dig(coverage, "datetimeTo", "local"),
        "has_flags": None if flags is None else str(bool(flags)).lower(),
    }
    row.update(audit)
    return row
 