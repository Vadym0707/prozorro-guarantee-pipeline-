"""
Prozorro Bank Guarantee Tender Pipeline — CSV Export
Fetches yesterday's tenders from Prozorro public API,
filters for bank guarantee requirement, exports to CSV.

Uses concurrent requests (ThreadPoolExecutor) for fetching tender details.
"""

import csv
import json
import logging
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone

import requests

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
API_BASE = "https://api.prozorro.gov.ua/api/2.5/tenders"
PAGE_LIMIT = 100
MAX_RETRIES = 3
BACKOFF_BASE = 2  # seconds
TENDER_LINK_TEMPLATE = "https://prozorro.gov.ua/tender/{tender_id}"
OUTPUT_CSV = "tender.csv"

# Parallel config
MAX_WORKERS = 10
BATCH_SIZE = 50

try:
    from zoneinfo import ZoneInfo
    KYIV_TZ = ZoneInfo("Europe/Kyiv")
except ImportError:
    KYIV_TZ = timezone(timedelta(hours=2))

CSV_HEADERS = [
    "Tender ID",
    "Beneficiary Name",
    "Beneficiary Code (EDRPOU)",
    "Guarantee Amount",
    "CPV Code",
    "Submission Deadline",
    "Tender Link",
]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# HTTP session (connection pooling)
# ---------------------------------------------------------------------------
session = requests.Session()
adapter = requests.adapters.HTTPAdapter(
    pool_connections=MAX_WORKERS,
    pool_maxsize=MAX_WORKERS,
    max_retries=0,
)
session.mount("https://", adapter)
session.mount("http://", adapter)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def parse_api_datetime(s: str) -> datetime | None:
    """Parse an ISO datetime string from the Prozorro API into a timezone-aware datetime.
    Handles formats like: 2025-03-26T10:57:56.879990+03:00
    Returns None if parsing fails.
    """
    if not s:
        return None
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00"))
    except (ValueError, TypeError):
        return None


def get_date_range(target_date: str | None = None):
    """Return (start_dt, end_dt) as timezone-aware datetimes for the target date in Kyiv time.
    Also returns (start_iso, end_iso) strings for the API offset parameter.
    """
    if target_date:
        day = datetime.strptime(target_date, "%Y-%m-%d").replace(tzinfo=KYIV_TZ)
    else:
        now_kyiv = datetime.now(KYIV_TZ)
        day = (now_kyiv - timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)

    start_dt = day.replace(hour=0, minute=0, second=0, microsecond=0)
    end_dt = day.replace(hour=23, minute=59, second=59, microsecond=999999)
    return start_dt, end_dt


def api_get(url: str, params: dict | None = None) -> dict:
    """GET with retry + exponential backoff."""
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            resp = session.get(url, params=params, timeout=30)
            resp.raise_for_status()
            return resp.json()
        except (requests.RequestException, json.JSONDecodeError) as exc:
            wait = BACKOFF_BASE ** attempt
            log.warning("Attempt %d failed for %s: %s — retrying in %ds", attempt, url, exc, wait)
            time.sleep(wait)
    log.error("All %d retries exhausted for %s", MAX_RETRIES, url)
    return {}


# ---------------------------------------------------------------------------
# Pipeline stages
# ---------------------------------------------------------------------------

def fetch_tender_ids(start_dt: datetime, end_dt: datetime) -> list[str]:
    """Paginate through the tender list and collect IDs created within the date window.

    Uses proper datetime comparison (not string) to avoid timezone/DST issues.
    """
    ids: list[str] = []
    skipped = 0
    url = API_BASE
    params = {"offset": start_dt.isoformat(), "limit": PAGE_LIMIT, "opt_fields": "dateCreated"}

    while True:
        data = api_get(url, params)
        items = data.get("data", [])
        if not items:
            break

        for item in items:
            modified_dt = parse_api_datetime(item.get("dateModified", ""))
            if not modified_dt:
                continue

            # Past the end of our window — stop
            if modified_dt > end_dt:
                log.info("Reached end of date window. IDs collected: %d, skipped: %d", len(ids), skipped)
                return ids

            if modified_dt >= start_dt:
                created_dt = parse_api_datetime(item.get("dateCreated", ""))
                if created_dt and start_dt <= created_dt <= end_dt:
                    ids.append(item["id"])
                else:
                    skipped += 1

        next_page = data.get("next_page", {}).get("uri")
        if not next_page:
            break
        url = next_page
        params = None

        log.info("Fetched page — collected: %d, skipped: %d", len(ids), skipped)

    log.info("Pagination complete. IDs: %d, skipped: %d", len(ids), skipped)
    return ids


def fetch_and_filter_one(tender_id: str) -> dict | None:
    """Fetch detail for one tender, apply guarantee filter, normalize if matched."""
    url = f"{API_BASE}/{tender_id}"
    data = api_get(url)
    tender = data.get("data") if data else None
    if not tender:
        return None
    if not has_bank_guarantee(tender):
        return None
    return normalize(tender)


def fetch_details_parallel(tender_ids: list[str]) -> list[dict]:
    """Fetch tender details in parallel batches, filter + normalize on the fly."""
    results: list[dict] = []
    total = len(tender_ids)
    matched = 0
    failed = 0

    for batch_start in range(0, total, BATCH_SIZE):
        batch = tender_ids[batch_start : batch_start + BATCH_SIZE]
        batch_num = batch_start // BATCH_SIZE + 1
        total_batches = (total + BATCH_SIZE - 1) // BATCH_SIZE

        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            futures = {executor.submit(fetch_and_filter_one, tid): tid for tid in batch}

            for future in as_completed(futures):
                tid = futures[future]
                try:
                    row = future.result()
                    if row:
                        results.append(row)
                        matched += 1
                except Exception as exc:
                    log.warning("Failed to process %s: %s", tid, exc)
                    failed += 1

        log.info("Batch %d/%d done — matched: %d, processed: %d/%d, failed: %d",
                 batch_num, total_batches, matched, min(batch_start + BATCH_SIZE, total), total, failed)

    log.info("Parallel fetch complete. %d matched, %d failed out of %d total", matched, failed, total)
    return results


def has_bank_guarantee(tender: dict) -> bool:
    """Return True if tender or any of its lots have a guarantee with amount > 0."""
    g = tender.get("guarantee")
    if g and g.get("amount", 0) > 0:
        return True
    for lot in tender.get("lots", []):
        lg = lot.get("guarantee")
        if lg and lg.get("amount", 0) > 0:
            return True
    return False


def normalize(tender: dict) -> dict:
    """Extract the 7 required fields into a flat dict."""
    tender_id = tender.get("tenderID", "")

    guarantee = tender.get("guarantee") or {}
    if not guarantee:
        for lot in tender.get("lots", []):
            if lot.get("guarantee"):
                guarantee = lot["guarantee"]
                break
    amount = guarantee.get("amount", "")
    currency = guarantee.get("currency", "")
    guarantee_str = f"{amount} {currency}".strip() if amount else ""

    cpv_codes = []
    for item in tender.get("items", []):
        code = item.get("classification", {}).get("id")
        if code and code not in cpv_codes:
            cpv_codes.append(code)
    cpv_str = ", ".join(cpv_codes) if cpv_codes else ""

    end_date_raw = tender.get("tenderPeriod", {}).get("endDate", "")
    if end_date_raw:
        try:
            dt = datetime.fromisoformat(end_date_raw.replace("Z", "+00:00"))
            end_date = dt.strftime("%Y-%m-%d %H:%M")
        except ValueError:
            end_date = end_date_raw
    else:
        end_date = ""

    return {
        "Tender ID": tender_id,
        "Beneficiary Name": tender.get("procuringEntity", {}).get("name", ""),
        "Beneficiary Code (EDRPOU)": tender.get("procuringEntity", {}).get("identifier", {}).get("id", ""),
        "Guarantee Amount": guarantee_str,
        "CPV Code": cpv_str,
        "Submission Deadline": end_date,
        "Tender Link": TENDER_LINK_TEMPLATE.format(tender_id=tender_id) if tender_id else "",
    }


def export_csv(rows: list[dict], output_path: str):
    """Write rows to CSV."""
    with open(output_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=CSV_HEADERS)
        writer.writeheader()
        writer.writerows(rows)
    log.info("Wrote %d rows to %s", len(rows), output_path)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    target_date = sys.argv[1] if len(sys.argv) > 1 else None
    start_dt, end_dt = get_date_range(target_date)
    log.info("Date window: %s  ->  %s", start_dt.isoformat(), end_dt.isoformat())
    log.info("Parallel workers: %d, batch size: %d", MAX_WORKERS, BATCH_SIZE)

    # 1. Fetch tender IDs (sequential — pagination requires it)
    tender_ids = fetch_tender_ids(start_dt, end_dt)
    log.info("Fetched %d tender IDs created on target date", len(tender_ids))

    if not tender_ids:
        log.info("No tenders found. Exiting.")
        return

    # 2. Fetch details + filter + normalize (parallel, in batches)
    results = fetch_details_parallel(tender_ids)

    # 3. Export
    export_csv(results, OUTPUT_CSV)

    # JSON fallback
    json_path = OUTPUT_CSV.replace(".csv", ".json")
    with open(json_path, "w", encoding="utf-8") as f:
        json.dump(results, f, ensure_ascii=False, indent=2)
    log.info("JSON fallback saved to %s", json_path)


if __name__ == "__main__":
    main()
