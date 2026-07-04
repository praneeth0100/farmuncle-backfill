"""
verify_coverage.py
Compares what's stored in Supabase vs what the API has available, per date.

Pulls from BOTH data.gov.in resources (same as sync_prices_v2.py) so the
API-side total is apples-to-apples with what's actually written to
mandi_daily_prices:
  - Resource 1 (all-India, single call, capped at 10,000/day by govt)
  - Resource 2 (state-by-state, more complete)

Run: python scripts/verify_coverage.py 30
"""

import os
import sys
import time
import requests
from datetime import datetime, timedelta
from supabase import create_client

SUPABASE_URL = os.environ["SUPABASE_URL"]
SUPABASE_KEY = os.environ["SUPABASE_SERVICE_KEY"]
API_KEY      = os.environ["DATA_GOV_API_KEY"]

API_BASE_V1  = "https://api.data.gov.in/resource/9ef84268-d588-465a-a308-a864a43d0070"
API_BASE_V2  = "https://api.data.gov.in/resource/35985678-0d79-46b4-9ed6-6f13308a1d24"

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
    "Accept": "application/json",
}

# States that have confirmed data
STATES = [
    "Andhra Pradesh",
    "Arunachal Pradesh",
    "Assam",
    "Bihar",
    "Chattisgarh",           # ← was "Chhattisgarh" (wrong spelling, 0 rows)
    "Goa",
    "Gujarat",
    "Haryana",
    "Himachal Pradesh",
    "Jharkhand",
    "Karnataka",
    "Keralam",
    "Madhya Pradesh",
    "Maharashtra",
    "Manipur",
    "Meghalaya",
    "Mizoram",
    "Nagaland",
    "Odisha",
    "Punjab",
    "Rajasthan",
    "Sikkim",
    "Tamil Nadu",
    "Telangana",
    "Tripura",
    "Uttar Pradesh",
    "Uttarakhand",
    "West Bengal",
    "NCT of Delhi",          # ← was "Delhi" (wrong name, 0 rows)
    "Jammu and Kashmir",
    "Puducherry",
    "Chandigarh",
    "Andaman and Nicobar",   # ← NEW, was missing entirely
]

supabase = create_client(SUPABASE_URL, SUPABASE_KEY)


def fetch_with_retry(url, params, max_attempts=4, base_timeout=60):
    """
    Same spirit as sync_prices_v2.py's fetch_page: retries timeouts,
    connection errors, and SSL errors with backoff instead of giving up
    (and silently undercounting) on the first failure.
    """
    for attempt in range(max_attempts):
        try:
            r = requests.get(url, params=params, headers=HEADERS, timeout=base_timeout)
            return r.json()
        except requests.exceptions.Timeout:
            wait = 15 * (attempt + 1)
            print(f"      timeout attempt {attempt + 1}, retrying in {wait}s...")
            time.sleep(wait)
        except (requests.exceptions.ConnectionError, requests.exceptions.SSLError) as e:
            wait = 15 * (attempt + 1)
            print(f"      connection/SSL error attempt {attempt + 1} ({type(e).__name__}), retrying in {wait}s...")
            time.sleep(wait)
        except Exception as e:
            print(f"      error attempt {attempt + 1} ({type(e).__name__}): {e}, retrying in 15s...")
            time.sleep(15)
    return None


def get_api_total_v1_for_date(date_str_ddmmyyyy):
    """
    Resource 1 total for a date. Single call, capped at 10,000 by the
    government API itself, so 'total' here already reflects that cap if hit.
    Returns (total, ok) — ok=False means we never got a usable response,
    so the caller should treat this date as unverifiable rather than
    silently counting it as 0.
    """
    params = {
        "api-key": API_KEY, "format": "json",
        "limit": 1, "offset": 0,
        "filters[arrival_date]": date_str_ddmmyyyy,
    }
    data = fetch_with_retry(API_BASE_V1, params)
    if data is None:
        print(f"    [Resource 1] giving up after retries — total unknown for this date")
        return 0, False
    return int(data.get("total", 0)), True


def get_api_total_v2_for_date(date_str_ddmmyyyy):
    """
    Resource 2 total for a date, summed across all states.
    Returns (total, failed_states) — failed_states lists any state that
    never returned a usable response after retries, so the caller can
    flag the date as unverifiable rather than treating it as a true 0.
    """
    parts   = date_str_ddmmyyyy.split("/")
    date_v2 = f"{parts[0]}-{parts[1]}-{parts[2]}"  # DD-MM-YYYY
    total   = 0
    failed_states = []

    for state in STATES:
        params = {
            "api-key": API_KEY,
            "format": "json",
            "limit": 1,
            "offset": 0,
            "filters[State]": state,
            "filters[Arrival_Date]": date_v2,
        }
        data = fetch_with_retry(API_BASE_V2, params)
        if data is None:
            print(f"    [Resource 2] {state}: giving up after retries")
            failed_states.append(state)
            continue
        total += int(data.get("total", 0))
        time.sleep(0.3)  # be gentle with the API

    return total, failed_states


def get_supabase_count_for_date(date_iso):
    """Count rows in mandi_daily_prices for a given date (YYYY-MM-DD)."""
    try:
        result = supabase.table("mandi_daily_prices") \
            .select("*", count="exact") \
            .eq("date", date_iso) \
            .execute()
        return result.count
    except Exception as e:
        print(f"    Supabase error: {e}")
        return -1


if __name__ == "__main__":
    days = int(sys.argv[1]) if len(sys.argv) > 1 else 7

    print(f"Comparing Supabase vs API (Resource 1 + Resource 2 combined) for last {days} days...\n")
    print(f"{'Date':<12} {'API Total':>10} {'Supabase':>10} {'Diff':>8}  {'Status'}")
    print("=" * 70)

    total_api = 0
    total_db  = 0
    unverifiable_dates = []

    for i in range(days - 1, -1, -1):
        d         = datetime.today() - timedelta(days=i + 1)
        date_disp = d.strftime("%d/%m/%Y")
        date_iso  = d.strftime("%Y-%m-%d")

        v1_total, v1_ok = get_api_total_v1_for_date(date_disp)
        v2_total, v2_failed = get_api_total_v2_for_date(date_disp)

        # NOTE: Resource 1 and Resource 2 overlap (both cover all states),
        # so v1_total + v2_total is NOT the true unique row count — it's
        # an upper bound. Supabase de-dupes on (mandi_id, crop_id, date,
        # variety) at write time, so we expect Supabase's count to be
        # LOWER than this combined API figure, not equal to it. Treat
        # this column as "max possible across both sources", not ground
        # truth, until we build a proper unique-key comparison.
        api_combined = v1_total + v2_total
        db_count     = get_supabase_count_for_date(date_iso)
        diff         = db_count - api_combined

        unverifiable = (not v1_ok) or bool(v2_failed)
        if unverifiable:
            unverifiable_dates.append(date_disp)

        if unverifiable:
            status = f"⚠️  unverifiable (API call failed: {'R1 ' if not v1_ok else ''}{v2_failed})"
        elif api_combined == 0:
            status = "⚠️  no API data"
        elif diff > 0:
            status = f"❌ {diff} MORE in Supabase than max possible — investigate"
        elif abs(diff) <= api_combined * 0.05:
            status = "✅ within expected range (overlap de-duped)"
        else:
            status = f"❓ {abs(diff)} fewer than max possible — check overlap assumption"

        print(f"{date_disp:<12} {api_combined:>10,} {db_count:>10,} {diff:>+8,}  {status}")

        if not unverifiable:
            total_api += api_combined
            total_db  += db_count

        time.sleep(1)

    print("=" * 70)
    diff = total_db - total_api
    print(f"{'TOTAL (verifiable dates only)':<12} {total_api:>10,} {total_db:>10,} {diff:>+8,}")
    print()
    if unverifiable_dates:
        print(f"⚠️  {len(unverifiable_dates)} date(s) excluded from totals due to API failures: {unverifiable_dates}")
        print("   Re-run later to verify these — do not assume they are missing data.")
    print()
    print("Note: 'API Total' is Resource 1 + Resource 2 totals ADDED TOGETHER,")
    print("which double-counts any record both resources share. It is an upper")
    print("bound, not a unique-row ground truth. Supabase counts below it are")
    print("expected, not necessarily a sign of missing data.")