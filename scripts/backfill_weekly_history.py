import os
import re
import json
import time
import requests
from datetime import datetime, timedelta
from collections import defaultdict
from supabase import create_client

# Account 1 — live/operational project. Used ONLY for looking up (and, if
# missing, creating) canonical crop/mandi reference rows. This backfill
# script never writes price data here.
SUPABASE_URL = os.environ["SUPABASE_URL"]
SUPABASE_KEY = os.environ["SUPABASE_SERVICE_KEY"]

# Account 2 — historical project. All mandi_weekly_prices and
# backfill_progress reads/writes go here.
HISTORY_SUPABASE_URL = os.environ["HISTORY_SUPABASE_URL"]
HISTORY_SUPABASE_KEY = os.environ["HISTORY_SUPABASE_SERVICE_KEY"]

API_KEY = os.environ["DATA_GOV_API_KEY"]

API_BASE_V2 = "https://api.data.gov.in/resource/35985678-0d79-46b4-9ed6-6f13308a1d24"
PAGE_SIZE   = 500

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Accept": "application/json",
    "Accept-Language": "en-US,en;q=0.9",
}

FAILURES_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "weekly_backfill_failures.json")

STATES = [
    "Andhra Pradesh", "Arunachal Pradesh", "Assam", "Bihar",
    "Chattisgarh", "Goa", "Gujarat", "Haryana", "Himachal Pradesh",
    "Jharkhand", "Karnataka", "Keralam", "Madhya Pradesh", "Maharashtra",
    "Manipur", "Meghalaya", "Mizoram", "Nagaland", "Odisha", "Punjab",
    "Rajasthan", "Sikkim", "Tamil Nadu", "Telangana", "Tripura",
    "Uttar Pradesh", "Uttarakhand", "West Bengal", "NCT of Delhi",
    "Jammu and Kashmir", "Puducherry", "Chandigarh", "Andaman and Nicobar",
]

# Account 1 client — reference tables only (crops, mandis)
supabase = create_client(SUPABASE_URL, SUPABASE_KEY)

# Account 2 client — historical weekly prices + backfill progress
supabase_history = create_client(HISTORY_SUPABASE_URL, HISTORY_SUPABASE_KEY)

crop_cache  = {}
mandi_cache = {}


def slugify(text):
    return re.sub(r'[^a-z0-9]+', '_', text.lower().strip()).strip('_')


def load_caches():
    print("  loading caches from Account 1 (reference data)...")
    crops = supabase.table("crops").select("id, source_name").limit(5000).execute()
    for c in crops.data or []:
        if c["source_name"]:
            crop_cache[c["source_name"]] = c["id"]

    mandis = supabase.table("mandis").select("id, source_name, state_name").limit(5000).execute()
    for m in mandis.data or []:
        if m["source_name"] and m["state_name"]:
            mandi_cache[(m["source_name"], m["state_name"])] = m["id"]

    print(f"  cached {len(crop_cache)} crops, {len(mandi_cache)} mandis")


def get_or_create_crop(commodity):
    # Reference table lives on Account 1 — lookups AND inserts both go there,
    # so the crop list stays single-sourced across the whole app.
    if commodity in crop_cache:
        return crop_cache[commodity]
    slug = slugify(commodity)
    try:
        supabase.table("crops").insert({
            "id": slug, "name": commodity, "source_name": commodity,
            "unit": "kg", "category": "Other"
        }).execute()
    except Exception:
        pass
    crop_cache[commodity] = slug
    return slug


def get_or_create_mandi(market, state, district):
    key = (market, state)
    if key in mandi_cache:
        return mandi_cache[key]
    slug = slugify(f"{market}_{state}")
    try:
        supabase.table("mandis").insert({
            "id": slug, "name": market, "source_name": market,
            "state_name": state, "district": district
        }).execute()
    except Exception:
        pass
    mandi_cache[key] = slug
    return slug


def fetch_page(params):
    for attempt in range(4):
        try:
            r = requests.get(API_BASE_V2, params=params, headers=HEADERS, timeout=90)
            return r.json()
        except requests.exceptions.Timeout:
            wait = 15 * (attempt + 1)
            print(f"      timeout, retrying in {wait}s...")
            time.sleep(wait)
        except (requests.exceptions.ConnectionError, requests.exceptions.SSLError):
            wait = 15 * (attempt + 1)
            print(f"      connection error, retrying in {wait}s...")
            time.sleep(wait)
        except Exception as e:
            print(f"      error: {e}, retrying in 15s...")
            time.sleep(15)
    return None


def fetch_state_day(state, date_v2):
    """Fetch all records for one state on one day. Returns list of raw records."""
    records = []
    offset = 0
    while True:
        params = {
            "api-key": API_KEY, "format": "json",
            "limit": PAGE_SIZE, "offset": offset,
            "filters[State]": state,
            "filters[Arrival_Date]": date_v2,
        }
        data = fetch_page(params)
        if not data:
            break
        batch = data.get("records", [])
        records.extend(batch)
        if len(batch) < PAGE_SIZE:
            break
        offset += PAGE_SIZE
        time.sleep(0.3)
    return records


def process_week(week_start):
    """
    Fetches 7 days of data across all states, aggregates in memory,
    and writes ONE row per crop+mandi+variety to Account 2's
    mandi_weekly_prices. Never touches mandi_daily_prices.
    """
    year, week, _ = week_start.isocalendar()
    print(f"\nWeek {year}-W{week} (starting {week_start})")

    agg = defaultdict(list)
    minmax = defaultdict(lambda: {"min": None, "max": None})

    for day_offset in range(7):
        day = week_start + timedelta(days=day_offset)
        date_v2 = day.strftime("%d-%m-%Y")

        for state in STATES:
            records = fetch_state_day(state, date_v2)
            for rec in records:
                try:
                    commodity = rec.get("Commodity", "").strip()
                    market    = rec.get("Market", "").strip()
                    st        = rec.get("State", "").strip()
                    district  = rec.get("District", "").strip()
                    variety   = rec.get("Variety", "Other").strip() or "Other"
                    modal     = int(float(rec.get("Modal_Price", 0)))
                    min_p     = int(float(rec.get("Min_Price", 0)))
                    max_p     = int(float(rec.get("Max_Price", 0)))

                    if not commodity or not market or not st or modal <= 0:
                        continue

                    crop_id  = get_or_create_crop(commodity)
                    mandi_id = get_or_create_mandi(market, st, district)
                    key = (crop_id, mandi_id, variety)

                    agg[key].append((modal, day))

                    mm = minmax[key]
                    if mm["min"] is None or min_p < mm["min"]:
                        mm["min"] = min_p
                    if mm["max"] is None or max_p > mm["max"]:
                        mm["max"] = max_p

                except Exception:
                    continue
            time.sleep(0.2)

    rows = []
    for (crop_id, mandi_id, variety), price_dates in agg.items():
        prices = [p for p, d in price_dates]
        avg_price = round(sum(prices) / len(prices))

        peak_price, peak_date = max(price_dates, key=lambda x: x[0])
        low_price, low_date   = min(price_dates, key=lambda x: x[0])

        mm = minmax[(crop_id, mandi_id, variety)]

        rows.append({
            "crop_id":    crop_id,
            "mandi_id":   mandi_id,
            "year":       year,
            "week":       week,
            "avg_price":  avg_price,
            "min_price":  mm["min"] if mm["min"] is not None else low_price,
            "max_price":  mm["max"] if mm["max"] is not None else peak_price,
            "variety":    variety,
            "peak_price": peak_price,
            "peak_date":  peak_date.isoformat(),
            "low_price":  low_price,
            "low_date":   low_date.isoformat(),
        })

    print(f"  {len(rows)} crop+mandi+variety rows aggregated for this week")

    # Writes go to ACCOUNT 2 now, not Account 1.
    CHUNK = 500
    for i in range(0, len(rows), CHUNK):
        chunk = rows[i:i + CHUNK]
        supabase_history.table("mandi_weekly_prices").upsert(
            chunk, on_conflict="crop_id,mandi_id,year,week,variety"
        ).execute()

    print(f"  week {year}-W{week} written to mandi_weekly_prices (Account 2) ✅")


def get_progress():
    result = supabase_history.table("backfill_progress").select("*").eq("id", 1).execute()
    if result.data:
        return result.data[0]
    return None


def update_progress(week_start, total_weeks_done):
    supabase_history.table("backfill_progress").update({
        "last_completed_week_start": week_start.isoformat(),
        "total_weeks_done": total_weeks_done,
        "updated_at": "now()",
    }).eq("id", 1).execute()


def load_failures():
    if not os.path.exists(FAILURES_FILE):
        return {}
    try:
        with open(FAILURES_FILE, "r") as f:
            return json.load(f)
    except Exception:
        return {}


def save_failures(failures):
    try:
        with open(FAILURES_FILE, "w") as f:
            json.dump(failures, f, indent=2)
    except Exception as e:
        print(f"  could not write failures file: {e}")


if __name__ == "__main__":
    import sys
    load_caches()

    max_weeks_per_run = int(sys.argv[1]) if len(sys.argv) > 1 else 25

    progress = get_progress()
    if not progress:
        print("ERROR: backfill_progress row not found on Account 2. Run create_backfill_progress.sql first.")
        exit(1)

    last_done = datetime.strptime(
        progress["last_completed_week_start"], "%Y-%m-%d"
    ).date()
    total_done_before = progress["total_weeks_done"]

    today_monday = datetime.today().date() - timedelta(days=datetime.today().weekday())
    print(f"\nResuming from week after {last_done}")
    print(f"Will process up to {max_weeks_per_run} weeks")
    print(f"Stops at today's week ({today_monday})")

    failures = load_failures()
    weeks_done_this_run = 0
    current_week = last_done + timedelta(weeks=1)

    while weeks_done_this_run < max_weeks_per_run and current_week < today_monday:
        process_week(current_week)
        weeks_done_this_run += 1
        total_done_before += 1
        update_progress(current_week, total_done_before)
        current_week += timedelta(weeks=1)
        time.sleep(1)

    save_failures(failures)

    print(f"\n{'='*50}")
    print(f"Run complete: {weeks_done_this_run} weeks processed this run")
    print(f"Total weeks done overall: {total_done_before}")
    print(f"Now caught up to: {current_week - timedelta(weeks=1)}")
    if current_week >= today_monday:
        print("FULLY CAUGHT UP — historical backfill complete!")
    if failures:
        print(f"{len(failures)} week(s) have failures — check weekly_backfill_failures.json")
    print(f"{'='*50}")
