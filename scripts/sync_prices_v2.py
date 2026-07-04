import os
import re
import json
import time
import requests
from datetime import datetime, timedelta
from supabase import create_client

SUPABASE_URL = os.environ["SUPABASE_URL"]
SUPABASE_KEY = os.environ["SUPABASE_SERVICE_KEY"]
API_KEY      = os.environ["DATA_GOV_API_KEY"]

FAILURES_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "sync_failures.json")

API_BASE_V1 = "https://api.data.gov.in/resource/9ef84268-d588-465a-a308-a864a43d0070"
API_BASE_V2 = "https://api.data.gov.in/resource/35985678-0d79-46b4-9ed6-6f13308a1d24"

PAGE_SIZE  = 500
CHUNK_SIZE = 500

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Accept": "application/json",
    "Accept-Language": "en-US,en;q=0.9",
}

STATES = [
    "Andhra Pradesh",
    "Arunachal Pradesh",
    "Assam",
    "Bihar",
    "Chattisgarh",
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
    "NCT of Delhi",
    "Jammu and Kashmir",
    "Puducherry",
    "Chandigarh",
    "Andaman and Nicobar",
]

supabase = create_client(SUPABASE_URL, SUPABASE_KEY)

crop_cache  = {}
mandi_cache = {}


def slugify(text):
    return re.sub(r'[^a-z0-9]+', '_', text.lower().strip()).strip('_')


def load_failures():
    if not os.path.exists(FAILURES_FILE):
        return {}
    try:
        with open(FAILURES_FILE, "r") as f:
            return json.load(f)
    except Exception as e:
        print(f"  could not read failures file ({e}), starting fresh")
        return {}


def save_failures(failures_dict):
    cleaned = {d: states for d, states in failures_dict.items() if states}
    try:
        with open(FAILURES_FILE, "w") as f:
            json.dump(cleaned, f, indent=2)
        if cleaned:
            print(f"  unresolved failures saved: {cleaned}")
        elif os.path.exists(FAILURES_FILE):
            os.remove(FAILURES_FILE)
            print(f"  all failures resolved")
    except Exception as e:
        print(f"  could not write failures file: {e}")


def load_caches():
    print("  loading caches...")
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


def fetch_page(url, params):
    for attempt in range(4):
        try:
            r = requests.get(url, params=params, headers=HEADERS, timeout=120)
            return r.json()
        except requests.exceptions.Timeout:
            wait = 20 * (attempt + 1)
            print(f"    timeout attempt {attempt + 1}, retrying in {wait}s...")
            time.sleep(wait)
        except (requests.exceptions.ConnectionError, requests.exceptions.SSLError) as e:
            wait = 20 * (attempt + 1)
            print(f"    connection error attempt {attempt + 1}, retrying in {wait}s...")
            time.sleep(wait)
        except Exception as e:
            print(f"    error attempt {attempt + 1}: {e}, retrying in 20s...")
            time.sleep(20)
    print(f"    giving up after 4 attempts")
    return None


def upsert_rows(rows):
    if not rows:
        return 0
    seen = {}
    for row in rows:
        key = (row["mandi_id"], row["crop_id"], row["date"], row["variety"])
        seen[key] = row
    unique_rows = list(seen.values())
    total = len(unique_rows)
    for i in range(0, total, CHUNK_SIZE):
        chunk = unique_rows[i:i + CHUNK_SIZE]
        supabase.table("mandi_daily_prices").upsert(
            chunk, on_conflict="mandi_id,crop_id,date,variety"
        ).execute()
        print(f"  upserted chunk {i//CHUNK_SIZE + 1}/{-(-total//CHUNK_SIZE)} ({len(chunk)} rows)")
    return total


def parse_v1(rec):
    commodity = rec.get("commodity", "").strip()
    market    = rec.get("market", "").strip()
    state     = rec.get("state", "").strip()
    district  = rec.get("district", "").strip()
    variety   = rec.get("variety", "Other").strip() or "Other"
    if not commodity or not market or not state:
        return None
    parts = rec["arrival_date"].split("/")
    date  = f"{parts[2]}-{parts[1]}-{parts[0]}"
    return {
        "mandi_id":    get_or_create_mandi(market, state, district),
        "crop_id":     get_or_create_crop(commodity),
        "date":        date,
        "modal_price": int(float(rec.get("modal_price", 0))),
        "min_price":   int(float(rec.get("min_price", 0))),
        "max_price":   int(float(rec.get("max_price", 0))),
        "variety":     variety,
    }


def parse_v2(rec):
    commodity = rec.get("Commodity", "").strip()
    market    = rec.get("Market", "").strip()
    state     = rec.get("State", "").strip()
    district  = rec.get("District", "").strip()
    variety   = rec.get("Variety", "Other").strip() or "Other"
    if not commodity or not market or not state:
        return None
    parts = rec["Arrival_Date"].split("/")
    date  = f"{parts[2]}-{parts[1]}-{parts[0]}"
    return {
        "mandi_id":    get_or_create_mandi(market, state, district),
        "crop_id":     get_or_create_crop(commodity),
        "date":        date,
        "modal_price": int(float(rec.get("Modal_Price", 0))),
        "min_price":   int(float(rec.get("Min_Price", 0))),
        "max_price":   int(float(rec.get("Max_Price", 0))),
        "variety":     variety,
    }


def sync_v1(date_str):
    print(f"[Resource 1] Syncing {date_str} (today's live data)")
    rows = []
    offset = 0
    while True:
        params = {
            "api-key": API_KEY, "format": "json",
            "limit": PAGE_SIZE, "offset": offset,
            "filters[arrival_date]": date_str,
        }
        data = fetch_page(API_BASE_V1, params)
        if not data:
            break
        batch = data.get("records", [])
        for rec in batch:
            try:
                row = parse_v1(rec)
                if row:
                    rows.append(row)
            except Exception as e:
                print(f"  skipping v1 row: {e}")
        print(f"  fetched {len(rows)} rows so far...")
        if len(batch) < PAGE_SIZE:
            break
        offset += PAGE_SIZE
        time.sleep(1)
    total = upsert_rows(rows)
    print(f"  done — {total} rows upserted")


def _sync_v2_states(date_str, states_to_sync):
    parts   = date_str.split("/")
    date_v2 = f"{parts[0]}-{parts[1]}-{parts[2]}"
    all_rows = []
    failed_states = []

    for state in states_to_sync:
        try:
            state_rows = []
            offset = 0
            state_failed = False
            while True:
                params = {
                    "api-key": API_KEY, "format": "json",
                    "limit": PAGE_SIZE, "offset": offset,
                    "filters[State]": state,
                    "filters[Arrival_Date]": date_v2,
                }
                data = fetch_page(API_BASE_V2, params)
                if not data:
                    state_failed = True
                    break
                batch = data.get("records", [])
                for rec in batch:
                    try:
                        row = parse_v2(rec)
                        if row:
                            state_rows.append(row)
                    except Exception as e:
                        print(f"  skipping v2 row ({state}): {e}")
                if len(batch) < PAGE_SIZE:
                    break
                offset += PAGE_SIZE
                time.sleep(0.5)

            if state_rows:
                print(f"  {state}: {len(state_rows)} rows")
            all_rows.extend(state_rows)
            if state_failed:
                failed_states.append(state)
        except Exception as e:
            print(f"  {state}: FAILED ({e})")
            failed_states.append(state)
        time.sleep(1)

    return all_rows, failed_states


def sync_v2(date_str, states_override=None, max_retry_passes=2):
    states_to_sync = states_override if states_override is not None else STATES
    label = "all states" if states_override is None else f"{len(states_to_sync)} retry state(s)"
    print(f"[Resource 2] Syncing {date_str} — {label}")

    all_rows, failed_states = _sync_v2_states(date_str, states_to_sync)

    retry_pass = 1
    while failed_states and retry_pass <= max_retry_passes:
        print(f"  retry pass {retry_pass}/{max_retry_passes} for: {failed_states}")
        time.sleep(5)
        retry_rows, still_failed = _sync_v2_states(date_str, failed_states)
        all_rows.extend(retry_rows)
        failed_states = still_failed
        retry_pass += 1

    total = upsert_rows(all_rows)
    print(f"  total upserted: {total} rows")
    if failed_states:
        print(f"  states still failing: {failed_states}")
    return failed_states


def refresh_cache():
    try:
        supabase.rpc("refresh_price_cache").execute()
        print("  cache refreshed ✅")
    except Exception as e:
        print(f"  cache refresh skipped (timeout — safe): {e}")


if __name__ == "__main__":
    import sys
    load_caches()
    mode = sys.argv[1] if len(sys.argv) > 1 else "daily"

    # ── QUICK: today's live prices via Resource 1 only ──────────────────────
    if mode == "quick":
        today = datetime.today().strftime("%d/%m/%Y")
        print(f"\nQuick live sync for {today}...")
        sync_v1(today)
        refresh_cache()
        print("\nQuick sync complete ✅")

    # ── BACKFILL: multiple days via both resources ───────────────────────────
    elif mode == "backfill":
        days = int(sys.argv[2]) if len(sys.argv) > 2 else 7
        print(f"\nBackfilling {days} days...")
        all_failed = {}
        for i in range(days - 1, -1, -1):
            d = (datetime.today() - timedelta(days=i + 1)).strftime("%d/%m/%Y")
            failed = sync_v2(d)
            if failed:
                all_failed[d] = failed
            time.sleep(2)
        print("\nRunning final cache refresh...")
        refresh_cache()
        print(f"\nBackfill complete — {days} days synced ✅")
        save_failures(all_failed)

    # ── RETRY-FAILED: retry states that failed in a previous run ────────────
    elif mode == "retry-failed":
        pending = load_failures()
        if not pending:
            print("Nothing to retry ✅")
        else:
            print(f"\nRetrying failed states...")
            still_failed = {}
            for date_str, states in pending.items():
                print(f"\n--- {date_str} ---")
                failed = sync_v2(date_str, states_override=states)
                if failed:
                    still_failed[date_str] = failed
            print("\nRunning cache refresh...")
            refresh_cache()
            save_failures(still_failed)

    # ── DAILY: yesterday's complete data via both resources ─────────────────
    else:
        yesterday = (datetime.today() - timedelta(days=1)).strftime("%d/%m/%Y")
        print(f"\nDaily sync for {yesterday}...")
        sync_v1(yesterday)
        failed = sync_v2(yesterday)
        refresh_cache()
        print("\nDaily sync complete ✅")
        existing = load_failures()
        if failed:
            existing[yesterday] = failed
        save_failures(existing)