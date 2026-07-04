import os
import re
import time
import requests
from datetime import datetime, timedelta
from supabase import create_client

SUPABASE_URL = os.environ["SUPABASE_URL"]
SUPABASE_KEY = os.environ["SUPABASE_SERVICE_KEY"]
API_KEY      = os.environ["DATA_GOV_API_KEY"]

API_BASE   = "https://api.data.gov.in/resource/9ef84268-d588-465a-a308-a864a43d0070"
PAGE_SIZE  = 500
CHUNK_SIZE = 500

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Accept": "application/json",
    "Accept-Language": "en-US,en;q=0.9",
}

supabase = create_client(SUPABASE_URL, SUPABASE_KEY)

# In-memory caches — loaded once, reused for every record
crop_cache  = {}  # source_name -> id
mandi_cache = {}  # (source_name, state) -> id


def slugify(text):
    return re.sub(r'[^a-z0-9]+', '_', text.lower().strip()).strip('_')


def load_caches():
    print("  loading crop and mandi caches...")
    crops = supabase.table("crops").select("id, source_name").execute()
    for c in crops.data or []:
        if c["source_name"]:
            crop_cache[c["source_name"]] = c["id"]

    mandis = supabase.table("mandis").select("id, source_name, state_name").execute()
    for m in mandis.data or []:
        if m["source_name"] and m["state_name"]:
            mandi_cache[(m["source_name"], m["state_name"])] = m["id"]

    print(f"  cached {len(crop_cache)} crops, {len(mandi_cache)} mandis")


def get_or_create_crop(commodity):
    if commodity in crop_cache:
        return crop_cache[commodity]
    slug = slugify(commodity)
    supabase.table("crops").insert({
        "id": slug,
        "name": commodity,
        "source_name": commodity,
        "unit": "kg",
        "category": "Other"
    }).execute()
    crop_cache[commodity] = slug
    return slug


def get_or_create_mandi(market, state, district):
    key = (market, state)
    if key in mandi_cache:
        return mandi_cache[key]
    slug = slugify(f"{market}_{state}")
    supabase.table("mandis").insert({
        "id": slug,
        "name": market,
        "source_name": market,
        "state_name": state,
        "district": district
    }).execute()
    mandi_cache[key] = slug
    return slug


def fetch_page(date_str, offset):
    params = {
        "api-key": API_KEY,
        "format": "json",
        "limit": PAGE_SIZE,
        "offset": offset,
        "filters[arrival_date]": date_str
    }
    for attempt in range(5):
        try:
            r = requests.get(
                API_BASE,
                params=params,
                headers=HEADERS,
                timeout=120
            )
            return r.json()
        except requests.exceptions.Timeout:
            wait = 30 * (attempt + 1)
            print(f"  timeout attempt {attempt + 1}, retrying in {wait}s...")
            time.sleep(wait)
        except Exception as e:
            print(f"  error: {e}, retrying in 30s...")
            time.sleep(30)
    print("  API not responding after 5 attempts, skipping page")
    return None


def fetch_all(date_str):
    records = []
    offset = 0
    while True:
        data = fetch_page(date_str, offset)
        if data is None:
            break
        batch = data.get("records", [])
        records.extend(batch)
        print(f"  fetched {len(records)} records so far...")
        if len(batch) < PAGE_SIZE:
            break
        offset += PAGE_SIZE
        time.sleep(1)
    return records


def sync_date(date_str):
    print(f"\nSyncing {date_str}")
    records = fetch_all(date_str)
    print(f"  total records: {len(records)}")

    if not records:
        print("  no records, skipping")
        return

    rows = []
    for rec in records:
        try:
            commodity = rec.get("commodity", "").strip()
            market    = rec.get("market", "").strip()
            state     = rec.get("state", "").strip()
            district  = rec.get("district", "").strip()
            variety   = rec.get("variety", "Other").strip() or "Other"

            if not commodity or not market or not state:
                continue

            parts = rec["arrival_date"].split("/")
            date  = f"{parts[2]}-{parts[1]}-{parts[0]}"

            crop_id  = get_or_create_crop(commodity)
            mandi_id = get_or_create_mandi(market, state, district)

            rows.append({
                "mandi_id":    mandi_id,
                "crop_id":     crop_id,
                "date":        date,
                "modal_price": int(float(rec.get("modal_price", 0))),
                "min_price":   int(float(rec.get("min_price", 0))),
                "max_price":   int(float(rec.get("max_price", 0))),
                "variety":     variety
            })
        except Exception as e:
            print(f"  skipping row: {e}")

    if rows:
        # Deduplicate
        seen = {}
        for row in rows:
            key = (row["mandi_id"], row["crop_id"], row["date"], row["variety"])
            seen[key] = row
        unique_rows = list(seen.values())
        total = len(unique_rows)
        print(f"  deduped {len(rows)} -> {total} rows")

        # Upsert in chunks
        for i in range(0, total, CHUNK_SIZE):
            chunk = unique_rows[i:i + CHUNK_SIZE]
            supabase.table("mandi_daily_prices").upsert(
                chunk,
                on_conflict="mandi_id,crop_id,date,variety"
            ).execute()
            print(f"  upserted chunk {i//CHUNK_SIZE + 1}/{-(-total//CHUNK_SIZE)} ({len(chunk)} rows)")

        print(f"  all {total} rows upserted")

    supabase.rpc("refresh_price_cache").execute()
    print("  cache refreshed")


if __name__ == "__main__":
    import sys
    load_caches()
    if len(sys.argv) > 1 and sys.argv[1] == "backfill":
        days = int(sys.argv[2]) if len(sys.argv) > 2 else 7
        for i in range(days - 1, -1, -1):
            d = (datetime.today() - timedelta(days=i + 1)).strftime("%d/%m/%Y")
            sync_date(d)
            time.sleep(2)
    else:
        yesterday = (datetime.today() - timedelta(days=1)).strftime("%d/%m/%Y")
        sync_date(yesterday)