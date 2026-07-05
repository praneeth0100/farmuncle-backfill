import os
import re
import json
import time
import requests
from datetime import datetime, timedelta
from collections import defaultdict
from supabase import create_client
import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

# Account 1 — live/operational project. Used ONLY for looking up (and, if
# missing, creating) canonical crop/mandi reference rows. This backfill
# script never writes price data here.
SUPABASE_URL = os.environ["SUPABASE_URL"]
SUPABASE_KEY = os.environ["SUPABASE_SERVICE_KEY"]

# Account 2 — used ONLY for the tiny backfill_progress tracking row now.
# All actual price data goes to R2 instead of mandi_weekly_prices.
HISTORY_SUPABASE_URL = os.environ["HISTORY_SUPABASE_URL"]
HISTORY_SUPABASE_KEY = os.environ["HISTORY_SUPABASE_SERVICE_KEY"]

API_KEY = os.environ["DATA_GOV_API_KEY"]

# R2 destination for historical price files.
R2_ACCOUNT_ID        = os.environ["R2_ACCOUNT_ID"]
R2_ACCESS_KEY_ID     = os.environ["R2_ACCESS_KEY_ID"]
R2_SECRET_ACCESS_KEY = os.environ["R2_SECRET_ACCESS_KEY"]
R2_BUCKET_NAME       = os.environ["R2_BUCKET_NAME"]

CACHE_CONTROL = "public, max-age=31536000, immutable"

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

# Account 2 client — progress tracking only, no price data anymore
supabase_history = create_client(HISTORY_SUPABASE_URL, HISTORY_SUPABASE_KEY)

# R2 (S3-compatible) client — where all price history now lives
r2 = boto3.client(
    "s3",
    endpoint_url=f"https://{R2_ACCOUNT_ID}.r2.cloudflarestorage.com",
    aws_access_key_id=R2_ACCESS_KEY_ID,
    aws_secret_access_key=R2_SECRET_ACCESS_KEY,
    config=Config(signature_version="s3v4"),
    region_name="auto",
)

crop_cache  = {}
mandi_cache = {}

# Accumulates every week's rows across this whole run, keyed by
# (crop_id, mandi_id, variety) -> list of week dicts. Written to R2 once,
# at the very end of the run, per key (see flush_to_r2()).
run_accumulator = defaultdict(list)


def slugify(text):
    return re.sub(r'[^a-z0-9]+', '_', text.lower().strip()).strip('_')


def variety_slug(variety):
    if not variety or not variety.strip():
        return "default"
    return slugify(variety) or "default"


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
    Fetches 7 days of data across all states, aggregates in memory, and
    ADDS the resulting rows into run_accumulator (in-memory only). Nothing
    is written to R2 here — that happens once at the end of the whole run,
    in flush_to_r2(), so each affected file gets touched once per run
    instead of once per week.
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

    week_row_count = 0
    for (crop_id, mandi_id, variety), price_dates in agg.items():
        prices = [p for p, d in price_dates]
        avg_price = round(sum(prices) / len(prices))

        peak_price, peak_date = max(price_dates, key=lambda x: x[0])
        low_price, low_date   = min(price_dates, key=lambda x: x[0])

        mm = minmax[(crop_id, mandi_id, variety)]

        week_entry = {
            "year": year,
            "week": week,
            "avg": avg_price,
            "min": mm["min"] if mm["min"] is not None else low_price,
            "max": mm["max"] if mm["max"] is not None else peak_price,
            "peak": peak_price,
            "peak_date": peak_date.isoformat(),
            "low": low_price,
            "low_date": low_date.isoformat(),
        }
        run_accumulator[(crop_id, mandi_id, variety)].append(week_entry)
        week_row_count += 1

    print(f"  {week_row_count} crop+mandi+variety rows aggregated for this week (held in memory)")


def fetch_existing_r2_file(r2_key):
    """Returns the existing weeks list for a key, or [] if the file doesn't
    exist yet (first time this crop-mandi-variety has ever been written)."""
    try:
        obj = r2.get_object(Bucket=R2_BUCKET_NAME, Key=r2_key)
        payload = json.loads(obj["Body"].read())
        return payload.get("weeks", [])
    except ClientError as e:
        if e.response["Error"]["Code"] in ("NoSuchKey", "404"):
            return []
        raise


def flush_to_r2():
    """
    For every crop-mandi-variety touched this run: download the existing
    R2 file (if any), merge in this run's new weeks (deduped by
    year+week, new data wins on conflict), sort, and upload once.
    """
    total_keys = len(run_accumulator)
    print(f"\nFlushing {total_keys} crop-mandi-variety files to R2...")

    for i, ((crop_id, mandi_id, variety), new_weeks) in enumerate(run_accumulator.items(), 1):
        slug = variety_slug(variety)
        r2_key = f"history/{crop_id}/{mandi_id}/{slug}.json"

        existing_weeks = fetch_existing_r2_file(r2_key)

        # Merge: key by (year, week), new data overwrites old on conflict
        merged = {(w["year"], w["week"]): w for w in existing_weeks}
        for w in new_weeks:
            merged[(w["year"], w["week"])] = w

        combined_weeks = sorted(merged.values(), key=lambda w: (w["year"], w["week"]))

        payload = {
            "crop_id": crop_id,
            "mandi_id": mandi_id,
            "variety": variety or None,
            "weeks": combined_weeks,
        }

        r2.put_object(
            Bucket=R2_BUCKET_NAME,
            Key=r2_key,
            Body=json.dumps(payload, separators=(",", ":")).encode("utf-8"),
            ContentType="application/json",
            CacheControl=CACHE_CONTROL,
        )

        if i % 500 == 0 or i == total_keys:
            print(f"  flushed {i}/{total_keys} files")

    print("Flush complete.")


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
        print("ERROR: backfill_progress row not found on Account 2. Reset it first (see migration handout).")
        exit(1)

    last_done = datetime.strptime(
        progress["last_completed_week_start"], "%Y-%m-%d"
    ).date()
    total_done_before = progress["total_weeks_done"]

    today_monday = datetime.today().date() - timedelta(days=datetime.today().weekday())
    print(f"\nResuming from week after {last_done}")
    print(f"Will process up to {max_weeks_per_run} weeks")
    print(f"Stops at today's week ({today_monday})")

    # Flush to R2 + save progress every N weeks, not just at the very end.
    # This way, if the run gets interrupted (timeout, network issue,
    # manually stopped), at most the last few weeks need re-fetching —
    # not the whole run. This is the equivalent safety net the original
    # per-week-Supabase-write had, adapted for R2's "download-merge-upload
    # per file" pattern which is cheaper done in small batches than either
    # every single week or only once at the very end.
    FLUSH_EVERY_N_WEEKS = 5

    failures = load_failures()
    weeks_done_this_run = 0
    weeks_since_flush = 0
    current_week = last_done + timedelta(weeks=1)

    while weeks_done_this_run < max_weeks_per_run and current_week < today_monday:
        process_week(current_week)
        weeks_done_this_run += 1
        weeks_since_flush += 1
        total_done_before += 1
        current_week += timedelta(weeks=1)
        time.sleep(1)

        if weeks_since_flush >= FLUSH_EVERY_N_WEEKS:
            flush_to_r2()
            run_accumulator.clear()
            last_completed_so_far = current_week - timedelta(weeks=1)
            update_progress(last_completed_so_far, total_done_before)
            weeks_since_flush = 0

    # Final flush for any remaining weeks that didn't hit a full batch of N.
    if run_accumulator:
        flush_to_r2()
        last_completed_this_run = current_week - timedelta(weeks=1)
        update_progress(last_completed_this_run, total_done_before)

    last_completed_this_run = current_week - timedelta(weeks=1)
    save_failures(failures)

    print(f"\n{'='*50}")
    print(f"Run complete: {weeks_done_this_run} weeks processed this run")
    print(f"Total weeks done overall: {total_done_before}")
    print(f"Now caught up to: {last_completed_this_run}")
    if current_week >= today_monday:
        print("FULLY CAUGHT UP — historical backfill complete!")
    if failures:
        print(f"{len(failures)} week(s) have failures — check weekly_backfill_failures.json")
    print(f"{'='*50}")