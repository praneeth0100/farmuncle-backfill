import os
import re
import json
import time
import requests
from datetime import datetime, timedelta
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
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

# Fetching 33 states/day is embarrassingly parallel — none of them depend
# on each other. Lowered from 10 to 4: a run that pulled a large burst of
# data (13k+ rows in 4 days) was immediately followed by ~27 straight days
# of every single state returning 0 records — the signature of tripping
# a rate limit or daily quota, not a real nationwide reporting gap. Start
# conservative and raise it only after confirming (via the api_anomalies
# log) that this level runs clean for a full historical stretch.
FETCH_MAX_WORKERS = 4

# Minimum gap between kicking off requests for different states, so we
# don't fire 33 requests in the same instant even at low worker counts.
INTER_STATE_DELAY_SECONDS = 0.5

# Minimum gap between finishing one day's 33-state fetch and starting the
# next day's, to spread the daily call volume out further.
INTER_DAY_DELAY_SECONDS = 3

STATES = [
    "Andhra Pradesh", "Arunachal Pradesh", "Assam", "Bihar",
    "Chattisgarh", "Goa", "Gujarat", "Haryana", "Himachal Pradesh",
    "Jharkhand", "Karnataka", "Keralam", "Madhya Pradesh", "Maharashtra",
    "Manipur", "Meghalaya", "Mizoram", "Nagaland", "Odisha", "Punjab",
    "Rajasthan", "Sikkim", "Tamil Nadu", "Telangana", "Tripura",
    "Uttar Pradesh", "Uttarakhand", "West Bengal", "NCT of Delhi",
    "Jammu and Kashmir", "Puducherry", "Chandigarh", "Andaman and Nicobar",
]

# Reused session for the government API — reuses TCP connections instead
# of establishing a fresh one per request. Pool size matches worker count
# so concurrent fetches don't contend for a too-small connection pool.
session = requests.Session()
_adapter = requests.adapters.HTTPAdapter(pool_maxsize=FETCH_MAX_WORKERS + 5)
session.mount("https://", _adapter)
session.mount("http://", _adapter)

# Account 1 client — reference tables only (crops, mandis)
supabase = create_client(SUPABASE_URL, SUPABASE_KEY)

# Account 2 client — progress tracking only, no price data anymore
supabase_history = create_client(HISTORY_SUPABASE_URL, HISTORY_SUPABASE_KEY)

# R2 (S3-compatible) client — where all price history now lives.
# max_pool_connections is bumped to match our parallel worker count so
# boto3 doesn't log pool-exhaustion warnings or silently queue requests.
# Starting conservative (12, not 20) since we haven't benchmarked R2's
# real throttling behavior under concurrency yet — safer to under-ask
# and measure than assume a higher number is free performance.
R2_MAX_WORKERS = 12

r2 = boto3.client(
    "s3",
    endpoint_url=f"https://{R2_ACCOUNT_ID}.r2.cloudflarestorage.com",
    aws_access_key_id=R2_ACCESS_KEY_ID,
    aws_secret_access_key=R2_SECRET_ACCESS_KEY,
    config=Config(signature_version="s3v4", max_pool_connections=R2_MAX_WORKERS + 5),
    region_name="auto",
)

crop_cache  = {}
mandi_cache = {}

# Accumulates every week's rows across this whole run, keyed by
# (crop_id, mandi_id, variety) -> list of week dicts. Written to R2 once,
# at the very end of the run, per key (see flush_to_r2()).
run_accumulator = defaultdict(list)

# Tracks state-days where the API gave us something other than a clean
# "200 + records list" response, so a rate-limit/quota/error condition
# shows up in the logs and in weekly_backfill_failures.json instead of
# silently looking like "0 records" (a real farmer-facing bug we hit:
# the whole month of Jan 2016 looked empty because of this).
api_anomalies = []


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


def fetch_page(params, context=""):
    """
    Fetches one page from the government API.

    IMPORTANT: this now actually validates the HTTP status code and the
    shape of the JSON body before treating it as "no records". Previously
    this function returned r.json() unconditionally — if the API replied
    200 OK with an error/quota-exceeded body instead of a real
    {"records": [...]} payload, that body was silently interpreted
    downstream as "0 records for this state/day", with no error, no
    retry, and no trace in the logs. That's exactly what happened for
    ~27 days straight in one run: every state came back "0 records" and
    it looked like a nationwide market closure, when it was actually a
    swallowed error response.

    Returns a dict with a "records" key on success, or None if every
    retry failed / returned something unusable. Anomalies are also
    appended to the module-level api_anomalies list for visibility.
    """
    last_anomaly = None

    for attempt in range(4):
        try:
            r = session.get(API_BASE_V2, params=params, headers=HEADERS, timeout=90)

            if r.status_code == 429:
                wait = 30 * (attempt + 1)
                msg = f"429 rate-limited{(' [' + context + ']') if context else ''}, retrying in {wait}s..."
                print(f"      {msg}")
                last_anomaly = {"context": context, "status_code": 429, "body": r.text[:500]}
                time.sleep(wait)
                continue

            if r.status_code != 200:
                msg = (f"HTTP {r.status_code}{(' [' + context + ']') if context else ''}: "
                       f"{r.text[:300]}")
                print(f"      {msg}")
                last_anomaly = {"context": context, "status_code": r.status_code, "body": r.text[:500]}
                time.sleep(15 * (attempt + 1))
                continue

            try:
                data = r.json()
            except ValueError:
                msg = f"non-JSON 200 response{(' [' + context + ']') if context else ''}: {r.text[:300]}"
                print(f"      {msg}")
                last_anomaly = {"context": context, "status_code": 200, "body": r.text[:500],
                                 "note": "non-JSON body"}
                time.sleep(15 * (attempt + 1))
                continue

            if not isinstance(data, dict) or "records" not in data:
                # 200 OK but not the shape we expect — commonly how
                # data.gov.in reports quota/key errors, so this is the
                # case that silently masqueraded as "0 records" before.
                msg = (f"200 OK but no 'records' key{(' [' + context + ']') if context else ''}: "
                       f"{json.dumps(data)[:300]}")
                print(f"      {msg}")
                last_anomaly = {"context": context, "status_code": 200, "body": json.dumps(data)[:500],
                                 "note": "missing 'records' key"}
                time.sleep(15 * (attempt + 1))
                continue

            return data

        except requests.exceptions.Timeout:
            wait = 15 * (attempt + 1)
            print(f"      timeout{(' [' + context + ']') if context else ''}, retrying in {wait}s...")
            last_anomaly = {"context": context, "note": "timeout"}
            time.sleep(wait)
        except (requests.exceptions.ConnectionError, requests.exceptions.SSLError):
            wait = 15 * (attempt + 1)
            print(f"      connection error{(' [' + context + ']') if context else ''}, retrying in {wait}s...")
            last_anomaly = {"context": context, "note": "connection error"}
            time.sleep(wait)
        except Exception as e:
            print(f"      error{(' [' + context + ']') if context else ''}: {e}, retrying in 15s...")
            last_anomaly = {"context": context, "note": f"exception: {e}"}
            time.sleep(15)

    # All retries exhausted without a usable response.
    if last_anomaly is not None:
        last_anomaly["exhausted_retries"] = True
        api_anomalies.append(last_anomaly)
    return None


def fetch_state_day(state, date_v2):
    """Fetch all records for one state on one day. Returns (state, records, pages).
    Pure I/O, no shared state touched — safe to run from any thread."""
    records = []
    offset = 0
    pages = 0
    while True:
        params = {
            "api-key": API_KEY, "format": "json",
            "limit": PAGE_SIZE, "offset": offset,
            "filters[State]": state,
            "filters[Arrival_Date]": date_v2,
        }
        context = f"{state} {date_v2} offset={offset}"
        data = fetch_page(params, context=context)
        if not data:
            # fetch_page already logged the anomaly. Stop paging this
            # state/day rather than looping forever on a broken response.
            break
        batch = data.get("records", [])
        records.extend(batch)
        pages += 1
        if len(batch) < PAGE_SIZE:
            break
        offset += PAGE_SIZE
        time.sleep(0.3)
    return state, records, pages


def fetch_all_states_for_day(date_v2):
    """
    Fetches all 33 states for one day IN PARALLEL. This is the actual fix
    for the slow-fetch bottleneck — states are fully independent network
    calls, so there's no reason to wait for one before starting the next.

    Returns a dict {state: records}. No shared mutable state is touched
    here (crop/mandi caches, aggregation) — that all happens afterward,
    sequentially, once every state's raw records are back. This keeps the
    same "workers only do independent I/O" safety principle used for the
    R2 upload side.
    """
    results = {}
    with ThreadPoolExecutor(max_workers=FETCH_MAX_WORKERS) as executor:
        futures = []
        for state in STATES:
            futures.append(executor.submit(fetch_state_day, state, date_v2))
            # Staggering submission (rather than firing all 33 at once)
            # spreads the burst of initial requests out over time, which
            # is gentler on any per-second rate limit even though the
            # worker pool itself is already capped.
            time.sleep(INTER_STATE_DELAY_SECONDS)
        completed = 0
        for future in as_completed(futures):
            state, records, pages = future.result()
            results[state] = records
            completed += 1
            page_note = f" ({pages} pages)" if pages > 1 else ""
            print(f"    [{completed}/{len(STATES)}] {state}: {len(records)} records{page_note}")
    return results


def process_week(week_start):
    """
    Fetches 7 days of data (each day's 33 states fetched IN PARALLEL),
    aggregates in memory, and ADDS the resulting rows into run_accumulator.
    Nothing is written to R2 here — that happens once at the end of the
    whole run, in flush_to_r2().
    """
    year, week, _ = week_start.isocalendar()
    print(f"\nWeek {year}-W{week} (starting {week_start})")

    agg = defaultdict(list)
    minmax = defaultdict(lambda: {"min": None, "max": None})

    for day_offset in range(7):
        day = week_start + timedelta(days=day_offset)
        date_v2 = day.strftime("%d-%m-%Y")
        print(f"  fetching {date_v2} across {len(STATES)} states "
              f"({FETCH_MAX_WORKERS} parallel workers)...")

        state_results = fetch_all_states_for_day(date_v2)
        time.sleep(INTER_DAY_DELAY_SECONDS)

        # Everything below is sequential, single-threaded — safe updates
        # to crop_cache/mandi_cache and the agg/minmax dicts, no race
        # conditions, since parallelism was only in the fetch above.
        for state, records in state_results.items():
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


def upload_one_key(crop_id, mandi_id, variety, new_weeks):
    """
    Handles one crop-mandi-variety file end to end: download existing
    (if any), merge in new weeks, upload. Runs inside a worker thread.
    Returns None on success, or the (key, error) tuple on failure — never
    raises, so one bad file can't take down the whole ThreadPoolExecutor.
    """
    slug = variety_slug(variety)
    r2_key = f"history/{crop_id}/{mandi_id}/{slug}.json"
    try:
        existing_weeks = fetch_existing_r2_file(r2_key)

        # Merge: key by (year, week), new data overwrites old on conflict.
        # Safe to re-run — idempotent regardless of what ran before.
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
        return None
    except Exception as e:
        return (r2_key, str(e))


def flush_to_r2():
    """
    Uploads every crop-mandi-variety touched this run, in parallel, using
    a thread pool. Each key is fully independent (own GET + merge + PUT),
    so there's no shared mutable state that could corrupt a file — workers
    only ever read their own assigned (crop_id, mandi_id, variety, weeks)
    tuple from run_accumulator, which is fully populated and no longer
    being written to by the time this runs.

    Returns the list of (r2_key, error_message) failures, if any. An empty
    list means every file uploaded cleanly.
    """
    total_keys = len(run_accumulator)
    print(f"\nFlushing {total_keys} crop-mandi-variety files to R2 "
          f"using {R2_MAX_WORKERS} parallel workers...")

    flush_start = time.perf_counter()
    failures = []
    completed = 0

    with ThreadPoolExecutor(max_workers=R2_MAX_WORKERS) as executor:
        future_to_key = {
            executor.submit(upload_one_key, crop_id, mandi_id, variety, new_weeks): (crop_id, mandi_id, variety)
            for (crop_id, mandi_id, variety), new_weeks in run_accumulator.items()
        }

        for future in as_completed(future_to_key):
            completed += 1
            result = future.result()  # upload_one_key never raises, always returns None or a tuple
            if result is not None:
                failures.append(result)

            if completed % 500 == 0 or completed == total_keys:
                print(f"  uploaded {completed}/{total_keys} "
                      f"({len(failures)} failed so far)")

    flush_elapsed = time.perf_counter() - flush_start

    if failures:
        print(f"\n{len(failures)} file(s) FAILED to upload:")
        for r2_key, err in failures[:20]:
            print(f"  - {r2_key}: {err}")
        if len(failures) > 20:
            print(f"  ... and {len(failures) - 20} more (see full list above/in logs)")
    else:
        print("Flush complete — all files uploaded successfully.")

    print(f"Flush took {flush_elapsed:.1f}s for {total_keys} files "
          f"({flush_elapsed / max(total_keys, 1):.3f}s/file average)")

    return failures


def get_progress():
    result = supabase_history.table("backfill_progress").select("*").eq("id", 1).execute()
    if result.data:
        return result.data[0]
    return None


# NOTE (one-time manual step, not automated by this script):
# A prior run advanced backfill_progress.last_completed_week_start to
# 2016-01-25 while ~27 straight days of requests were silently returning
# swallowed error responses (see fetch_page's anomaly handling above).
# That means every crop/mandi/variety file for the weeks in that stretch
# is missing real data and will NOT be retried automatically, because the
# resume logic only ever looks forward from last_completed_week_start.
#
# Before your next scheduled run, manually rewind progress on Account 2:
#   UPDATE backfill_progress
#   SET last_completed_week_start = '2015-12-21',  -- last known-good week
#       total_weeks_done = total_weeks_done - 5     -- undo the 5 bad weeks
#   WHERE id = 1;
# Adjust the numbers to match whatever your table actually shows for
# total_weeks_done right now. This makes the next run reprocess
# 2015-W53 through 2016-W4 from the government API, now with the
# validation fix in place so a repeat of the same failure would be
# visible in weekly_backfill_failures.json instead of silent.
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

    # Flush ONCE at the very end of the run, not every few weeks. This is
    # safe now because:
    #  1. Re-fetching from the government API on interruption isn't
    #     instant, but it's much faster than the R2 upload step was
    #     before parallelization — the real cost was always the uploads,
    #     not the fetching.
    #  2. The merge logic is idempotent — re-processing the same weeks a
    #     second time just re-writes the same values, no duplication.
    #  3. Flushing once per run (instead of every 5 weeks) means each file
    #     gets downloaded+re-uploaded once instead of repeatedly, which is
    #     the main lever for cutting total R2 operations.
    # Progress is only advanced if EVERY file uploaded successfully — if
    # anything failed, we leave progress untouched so the next run simply
    # redoes this same batch from the government API, automatically, with
    # no manual bookkeeping needed.
    failures = load_failures()
    weeks_done_this_run = 0
    current_week = last_done + timedelta(weeks=1)

    while weeks_done_this_run < max_weeks_per_run and current_week < today_monday:
        process_week(current_week)
        weeks_done_this_run += 1
        total_done_before += 1
        current_week += timedelta(weeks=1)
        time.sleep(1)

    last_completed_this_run = current_week - timedelta(weeks=1)
    upload_failures = []

    if run_accumulator:
        upload_failures = flush_to_r2()
        if not upload_failures:
            update_progress(last_completed_this_run, total_done_before)
        else:
            print(f"\n{len(upload_failures)} file(s) failed to upload — "
                  f"progress NOT advanced. Next run will automatically "
                  f"redo this same batch from the government API.")
            # Persist the failed keys so they're inspectable later, not
            # just printed once and lost when the log scrolls away.
            run_label = datetime.now().isoformat(timespec="seconds")
            failures[run_label] = [
                {"key": key, "error": err} for key, err in upload_failures
            ]

    # Surface API-level anomalies (rate limits, quota errors, malformed
    # responses) the same way upload failures are surfaced — persisted to
    # the failures file and printed, so a "everything looks empty" run
    # never again passes silently as a clean 0-failure run.
    if api_anomalies:
        print(f"\n{len(api_anomalies)} API request(s) never returned usable data "
              f"after retries (rate limits / quota / malformed responses):")
        for a in api_anomalies[:20]:
            print(f"  - {a.get('context', '')}: {a.get('note', a.get('body', ''))[:200]}")
        if len(api_anomalies) > 20:
            print(f"  ... and {len(api_anomalies) - 20} more")
        run_label = datetime.now().isoformat(timespec="seconds") + "_api_anomalies"
        failures[run_label] = api_anomalies

    save_failures(failures)

    print(f"\n{'='*50}")
    print(f"Run complete: {weeks_done_this_run} weeks processed this run")
    if upload_failures:
        print(f"Total weeks done overall: {total_done_before - weeks_done_this_run} "
              f"(NOT advanced due to upload failures)")
        print(f"Still resuming from: {last_done} (unchanged)")
    else:
        print(f"Total weeks done overall: {total_done_before}")
        print(f"Now caught up to: {last_completed_this_run}")
        if current_week >= today_monday:
            print("FULLY CAUGHT UP — historical backfill complete!")
    if failures:
        print(f"{len(failures)} failure batch(es) logged — check weekly_backfill_failures.json")
    if api_anomalies:
        print(f"WARNING: {len(api_anomalies)} state/day fetches returned no usable data after "
              f"retries — the 'X records' counts above may UNDERCOUNT real data. "
              f"Check weekly_backfill_failures.json before trusting a run full of zeros.")
    print(f"{'='*50}")

    if upload_failures:
        exit(1)  # non-zero exit so GitHub Actions shows this run as failed,
                  # not a misleadingly green checkmark