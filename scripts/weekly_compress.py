"""
weekly_compress.py

Old version called a Postgres RPC that read + wrote + deleted all inside
Account 1. That no longer works now that mandi_weekly_prices lives on a
separate Supabase project (Account 2) — a Postgres function in one project
cannot write into a different project's database.

This version does the same job by bridging both accounts in Python:
  1. Read mandi_daily_prices rows older than CUTOFF_WEEKS from Account 1
  2. Aggregate them per crop+mandi+variety+ISO-week (same logic as the
     historical backfill script)
  3. Upsert the aggregated rows into mandi_weekly_prices on Account 2
  4. ONLY IF step 3 succeeds — delete the source rows from Account 1

Step 4 is intentionally gated on step 3 succeeding, so a failed write to
Account 2 can never result in data being deleted from Account 1 with
nowhere safe having received it first.

NOTE: column names below (crop_id, mandi_id, date, variety, modal_price,
min_price, max_price) assume mandi_daily_prices' existing shape — double
check these against your actual table if this errors on first run.

Run: python scripts/weekly_compress.py
"""

import os
from collections import defaultdict
from datetime import datetime, timedelta
from supabase import create_client

# Account 1 — source of daily prices, and where old rows get deleted from.
SUPABASE_URL = os.environ["SUPABASE_URL"]
SUPABASE_KEY = os.environ["SUPABASE_SERVICE_KEY"]

# Account 2 — destination for compressed weekly rows.
HISTORY_SUPABASE_URL = os.environ["HISTORY_SUPABASE_URL"]
HISTORY_SUPABASE_KEY = os.environ["HISTORY_SUPABASE_SERVICE_KEY"]

CUTOFF_WEEKS = 4
PAGE_SIZE = 1000

supabase = create_client(SUPABASE_URL, SUPABASE_KEY)
supabase_history = create_client(HISTORY_SUPABASE_URL, HISTORY_SUPABASE_KEY)


def fetch_old_daily_rows(cutoff_date_iso):
    """Paginate through all mandi_daily_prices rows older than cutoff."""
    rows = []
    offset = 0
    while True:
        result = (
            supabase.table("mandi_daily_prices")
            .select("id, crop_id, mandi_id, date, variety, modal_price, min_price, max_price")
            .lt("date", cutoff_date_iso)
            .range(offset, offset + PAGE_SIZE - 1)
            .execute()
        )
        batch = result.data or []
        rows.extend(batch)
        if len(batch) < PAGE_SIZE:
            break
        offset += PAGE_SIZE
    return rows


def aggregate_by_week(rows):
    """Group daily rows into crop+mandi+variety+ISO-week buckets."""
    agg = defaultdict(list)     # key -> list of (modal_price, date)
    minmax = defaultdict(lambda: {"min": None, "max": None})

    for row in rows:
        row_date = datetime.strptime(row["date"], "%Y-%m-%d").date()
        year, week, _ = row_date.isocalendar()
        variety = row.get("variety") or "Other"
        key = (row["crop_id"], row["mandi_id"], variety, year, week)

        agg[key].append((row["modal_price"], row_date))

        mm = minmax[key]
        min_p, max_p = row.get("min_price"), row.get("max_price")
        if min_p is not None and (mm["min"] is None or min_p < mm["min"]):
            mm["min"] = min_p
        if max_p is not None and (mm["max"] is None or max_p > mm["max"]):
            mm["max"] = max_p

    weekly_rows = []
    for (crop_id, mandi_id, variety, year, week), price_dates in agg.items():
        prices = [p for p, d in price_dates]
        avg_price = round(sum(prices) / len(prices))
        peak_price, peak_date = max(price_dates, key=lambda x: x[0])
        low_price, low_date = min(price_dates, key=lambda x: x[0])
        mm = minmax[(crop_id, mandi_id, variety, year, week)]

        weekly_rows.append({
            "crop_id": crop_id,
            "mandi_id": mandi_id,
            "year": year,
            "week": week,
            "variety": variety,
            "avg_price": avg_price,
            "min_price": mm["min"] if mm["min"] is not None else low_price,
            "max_price": mm["max"] if mm["max"] is not None else peak_price,
            "peak_price": peak_price,
            "peak_date": peak_date.isoformat(),
            "low_price": low_price,
            "low_date": low_date.isoformat(),
        })

    return weekly_rows


if __name__ == "__main__":
    cutoff_date = datetime.today().date() - timedelta(weeks=CUTOFF_WEEKS)
    cutoff_iso = cutoff_date.isoformat()
    print(f"Compressing mandi_daily_prices rows older than {cutoff_iso} ({CUTOFF_WEEKS} weeks)...")

    old_rows = fetch_old_daily_rows(cutoff_iso)
    print(f"  found {len(old_rows)} daily rows to compress")

    if not old_rows:
        print("Nothing to compress. Done.")
        exit(0)

    weekly_rows = aggregate_by_week(old_rows)
    print(f"  aggregated into {len(weekly_rows)} crop+mandi+variety+week rows")

    # Step 1: write to Account 2 first.
    write_succeeded = True
    try:
        CHUNK = 500
        for i in range(0, len(weekly_rows), CHUNK):
            chunk = weekly_rows[i:i + CHUNK]
            supabase_history.table("mandi_weekly_prices").upsert(
                chunk, on_conflict="crop_id,mandi_id,year,week,variety"
            ).execute()
        print(f"  wrote {len(weekly_rows)} weekly rows to Account 2 ✅")
    except Exception as e:
        write_succeeded = False
        print(f"  FAILED writing to Account 2: {e}")

    # Step 2: only delete from Account 1 if the write above succeeded.
    if write_succeeded:
        old_ids = [row["id"] for row in old_rows]
        DELETE_CHUNK = 500
        try:
            for i in range(0, len(old_ids), DELETE_CHUNK):
                id_chunk = old_ids[i:i + DELETE_CHUNK]
                supabase.table("mandi_daily_prices").delete().in_("id", id_chunk).execute()
            print(f"  deleted {len(old_ids)} compressed rows from Account 1 ✅")
            print("Weekly compression complete ✅")
        except Exception as e:
            print(f"  FAILED deleting from Account 1: {e}")
            print("  Data is safely in Account 2 but old rows are still in Account 1 — safe to re-run.")
    else:
        print("  Skipped deleting from Account 1 since the write to Account 2 failed.")
        print("  Nothing was lost — safe to re-run this script once the write issue is fixed.")
