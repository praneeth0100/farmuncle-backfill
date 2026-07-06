"""
verify_r2_backfill.py
────────────────────────────────────────────────────────────────────────────
Run this AFTER the backfill has been running a while (or once it reports
"FULLY CAUGHT UP") to sanity-check that R2 actually has complete, correct
data — not just "the script exited without an error."

Checks performed:

  1. PROGRESS SANITY — compares backfill_progress's total_weeks_done
     against the number of weeks that should exist between 2015-01-05 and
     today. A big mismatch means something's off in bookkeeping.

  2. GAP CHECK (sampled) — downloads a random sample of R2 files and
     checks each one's `weeks` array for missing weeks in the middle of
     its range (a file that jumps from 2016-W10 to 2016-W14 has a gap).
     Reports any gaps found — some gaps are EXPECTED (a mandi genuinely
     not trading a crop some weeks isn't a bug), but large or suspicious
     gaps are worth a manual look.

  3. CROSS-CHECK AGAINST OLD DATA (sampled) — for crop-mandi-variety
     combos that exist in the OLD Account 2 table (your original ~3 years
     of data), compares a handful of overlapping weeks' avg/min/max
     against what's now in the equivalent R2 file. If the new pipeline
     computed things correctly, these should match exactly for weeks
     both sources cover.

This script only reads — it never writes to R2, Account 1, or Account 2.
Safe to run any time, as often as you like.

Run: python scripts/verify_r2_backfill.py
"""

import os
import json
import random
from datetime import date, timedelta
from collections import defaultdict

from supabase import create_client
import boto3
from botocore.config import Config

HISTORY_SUPABASE_URL = os.environ["HISTORY_SUPABASE_URL"]
HISTORY_SUPABASE_KEY = os.environ["HISTORY_SUPABASE_SERVICE_KEY"]

R2_ACCOUNT_ID        = os.environ["R2_ACCOUNT_ID"]
R2_ACCESS_KEY_ID     = os.environ["R2_ACCESS_KEY_ID"]
R2_SECRET_ACCESS_KEY = os.environ["R2_SECRET_ACCESS_KEY"]
R2_BUCKET_NAME       = os.environ["R2_BUCKET_NAME"]

BACKFILL_START = date(2015, 1, 5)  # matches reset_progress.sql
SAMPLE_SIZE_GAPS = 100
SAMPLE_SIZE_CROSSCHECK = 30

supabase_history = create_client(HISTORY_SUPABASE_URL, HISTORY_SUPABASE_KEY)

r2 = boto3.client(
    "s3",
    endpoint_url=f"https://{R2_ACCOUNT_ID}.r2.cloudflarestorage.com",
    aws_access_key_id=R2_ACCESS_KEY_ID,
    aws_secret_access_key=R2_SECRET_ACCESS_KEY,
    config=Config(signature_version="s3v4"),
    region_name="auto",
)


def list_all_r2_keys(prefix="history/"):
    """Paginate through every object key in the bucket under this prefix."""
    keys = []
    continuation_token = None
    while True:
        kwargs = {"Bucket": R2_BUCKET_NAME, "Prefix": prefix}
        if continuation_token:
            kwargs["ContinuationToken"] = continuation_token
        resp = r2.list_objects_v2(**kwargs)
        for obj in resp.get("Contents", []):
            keys.append(obj["Key"])
        if resp.get("IsTruncated"):
            continuation_token = resp.get("NextContinuationToken")
        else:
            break
    return keys


def fetch_r2_file(key):
    obj = r2.get_object(Bucket=R2_BUCKET_NAME, Key=key)
    return json.loads(obj["Body"].read())


def check_progress_sanity():
    print("=" * 60)
    print("CHECK 1: Progress sanity")
    print("=" * 60)

    result = supabase_history.table("backfill_progress").select("*").eq("id", 1).execute()
    if not result.data:
        print("  Could not find backfill_progress row — skipping this check.")
        return

    row = result.data[0]
    last_done_str = row["last_completed_week_start"]
    total_weeks_done = row["total_weeks_done"]

    expected_weeks = (date.today() - BACKFILL_START).days // 7

    print(f"  backfill_progress says: {total_weeks_done} weeks done, "
          f"last completed week: {last_done_str}")
    print(f"  Expected weeks from {BACKFILL_START} to today: ~{expected_weeks}")

    diff = expected_weeks - total_weeks_done
    if diff <= 1:
        print("  ✅ Looks fully (or nearly) caught up.")
    else:
        print(f"  ⏳ Still {diff} weeks behind — backfill isn't finished yet, "
              f"this is expected if it's still running.")
    print()


def check_gaps(all_keys):
    print("=" * 60)
    print(f"CHECK 2: Gap check (sampling {min(SAMPLE_SIZE_GAPS, len(all_keys))} files)")
    print("=" * 60)

    sample = random.sample(all_keys, min(SAMPLE_SIZE_GAPS, len(all_keys)))
    files_with_gaps = []

    for key in sample:
        try:
            payload = fetch_r2_file(key)
        except Exception as e:
            print(f"  Could not read {key}: {e}")
            continue

        weeks = payload.get("weeks", [])
        if len(weeks) < 2:
            continue

        week_tuples = sorted((w["year"], w["week"]) for w in weeks)
        gaps = []
        for i in range(1, len(week_tuples)):
            prev_year, prev_week = week_tuples[i - 1]
            curr_year, curr_week = week_tuples[i]
            # Expected next week (handles year rollover approximately —
            # good enough for a sanity check, not exact ISO week math)
            expected_next = (prev_year, prev_week + 1)
            if prev_week >= 52:
                expected_next = (prev_year + 1, 1)
            if (curr_year, curr_week) != expected_next:
                gaps.append((f"{prev_year}-W{prev_week}", f"{curr_year}-W{curr_week}"))

        if gaps:
            files_with_gaps.append((key, gaps))

    print(f"  Checked {len(sample)} files, {len(files_with_gaps)} had gaps.")
    if files_with_gaps:
        print("  NOTE: some gaps are expected (a mandi not trading a crop that week).")
        print("  Showing first 10 for a manual look:")
        for key, gaps in files_with_gaps[:10]:
            print(f"    {key}: {len(gaps)} gap(s), e.g. {gaps[0]}")
    print()


def check_crosscheck_against_old_data():
    print("=" * 60)
    print("CHECK 3: Cross-check against old Account 2 data")
    print("=" * 60)

    old_rows = (
        supabase_history.table("mandi_weekly_prices")
        .select("crop_id, mandi_id, variety, year, week, avg_price, min_price, max_price")
        .limit(5000)
        .execute()
    )
    old_data = old_rows.data or []
    if not old_data:
        print("  No rows found in old mandi_weekly_prices table — skipping.")
        print("  (This is fine if you've already deleted the old table's data.)")
        return

    # Group old data by key for easy lookup
    old_by_key = defaultdict(dict)
    for row in old_data:
        key = (row["crop_id"], row["mandi_id"], row.get("variety") or "")
        old_by_key[key][(row["year"], row["week"])] = row

    sample_keys = random.sample(list(old_by_key.keys()), min(SAMPLE_SIZE_CROSSCHECK, len(old_by_key)))

    matches, mismatches, missing = 0, 0, 0

    for (crop_id, mandi_id, variety) in sample_keys:
        from re import sub
        slug = sub(r'[^a-z0-9]+', '_', (variety or "default").lower().strip()).strip('_') or "default"
        r2_key = f"history/{crop_id}/{mandi_id}/{slug}.json"

        try:
            payload = fetch_r2_file(r2_key)
        except Exception:
            missing += 1
            print(f"  MISSING from R2 entirely: {r2_key}")
            continue

        r2_weeks_by_yw = {(w["year"], w["week"]): w for w in payload.get("weeks", [])}
        old_weeks = old_by_key[(crop_id, mandi_id, variety)]

        # Check a couple of overlapping weeks
        for (year, week), old_row in list(old_weeks.items())[:3]:
            r2_week = r2_weeks_by_yw.get((year, week))
            if not r2_week:
                print(f"  Week {year}-W{week} missing in R2 for {r2_key} "
                      f"(present in old data)")
                mismatches += 1
                continue
            if (r2_week["avg"] == old_row["avg_price"] and
                    r2_week["min"] == old_row["min_price"] and
                    r2_week["max"] == old_row["max_price"]):
                matches += 1
            else:
                mismatches += 1
                print(f"  MISMATCH {r2_key} {year}-W{week}: "
                      f"old(avg={old_row['avg_price']}, min={old_row['min_price']}, max={old_row['max_price']}) "
                      f"vs r2(avg={r2_week['avg']}, min={r2_week['min']}, max={r2_week['max']})")

    print(f"\n  Checked ~{len(sample_keys)} keys: {matches} weeks matched, "
          f"{mismatches} mismatched, {missing} files missing entirely.")
    if mismatches == 0 and missing == 0:
        print("  ✅ New R2 data agrees with old data for everything checked.")
    print()


if __name__ == "__main__":
    print("Listing all R2 files under history/ ...")
    all_keys = list_all_r2_keys()
    print(f"Found {len(all_keys)} total files in R2.\n")

    check_progress_sanity()
    check_gaps(all_keys)
    check_crosscheck_against_old_data()

    print("=" * 60)
    print("Verification complete. Review any ⏳/MISMATCH/MISSING lines above.")
    print("=" * 60)