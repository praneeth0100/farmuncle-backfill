"""
check_id_match.py
Verifies that crop_id / mandi_id values written to Account 2's
mandi_weekly_prices actually exist as real rows in Account 1's
crops / mandis tables. This is the only way the app will ever be able
to show a name/emoji/category alongside historical price data, since
the two projects can't be joined at the database level.

Run: python scripts/check_id_match.py
"""

import os
from supabase import create_client

SUPABASE_URL = os.environ["SUPABASE_URL"]
SUPABASE_KEY = os.environ["SUPABASE_SERVICE_KEY"]

HISTORY_SUPABASE_URL = os.environ["HISTORY_SUPABASE_URL"]
HISTORY_SUPABASE_KEY = os.environ["HISTORY_SUPABASE_SERVICE_KEY"]

supabase = create_client(SUPABASE_URL, SUPABASE_KEY)
supabase_history = create_client(HISTORY_SUPABASE_URL, HISTORY_SUPABASE_KEY)


def get_distinct(table_client, table, column, page_size=1000):
    """Paginate through a table and collect distinct values of one column."""
    values = set()
    offset = 0
    while True:
        result = (
            table_client.table(table)
            .select(column)
            .range(offset, offset + page_size - 1)
            .execute()
        )
        rows = result.data or []
        for row in rows:
            values.add(row[column])
        if len(rows) < page_size:
            break
        offset += page_size
    return values


if __name__ == "__main__":
    print("Fetching distinct crop_id / mandi_id from Account 2 (mandi_weekly_prices)...")
    history_crop_ids  = get_distinct(supabase_history, "mandi_weekly_prices", "crop_id")
    history_mandi_ids = get_distinct(supabase_history, "mandi_weekly_prices", "mandi_id")
    print(f"  {len(history_crop_ids)} distinct crop_ids, {len(history_mandi_ids)} distinct mandi_ids in Account 2")

    print("\nFetching all ids from Account 1 (crops, mandis)...")
    account1_crop_ids  = get_distinct(supabase, "crops", "id")
    account1_mandi_ids = get_distinct(supabase, "mandis", "id")
    print(f"  {len(account1_crop_ids)} crops, {len(account1_mandi_ids)} mandis in Account 1")

    missing_crops  = history_crop_ids - account1_crop_ids
    missing_mandis = history_mandi_ids - account1_mandi_ids

    print(f"\n{'='*60}")
    if not missing_crops and not missing_mandis:
        print("✅ MATCH — every crop_id and mandi_id in Account 2 exists in Account 1.")
        print("   The app-level join will work correctly.")
    else:
        print("❌ MISMATCH FOUND")
        if missing_crops:
            print(f"\n{len(missing_crops)} crop_id(s) in Account 2 with NO matching row in Account 1:")
            for c in sorted(missing_crops)[:20]:
                print(f"   - {c}")
            if len(missing_crops) > 20:
                print(f"   ...and {len(missing_crops) - 20} more")
        if missing_mandis:
            print(f"\n{len(missing_mandis)} mandi_id(s) in Account 2 with NO matching row in Account 1:")
            for m in sorted(missing_mandis)[:20]:
                print(f"   - {m}")
            if len(missing_mandis) > 20:
                print(f"   ...and {len(missing_mandis) - 20} more")
    print(f"{'='*60}")
    