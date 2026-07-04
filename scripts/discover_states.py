"""
discover_states.py
Fetches all unique State names directly from the R2 API.
Run: python discover_states.py
"""

import os
import requests
import json
from collections import defaultdict

API_KEY  = os.environ.get("DATA_GOV_API_KEY", "579b464db66ec23bdd000001a355f67ff76648f0778b1d31107d4a6c")
API_BASE = "https://api.data.gov.in/resource/35985678-0d79-46b4-9ed6-6f13308a1d24"

HEADERS = {
    "User-Agent": "Mozilla/5.0",
    "Accept": "application/json",
}

# Use a recent date with good coverage
CHECK_DATE = "27-06-2026"  # DD-MM-YYYY
PAGE_SIZE  = 500

STATES_IN_CODE = [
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


def fetch_all_no_state_filter():
    """Fetch as many rows as possible without a state filter to discover all state names."""
    print(f"Fetching rows from R2 for {CHECK_DATE} (no state filter)...")
    state_counts = defaultdict(int)
    offset = 0
    pages = 0

    while True:
        params = {
            "api-key": API_KEY,
            "format": "json",
            "limit": PAGE_SIZE,
            "offset": offset,
            "filters[Arrival_Date]": CHECK_DATE,
        }
        try:
            r = requests.get(API_BASE, params=params, headers=HEADERS, timeout=60)
            data = r.json()
        except Exception as e:
            print(f"  Error at offset {offset}: {e}")
            break

        if pages == 0:
            print(f"  API total (no state filter): {data.get('total', 'unknown')}")

        batch = data.get("records", [])
        if not batch:
            break

        for rec in batch:
            state = rec.get("State", "UNKNOWN").strip()
            state_counts[state] += 1

        pages += 1
        offset += PAGE_SIZE
        print(f"  page {pages}: offset {offset}, unique states so far: {len(state_counts)}")

        if len(batch) < PAGE_SIZE:
            break

        # API caps at 10k — we'll hit it and stop
        if offset >= 10000:
            print(f"  Hit 10k API cap — switching to targeted approach below")
            break

    return dict(state_counts)


def probe_states(candidates):
    """For each candidate name, check total rows. Returns {name: total}."""
    results = {}
    for name in candidates:
        params = {
            "api-key": API_KEY,
            "format": "json",
            "limit": 1,
            "offset": 0,
            "filters[State]": name,
            "filters[Arrival_Date]": CHECK_DATE,
        }
        try:
            r = requests.get(API_BASE, params=params, headers=HEADERS, timeout=30)
            data = r.json()
            total = data.get("total", 0)
            results[name] = total
            status = f"{total:>6} rows" if total else "       0"
            print(f"  {name:<30} → {status}")
        except Exception as e:
            print(f"  {name:<30} → ERROR: {e}")
            results[name] = -1
    return results


if __name__ == "__main__":
    print("=" * 60)
    print("STEP 1: Discover state names from raw API (no filter)")
    print("=" * 60)
    found_states = fetch_all_no_state_filter()

    print("\n" + "=" * 60)
    print("STEP 2: All unique states found in API response")
    print("=" * 60)
    for state, count in sorted(found_states.items(), key=lambda x: -x[1]):
        in_code = "✅" if state in STATES_IN_CODE else "❌ NOT IN CODE"
        print(f"  {state:<35} {count:>5} rows  {in_code}")

    print("\n" + "=" * 60)
    print("STEP 3: Probe your current STATES list against API")
    print("=" * 60)
    probe_results = probe_states(STATES_IN_CODE)

    print("\n" + "=" * 60)
    print("STEP 4: Probe common alternate names for 0-row states")
    print("=" * 60)
    zero_states = [s for s, t in probe_results.items() if t == 0]
    print(f"  States returning 0 rows: {zero_states}\n")

    alternates = [
        "NCT of Delhi", "Delhi NCT", "New Delhi",
        "Pondicherry", "Puducherry (UT)",
        "Chattisgarh", "Chhatisgarh",
        "Jharkand",
        "Jammu & Kashmir", "J&K",
        "Ladakh",
    ]
    alt_results = probe_states(alternates)

    print("\n" + "=" * 60)
    print("FINAL SUMMARY — Correct STATES list for your code")
    print("=" * 60)

    # Merge: for each 0-row state, find its working alternate
    fix_map = {}
    for orig in zero_states:
        for alt, total in alt_results.items():
            if total and total > 0:
                # rough match
                orig_lower = orig.lower().replace(" ", "")
                alt_lower  = alt.lower().replace(" ", "").replace("nctof", "").replace("(ut)", "")
                if orig_lower in alt_lower or alt_lower in orig_lower:
                    fix_map[orig] = (alt, total)

    corrected = []
    for s in STATES_IN_CODE:
        if s in fix_map:
            correct_name, total = fix_map[s]
            corrected.append(correct_name)
            print(f"  ❌ '{s}'  →  ✅ '{correct_name}' ({total} rows)")
        elif probe_results.get(s, 0) > 0:
            corrected.append(s)
        else:
            corrected.append(s)
            print(f"  ⚠️  '{s}' still returns 0 — may have no data on this date")

    # Also add any working alternates not in original list
    for alt, total in alt_results.items():
        if total > 0 and alt not in corrected:
            corrected.append(alt)
            print(f"  ➕ NEW: '{alt}' ({total} rows) — add to STATES list")

    print("\nCorrected STATES list to paste into sync_prices_v2.py:")
    print("STATES = [")
    for s in corrected:
        print(f'    "{s}",')
    print("]")