"""
discover_crops.py
Fetches all unique Commodity names from R2 across sample dates.
Run: python scripts/discover_crops.py
"""

import os
import time
import requests
from collections import defaultdict

API_KEY  = os.environ["DATA_GOV_API_KEY"]
API_BASE = "https://api.data.gov.in/resource/35985678-0d79-46b4-9ed6-6f13308a1d24"

HEADERS = {
    "User-Agent": "Mozilla/5.0",
    "Accept": "application/json",
}

PAGE_SIZE = 500

# Sample a few high-volume states across a few dates to get broad coverage
SAMPLE_STATES = [
    "Tamil Nadu", "Uttar Pradesh", "Maharashtra", "Keralam",
    "Madhya Pradesh", "Gujarat", "Karnataka", "Rajasthan",
    "West Bengal", "Andhra Pradesh", "Telangana", "Punjab",
]

SAMPLE_DATES = [
    "27-06-2026",
    "20-06-2026",
    "10-06-2026",
]


def fetch_all_for_state_date(state, date):
    commodities = defaultdict(int)
    offset = 0
    while True:
        params = {
            "api-key": API_KEY,
            "format": "json",
            "limit": PAGE_SIZE,
            "offset": offset,
            "filters[State]": state,
            "filters[Arrival_Date]": date,
        }
        try:
            r = requests.get(API_BASE, params=params, headers=HEADERS, timeout=30)
            data = r.json()
            batch = data.get("records", [])
            for rec in batch:
                commodity = rec.get("Commodity", "").strip()
                if commodity:
                    commodities[commodity] += 1
            if len(batch) < PAGE_SIZE:
                break
            offset += PAGE_SIZE
            time.sleep(0.3)
        except Exception as e:
            print(f"    error: {e}")
            break
    return commodities


if __name__ == "__main__":
    all_commodities = defaultdict(int)

    for date in SAMPLE_DATES:
        print(f"\nSampling date: {date}")
        for state in SAMPLE_STATES:
            comms = fetch_all_for_state_date(state, date)
            for c, count in comms.items():
                all_commodities[c] += count
            print(f"  {state}: {len(comms)} unique commodities")
            time.sleep(0.5)

    print(f"\n{'='*50}")
    print(f"TOTAL UNIQUE COMMODITIES FOUND: {len(all_commodities)}")
    print(f"{'='*50}")
    print(f"\nAll commodities (sorted by frequency):")
    for name, count in sorted(all_commodities.items(), key=lambda x: -x[1]):
        print(f"  {name:<40} {count:>6} records")

    print(f"\nTotal unique commodities: {len(all_commodities)}")