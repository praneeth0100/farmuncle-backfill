import os
import time
import requests
from supabase import create_client

SUPABASE_URL = os.environ["SUPABASE_URL"]
SUPABASE_KEY = os.environ["SUPABASE_SERVICE_KEY"]

supabase = create_client(SUPABASE_URL, SUPABASE_KEY)

HEADERS = {
    "User-Agent": "FarmUncle App geocoding mandis contact@farmuncle.in"
}

def geocode(market, district, state):
    queries = [
        f"{market}, {district}, {state}, India",
        f"{district}, {state}, India",
        f"{state}, India"
    ]
    for query in queries:
        try:
            r = requests.get(
                "https://nominatim.openstreetmap.org/search",
                params={"q": query, "format": "json", "limit": 1},
                headers=HEADERS,
                timeout=10
            )
            results = r.json()
            if results:
                return float(results[0]["lat"]), float(results[0]["lon"])
        except Exception as e:
            print(f"  error: {e}")
        time.sleep(1)
    return None, None

def run():
    print("Loading mandis with no coordinates...")
    mandis = supabase.table("mandis").select("id, name, district, state_name") \
        .is_("lat", "null").execute()
    
    total = len(mandis.data)
    print(f"Found {total} mandis to geocode")

    for i, mandi in enumerate(mandis.data):
        print(f"  [{i+1}/{total}] {mandi['name']}, {mandi['district']}, {mandi['state_name']}")
        lat, lng = geocode(mandi["name"], mandi["district"] or "", mandi["state_name"] or "")
        
        if lat and lng:
            supabase.table("mandis").update({"lat": lat, "lng": lng}).eq("id", mandi["id"]).execute()
            print(f"    → {lat}, {lng}")
        else:
            print(f"    → not found")
        
        time.sleep(1)  # Nominatim rate limit: 1 request per second

    print("\nDone!")

if __name__ == "__main__":
    run()