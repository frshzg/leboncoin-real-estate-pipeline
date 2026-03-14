#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
SCRAPER INCRÉMENTAL LEBONCOIN – Paris
-------------------------------------
- Charge tous les IDs connus depuis Silver Unified + Silvers journaliers.
- Scrap uniquement les VRAIES nouvelles annonces via SEARCH + pivot.
- Enrichit chaque nouvelle annonce via DETAIL API.
- Écrit un fichier PARQUET en Bronze (même format que le FULL).
"""

import os
import time
import glob
import requests
import duckdb
import pandas as pd
from datetime import datetime

# ==============================
# CHEMINS
# ==============================

BASE = "/Users/fareshazgui/cronjobs/Leboncoin"
BRONZE_DIR = f"{BASE}/lake/bronze/ads"
SILVER_BASE = f"{BASE}/lake/silver/ads"
SILVER_UNIFIED = f"{BASE}/lake/silver_unified/silver_all.parquet"

os.makedirs(BRONZE_DIR, exist_ok=True)

ZONE = "paris"
TODAY = datetime.now().strftime("%Y-%m-%d")

# ==============================
# API LEBONCOIN
# ==============================

SEARCH_URL = "https://api.leboncoin.fr/finder/search"
DETAIL_URL = "https://api.leboncoin.fr/api/v1/ad/{list_id}"

HEADERS = {
    "Accept": "application/json",
    "Content-Type": "application/json",
    "User-Agent": "LBC;iOS;18.6.2;iPhone;phone;wifi;101.38.0",
    "api_key": "ba0c2dad52b3ec",
    "Accept-Encoding": "gzip, deflate, br",
}

BASE_PAYLOAD = {
    "filters": {
        "category": {"id": "9"},
        "enums": {"ad_type": ["offer"], "real_estate_type": ["1", "2"]},
        "location": {
            "locations": [{
                "city": "Paris",
                "label": "Paris (toute la ville)",
                "department_id": "75",
                "region_id": "12",
                "locationType": "city",
                "area": {
                    "lat": 48.8566,
                    "lng": 2.3522,
                    "radius": 30000,
                    "default_radius": 9256
                }
            }],
            "shippable": False
        }
    },
    "limit": 30,
    "limit_alu": 2,
    "listing_source": "recent-search",
    "owner_type": "all",
    "sort_by": "time",      # tu peux remettre "relevance" si tu veux coller à 100% l'ancien
    "sort_order": "desc",
}

# ==============================
# HELPERS
# ==============================

def extract_attribute_value(attrs, key):
    if not isinstance(attrs, list):
        return None
    for attr in attrs:
        if attr.get("key") == key:
            return attr.get("value_label") or attr.get("value")
    return None

def fetch_details(list_id):
    try:
        r = requests.get(DETAIL_URL.format(list_id=list_id), headers=HEADERS, timeout=10)
        if r.status_code == 200:
            return r.json().get("ad")
        return None
    except requests.RequestException:
        return None

# ==============================
# CHARGER LES IDs DEJA CONNUS
# ==============================

con = duckdb.connect()
known_ids = set()

# 1) Silver unified (principal)
if os.path.exists(SILVER_UNIFIED):
    print(f"📀 Lecture Silver Unified : {SILVER_UNIFIED}")
    ids_df = con.execute(
        f"SELECT DISTINCT list_id FROM read_parquet('{SILVER_UNIFIED}')"
    ).fetchdf()
    known_ids.update(ids_df["list_id"].astype(str).tolist())
    print(f"➡️ IDs connus depuis Silver Unified : {len(ids_df)}")
else:
    print("⚠️ Silver Unified introuvable, fallback sur Silvers journaliers.")

# 2) Tous les silvers journaliers
silver_files = glob.glob(f"{SILVER_BASE}/dt=*/city=paris/silver.parquet")
if silver_files:
    print(f"📚 Lecture Silvers journaliers ({len(silver_files)} fichiers)…")
    ids_df_silver = con.execute(
        "SELECT DISTINCT list_id FROM read_parquet($files)",
        {"files": silver_files},
    ).fetchdf()
    before = len(known_ids)
    known_ids.update(ids_df_silver["list_id"].astype(str).tolist())
    print(f"➡️ IDs connus depuis Silvers : {len(ids_df_silver)} (total unique = {len(known_ids)})")
else:
    print("ℹ️ Aucun Silver journalier trouvé (jour 0 ?)")

con.close()

print(f"✅ Total IDs connus : {len(known_ids)}")

# ==============================
# SCRAP INCRÉMENTAL (SEARCH)
# ==============================

new_ads = []
pivot = None
page = 0
MAX_PAGES = 200

print("🔎 Début du scrap incrémental…")

while page < MAX_PAGES:
    payload = dict(BASE_PAYLOAD)
    if pivot:
        payload["pivot"] = pivot

    try:
        r = requests.post(SEARCH_URL, headers=HEADERS, json=payload, timeout=30)
    except Exception as e:
        print(f"⚠️ Erreur réseau : {e}")
        time.sleep(2)
        continue

    if r.status_code != 200:
        print(f"⚠️ Erreur HTTP {r.status_code} → retry léger")
        time.sleep(2)
        continue

    data = r.json()
    ads = data.get("ads") or []
    print(f"➡️ Page {page} : {len(ads)} annonces")

    if not ads:
        break

    stop = False
    for ad in ads:
        lid = ad.get("list_id")
        if not lid:
            continue

        lid_str = str(lid)
        if lid_str in known_ids:
            print("⛔ ID déjà connu → stop incrémental (on atteint l'historique)")
            stop = True
            break

        new_ads.append(ad)
        known_ids.add(lid_str)

    if stop:
        break

    pivot = data.get("pivot")
    if not pivot:
        print("📭 Pivot manquant → fin incrémental.")
        break

    page += 1
    time.sleep(0.4)

print(f"✨ Nouvelles annonces trouvées : {len(new_ads)}")

if not new_ads:
    print("✨ Rien de nouveau, pas de Bronze incrémental.")
    raise SystemExit(0)

# ==============================
# ENRICHISSEMENT VIA DETAIL
# ==============================

final_ads = []

for ad in new_ads:
    list_id = ad.get("list_id")
    detail = fetch_details(list_id)

    if detail:
        det_attrs = detail.get("attributes", []) or []
        loc = detail.get("location", {}) or {}
        owner = detail.get("owner", {}) or {}

        ad["body"] = detail.get("body")
        ad["dpe_raw"] = extract_attribute_value(det_attrs, "energy_class")
        ad["ges_raw"] = extract_attribute_value(det_attrs, "ges")
        ad["rooms_count"] = extract_attribute_value(det_attrs, "rooms")
        ad["surface_m2"] = extract_attribute_value(det_attrs, "square")

        ad["annual_energy_cost_min"] = detail.get("annual_energy_cost_min")
        ad["annual_energy_cost_max"] = detail.get("annual_energy_cost_max")
        ad["energy_cost_min"] = detail.get("energy_cost_min")
        ad["energy_cost_max"] = detail.get("energy_cost_max")

        ad["lat"] = loc.get("lat")
        ad["lng"] = loc.get("lng")
        ad["zipcode"] = loc.get("zipcode")
        ad["city_label"] = loc.get("city_label")
        ad["city"] = loc.get("city_label")

        ad["owner_type"] = owner.get("type")
        ad["owner_name"] = owner.get("name")
        ad["owner_siren"] = owner.get("siren")

    # Tags pipeline
    ad["dt_partition"] = TODAY
    ad["index_date"] = TODAY
    ad["zone"] = ZONE
    ad["source"] = "leboncoin"

    if not ad.get("first_publication_date"):
        ad["first_publication_date"] = TODAY

    final_ads.append(ad)
    time.sleep(0.2)

# ==============================
# ÉCRITURE BRONZE → PARQUET
# ==============================

df = pd.DataFrame(final_ads)

# on garde les colonnes nested, traitement en Silver
ts = datetime.now().strftime("%Y-%m-%d_%H%M%S")
bronze_path = os.path.join(
    BRONZE_DIR,
    f"bronze_{ZONE}_incremental_{ts}.parquet"
)

df.to_parquet(bronze_path, index=False)
print(f"💾 Bronze incrémental PARQUET : {bronze_path}")
print("✅ SCRAPER INCRÉMENTAL TERMINÉ")
