#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
SCRAPER LEBONCOIN – FULL HISTORIQUE ULTIME → BRONZE PARQUET
------------------------------------------------------------
- Récupère TOUTES les annonces actives (Paris + 30km) via SEARCH.
- Pour chaque annonce, appelle l'API DETAIL et merge TOUT ce qui est renvoyé.
- Ajoute les tags pipeline (dt_partition, index_date, zone, source).
- Écrit un fichier Parquet Bronze compatible avec bronze_to_silver.
- Corrige l'erreur PyArrow sur les colonnes struct (counters/location/owner/attributes...)
  en les castant en string, pour ne rien perdre.
"""

import os
import time
import requests
import pandas as pd
from datetime import datetime

# ==============================
# CONFIG & CHEMINS
# ==============================

BASE_DIR = "/Users/fareshazgui/cronjobs/Leboncoin"
BRONZE_DIR = f"{BASE_DIR}/lake/bronze/ads"
os.makedirs(BRONZE_DIR, exist_ok=True)

CURRENT_ZONE = "paris"
TODAY = datetime.now().strftime("%Y-%m-%d")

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
                    "default_radius": 9256,
                },
            }],
            "shippable": False,
        },
    },
    "limit": 30,
    "limit_alu": 2,
    "listing_source": "recent-search",
    "owner_type": "all",
    "sort_by": "time",
    "sort_order": "desc",
}


# ==============================
# HELPERS
# ==============================

def fetch_detail(list_id, retries=3, sleep_base=0.5):
    """
    Appelle l'API DETAIL pour une annonce.
    Retourne le dict 'ad' complet ou None si échec.
    """
    url = DETAIL_URL.format(list_id=list_id)
    for attempt in range(retries):
        try:
            r = requests.get(url, headers=HEADERS, timeout=10)
            if r.status_code == 200:
                return r.json().get("ad")
            # si 404 ou autre, on ne retry pas trop agressif
            time.sleep(sleep_base * (attempt + 1))
        except requests.RequestException:
            time.sleep(sleep_base * (attempt + 1))
    return None


print("🚀 SCRAPER LEBONCOIN – FULL HISTORIQUE ULTIME (Bronze Parquet)")
all_ads_today = []
pivot = None
page = 0

while True:
    payload = dict(BASE_PAYLOAD)
    if pivot:
        payload["pivot"] = pivot

    try:
        r = requests.post(SEARCH_URL, headers=HEADERS, json=payload, timeout=30)
    except Exception as e:
        print(f"⚠️ Erreur réseau SEARCH : {e}")
        break

    if r.status_code != 200:
        print(f"⚠️ Erreur HTTP SEARCH {r.status_code} – arrêt du FULL.")
        break

    data = r.json()
    ads = data.get("ads") or []

    if not ads:
        print("📭 Plus d'annonces – fin du FULL.")
        break

    print(f"➡️ Page {page}: {len(ads)} annonces")

    for ad in ads:
        list_id = ad.get("list_id")
        if not list_id:
            continue

        # 1) On récupère le DETAIL complet
        detail = fetch_detail(list_id)

        if detail:
            # On merge TOUT le dict 'detail' dans 'ad'
            # (les clés identiques sont remplacées par la version DETAIL,
            #  ce qui est ce qu'on veut en général).
            for k, v in detail.items():
                ad[k] = v

        # 2) Tags pipeline
        ad["dt_partition"] = TODAY
        ad["index_date"] = TODAY
        ad["zone"] = CURRENT_ZONE
        ad["source"] = "leboncoin"

        # 3) S'assurer qu'on a une first_publication_date
        # (si DETAIL ne l'a pas fourni)
        if not ad.get("first_publication_date"):
            ad["first_publication_date"] = TODAY

        all_ads_today.append(ad)

    pivot = data.get("pivot")
    page += 1

    # sleep léger pour ne pas spammer
    time.sleep(1.0)  # tu peux réduire à 0.5 si tu veux, mais là on reste safe


print(f"📦 Total annonces FULL aujourd’hui : {len(all_ads_today)}")

if not all_ads_today:
    print("✨ Aucune annonce récupérée, rien à écrire en Bronze.")
    raise SystemExit(0)

# ==============================
# ÉCRITURE BRONZE → PARQUET
# ==============================

df = pd.DataFrame(all_ads_today)

# 🔧 Fix PyArrow : colonnes struct/list → string pour éviter ArrowNotImplementedError
NESTED_COLS = [
    "counters", "attributes", "attributes_listing",
    "location", "owner", "images", "options", "similar",
]

for col in NESTED_COLS:
    if col in df.columns:
        df[col] = df[col].astype(str)

now_ts = datetime.now().strftime("%Y-%m-%d_%H%M%S")
bronze_path = os.path.join(
    BRONZE_DIR,
    f"bronze_{CURRENT_ZONE}_{now_ts}.parquet"
)

df.to_parquet(bronze_path, index=False)
print(f"💾 Bronze PARQUET enregistré : {bronze_path}")
print("✅ SCRAPER FULL ULTIME TERMINÉ")
