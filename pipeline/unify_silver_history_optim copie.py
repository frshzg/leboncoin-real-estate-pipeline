#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
UNIFY SILVER HISTORY – VERSION PRODUCTION
=========================================

Objectif :
- Uniformiser TOUS les fichiers Silver historiques
- Enrichir chaque annonce (DPE, GES, coords, energy cost…)
- Utiliser un cache JSONL persistant pour éviter les doubles appels API
- Produire des Silver unifiés par dt/city, prêts pour le Gold
"""

import os
import json
import time
import glob
from pathlib import Path
from datetime import datetime, date

import requests
import pandas as pd
import numpy as np


# =========================================================
# 🔧 CONFIG GLOBALE
# =========================================================

BASE_DIR = "/Users/fareshazgui/cronjobs/Leboncoin"

SILVER_BASE = f"{BASE_DIR}/lake/silver/ads"
UNIFIED_BASE = f"{BASE_DIR}/lake/silver_unified/ads"

CACHE_DIR = f"{BASE_DIR}/lake/cache"
CACHE_FILE = f"{CACHE_DIR}/detail_cache.jsonl"

MASTER_SILVER = f"{SILVER_BASE}/dt=2025-11-22/city=paris/silver.parquet"

os.makedirs(UNIFIED_BASE, exist_ok=True)
os.makedirs(CACHE_DIR, exist_ok=True)


# =========================================================
# 🧠 CACHE JSONL
# =========================================================

def load_cache():
    """Charge le cache JSONL existant."""
    cache = {}

    if not os.path.exists(CACHE_FILE):
        print("ℹ️ Aucun cache JSONL existant, on part de zéro.")
        return cache

    print(f"📚 Chargement du cache JSONL : {CACHE_FILE}")
    with open(CACHE_FILE, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
            except:
                continue

            lid = obj.get("list_id")
            if lid:
                cache[str(lid)] = obj

    print(f"✅ Cache chargé en mémoire : {len(cache)} entrées.")
    return cache


def append_to_cache(obj):
    """Sérialisation robuste JSON (Timestamp, datetime, ndarray, NaN…)"""

    safe_obj = {}

    for k, v in obj.items():

        # pandas Timestamp
        if isinstance(v, pd.Timestamp):
            safe_obj[k] = v.isoformat()

        # datetime / date
        elif isinstance(v, (datetime, date)):
            safe_obj[k] = v.isoformat()

        # numpy.ndarray → liste ou scalar
        elif isinstance(v, np.ndarray):
            try:
                l = v.tolist()
                if isinstance(l, list) and len(l) == 1:
                    safe_obj[k] = l[0]
                else:
                    safe_obj[k] = l
            except:
                safe_obj[k] = None

        # NaN / NaT
        elif pd.isna(v):
            safe_obj[k] = None

        else:
            safe_obj[k] = v

    with open(CACHE_FILE, "a", encoding="utf-8") as f:
        f.write(json.dumps(safe_obj, ensure_ascii=False) + "\n")


# =========================================================
# 🌐 API DETAIL LEBONCOIN
# =========================================================

def fetch_details(list_id):
    url = f"https://api.leboncoin.fr/api/v1/ad/{list_id}"
    headers = {
        "Accept": "application/json",
        "User-Agent": "LBC;iOS;18.6.2;iPhone;phone;wifi;101.38.0",
        "api_key": "ba0c2dad52b3ec",
    }
    try:
        r = requests.get(url, headers=headers, timeout=10)
        if r.status_code == 200:
            return r.json().get("ad")
    except:
        return None
    return None


def extract_attribute(attrs, key):
    if not isinstance(attrs, list):
        return None
    for a in attrs:
        if a.get("key") == key:
            return a.get("value_label") or a.get("value")
    return None


# =========================================================
# 📥 SEED LE CACHE AVEC LE MASTER SILVER
# =========================================================

def seed_cache_from_master(cache):
    if not os.path.exists(MASTER_SILVER):
        print("⚠️ Silver maître introuvable.")
        return cache

    print(f"📥 Lecture du Silver maître : {MASTER_SILVER}")
    df = pd.read_parquet(MASTER_SILVER)
    cols = df.columns.tolist()
    print("   → Colonnes :", cols)

    added = 0

    for _, row in df.iterrows():
        lid = row.get("list_id")
        if not lid and "CAST(list_id AS VARCHAR)" in cols:
            lid = row["CAST(list_id AS VARCHAR)"]

        if not lid:
            continue

        lid = str(lid)

        if lid in cache:
            continue

        # conversion safe
        raw = row.to_dict()
        obj = {}

        for k, v in raw.items():
            if isinstance(v, pd.Timestamp):
                obj[k] = v.isoformat()
            elif isinstance(v, (datetime, date)):
                obj[k] = v.isoformat()
            elif isinstance(v, np.ndarray):
                try:
                    l = v.tolist()
                    if isinstance(l, list) and len(l) == 1:
                        obj[k] = l[0]
                    else:
                        obj[k] = l
                except:
                    obj[k] = None
            elif pd.isna(v):
                obj[k] = None
            else:
                obj[k] = v

        obj["list_id"] = lid

        cache[lid] = obj
        append_to_cache(obj)
        added += 1

    print(f"✅ Cache seedé depuis master : {added} nouvelles annonces.")
    return cache


# =========================================================
# 🔄 UNIFICATION D'UN FICHIER SILVER
# =========================================================

TARGET_COLUMNS = [
    "list_id", "url", "subject", "body",
    "first_publication_date", "index_date", "dt_partition",
    "price", "surface_raw", "rooms_raw",
    "dpe_raw", "ges_raw", "annual_energy_cost_min", "annual_energy_cost_max",
    "dpe_class", "ges_class",
    "zipcode", "city_label", "lat", "lng",
    "zone", "source"
]


def unify_single_silver(filepath, cache):

    p = Path(filepath)
    dt_val = None
    city_val = "paris"

    for part in p.parts:
        if part.startswith("dt="):
            dt_val = part.split("=")[1]
        if part.startswith("city="):
            city_val = part.split("=")[1]

    if not dt_val:
        dt_val = datetime.now().strftime("%Y-%m-%d")

    out_dir = os.path.join(UNIFIED_BASE, f"dt={dt_val}", f"city={city_val}")
    os.makedirs(out_dir, exist_ok=True)
    out_path = f"{out_dir}/silver.parquet"

    if os.path.exists(out_path):
        print(f"✔️ Déjà unifié → skip : {out_path}")
        return cache

    print(f"\n📥 Traitement de : {filepath}")
    df = pd.read_parquet(filepath)
    cols = df.columns.tolist()

    unified_rows = []
    start = time.time()

    for i, row in df.iterrows():

        if i % 200 == 0 and i > 0:
            elapsed = (time.time() - start) / 60
            pct = (i / len(df)) * 100
            print(f"   → {i}/{len(df)} ({pct:.1f}%), elapsed {elapsed:.1f} min")

        lid = row.get("list_id")
        if not lid and "CAST(list_id AS VARCHAR)" in cols:
            lid = row["CAST(list_id AS VARCHAR)"]

        if not lid:
            continue

        lid = str(lid)

        # 1️⃣ CACHE
        if lid in cache:
            unified_rows.append(cache[lid])
            continue

        # 2️⃣ API
        detail = fetch_details(lid)
        if detail:
            attrs = detail.get("attributes") or []
            loc = detail.get("location") or {}

            enriched = {
                "list_id": lid,
                "url": detail.get("url") or row.get("url"),
                "subject": detail.get("subject") or row.get("subject"),
                "body": detail.get("body") or row.get("body"),
                "first_publication_date": detail.get("first_publication_date"),
                "index_date": detail.get("index_date") or dt_val,
                "dt_partition": dt_val,
                "price": detail.get("price") or row.get("price"),
                "surface_raw": extract_attribute(attrs, "square") or row.get("surface_raw"),
                "rooms_raw": extract_attribute(attrs, "rooms") or row.get("rooms_raw"),

                "dpe_raw": extract_attribute(attrs, "energy_class") or row.get("dpe_raw"),
                "ges_raw": extract_attribute(attrs, "ges") or row.get("ges_raw"),
                "annual_energy_cost_min": detail.get("annual_energy_cost_min"),
                "annual_energy_cost_max": detail.get("annual_energy_cost_max"),

                "dpe_class": extract_attribute(attrs, "energy_class") or row.get("dpe_class"),
                "ges_class": extract_attribute(attrs, "ges_class") or row.get("ges_class"),

                "zipcode": loc.get("zipcode") or row.get("zipcode"),
                "city_label": loc.get("city_label") or row.get("city_label"),
                "lat": loc.get("lat") or row.get("lat"),
                "lng": loc.get("lng") or row.get("lng"),

                "zone": city_val,
                "source": row.get("source") or "leboncoin",
            }

            cache[lid] = enriched
            append_to_cache(enriched)
            unified_rows.append(enriched)
            continue

        # 3️⃣ FALLBACK BRUT
        fallback = {
            "list_id": lid,
            "url": row.get("url"),
            "subject": row.get("subject"),
            "body": row.get("body"),

            "first_publication_date": row.get("first_publication_date"),
            "index_date": row.get("index_date") or dt_val,
            "dt_partition": dt_val,

            "price": row.get("price"),
            "surface_raw": row.get("surface_raw"),
            "rooms_raw": row.get("rooms_raw"),

            "dpe_raw": row.get("dpe_raw"),
            "ges_raw": row.get("ges_raw"),
            "annual_energy_cost_min": row.get("annual_energy_cost_min"),
            "annual_energy_cost_max": row.get("annual_energy_cost_max"),

            "dpe_class": row.get("dpe_class"),
            "ges_class": row.get("ges_class"),

            "zipcode": row.get("zipcode"),
            "city_label": row.get("city_label"),
            "lat": row.get("lat"),
            "lng": row.get("lng"),

            "zone": city_val,
            "source": row.get("source") or "leboncoin",
        }

        cache[lid] = fallback
        append_to_cache(fallback)
        unified_rows.append(fallback)

    # =====================================================
    # 📦 Création DataFrame + normalisation parquet
    # =====================================================

    out_df = pd.DataFrame(unified_rows)

    # garantir toutes les colonnes
    for col in TARGET_COLUMNS:
        if col not in out_df.columns:
            out_df[col] = None

    out_df = out_df[TARGET_COLUMNS]

    # 🔧 Normalisation types numériques
    for col in ["lat", "lng", "price",
                "annual_energy_cost_min", "annual_energy_cost_max"]:
        out_df[col] = pd.to_numeric(out_df[col], errors="coerce")

    # 🔧 Normalisation dates (fix parquet)
    DATE_COLS = ["first_publication_date", "index_date", "dt_partition"]
    for col in DATE_COLS:
        out_df[col] = out_df[col].apply(
            lambda x: x.isoformat()
            if isinstance(x, (pd.Timestamp, datetime, date))
            else (str(x) if x not in [None, "None", "nan"] else None)
        )

    # 🔧 Strings safe
    STR_COLS = ["subject", "body", "zipcode", "city_label",
                "zone", "source", "dpe_raw", "ges_raw",
                "list_id", "url", "dpe_class", "ges_class"]
    for col in STR_COLS:
        out_df[col] = out_df[col].astype(str).replace("None", None)

    # 📁 Écriture Parquet
    out_df.to_parquet(out_path, index=False)
    print(f"✅ Silver UNIFIÉ écrit : {out_path} ({len(out_df)} lignes)")

    return cache


# =========================================================
# 🚀 MAIN
# =========================================================

def main():

    cache = load_cache()
    cache = seed_cache_from_master(cache)

    files = sorted(glob.glob(f"{SILVER_BASE}/dt=*/city=*/silver.parquet"))

    print(f"🔍 {len(files)} fichiers Silver détectés.")

    for f in files:

        # Skip du master
        if os.path.abspath(f) == os.path.abspath(MASTER_SILVER):
            print(f"ℹ️ Skip master : {f}")
            continue

        cache = unify_single_silver(f, cache)

    print("\n🎉 Unification Silver terminée !")
    print(f"📁 Path : {UNIFIED_BASE}")
    print(f"📦 Cache JSONL size : {len(cache)}")


if __name__ == "__main__":
    main()
