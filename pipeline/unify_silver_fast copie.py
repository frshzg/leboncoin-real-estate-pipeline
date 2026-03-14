#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
UNIFY SILVER – VERSION PROD
---------------------------
- Concatène tous les Silver journaliers (dt=XXXX/city=paris/silver.parquet)
- Harmonise le schéma
- Normalise les types (numeric, dates, strings)
- NE SUPPRIME QUE les doublons strictement identiques
- Garde l'historique par jour pour le time-on-market & price evolution
"""

import os
import glob
import re
import pandas as pd
import numpy as np

BASE = "/Users/fareshazgui/cronjobs/Leboncoin"
SILVER_ROOT = f"{BASE}/lake/silver/ads"
OUT_DIR = f"{BASE}/lake/silver_unified"
OUT_PATH = f"{OUT_DIR}/silver_all.parquet"

os.makedirs(OUT_DIR, exist_ok=True)

print("\n=== 🧩 UNIFY SILVER – VERSION PROD ===\n")

pattern = os.path.join(SILVER_ROOT, "dt=*/city=paris/silver.parquet")
silver_files = sorted(glob.glob(pattern))

if not silver_files:
    print("❌ Aucun Silver trouvé.")
    raise SystemExit(1)

print(f"📂 {len(silver_files)} fichiers Silver détectés.")

# Schéma de référence (aligné sur ton Silver / Gold)
REF_COLS = [
    "list_id", "url", "subject", "body",
    "price", "price_cents", "temp_price",
    "rooms_raw", "rooms_count", "surface_raw", "surface_m2", "surface_norm",
    "dpe_raw", "ges_raw", "dpe_class", "ges_class",
    "annual_energy_cost_min", "annual_energy_cost_max",
    "energy_cost_min", "energy_cost_max",
    "lat", "lng", "zipcode", "city_label", "city", "zone",
    "owner_type", "owner_name", "owner_siren",
    "first_publication_date", "index_date", "expiration_date",
    "dt", "dt_partition",
    "source", "status",
    "category_id", "category_name", "brand", "ad_type",
    "has_phone",
]

NUMERIC_COLS = [
    "price", "price_cents", "temp_price",
    "rooms_count", "surface_m2", "surface_norm",
    "annual_energy_cost_min", "annual_energy_cost_max",
    "energy_cost_min", "energy_cost_max",
    "lat", "lng",
    # ⚠️ PAS category_id ici → souvent logique / string côté LBC
]

DATE_COLS = [
    "first_publication_date", "index_date", "expiration_date", "dt",
]

STRING_COLS = [
    "list_id", "url", "subject", "body",
    "rooms_raw",
    "dpe_raw", "ges_raw", "dpe_class", "ges_class",
    "zipcode", "city_label", "city", "zone",
    "owner_type", "owner_name", "owner_siren",
    "dt_partition",
    "source", "status",
    "category_name", "brand", "ad_type",
]

def to_scalar(x):
    """Convertit les listes/dicts en scalaire propre."""
    if isinstance(x, (list, tuple, np.ndarray)):
        return x[0] if len(x) > 0 else None
    if isinstance(x, dict):
        return None
    return x

def extract_surface(raw):
    """Re-fallback si jamais surface_norm / surface_m2 manquaient dans certains Silver anciens."""
    if raw is None:
        return None
    s = str(raw).lower()
    m = re.search(r"(\d+[\.,]?\d*)", s)
    if m:
        try:
            return float(m.group(1).replace(",", "."))
        except ValueError:
            return None
    return None

dfs = []

# =====================================================
# Lecture & normalisation par fichier Silver
# =====================================================

for path in silver_files:
    print(f"📥 Lecture : {path}")
    df = pd.read_parquet(path)

    # Colonnes manquantes → None
    for col in REF_COLS:
        if col not in df.columns:
            df[col] = None

    # Garder seulement les colonnes de référence
    df = df[REF_COLS].copy()

    # Scalarisation (éviter listes/dicts résiduels)
    df = df.applymap(to_scalar)

    # Numériques
    for col in NUMERIC_COLS:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    # Dates
    for col in DATE_COLS:
        if col in df.columns:
            df[col] = pd.to_datetime(df[col], errors="coerce")

    # Strings
    for col in STRING_COLS:
        if col in df.columns:
            df[col] = df[col].astype("string")

    # Re-fallback surface_norm si manquante (vieille data)
    if "surface_norm" in df.columns:
        mask_missing_sn = df["surface_norm"].isna()
        if mask_missing_sn.any():
            if "surface_m2" in df.columns:
                df.loc[mask_missing_sn, "surface_norm"] = df.loc[mask_missing_sn, "surface_m2"]
            if "surface_raw" in df.columns:
                mask_still = df["surface_norm"].isna()
                df.loc[mask_still, "surface_norm"] = df.loc[mask_still, "surface_raw"].apply(extract_surface)

    dfs.append(df)

# =====================================================
# Fusion globale
# =====================================================

print("\n🔄 Fusion de tous les Silver…")
merged = pd.concat(dfs, ignore_index=True)

print(f"✨ Lignes totales après fusion : {len(merged)}")

# Normalisation globale

# list_id → string propre
merged["list_id"] = merged["list_id"].astype("string")

# zipcode → 5 chiffres
merged["zipcode"] = merged["zipcode"].astype(str).str.extract(r"(\d{5})")[0]

# has_phone → bool (souple, mais Gold recast derrière aussi)
if "has_phone" in merged.columns:
    merged["has_phone"] = merged["has_phone"].replace({
        "true": True, "false": False,
        "True": True, "False": False,
        "1": True, "0": False,
        1: True, 0: False,
        "yes": True, "no": False,
        "YES": True, "NO": False,
    })
    merged["has_phone"] = merged["has_phone"].fillna(False).astype(bool)

# On supprime UNIQUEMENT les doublons STRICTS (toutes colonnes identiques)
before_dups = len(merged)
merged = merged.drop_duplicates(keep="last")
after_dups = len(merged)

print(f"✨ Lignes après drop des doublons stricts : {after_dups} (−{before_dups - after_dups})")

# Petits KPIs pour sanity check
total_rows = len(merged)
surface_ok = merged["surface_norm"].notna().sum() if "surface_norm" in merged.columns else 0
price_ok = merged["price"].notna().sum() if "price" in merged.columns else 0
zipcode_ok = merged["zipcode"].notna().sum() if "zipcode" in merged.columns else 0
dt_non_null = merged["dt"].notna().sum() if "dt" in merged.columns else 0

print("\n📊 KPIs UNIFIED")
print(f"   Lignes totales          : {total_rows}")
print(f"   surface_norm non nulle  : {surface_ok} ({surface_ok/total_rows:.2%})" if total_rows else "   surface_norm : N/A")
print(f"   price non nul           : {price_ok} ({price_ok/total_rows:.2%})" if total_rows else "   price : N/A")
print(f"   zipcode non nul         : {zipcode_ok} ({zipcode_ok/total_rows:.2%})" if total_rows else "   zipcode : N/A")
print(f"   dt non nul              : {dt_non_null} ({dt_non_null/total_rows:.2%})" if total_rows else "   dt : N/A")

if "dt" in merged.columns:
    print(f"   dt min                  : {merged['dt'].min()}")
    print(f"   dt max                  : {merged['dt'].max()}")

# =====================================================
# Écriture parquet
# =====================================================

print(f"\n💾 Écriture du Silver unifié : {OUT_PATH}")
merged.to_parquet(OUT_PATH, index=False)

print("✅ silver_all.parquet prêt pour Gold.\n")
