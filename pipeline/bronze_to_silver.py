#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os
import re
import pandas as pd
import numpy as np

BASE = "/Users/fareshazgui/cronjobs/Leboncoin"
BRONZE = f"{BASE}/lake/bronze/ads"
SILVER_BASE = f"{BASE}/lake/silver/ads"

os.makedirs(SILVER_BASE, exist_ok=True)

# =====================================================
# Helpers
# =====================================================

def extract_surface(raw):
    """Extrait un nombre (12, 12.5, 12,5) d'une chaîne."""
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

def to_scalar(x):
    """Convertit list/tuple/ndarray -> premier élément, dict -> None, sinon identique."""
    if isinstance(x, (list, tuple, np.ndarray)):
        return x[0] if len(x) > 0 else None
    if isinstance(x, dict):
        return None
    return x

# =====================================================
# 1) Charger le dernier Bronze
# =====================================================

bronze_files = sorted(
    [f for f in os.listdir(BRONZE) if f.startswith("bronze_") and f.endswith(".parquet")],
    reverse=True,
)

if not bronze_files:
    print("❌ Aucun fichier Bronze trouvé.")
    raise SystemExit(1)

bronze_file = os.path.join(BRONZE, bronze_files[0])
print("📥 Lecture Bronze :", bronze_file)

df = pd.read_parquet(bronze_file)
print(f"➡️ {len(df)} lignes Bronze → Silver")

# On normalise les scalaires pour éviter les listes/dicts chelous
df = df.applymap(to_scalar)

# =====================================================
# 2) Schéma Silver cible (aligné Unified + Gold)
# =====================================================

silver_columns = [
    # Identité annonce
    "list_id", "url", "subject", "body",
    # Prix
    "price", "price_cents", "temp_price",
    # Surface / pièces
    "rooms_raw", "rooms_count", "surface_raw", "surface_m2", "surface_norm",
    # Energie
    "dpe_raw", "ges_raw", "dpe_class", "ges_class",
    "annual_energy_cost_min", "annual_energy_cost_max",
    "energy_cost_min", "energy_cost_max",
    # Localisation
    "lat", "lng", "zipcode", "city_label", "city", "zone",
    # Proprio / agence
    "owner_type", "owner_name", "owner_siren",
    # Dates
    "first_publication_date", "index_date", "expiration_date",
    "dt", "dt_partition",
    # Métadonnées
    "source", "status",
    "category_id", "category_name", "brand", "ad_type",
    "has_phone",
]

# Créer les colonnes manquantes
for col in silver_columns:
    if col not in df.columns:
        df[col] = None

# =====================================================
# 3) Prix
# =====================================================

df["price"] = pd.to_numeric(df["price"], errors="coerce")
if "price_cents" in df.columns:
    df["price_cents"] = pd.to_numeric(df["price_cents"], errors="coerce")

# fallback price_cents -> price si besoin
if df["price"].isna().all() and df["price_cents"].notna().any():
    df["price"] = df["price_cents"] / 100

df.loc[df["price"] <= 0, "price"] = pd.NA

# =====================================================
# 4) Surface + surface_norm (sans couper >1000 m²)
# =====================================================

df["surface_m2"] = pd.to_numeric(df["surface_m2"], errors="coerce")

if "surface_raw" in df.columns:
    df["surface_raw_clean"] = df["surface_raw"].apply(extract_surface)
else:
    df["surface_raw_clean"] = None

# priorité : surface_m2 → surface_raw_clean
df["surface_norm"] = df["surface_m2"].combine_first(df["surface_raw_clean"])
df.loc[df["surface_norm"] <= 0, "surface_norm"] = pd.NA

# PAS de coupure à 1000 m² → on garde les gros biens pros / maisons

# =====================================================
# 5) Rooms (FIX rooms_raw → rooms_count)
# =====================================================

# 5.1 rooms_count tel que présent
df["rooms_count"] = pd.to_numeric(df["rooms_count"], errors="coerce")

# 5.2 rooms_raw → rooms_raw_clean (souvent c'est là que l'info est)
df["rooms_raw_clean"] = pd.to_numeric(df["rooms_raw"], errors="coerce")

# 5.3 priorité : rooms_count si non null, sinon rooms_raw_clean
df["rooms_count"] = df["rooms_count"].combine_first(df["rooms_raw_clean"])

# 5.4 nettoyage des valeurs aberrantes
df.loc[df["rooms_count"] <= 0, "rooms_count"] = pd.NA
df.loc[df["rooms_count"] > 20, "rooms_count"] = pd.NA

# =====================================================
# 6) Energie (DPE / GES)
# =====================================================

df["dpe_raw"] = df["dpe_raw"].astype(str).str.strip().str.upper()
df["ges_raw"] = df["ges_raw"].astype(str).str.strip().str.upper()
mapping = {k: k for k in "ABCDEFG"}
df["dpe_class"] = df["dpe_raw"].map(mapping)
df["ges_class"] = df["ges_raw"].map(mapping)

# =====================================================
# 7) Localisation (lat/lng/zipcode/city/zone/source)
# =====================================================

df["lat"] = pd.to_numeric(df["lat"], errors="coerce")
df["lng"] = pd.to_numeric(df["lng"], errors="coerce")

# Zipcode = 5 chiffres, sinon NULL
df["zipcode"] = df["zipcode"].astype(str).str.extract(r"(\d{5})")[0]

df["city_label"] = df["city_label"].astype(str).str.strip()
df["city"] = df["city"].fillna(df["city_label"])
df["city"] = df["city"].astype(str).str.strip()

df["zone"] = df["zone"].fillna("paris")
df["source"] = df["source"].fillna("leboncoin")

# =====================================================
# 8) Dates / dt / dt_partition
# =====================================================

for col in ["first_publication_date", "index_date", "expiration_date"]:
    df[col] = pd.to_datetime(df[col], errors="coerce")

# dt_partition → string "YYYY-MM-DD"
if df["dt_partition"].notna().any():
    dt_value = str(df["dt_partition"].dropna().iloc[0])
else:
    # fallback : extraire depuis le nom du fichier
    name = os.path.basename(bronze_file).replace(".parquet", "")
    parts = name.split("_")
    dt_value = None
    for p in parts:
        if re.match(r"\d{4}-\d{2}-\d{2}", p):
            dt_value = p
            break
    if dt_value is None:
        raise ValueError(f"Impossible de déterminer dt_partition depuis {name}")

df["dt_partition"] = dt_value

# dt = index_date si dispo, sinon dt_partition
df["dt"] = df["index_date"].copy()
mask_dt_na = df["dt"].isna()
df.loc[mask_dt_na, "dt"] = pd.to_datetime(df.loc[mask_dt_na, "dt_partition"], errors="coerce")

# =====================================================
# 9) SIREN / has_phone
# =====================================================

df["owner_siren"] = df["owner_siren"].astype(str).str.extract(r"(\d{9})")[0]

if "has_phone" in df.columns:
    df["has_phone"] = df["has_phone"].replace({
        "true": True, "false": False,
        "True": True, "False": False,
        "1": True, "0": False,
        1: True, 0: False,
        "yes": True, "no": False,
        "YES": True, "NO": False,
    })
    df["has_phone"] = df["has_phone"].fillna(False).astype(bool)
else:
    df["has_phone"] = False

# =====================================================
# 10) Finalisation Silver
# =====================================================

df_silver = df[silver_columns].copy()

total_rows = len(df_silver)
surface_ok = df_silver["surface_norm"].notna().sum()
price_ok = df_silver["price"].notna().sum()
zipcode_ok = df_silver["zipcode"].notna().sum()

print(f"📊 Lignes totales          : {total_rows}")
print(f"📊 surface_norm non nulle  : {surface_ok} ({surface_ok/total_rows:.2%})")
print(f"📊 price non nul           : {price_ok} ({price_ok/total_rows:.2%})")
print(f"📊 zipcode non nul         : {zipcode_ok} ({zipcode_ok/total_rows:.2%})")
print(f"📊 dt unique               : {df_silver['dt'].dropna().unique()}")

silver_dir = os.path.join(SILVER_BASE, f"dt={dt_value}", "city=paris")
os.makedirs(silver_dir, exist_ok=True)

silver_path = os.path.join(silver_dir, "silver.parquet")
df_silver.to_parquet(silver_path, index=False)

print(f"✅ Silver écrit : {silver_path}")
print("🎉 SILVER OK – prêt pour Unified/Gold")
