#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
Conversion JSONL (Bronze brut) → Parquet Bronze STABLE
- Garde toutes les colonnes
- Convertit les objets complexes en JSON string
"""

import json
import os
from pathlib import Path
import pandas as pd

BASE = "/Users/fareshazgui/cronjobs/Leboncoin"
BRONZE_DIR = f"{BASE}/lake/bronze/ads"

os.makedirs(BRONZE_DIR, exist_ok=True)

# 1) Trouver le dernier JSONL
json_files = sorted(
    [f for f in os.listdir(BRONZE_DIR) if f.endswith(".jsonl")],
    reverse=True,
)

if not json_files:
    print("❌ Aucun fichier JSONL incrémental trouvé.")
    raise SystemExit(1)

latest = json_files[0]
src_path = f"{BRONZE_DIR}/{latest}"
print(f"📥 Fichier JSONL détecté : {src_path}")

# 2) Lecture + normalisation
records = []
dt_partition_value = None

def normalize_value(v):
    # On garde scalaires tels quels
    if isinstance(v, (str, int, float, bool)) or v is None:
        return v
    # Tout le reste (dict, list, Timestamp, ndarray, etc.) → JSON string
    try:
        return json.dumps(v, ensure_ascii=False)
    except Exception:
        return str(v)

with open(src_path, "r", encoding="utf-8") as f:
    for line in f:
        obj = json.loads(line)

        # dt_partition pour le nom de fichier
        if dt_partition_value is None:
            dt_partition_value = (
                obj.get("dt_partition")
                or obj.get("dt")
                or obj.get("index_date")
            )

        clean = {k: normalize_value(v) for k, v in obj.items()}
        records.append(clean)

if not records:
    print("⚠️ Aucun record valide après nettoyage.")
    raise SystemExit(1)

# Fallback date si dt_partition pas trouvée
if dt_partition_value is None:
    import re
    name = Path(latest).stem
    m = re.search(r"\d{4}-\d{2}-\d{2}", name)
    dt_partition_value = m.group(0) if m else "unknown_date"

df = pd.DataFrame(records)
print("🧹 Colonnes présentes dans le Bronze parquet :")
print(df.columns.tolist())

# 3) Sauvegarde Parquet
parquet_name = f"bronze_{dt_partition_value}.parquet"
dst_path = f"{BRONZE_DIR}/{parquet_name}"

df.to_parquet(dst_path, index=False)
print(f"🎉 Bronze → Parquet OK : {dst_path}")
