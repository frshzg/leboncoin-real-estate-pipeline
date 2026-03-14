#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
append_silver_unified.py
Ajoute le Silver du jour dans silver_unified en dédoublonnant par list_id.

Flow :
- lit /lake/silver/ads/dt=YYYY-MM-DD/city=paris/silver.parquet
- merge avec /lake/silver_unified/ads/dt=YYYY-MM-DD/city=paris/silver.parquet (s'il existe)
- drop_duplicates(list_id)
- réécrit le silver_unified du jour
"""

import os
from datetime import datetime

import pandas as pd

BASE = "/Users/fareshazgui/cronjobs/Leboncoin"

SILVER_DAILY_DIR = f"{BASE}/lake/silver/ads"
SILVER_UNIFIED_DIR = f"{BASE}/lake/silver_unified/ads"

def main():
    today = datetime.now().strftime("%Y-%m-%d")

    src_path = f"{SILVER_DAILY_DIR}/dt={today}/city=paris/silver.parquet"
    dst_dir = f"{SILVER_UNIFIED_DIR}/dt={today}/city=paris"
    dst_path = f"{dst_dir}/silver.parquet"

    print("\n----------------------------------------")
    print("🚀 STEP: APPEND_SILVER_UNIFIED")
    print("----------------------------------------\n")

    if not os.path.exists(src_path):
        print(f"⚠️ Aucun Silver du jour trouvé : {src_path}")
        print("   → Rien à faire pour silver_unified.")
        return

    os.makedirs(dst_dir, exist_ok=True)

    print(f"📥 Silver du jour : {src_path}")
    df_new = pd.read_parquet(src_path)
    print(f"   → {len(df_new)} lignes à intégrer")

    if os.path.exists(dst_path):
        print(f"📚 Silver_unified du jour déjà existant : {dst_path}")
        df_old = pd.read_parquet(dst_path)
        print(f"   → {len(df_old)} lignes déjà présentes")

        df = pd.concat([df_old, df_new], ignore_index=True)

        if "list_id" in df.columns:
            before = len(df)
            df = df.drop_duplicates(subset="list_id", keep="last")
            after = len(df)
            print(f"🧹 Dédoublonnage sur list_id : {before} → {after}")
        else:
            print("⚠️ Colonne list_id absente, impossible de dédoublonner proprement.")
    else:
        print("🆕 Aucun silver_unified pour ce jour, création du fichier.")
        df = df_new

    df.to_parquet(dst_path, index=False)
    print(f"🎉 Silver_unified mis à jour : {dst_path} ({len(df)} lignes)")

if __name__ == "__main__":
    main()
