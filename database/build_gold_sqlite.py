#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import duckdb
import sqlite3
import pandas as pd
import os

BASE = "/Users/fareshazgui/cronjobs/Leboncoin"
DB_DUCK = f"{BASE}/lake/gold/data_immo_gold.duckdb"
DB_SQLITE = f"{BASE}/lake/gold/data_immo_gold.sqlite"
SILVER_UNIFIED = f"{BASE}/lake/silver_unified/silver_all.parquet"

print("📥 Ouverture DuckDB :", DB_DUCK)
con = duckdb.connect(DB_DUCK)

# -------------------------------
# 1) Recharger le Silver Unifié
# -------------------------------

if os.path.exists(SILVER_UNIFIED):
    print("➡️ Chargement du Silver unifié :", SILVER_UNIFIED)

    con.execute("DROP TABLE IF EXISTS silver_all")

    con.execute(f"""
        CREATE TABLE silver_all AS
        SELECT * FROM parquet_scan('{SILVER_UNIFIED}')
    """)

    silver_count = con.execute("SELECT COUNT(*) FROM silver_all").fetchone()[0]
    print(f"   → silver_all OK ({silver_count} lignes)")
else:
    print("❌ Silver unifié introuvable :", SILVER_UNIFIED)

# -------------------------------
# 2) Préparation SQLite
# -------------------------------

if os.path.exists(DB_SQLITE):
    os.remove(DB_SQLITE)

sqlite_con = sqlite3.connect(DB_SQLITE)

def export_table(table_name, order_by=None):
    """Export depuis DuckDB → SQLite sans casser si table absente."""
    try:
        q = f"SELECT * FROM {table_name}"
        if order_by:
            q += f" ORDER BY {order_by}"

        df = con.execute(q).df()
        if len(df) == 0:
            print(f"⚠️ Table {table_name} vide → skip.")
            return

        df.to_sql(table_name, sqlite_con, if_exists="replace", index=False)
        print(f"➡️ Export {table_name} → SQLite ({len(df)} lignes)")

    except Exception as e:
        print(f"⚠️ La table {table_name} n'existe pas ou erreur :", e)

# -------------------------------
# 3) Export des tables GOLD
# -------------------------------

export_table("silver_all", order_by="list_id")
export_table("daily_stats", order_by="dt")
export_table("dpe_stats", order_by="dpe_class")
export_table("price_distribution", order_by="dt")
export_table("price_per_city_day", order_by="dt")

sqlite_con.close()

print("🎉 SQLite GOLD mis à jour :", DB_SQLITE)
print("✅ BUILD_GOLD_SQLITE OK")
