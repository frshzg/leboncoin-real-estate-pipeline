#!/usr/bin/env python3

"""
Script Gold dédié à la capture du KPI TOTAL ANNONCES ACTIVES.
"""

import duckdb
import os
from datetime import datetime

BASE = "/Users/fareshazgui/cronjobs/Leboncoin"
GOLD_DB = f"{BASE}/lake/gold/gold.duckdb"
KPI_FILE = f"{BASE}/lake/bronze/kpi_total_active.txt"

def main_kpi():
    if not os.path.exists(KPI_FILE):
        print(f"❌ Fichier KPI non trouvé : {KPI_FILE}")
        return

    # 1. Lecture du KPI
    try:
        with open(KPI_FILE, 'r') as f:
            total_ads = int(f.read().strip())
    except ValueError:
        print("❌ Erreur de lecture du fichier KPI : Le contenu n'est pas un nombre.")
        return

    dt = datetime.now().strftime("%Y-%m-%d")
    
    print(f"📈 Enregistrement du KPI Total Actif ({dt}) : {total_ads}")
    
    # 2. Insertion dans la base Gold
    con = None
    try:
        con = duckdb.connect(GOLD_DB)
        con.execute(f"""
            CREATE TABLE IF NOT EXISTS kpi_active_ads (
                dt DATE PRIMARY KEY,
                total_active INTEGER
            )
        """)
        
        con.execute(f"""
            INSERT INTO kpi_active_ads VALUES ('{dt}', {total_ads})
            ON CONFLICT (dt) DO UPDATE SET total_active = excluded.total_active
        """)
        print("✅ KPI Total Annonces Actives enregistré dans GOLD.")
        
    except Exception as e:
        print(f"❌ Erreur Gold KPI : {e}")
    finally:
        if con:
            con.close()
            
    # 3. Nettoyage
    os.remove(KPI_FILE)
    
if __name__ == "__main__":
    main_kpi()