#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
Pipeline INCREMENTAL – Data Immo Paris
Scrape nouvelles annonces → bronze_to_silver → unify → postgres → gold
"""

import subprocess
from datetime import datetime
import sys

BASE = "/Users/fareshazgui/cronjobs/Leboncoin"
PYTHON_BIN = "/Users/fareshazgui/opt/anaconda3/bin/python3"

STEPS = [
    ("SCRAPER_INCREMENTAL",    f"{PYTHON_BIN} {BASE}/scrape_lbc_paris_incremental.py"),
    ("BRONZE_TO_SILVER",       f"{PYTHON_BIN} {BASE}/bronze_to_silver.py"),
    ("UNIFY_SILVER",           f"{PYTHON_BIN} {BASE}/unify_silver_fast.py"),
    ("LOAD_POSTGRES",          f"{PYTHON_BIN} {BASE}/load_postgres.py"),
    ("GOLD_PRODUCTION",        f"{PYTHON_BIN} {BASE}/silver_to_gold_production.py"),
]

def run_step(name, cmd):
    print("\n----------------------------------------")
    print(f"🚀 STEP: {name}")
    print(f"▶️ {cmd}")
    print("----------------------------------------")

    ret = subprocess.call(cmd, shell=True)
    if ret != 0:
        print(f"❌ ERREUR dans {name} (code={ret}) – STOP pipeline")
        sys.exit(1)

    print(f"✅ {name} terminé\n")

def main():
    print("\n===============================================")
    print(f"⚡ PIPELINE INCRÉMENTAL – DÉMARRAGE ({datetime.now()})")
    print("===============================================\n")

    for name, cmd in STEPS:
        run_step(name, cmd)

    print("\n🎉 PIPELINE INCRÉMENTAL TERMINÉ – OK 🎉\n")

if __name__ == "__main__":
    main()
