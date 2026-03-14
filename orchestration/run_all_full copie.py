#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
run_all_full.py
Pipeline complet Data Immo Paris – SCÉNARIO B (FULL SCRAPE PRODUCTION)

Étapes :
1) SCRAPER FULL               → scrape_lbc_paris_full_history.py
2) BRONZE_TO_SILVER           → bronze_to_silver.py
3) UNIFY SILVER               → unify_silver_fast.py
4) LOAD POSTGRES              → load_postgres.py
5) GOLD PRODUCTION            → silver_to_gold_production.py
"""

import subprocess
from datetime import datetime
import sys
import os

BASE = "/Users/fareshazgui/cronjobs/Leboncoin"
PYTHON_BIN = "/Users/fareshazgui/opt/anaconda3/bin/python3"

STEPS = [
    ("SCRAPER_FULL",           f"{PYTHON_BIN} {BASE}/scrape_lbc_paris_full_history.py"),
    ("BRONZE_TO_SILVER",       f"{PYTHON_BIN} {BASE}/bronze_to_silver.py"),
    ("UNIFY_SILVER",           f"{PYTHON_BIN} {BASE}/unify_silver_fast.py"),
    ("LOAD_POSTGRES",          f"{PYTHON_BIN} {BASE}/load_postgres.py"),
    ("GOLD_PRODUCTION",        f"{PYTHON_BIN} {BASE}/silver_to_gold_production.py"),
]

def run_step(name, cmd):
    print("\n----------------------------------------")
    print(f"🚀 STEP: {name}")
    print(f"▶️ Commande : {cmd}")
    print("----------------------------------------\n")

    ret = subprocess.call(cmd, shell=True)
    if ret != 0:
        print(f"❌ ERREUR dans {name} (retcode={ret})")
        sys.exit(1)
    else:
        print(f"✅ {name} OK")

def main():
    now = datetime.now()
    print("\n===============================================")
    print(f"===== PIPELINE SCÉNARIO FULL – {now} =====")
    print("===============================================\n")

    for name, cmd in STEPS:
        run_step(name, cmd)

    print("\n🎉 PIPELINE FULL COMPLET – OK !\n")

if __name__ == "__main__":
    main()
