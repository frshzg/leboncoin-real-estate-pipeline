#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
Conversion SÉCURISÉE de TOUS les JSONL (Full DPE et Incrémentaux) → Parquet Bronze.
Ajout d'une désinfection des colonnes complexes (attributes, location, owner)
pour éviter l'erreur "Malformed JSON: Input: e" lors de la lecture par DuckDB.
"""

import duckdb
import os
import glob
import json
import pandas as pd
from datetime import datetime

# ==============================
# 🚀 CONSTANTES & CHEMINS
# ==============================

BASE_DIR = "/Users/fareshazgui/cronjobs/Leboncoin"
OUTPUT_DIR = f"{BASE_DIR}/outputs"
BRONZE_DIR = f"{BASE_DIR}/lake/bronze/ads"
CURRENT_ZONE = "paris"

os.makedirs(BRONZE_DIR, exist_ok=True)

TODAY = datetime.now().strftime("%Y-%m-%d")

# ==============================
# 🔍 GESTION DES FICHIERS
# ==============================

# Recherche de TOUS les fichiers JSONL (Full DPE et Incrémentaux)
JSONL_DPE_PATTERN = f"{OUTPUT_DIR}/leboncoin_{CURRENT_ZONE}_*_dpe_*.jsonl"
JSONL_INCREMENTAL_PATTERN = f"{OUTPUT_DIR}/leboncoin_{CURRENT_ZONE}_incremental_*.jsonl"

json_files = glob.glob(JSONL_DPE_PATTERN)
json_files.extend(glob.glob(JSONL_INCREMENTAL_PATTERN))

# Séparation des fichiers par type pour le nommage (même si on les lit tous ensemble)
is_full_run = any("_dpe_" in f for f in json_files)

# Destination Parquet unique
if is_full_run:
    # S'il y a un DPE (full), on utilise un nom unique
    PARQUET_PATH = f"{BRONZE_DIR}/bronze_full_dpe_{TODAY}_{datetime.now().strftime('%H%M%S')}.parquet"
else:
    # Pour les runs incrémentaux
    PARQUET_PATH = f"{BRONZE_DIR}/bronze_incremental_{TODAY}.parquet"


print(f"🚀 Conversion JSON → Parquet Bronze Sécurisée")
print(f"🔍 Fichiers sources trouvés : {len(json_files)}")

if not json_files:
    print(f"❌ Aucun JSON trouvé à traiter. Script stoppé.")
    exit()

# ==============================
# 🛡️ LECTURE ET CONVERSION SÉCURISÉE (Le contournement)
# ==============================

all_data = []
total_valid_lines = 0
total_corrupted_lines = 0

print("📥 Démarrage de la lecture ligne par ligne avec gestion d'erreurs...")

for f_path in json_files:
    # Vérification de la taille (suppression des fichiers de 1 octet)
    if os.path.getsize(f_path) <= 1:
        print(f"⚠️ Fichier ignoré et supprimé (1 octet): {f_path}")
        os.remove(f_path)
        continue
        
    print(f"   Lecture de : {f_path}")
    with open(f_path, 'r', encoding='utf-8') as f:
        for line in f:
            try:
                # Tente de parser la ligne JSON
                all_data.append(json.loads(line))
                total_valid_lines += 1
            except json.JSONDecodeError:
                # Ignore les lignes corrompues
                total_corrupted_lines += 1
            except Exception:
                total_corrupted_lines += 1

print(f"✅ Total de lignes valides lues : {total_valid_lines}. Lignes ignorées : {total_corrupted_lines}")

if not all_data:
    print("❌ Aucune donnée valide n'a pu être lue. Conversion stoppée.")
    exit()

# Créer le DataFrame Pandas et l'écrire en Parquet
try:
    df = pd.DataFrame(all_data)
    
    # 🚨 PANDAS CLEANUP: Force les colonnes complexes à NULL si elles ne sont pas une structure valide
    def sanitize_complex_column(series):
        # Accepte List ou Dict (structures Parquet valides), sinon renvoie None (NULL)
        return series.apply(lambda x: x if isinstance(x, (list, dict)) else None)

    for col in ['attributes', 'location', 'owner']:
        if col in df.columns:
            df[col] = sanitize_complex_column(df[col])
            print(f"✅ Colonne '{col}' désinfectée pour les types non valides.")

    # 🚨 CORRECTION CRITIQUE : Suppression de la colonne 'counters' (fix précédent)
    if 'counters' in df.columns:
        df = df.drop(columns=['counters'])
        print("✅ Colonne 'counters' supprimée pour éviter l'erreur PyArrow.")
    
    # Écriture dans le format Parquet stable (pour le dossier Bronze)
    df.to_parquet(PARQUET_PATH, index=False, compression='snappy', engine='pyarrow')
    print(f"✅ Parquet Bronze généré : {PARQUET_PATH}")
    
    # Nettoyage des fichiers JSONL après conversion réussie
    print("🗑️ Suppression des fichiers JSONL sources...")
    for f_path in json_files:
        if os.path.exists(f_path):
            os.remove(f_path)
    print("✅ Nettoyage terminé.")

except Exception as e:
    print(f"❌ Erreur lors de l'écriture Parquet : {e}")
    raise # Relance l'exception pour que le cron s'arrête en erreur