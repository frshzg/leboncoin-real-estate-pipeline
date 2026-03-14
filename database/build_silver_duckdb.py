#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
PIPELINE SILVER DUCKDB (Version FINALE) : 
Lit les nouveaux fichiers JSONL incrémentaux, applique le schéma propre, 
insère/met à jour les données dans Silver et supprime les fichiers bruts traités.
"""

import duckdb
import glob
import os
import json # Importation nécessaire si on veut inspecter les noms de fichiers
from datetime import datetime

# ==============================
# 🚀 CONSTANTES & CHEMINS
# ==============================

BASE_DIR = "/Users/fareshazgui/cronjobs/Leboncoin"
BRONZE_DIR = f"{BASE_DIR}/lake/bronze/ads"
SILVER_DB_PATH = f"{BASE_DIR}/lake/silver/silver.duckdb"

# ==============================
# 🛠️ FONCTIONS UTILITAIRES
# ==============================

def get_files_to_process():
    """Trouve tous les fichiers JSONL incrémentaux générés par le scraper."""
    # 🎯 Recherche des fichiers JSONL qui contiennent 'bronze_paris_' et le timestamp
    all_files = glob.glob(f"{BRONZE_DIR}/bronze_paris_*.jsonl") 
    
    return all_files

# ==============================
# 🎯 PROCESSUS PRINCIPAL
# ==============================
def main():
    con = None
    files_to_process_list = get_files_to_process()

    if not files_to_process_list:
        print("➡️ Aucun nouveau fichier incrémental à traiter. Fin du pipeline SILVER.")
        return

    # Formater la liste des fichiers pour la lecture multiple par DuckDB (IMPORTANT)
    files_to_load_duckdb_format = [f.replace("\\", "/") for f in files_to_process_list] # S'assurer que les chemins sont corrects
    
    # DuckDB lit une liste de chemins, nous devons la transformer en une chaîne de caractères JSON
    files_string = json.dumps(files_to_load_duckdb_format)


    print(f"📥 Chargement de {len(files_to_process_list)} fichier(s) JSONL incrémentaux...")

    try:
        con = duckdb.connect(SILVER_DB_PATH)
        
        # 2. Charger les fichiers incrémentaux dans une staging table (Correction de la syntaxe DuckDB)
        # 🚨 CORRECTION A: Suppression de lines=true et utilisation de union_by_name pour les schémas variés
        con.execute(f"""
            CREATE OR REPLACE TABLE staging_ads AS 
            SELECT * FROM read_json_auto({files_string}, 
                                           union_by_name=true)
        """)
        
        total_loaded = con.execute("SELECT COUNT(*) FROM staging_ads").fetchone()[0]
        print(f"✅ {total_loaded} entrées brutes incrémentales chargées.")
        
        print("🧹 Nettoyage des données et standardisation du schéma...")

        # 3. Requête SQL de nettoyage et de standardisation (Simplification des noms de colonnes)
        select_query = f"""
        SELECT
            list_id::VARCHAR AS list_id, 
            url::VARCHAR AS url,         
            price::INTEGER AS price,               
            rooms_count::VARCHAR AS rooms_raw, 
            surface_m2::VARCHAR AS surface_raw, 
            dpe_raw::VARCHAR AS dpe_raw,
            ges_raw::VARCHAR AS ges_raw,
            annual_energy_cost_min::INTEGER AS annual_energy_cost_min,
            annual_energy_cost_max::INTEGER AS annual_energy_cost_max,
            zipcode::VARCHAR AS zipcode, 
            city_label::VARCHAR AS city_label, 
            lat::FLOAT AS lat, 
            lng::FLOAT AS lng, 
            first_publication_date::TIMESTAMP AS first_publication_date,
            index_date::DATE AS index_date,                              
            owner_type::VARCHAR AS owner_type, 
            owner_name::VARCHAR AS owner_name, 
            owner_siren::VARCHAR AS owner_siren, 
            dt_partition::DATE AS dt_partition, 
            zone::VARCHAR AS zone,
            source::VARCHAR AS source,
            subject::VARCHAR AS subject, 
            body::VARCHAR AS body        
        FROM staging_ads
        WHERE list_id IS NOT NULL 
        AND price IS NOT NULL
        """
        
        # 4. Créer la table Silver SANS Clé Primaire (le bloc try/except gère l'ajout)
        print("🏗️ Création/Vérification du schéma de la table silver_ads...")
        
        # [Code de création de la table inchangé]
        con.execute("""
            CREATE TABLE IF NOT EXISTS silver_ads (
                list_id VARCHAR, 
                url VARCHAR, 
                price INTEGER, 
                rooms_raw VARCHAR, 
                surface_raw VARCHAR, 
                dpe_raw VARCHAR, 
                ges_raw VARCHAR, 
                annual_energy_cost_min INTEGER, 
                annual_energy_cost_max INTEGER, 
                zipcode VARCHAR, 
                city_label VARCHAR, 
                lat FLOAT, 
                lng FLOAT, 
                first_publication_date TIMESTAMP, 
                index_date DATE, 
                owner_type VARCHAR, 
                owner_name VARCHAR, 
                owner_siren VARCHAR, 
                dt_partition DATE, 
                zone VARCHAR, 
                source VARCHAR, 
                subject VARCHAR, 
                body VARCHAR
            )
        """)
        
        # 4b. On tente d'ajouter la Clé Primaire si elle n'existe pas (non destructif)
        try:
            con.execute("ALTER TABLE silver_ads ADD PRIMARY KEY (list_id)")
            print("✅ Contrainte PRIMARY KEY assurée sur list_id.")
        except duckdb.InternalError as e:
            if "already have a primary key" in str(e):
                print("➡️ Contrainte PRIMARY KEY déjà présente. Poursuite de l'insertion.")
            else:
                raise e 

        # 5. Insertion des données nettoyées et dédoublonnage (Logique ON CONFLICT)
        print("💾 Insertion des données dans la base Silver (dédoublonnage)...")
        
        con.execute(f"CREATE OR REPLACE TEMPORARY TABLE temp_clean_ads AS ({select_query})")
        
        con.execute("""
            INSERT INTO silver_ads
            SELECT * FROM temp_clean_ads
            ON CONFLICT (list_id) DO UPDATE SET
                price = excluded.price,
                index_date = excluded.index_date,
                dt_partition = excluded.dt_partition,
                url = excluded.url; 
        """)
        
        total_silver = con.execute("SELECT COUNT(*) FROM silver_ads").fetchone()[0]
        print(f"✅ Pipeline SILVER terminé. Total des annonces dans la base Silver : {total_silver}.")
        
        # 6. Nettoyage : Suppression des fichiers bruts traités
        print("🗑️ Nettoyage des fichiers bruts traités...")
        for f in files_to_process_list:
            os.remove(f)
        print("✅ Fichiers bruts incrémentaux supprimés.")


    except Exception as e:
        print(f"❌ Erreur critique dans le pipeline SILVER : {e}")
        # 🚨 Si une erreur arrive, on ne supprime PAS les fichiers pour redémarrer
        return

    finally:
        if con:
            con.close()

if __name__ == "__main__":
    main()