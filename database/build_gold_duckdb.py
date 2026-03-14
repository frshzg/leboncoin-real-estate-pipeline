#!/usr/bin/env python3

"""
Construit la base de données GOLD (gold.duckdb) à partir de la base de données SILVER (silver.duckdb).
Version Finale Corrigée.
"""

import duckdb
import os

BASE = "/Users/fareshazgui/cronjobs/Leboncoin"
SILVER_DB = f"{BASE}/lake/silver/silver.duckdb"
GOLD_DB = f"{BASE}/lake/gold/gold.duckdb"

print("💿 DEBUT DE LA CONSTRUCTION DE LA COUCHE GOLD")

con = duckdb.connect(GOLD_DB)
con.execute(f"ATTACH DATABASE '{SILVER_DB}' AS silverdb;")

# GOLD 1 — Prix médian par ville et par jour
con.execute("""
    CREATE OR REPLACE TABLE price_per_city_day AS
    SELECT 
        city_label AS city,
        dt_partition AS dt, 
        COUNT(*) AS total_ads,
        MEDIAN(price) AS median_price,
        AVG(price) AS avg_price,
        MEDIAN(price * 1.0 / surface_raw) AS median_price_per_m2 -- Utilisation de surface_raw
    FROM silverdb.silver_ads -- Correction du nom de la table
    WHERE surface_raw IS NOT NULL AND TRY_CAST(surface_raw AS INTEGER) > 0
    GROUP BY city_label, dt_partition;
""")

# GOLD 2 — stats globales du jour
con.execute("""
    CREATE OR REPLACE TABLE daily_stats AS
    SELECT
        dt_partition AS dt,
        COUNT(*) AS total_ads,
        MEDIAN(price) AS median_price,
        AVG(price) AS avg_price,
        MAX(price) AS max_price,
        PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY price) AS p25,
        PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY price) AS p75,
        STDDEV(price) AS price_std,
        MEDIAN(price * 1.0 / TRY_CAST(surface_raw AS DOUBLE)) AS median_price_per_m2
    FROM silverdb.silver_ads -- Correction du nom de la table
    WHERE surface_raw IS NOT NULL AND TRY_CAST(surface_raw AS INTEGER) > 0
    GROUP BY dt_partition;
""")

# GOLD 3 — top_ads (Source des alertes)
con.execute("""
    CREATE OR REPLACE TABLE top_ads AS
    SELECT * FROM silverdb.silver_ads; -- Correction du nom de la table
""")

# GOLD 4 — price_distribution (Modifié pour des tranches de 50K€)
con.execute("""
    CREATE OR REPLACE TABLE price_distribution AS
    SELECT 
        CASE
            WHEN price < 50000 THEN '0-50k'
            WHEN price >= 50000 AND price < 100000 THEN '50k-100k'
            WHEN price >= 100000 AND price < 150000 THEN '100k-150k'
            WHEN price >= 150000 AND price < 200000 THEN '150k-200k'
            WHEN price >= 200000 AND price < 250000 THEN '200k-250k'
            WHEN price >= 250000 AND price < 300000 THEN '250k-300k'
            WHEN price >= 300000 AND price < 350000 THEN '300k-350k'
            WHEN price >= 350000 AND price < 400000 THEN '350k-400k'
            WHEN price >= 400000 AND price < 450000 THEN '400k-450k'
            WHEN price >= 450000 AND price < 500000 THEN '450k-500k'
            WHEN price >= 500000 AND price < 550000 THEN '500k-550k'
            WHEN price >= 550000 AND price < 600000 THEN '550k-600k'
            ELSE '600k_plus'
        END AS price_segment,
        COUNT(*) AS total_count
    FROM silverdb.silver_ads 
    GROUP BY price_segment;
""")

# GOLD 5 — price_segments (Corrigé: Tranches de 100K€ pour l'évolution temporelle)
con.execute("""
    CREATE OR REPLACE TABLE price_segments AS
    SELECT 
        dt_partition AS dt,
        SUM(CASE WHEN price < 100000 THEN 1 ELSE 0 END) AS segment_0_100k,
        SUM(CASE WHEN price >= 100000 AND price < 200000 THEN 1 ELSE 0 END) AS segment_100_200k,
        SUM(CASE WHEN price >= 200000 AND price < 300000 THEN 1 ELSE 0 END) AS segment_200_300k,
        SUM(CASE WHEN price >= 300000 AND price < 400000 THEN 1 ELSE 0 END) AS segment_300_400k,
        SUM(CASE WHEN price >= 400000 AND price < 500000 THEN 1 ELSE 0 END) AS segment_400_500k,
        SUM(CASE WHEN price >= 500000 AND price < 600000 THEN 1 ELSE 0 END) AS segment_500_600k,
        SUM(CASE WHEN price >= 600000 THEN 1 ELSE 0 END) AS segment_600k_plus
    FROM silverdb.silver_ads
    GROUP BY dt_partition;
""")

# GOLD 6 — dpe_stats
con.execute("""
    CREATE OR REPLACE TABLE dpe_stats AS
    SELECT
        dpe_raw,
        COUNT(*) AS total_count,
        MEDIAN(price * 1.0 / surface_raw) AS median_price_per_m2,
        AVG(price * 1.0 / surface_raw) AS avg_price_per_m2
    FROM silverdb.silver_ads -- Correction du nom de la table
    WHERE dpe_raw IS NOT NULL AND surface_raw IS NOT NULL AND TRY_CAST(surface_raw AS INTEGER) > 0
    GROUP BY dpe_raw;
""")


# GOLD 7 — price_trends
con.execute("""
    CREATE OR REPLACE TABLE price_trends AS
    SELECT 
        dt AS dt,
        AVG(avg_price) OVER (ORDER BY dt ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS avg_price_7d 
    FROM daily_stats;
""")

print("✅ TOUTES LES TABLES GOLD SONT CRÉÉES.")
con.close()