#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
GOLD PRODUCTION – Data Immo Paris (VERSION FINALE)
- Charge silver_all.parquet dans immo.ads
- Respecte les types (dt en date/datetime, pas en string)
- Nettoyage minimal (NaN → None)
- Crée / remplace toutes les vues GOLD.
"""

import os
import psycopg2
import pandas as pd

BASE = "/Users/fareshazgui/cronjobs/Leboncoin"
PARQUET_PATH = f"{BASE}/lake/silver_unified/silver_all.parquet"

PG_DATABASE = "data_immo_paris"
PG_USER = "fareshazgui"
PG_PASSWORD = ""
PG_HOST = "localhost"
PG_PORT = "5432"

print("\n=== 🚀 GOLD PRODUCTION – START ===\n")

# ---------------------------------------------------------
# PostgreSQL
# ---------------------------------------------------------
print("📡 Connexion PostgreSQL…")
conn = psycopg2.connect(
    dbname=PG_DATABASE,
    user=PG_USER,
    password=PG_PASSWORD,
    host=PG_HOST,
    port=PG_PORT,
)
cur = conn.cursor()

# ---------------------------------------------------------
# Charger Silver_all
# ---------------------------------------------------------
print("📁 Lecture Silver unified :", PARQUET_PATH)
df = pd.read_parquet(PARQUET_PATH)
print(f"➡️ {len(df)} lignes Silver_all chargées\n")

# ---------------------------------------------------------
# Types : dates & booléens
# ---------------------------------------------------------
DATE_COLS = ["first_publication_date", "index_date", "expiration_date", "dt"]

for col in DATE_COLS:
    if col in df.columns:
        df[col] = pd.to_datetime(df[col], errors="coerce")

# has_phone → bool
if "has_phone" in df.columns:
    df["has_phone"] = df["has_phone"].fillna(False).astype(bool)

# ---------------------------------------------------------
# Nettoyage global (NaN, NaT → None)
# ---------------------------------------------------------
print("🧹 Nettoyage global (NaN/NaT → None)…")

def to_none(v):
    if pd.isna(v):
        return None
    return v

df = df.applymap(to_none)

# ---------------------------------------------------------
# Réécriture table immo.ads
# ---------------------------------------------------------
print("🧹 TRUNCATE immo.ads…")
cur.execute("TRUNCATE immo.ads;")
conn.commit()

cols = list(df.columns)
placeholders = ",".join(["%s"] * len(cols))
colnames = ",".join(cols)
insert_sql = f"INSERT INTO immo.ads ({colnames}) VALUES ({placeholders});"

print("📦 Insertion des données dans immo.ads…")
batch = []
batch_size = 5000
total = len(df)

for i, row in enumerate(df.itertuples(index=False, name=None)):
    batch.append(row)
    if len(batch) >= batch_size:
        cur.executemany(insert_sql, batch)
        conn.commit()
        batch = []
        print(f"   → {i+1}/{total} lignes insérées")

if batch:
    cur.executemany(insert_sql, batch)
    conn.commit()
    print(f"   → {total}/{total} lignes insérées (final batch)")

print("✅ Table immo.ads mise à jour.\n")

# ---------------------------------------------------------
# VUES SQL (recalées sur surface_norm + dt)
# ---------------------------------------------------------

print("🧱 Création / mise à jour des vues GOLD…")

VIEWS = {

    # 1. Paris ads
    "paris_ads": """
        CREATE OR REPLACE VIEW immo.paris_ads AS
SELECT *
FROM immo.ads
WHERE zipcode LIKE '75%'
  AND zipcode ~ '^[0-9]{5}$';
    """,

    # 2. Arrondissements
    "paris_arrondissements": """
        CREATE OR REPLACE VIEW immo.paris_arrondissements AS
WITH base AS (
    SELECT
        CASE WHEN zipcode = '75116' THEN '75016' ELSE zipcode END AS zipcode_norm,
        CAST(SUBSTRING(CASE WHEN zipcode = '75116' THEN '75016' ELSE zipcode END
             FROM 4 FOR 2) AS int) AS arrondissement,
        price,
        surface_norm
    FROM immo.ads
    WHERE zipcode LIKE '75%'
      AND zipcode ~ '^[0-9]{5}$'
),
clean AS (
    SELECT
        zipcode_norm,
        arrondissement,
        price,
        surface_norm,
        price / surface_norm AS price_m2
    FROM base
    WHERE surface_norm > 0
      AND price IS NOT NULL
      AND (price / surface_norm)::text NOT IN ('NaN','Infinity','-Infinity')
)
SELECT
    zipcode_norm AS zipcode,
    arrondissement,
    COUNT(*) AS total_ads,
    immo.median(price) AS median_price,
    immo.median(price_m2) AS median_price_m2
FROM clean
GROUP BY zipcode_norm, arrondissement
ORDER BY arrondissement;
    """,

    # 3. Agences
    "paris_agences": """
        CREATE OR REPLACE VIEW immo.paris_agences AS
SELECT *
FROM immo.ads
WHERE owner_type = 'pro'
  AND zipcode LIKE '75%';
    """,

    # 4. Leaderboard agences
    "paris_agency_leaderboard": """
        CREATE OR REPLACE VIEW immo.paris_agency_leaderboard AS
SELECT
    owner_name,
    owner_siren,
    COUNT(*) AS total_listings
FROM immo.ads
WHERE owner_type = 'pro'
GROUP BY owner_name, owner_siren
ORDER BY total_listings DESC;
    """,

    # 5. Part de marché agences par arrondissement
    "paris_agency_sector_share": """
        CREATE OR REPLACE VIEW immo.paris_agency_sector_share AS
SELECT
    owner_name,
    CAST(SUBSTRING(
        CASE WHEN zipcode = '75116' THEN '75016' ELSE zipcode END
    FROM 4 FOR 2) AS int) AS arrondissement,
    COUNT(*) AS listings,
    COUNT(*) * 1.0 / SUM(COUNT(*)) OVER (
        PARTITION BY CAST(SUBSTRING(
            CASE WHEN zipcode = '75116' THEN '75016' ELSE zipcode END
        FROM 4 FOR 2) AS int)
    ) AS market_share
FROM immo.ads
WHERE owner_type = 'pro'
  AND zipcode LIKE '75%'
  AND zipcode ~ '^[0-9]{5}$'
GROUP BY owner_name, zipcode;
    """,

    # 6. Concurrence par secteur
    "paris_sector_competition": """
        CREATE OR REPLACE VIEW immo.paris_sector_competition AS
SELECT
    CAST(SUBSTRING(
        CASE WHEN zipcode = '75116' THEN '75016' ELSE zipcode END
    FROM 4 FOR 2) AS int) AS arrondissement,
    COUNT(DISTINCT owner_siren) AS competing_agencies
FROM immo.ads
WHERE owner_type = 'pro'
  AND zipcode LIKE '75%'
  AND zipcode ~ '^[0-9]{5}$'
GROUP BY arrondissement
ORDER BY arrondissement;
    """,

    # 7. Daily metrics
    "paris_daily_metrics": """
        CREATE OR REPLACE VIEW immo.paris_daily_metrics AS
WITH base AS (
    SELECT
        dt::date AS day,
        list_id,
        price,
        surface_norm
    FROM immo.ads
    WHERE zipcode LIKE '75%'
      AND zipcode ~ '^[0-9]{5}$'
      AND dt IS NOT NULL
),
clean AS (
    SELECT
        day,
        list_id,
        price,
        surface_norm,
        price / surface_norm AS price_m2
    FROM base
    WHERE surface_norm > 0
      AND price > 0
      AND (price / surface_norm)::text NOT IN ('NaN','Infinity','-Infinity')
)
SELECT
    day,
    COUNT(*) AS total_ads,
    COUNT(DISTINCT list_id) AS unique_ads,
    immo.median(price) AS median_price,
    immo.median(price_m2) AS median_price_m2
FROM clean
GROUP BY day
ORDER BY day;
    """,

    # 8. New vs removed (simplifié)
    "paris_new_removed_ads": """
       CREATE OR REPLACE VIEW immo.paris_new_removed_ads AS
WITH base AS (
    SELECT
        list_id,
        dt::date AS dt,
        LAG(dt::date) OVER (PARTITION BY list_id ORDER BY dt) AS prev_dt
    FROM immo.ads
    WHERE dt IS NOT NULL
)
SELECT
    dt,
    COUNT(*) FILTER (WHERE prev_dt IS NULL) AS new_ads,
    COUNT(*) FILTER (WHERE prev_dt IS NOT NULL AND dt - prev_dt > 1) AS reactivated_ads
FROM base
GROUP BY dt
ORDER BY dt;
    """,

    # 9. Time on market
    "paris_time_on_market": """
        CREATE OR REPLACE VIEW immo.paris_time_on_market AS
SELECT
    list_id,
    MIN(dt::date) AS first_seen,
    MAX(dt::date) AS last_seen,
    (MAX(dt::date) - MIN(dt::date))::int AS days_on_market
FROM immo.ads
WHERE dt IS NOT NULL
GROUP BY list_id;
    """,

    # 10. Time on market par arrondissement
    "paris_arr_time_on_market": """
        CREATE OR REPLACE VIEW immo.paris_arr_time_on_market AS
WITH tom AS (
    SELECT
        list_id,
        MIN(dt::date) AS first_seen,
        MAX(dt::date) AS last_seen,
        (MAX(dt::date) - MIN(dt::date))::int AS dom
    FROM immo.ads
    WHERE dt IS NOT NULL
    GROUP BY list_id
)
SELECT
    CAST(SUBSTRING(
        CASE WHEN a.zipcode = '75116' THEN '75016' ELSE a.zipcode END
    FROM 4 FOR 2) AS int) AS arrondissement,
    AVG(t.dom) AS avg_days_on_market
FROM tom t
JOIN immo.ads a USING(list_id)
WHERE a.zipcode LIKE '75%'
  AND a.zipcode ~ '^[0-9]{5}$'
GROUP BY arrondissement
ORDER BY arrondissement;
    """,

    # 11. Bons deals
    "paris_good_deals": """
        CREATE OR REPLACE VIEW immo.paris_good_deals AS
WITH base AS (
    SELECT
        a.list_id,
        a.url,
        a.city_label,
        CASE WHEN a.zipcode = '75116' THEN '75016' ELSE a.zipcode END AS zipcode_norm,
        CAST(SUBSTRING(
            CASE WHEN a.zipcode = '75116' THEN '75016' ELSE a.zipcode END
        FROM 4 FOR 2) AS int) AS arr,
        a.price,
        a.surface_norm
    FROM immo.ads a
    WHERE a.zipcode LIKE '75%'
      AND a.zipcode ~ '^[0-9]{5}$'
),
arr_stats AS (
    SELECT
        arr,
        immo.median(price / NULLIF(surface_norm, 0)) AS arr_median_m2
    FROM base
    WHERE surface_norm > 0
    GROUP BY arr
)
SELECT
    b.*,
    (b.price / b.surface_norm) AS price_m2,
    a.arr_median_m2,
    a.arr_median_m2 - (b.price / b.surface_norm) AS discount_m2
FROM base b
JOIN arr_stats a USING (arr)
WHERE (b.price / b.surface_norm) < a.arr_median_m2 * 0.85
ORDER BY discount_m2 DESC;
    """,

    # 12. Segments
    "paris_segments": """
        CREATE OR REPLACE VIEW immo.paris_segments AS
WITH base AS (
    SELECT
        CASE
            WHEN rooms_count = 1 THEN 'T1'
            WHEN rooms_count = 2 THEN 'T2'
            WHEN rooms_count = 3 THEN 'T3'
            WHEN rooms_count = 4 THEN 'T4'
            ELSE 'T5+'
        END AS segment,
        price,
        surface_norm
    FROM immo.ads
    WHERE zipcode LIKE '75%'
      AND zipcode ~ '^[0-9]{5}$'
),
clean AS (
    SELECT
        segment,
        price,
        surface_norm,
        price / surface_norm AS price_m2
    FROM base
    WHERE surface_norm > 0
      AND price > 0
      AND (price / surface_norm)::text NOT IN ('NaN','Infinity','-Infinity')
)
SELECT
    segment,
    COUNT(*) AS listings,
    immo.median(price) AS median_price,
    immo.median(price_m2) AS median_price_m2
FROM clean
GROUP BY segment
ORDER BY segment;
    """,

    # 13. Agences – performance
    "paris_agency_performance": """
        CREATE OR REPLACE VIEW immo.paris_agency_performance AS
WITH tom AS (
    SELECT
        list_id,
        MIN(dt::date) AS first_seen,
        MAX(dt::date) AS last_seen,
        (MAX(dt::date) - MIN(dt::date))::int AS dom
    FROM immo.ads
    WHERE dt IS NOT NULL
    GROUP BY list_id
),
base AS (
    SELECT
        a.list_id,
        a.owner_name,
        a.price,
        a.surface_norm,
        t.dom
    FROM immo.ads a
    JOIN tom t USING (list_id)
    WHERE a.owner_type = 'pro'
)
SELECT
    owner_name,
    COUNT(*) AS listings,
    AVG(dom) AS avg_time_on_market,
    immo.median(price) AS median_price,
    immo.median(price / NULLIF(surface_norm, 0)) AS median_price_m2
FROM base
GROUP BY owner_name
ORDER BY listings DESC;
    """,

    # 14. Price evolution 30j
    "paris_price_evolution_30d": """
        CREATE OR REPLACE VIEW immo.paris_price_evolution_30d AS
SELECT
    dt::date AS day,
    immo.median(price) AS median_price
FROM immo.ads
WHERE dt > CURRENT_DATE - INTERVAL '30 days'
  AND zipcode LIKE '75%'
  AND zipcode ~ '^[0-9]{5}$'
GROUP BY day
ORDER BY day;
    """,

    # 15. Price drops
    "paris_price_drops": """
        CREATE OR REPLACE VIEW immo.paris_price_drops AS
WITH ordered AS (
    SELECT
        list_id,
        dt::date AS dt,
        price,
        LAG(price) OVER (PARTITION BY list_id ORDER BY dt) AS prev_price
    FROM immo.ads
    WHERE dt IS NOT NULL
)
SELECT
    list_id,
    dt,
    prev_price,
    price,
    prev_price - price AS price_drop
FROM ordered
WHERE prev_price IS NOT NULL
  AND price < prev_price;
    """,

    # 16. Heatmap quartiers
    "paris_quarter_heatmap": """
        CREATE OR REPLACE VIEW immo.paris_quarter_heatmap AS
WITH base AS (
    SELECT
        city_label,
        price,
        surface_norm
    FROM immo.ads
    WHERE zipcode LIKE '75%'
      AND zipcode ~ '^[0-9]{5}$'
),
clean AS (
    SELECT
        city_label,
        price,
        surface_norm,
        price / surface_norm AS price_m2
    FROM base
    WHERE surface_norm > 0
      AND price > 0
      AND (price / surface_norm)::text NOT IN ('NaN','Infinity','-Infinity')
)
SELECT
    city_label,
    immo.median(price_m2) AS median_price_m2
FROM clean
GROUP BY city_label
ORDER BY median_price_m2 DESC;
    """,
}

for name, sql in VIEWS.items():
    print(f"🧩 Creating view : {name}")
    cur.execute(f"DROP VIEW IF EXISTS immo.{name} CASCADE;")
    cur.execute(sql)
    conn.commit()

cur.close()
conn.close()

print("\n🎉 GOLD PRODUCTION – COMPLETED\n")
