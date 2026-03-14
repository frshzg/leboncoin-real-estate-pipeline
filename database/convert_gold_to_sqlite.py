import duckdb
import sqlite3
import os

gold_dir = "/Users/fareshazgui/cronjobs/Leboncoin/lake/gold"

sqlite_path = os.path.join(gold_dir, "gold.sqlite")

# Delete old file
if os.path.exists(sqlite_path):
    os.remove(sqlite_path)

print("📀 Conversion en SQLite...")

con_duck = duckdb.connect()

# Load all parquet tables
tables = {
    "price_per_city_day": "price_per_city_day.parquet",
    "daily_stats": "daily_stats.parquet",
    "price_distribution": "price_distribution.parquet",
    "price_segments": "price_segments.parquet",
    "top_ads": "top_ads.parquet",
    "price_trends": "price_trends.parquet"
}

sqlite_conn = sqlite3.connect(sqlite_path)

for table, file in tables.items():
    file_path = os.path.join(gold_dir, file)
    if os.path.exists(file_path):
        print(f"➡️ Import de {table}...")
        df = con_duck.execute(f"SELECT * FROM read_parquet('{file_path}')").df()
        df.to_sql(table, sqlite_conn, index=False, if_exists="replace")

sqlite_conn.close()

print("🎉 Conversion terminée !")
print("📁 SQLite créé :", sqlite_path)
