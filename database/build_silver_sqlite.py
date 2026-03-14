import duckdb
import sqlite3
import os

silver_parquet = "/Users/fareshazgui/cronjobs/Leboncoin/lake/silver/ads/dt=2025-11-17/city=paris/silver.parquet"
sqlite_path = "/Users/fareshazgui/cronjobs/Leboncoin/lake/silver/silver.sqlite"

if os.path.exists(sqlite_path):
    os.remove(sqlite_path)

print("📥 Chargement Silver Parquet...")
con = duckdb.connect()
df = con.execute(f"SELECT * FROM read_parquet('{silver_parquet}')").df()

print("📀 Conversion vers SQLite...")
sqlite_conn = sqlite3.connect(sqlite_path)
df.to_sql("ads_silver", sqlite_conn, index=False, if_exists="replace")
sqlite_conn.close()

print("🎉 silver.sqlite généré :", sqlite_path)
