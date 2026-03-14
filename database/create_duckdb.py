import duckdb
import glob

# Connexion (réécriture du fichier)
con = duckdb.connect("lake/silver/silver.duckdb", read_only=False)

# Supprimer ancienne table
con.execute("DROP TABLE IF EXISTS silver;")

# Trouver tous les fichiers parquet
parquet_files = glob.glob("lake/silver/ads/dt=*/**/*.parquet", recursive=True)

print("Parquet trouvés :", len(parquet_files))

if len(parquet_files) == 0:
    raise Exception("Aucun fichier Parquet trouvé.")

# Charger TOUS les fichiers parquet avec union_by_name pour fusionner les schémas
con.execute("""
    CREATE TABLE silver AS
    SELECT * FROM read_parquet($files, union_by_name=true);
""", {"files": parquet_files})

con.close()

print("✔️ Table Silver créée avec succès.")
