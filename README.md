# Leboncoin Real Estate Data Pipeline

A Python data pipeline to collect, process, and analyze real estate listings from Leboncoin.

This project scrapes property listings, builds a multi-layer data pipeline (Bronze → Silver → Gold), and produces structured datasets for analysis using DuckDB and SQLite.

---

## Project Overview

The goal of this project is to build a scalable pipeline for real estate data analysis.

The pipeline includes:

* Web scraping of Leboncoin real estate listings
* Raw data storage (Bronze layer)
* Data cleaning and normalization (Silver layer)
* Aggregated analytics datasets (Gold layer)
* Export to DuckDB and SQLite databases

The pipeline supports both **full historical scraping** and **incremental updates**.

---

## Architecture

The project follows a simple data engineering architecture:

Bronze → Silver → Gold

**Bronze**

Raw scraped data stored in JSONL format.

**Silver**

Cleaned and standardized datasets.

Examples of transformations:

* price normalization
* surface extraction
* location formatting
* duplicate removal

**Gold**

Analytics-ready datasets such as:

* price per square meter
* city-level statistics
* aggregated KPIs

---

## Project Structure

```
leboncoin-real-estate-pipeline
│
├── scrapers
│   ├── scrape_lbc_paris_full_history.py
│   └── scrape_lbc_paris_incremental.py
│
├── pipeline
│   ├── bronze_to_silver.py
│   ├── silver_to_gold_production.py
│   └── unify_silver_history.py
│
├── database
│   ├── build_silver_duckdb.py
│   ├── build_gold_duckdb.py
│   ├── build_gold_sqlite.py
│   └── convert_gold_to_sqlite.py
│
├── orchestration
│   ├── run_all_full.py
│   └── run_all_increment.py
│
├── utils
│   ├── convert_jsonl_to_parquet.py
│   └── convert_to_parquet.py
│
├── requirements.txt
├── .gitignore
└── README.md
```

---

## Example Data Collected

Typical fields extracted from Leboncoin listings:

* title
* price
* surface
* location
* property type
* description
* listing date
* seller information
* URL

---

## Running the Pipeline

### 1 Install dependencies

```
pip install -r requirements.txt
```

### 2 Run a full data collection

```
python orchestration/run_all_full.py
```

### 3 Run incremental updates

```
python orchestration/run_all_increment.py
```

---

## Technologies Used

* Python
* DuckDB
* SQLite
* JSONL / Parquet
* Web scraping
* Data pipeline orchestration

---

## Disclaimer

This project is built for **educational and data engineering practice purposes**.

It is not affiliated with Leboncoin.

---

## Author

Farès Hazgui
