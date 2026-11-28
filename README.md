# Seller Identity Lakehouse

A PySpark data pipeline for marketplace seller onboarding data, built with the **medallion architecture** (bronze, silver, gold). The long term goal is to turn raw seller signups into clean, trusted datasets that a fraud detection team can use to spot fake or duplicate seller accounts.

This project is being built in stages. Each step adds one feature on top of a working pipeline.

## Architecture

```mermaid
flowchart LR
    A[Data generator<br/>raw CSV] --> B[Bronze<br/>raw data as Parquet<br/>+ ingest metadata]
    B --> C[Silver<br/>cleaned and deduplicated sellers]
    C --> D[Gold<br/>daily signups by country]
```

| Layer | What it holds | Rules |
|---|---|---|
| **Landing** | Raw CSV from the generator, acting as an upstream system | Messy on purpose: stray spaces, mixed case emails, several phone formats, duplicate rows |
| **Bronze** | Exact copy of the raw data stored as Parquet | All columns kept as strings, nothing changed. Adds `_ingested_at` and `_source_file` so every row can be traced back to its source |
| **Silver** | One clean row per seller | Trims text, lowercases emails, reduces phones to 10 digits, casts timestamps, removes duplicates |
| **Gold** | Business ready tables | `daily_signups_by_country`: new sellers per day per country |

## Project Structure

```
seller-identity-lakehouse/
├── run_pipeline.py        # runs every stage in order
├── requirements.txt
└── src/
    ├── config.py          # paths for each layer
    ├── spark_session.py   # local Spark setup
    ├── generate_data.py   # fake seller signup data
    ├── bronze.py          # raw ingestion
    ├── silver.py          # cleaning and deduplication
    └── gold.py            # aggregated business tables
```

## How to Run

Requirements: Python 3.10+ and Java 11 or newer (needed by Spark).

```bash
git clone https://github.com/Duansharma/seller-identity-lakehouse.git
cd seller-identity-lakehouse
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r requirements.txt

python run_pipeline.py
```

Options:

```bash
python run_pipeline.py --num-sellers 50000   # generate more data
python run_pipeline.py --skip-generate        # reuse existing raw data
```

Output tables are written as Parquet under `data/bronze`, `data/silver` and `data/gold`.

## Sample Output

With the default 10,000 sellers, the generator writes 10,300 rows (300 are duplicates). Silver removes the duplicates and returns exactly 10,000 sellers, with every email lowercase, every phone 10 digits, and no stray spaces.

```
+-----------+-------+-----------+
|signup_date|country|new_sellers|
+-----------+-------+-----------+
|2026-01-01 |CA     |37         |
|2026-01-01 |DE     |41         |
|2026-01-01 |GB     |44         |
|2026-01-01 |IN     |47         |
|2026-01-01 |US     |113        |
+-----------+-------+-----------+
```

## Design Choices

- **Bronze keeps raw strings.** If an upstream system sends a bad value, ingestion still succeeds and nothing is lost. Problems are handled in silver, where they can be fixed or flagged.
- **Clean before deduplicating.** Two copies of a record that differ only by spacing or letter case become identical after cleaning, so they are caught as duplicates.
- **Each layer reads from the layer below on disk.** Any stage can be rerun on its own without rerunning the whole pipeline.

## Roadmap

- [x] **Step 1:** Basic pipeline: generator, bronze, silver, gold
- [ ] **Step 2:** Plant fraud patterns in the generator (shared bank accounts, near duplicate names, many signups from one device)
- [ ] **Step 3:** Seller risk features in gold (shared attribute counts, signup speed, risk score)
- [ ] **Step 4:** Data quality checks with a quarantine table and run report
- [ ] **Step 5:** Entity resolution to link records from the same real person
- [ ] **Step 6:** Fraud ring detection through shared attributes
- [ ] **Step 7:** Unit tests and an Airflow DAG
- [ ] **Step 8:** Run on AWS (S3 and Athena)

All data is synthetic and generated with Faker. No real people or businesses are included.
