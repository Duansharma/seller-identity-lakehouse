# Seller Identity Lakehouse

A PySpark data pipeline for marketplace seller onboarding data, built with the **medallion architecture** (bronze, silver, gold). The long term goal is to turn raw seller signups into clean, trusted datasets that a fraud detection team can use to spot fake or duplicate seller accounts.

This project is being built in stages. Each step adds one feature on top of a working pipeline.

## Architecture

```mermaid
flowchart LR
    A[Data generator<br/>raw CSV with planted fraud] --> B[Bronze<br/>raw data as Parquet<br/>+ ingest metadata]
    B --> C[Silver<br/>cleaned and deduplicated sellers]
    C --> D[Gold<br/>daily signups by country]
    A -.-> L[(Fraud labels<br/>kept separate,<br/>used only to evaluate)]
```

| Layer | What it holds | Rules |
|---|---|---|
| **Landing** | Raw CSV from the generator, acting as an upstream system | Messy on purpose: stray spaces, mixed case emails, several phone formats, duplicate rows. About 5% of sellers are planted fraud |
| **Labels** | Ground truth: `seller_id`, `is_fraud`, `fraud_pattern`, `fraud_group_id` | Written to a separate file, never read by the pipeline. Used later to measure how much fraud the pipeline catches |
| **Bronze** | Exact copy of the raw data stored as Parquet | All columns kept as strings, nothing changed. Adds `_ingested_at` and `_source_file` so every row can be traced back to its source |
| **Silver** | One clean row per seller | Trims text, lowercases emails and device IDs, reduces phones to 10 digits, removes spaces from bank accounts, casts timestamps, removes duplicates |
| **Gold** | Business ready tables | `daily_signups_by_country`: new sellers per day per country |

## Planted Fraud Patterns

Each seller now has a `device_id` and `ip_address`. The generator plants three fraud patterns that are common in seller identity fraud:

| Pattern | What it looks like in the data | Default size |
|---|---|---|
| `shared_bank_account` | 3 to 8 sellers with different names, emails and devices, all paid into one bank account | 165 sellers in 30 groups |
| `near_duplicate_identity` | One person opening extra accounts at the same street address with small name changes: typos (Rivas vs Rvias), nicknames (William vs Bill) or added middle initials | 168 sellers in 57 groups |
| `device_farm` | 10 to 25 signups from one device and one /24 IP range within about 6 hours | 167 sellers in 10 groups |

Example of a near duplicate identity group from silver:

```
+----------------+--------------------------+-----------------------------+
|full_name       |email                     |street                       |
+----------------+--------------------------+-----------------------------+
|James C. Rodgers|james.rodgers731@gmail.com|989 Hooper Village Apt. 435  |
|James Rodgers   |james.rodgers940@gmail.com|989 Hooper Village Apt. 435  |
|James K. Rodgers|james.rodgers772@yahoo.com|989 Hooper Village Apt. 435  |
+----------------+--------------------------+-----------------------------+
```

**Why the labels are kept separate.** A real fraud team never receives a column saying which sellers are fraud. Keeping the truth in its own file forces the pipeline to find fraud from the data itself, and lets us score it honestly later. Seller IDs are also assigned in random order after the fraud is planted, so the ID itself gives nothing away.

## Project Structure

```
seller-identity-lakehouse/
├── run_pipeline.py        # runs every stage in order
├── requirements.txt
└── src/
    ├── config.py          # paths for each layer
    ├── spark_session.py   # local Spark setup
    ├── generate_data.py   # fake seller data with planted fraud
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
python run_pipeline.py --fraud-rate 0.10      # plant more fraud (default 0.05)
python run_pipeline.py --skip-generate        # reuse existing raw data
```

Output tables are written as Parquet under `data/bronze`, `data/silver` and `data/gold`. Fraud labels are written to `data/labels/fraud_labels.csv`.

## Sample Output

With the default 10,000 sellers, the generator writes 10,300 rows (300 are duplicates) and plants 500 fraud sellers in 97 groups. Silver removes the duplicates and returns exactly 10,000 sellers, with every email lowercase, every phone 10 digits, and no stray spaces.

```
[generate] wrote 10,300 rows (300 duplicates)
[generate] planted 500 fraud sellers in 97 groups
[bronze] wrote 10,300 rows
[silver] 10,300 rows in, 10,000 rows out (300 duplicates removed)
[gold] wrote 210 rows

+-----------+-------+-----------+
|signup_date|country|new_sellers|
+-----------+-------+-----------+
|2026-01-01 |CA     |22         |
|2026-01-01 |DE     |28         |
|2026-01-01 |GB     |44         |
|2026-01-01 |IN     |53         |
|2026-01-01 |US     |140        |
+-----------+-------+-----------+
```

## Design Choices

- **Bronze keeps raw strings.** If an upstream system sends a bad value, ingestion still succeeds and nothing is lost. Problems are handled in silver, where they can be fixed or flagged.
- **Clean before deduplicating.** Two copies of a record that differ only by spacing or letter case become identical after cleaning, so they are caught as duplicates.
- **Each layer reads from the layer below on disk.** Any stage can be rerun on its own without rerunning the whole pipeline.

## Roadmap

- [x] **Step 1:** Basic pipeline: generator, bronze, silver, gold
- [x] **Step 2:** Plant fraud patterns in the generator (shared bank accounts, near duplicate names, many signups from one device)
- [ ] **Step 3:** Seller risk features in gold (shared attribute counts, signup speed, risk score)
- [ ] **Step 4:** Data quality checks with a quarantine table and run report
- [ ] **Step 5:** Entity resolution to link records from the same real person
- [ ] **Step 6:** Fraud ring detection through shared attributes
- [ ] **Step 7:** Unit tests and an Airflow DAG
- [ ] **Step 8:** Run on AWS (S3 and Athena)

All data is synthetic and generated with Faker. No real people or businesses are included.
