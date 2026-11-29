# Seller Identity Lakehouse

A PySpark data pipeline for marketplace seller onboarding data, built with the **medallion architecture** (bronze, silver, gold). The long term goal is to turn raw seller signups into clean, trusted datasets that a fraud detection team can use to spot fake or duplicate seller accounts.

This project is being built in stages. Each step adds one feature on top of a working pipeline.

## Architecture

```mermaid
flowchart LR
    A[Data generator<br/>raw CSV with planted fraud] --> B[Bronze<br/>raw data as Parquet<br/>+ ingest metadata]
    B --> C[Silver<br/>cleaned and deduplicated sellers]
    C --> D[Gold<br/>daily signups by country<br/>seller risk features + score]
    A -.-> L[(Fraud labels<br/>kept separate)]
    D --> E[Evaluate<br/>precision and recall]
    L -.-> E
```

| Layer | What it holds | Rules |
|---|---|---|
| **Landing** | Raw CSV from the generator, acting as an upstream system | Messy on purpose: stray spaces, mixed case emails, several phone formats, duplicate rows. About 5% of sellers are planted fraud |
| **Labels** | Ground truth: `seller_id`, `is_fraud`, `fraud_pattern`, `fraud_group_id` | Written to a separate file, never read by the pipeline. Used later to measure how much fraud the pipeline catches |
| **Bronze** | Exact copy of the raw data stored as Parquet | All columns kept as strings, nothing changed. Adds `_ingested_at` and `_source_file` so every row can be traced back to its source |
| **Silver** | One clean row per seller | Trims text, lowercases emails and device IDs, reduces phones to 10 digits, removes spaces from bank accounts, casts timestamps, removes duplicates |
| **Gold** | Business ready tables | `daily_signups_by_country`: new sellers per day per country. `seller_risk_features`: one row per seller with fraud signals, a risk score and a risk tier |

## Planted Fraud Patterns

Each seller now has a `device_id` and `ip_address`. The generator plants three fraud patterns that are common in seller identity fraud:

| Pattern | What it looks like in the data | Default size |
|---|---|---|
| `shared_bank_account` | 2 to 8 sellers with different names, emails and devices, all paid into one bank account. Rings of 2 are small enough to slip under detection limits | 170 sellers in 34 groups |
| `near_duplicate_identity` | One person opening extra accounts at the same street address with small name changes: typos (Carter vs Cartre), nicknames (William vs Bill) or added middle initials | 163 sellers in 51 groups |
| `device_farm` | 10 to 25 signups from one /24 IP range within about 6 hours. Most use one device, but about 1 in 4 spoofs a fresh device ID | 173 sellers in 12 groups |

Example of a near duplicate identity group from silver:

```
+----------------+---------------------------+----------------------------+
|full_name       |email                      |street                      |
+----------------+---------------------------+----------------------------+
|Tanya S. Carter |tanya.carter103@yahoo.com  |356 Velasquez Lock Suite 193|
|Tanya Carter    |tanya.carter295@hotmail.com|356 Velasquez Lock Suite 193|
|Tanya Cartre    |tanya.cartre807@gmail.com  |356 Velasquez Lock Suite 193|
+----------------+---------------------------+----------------------------+
```

**Honest sellers overlap too.** If only fraudsters ever shared anything, any detector would look perfect. So the generator also creates honest overlap: households of 2 or 3 people at one address (often on one laptop), owners running 2 to 4 storefronts on one bank account, and students signing up from busy campus networks.

**Why the labels are kept separate.** A real fraud team never receives a column saying which sellers are fraud. Keeping the truth in its own file forces the pipeline to find fraud from the data itself, and lets us score it honestly later. Seller IDs are also assigned in random order after the fraud is planted, so the ID itself gives nothing away.

## Seller Risk Features (Gold)

`gold.seller_risk_features` has one row per seller. Every feature is built from seller data only. The fraud labels are never read here.

| Feature | How it is computed | Fraud it targets |
|---|---|---|
| `sellers_sharing_bank` | Sellers with the same bank account (window count) | Shared payout rings |
| `sellers_sharing_device` | Sellers with the same device ID | Device farms |
| `sellers_sharing_phone` | Sellers with the same phone number | Reused contact details |
| `sellers_at_address` | Sellers at the same street, city and state | Near duplicate identities |
| `device_signups_24h` | Signups from the same device within 24 hours either side (range window on signup time) | Signup bursts |
| `subnet_signups_24h` | Signups from the same /24 IP range within 24 hours either side | Bursts that rotate devices |

**Risk score.** Each signal adds points when its feature reaches a threshold, capped at 100. The rules live in `src/config.py` so they are easy to tune.

| Signal | Fires when | Points |
|---|---|---|
| `shared_bank` | 3+ sellers share the bank account | 35 |
| `shared_device` | 3+ sellers share the device | 30 |
| `shared_address` | 2+ sellers share the address | 30 |
| `shared_phone` | 2+ sellers share the phone | 20 |
| `device_burst` | 5+ device signups in 24 hours | 20 |
| `subnet_burst` | 5+ IP range signups in 24 hours | 15 |

Tiers: **high** is 60 or more, **medium** is 30 to 59, **low** is under 30. A seller is flagged for review when the tier is medium or high. Each row also has `risk_reasons`, a readable list of the signals that fired, so a reviewer can see why a seller was flagged.

## Evaluation

`src/evaluate.py` joins the risk table to the hidden labels after the pipeline runs. It is the only code that reads the labels.

| Risk tier | Sellers | Actual fraud | Fraud share |
|---|---|---|---|
| High | 242 | 125 | 51.7% |
| Medium | 802 | 325 | 40.5% |
| Low | 8,956 | 56 | 0.6% |

**Overall: 1,044 sellers flagged, 88.9% recall, 43.1% precision.**

| Fraud pattern | Recall | Why |
|---|---|---|
| Near duplicate identity | 100% | Every group shares an address |
| Shared bank account | 95.3% | Rings of only 2 sellers fall under the 3 seller rule |
| Device farm | 72.3% | Signups that spoof a new device only trip the IP range rule (15 points), which is not enough alone |

**What the misses and false alarms show.** Most false positives are honest households and family businesses. A shared address or bank account alone can't tell a family from one person faking accounts. The fix is to compare the identities themselves: "Tanya Carter" and "Tanya Cartre" at one address is suspicious, while "Maria Lopez" and "Carlos Lopez" is probably a family. That is the job of entity resolution in Step 5. The device farms that slip through are linked only by IP range and timing, which is what fraud ring detection in Step 6 will connect.

## Project Structure

```
seller-identity-lakehouse/
├── run_pipeline.py        # runs every stage in order
├── requirements.txt
└── src/
    ├── config.py          # paths and risk scoring rules
    ├── spark_session.py   # local Spark setup
    ├── generate_data.py   # fake seller data with planted fraud
    ├── bronze.py          # raw ingestion
    ├── silver.py          # cleaning and deduplication
    ├── gold.py            # daily signups, risk features and score
    └── evaluate.py        # precision and recall against the labels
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

With the default 10,000 sellers, the generator writes 10,300 rows (300 are duplicates) and plants 506 fraud sellers in 97 groups. Silver removes the duplicates and returns exactly 10,000 sellers.

```
[generate] wrote 10,300 rows (300 duplicates)
[generate] planted 506 fraud sellers in 97 groups
[bronze] wrote 10,300 rows
[silver] 10,300 rows in, 10,000 rows out (300 duplicates removed)
[gold] wrote 210 rows to data/gold/daily_signups_by_country
[gold] wrote 10,000 rows to data/gold/seller_risk_features

+---------+--------------------+----------------------+------------------+----------+---------+---------------------------------------+
|seller_id|sellers_sharing_bank|sellers_sharing_device|device_signups_24h|risk_score|risk_tier|risk_reasons                           |
+---------+--------------------+----------------------+------------------+----------+---------+---------------------------------------+
|S0004035 |1                   |12                    |12                |65        |high     |shared_device,device_burst,subnet_burst|
|S0000962 |1                   |12                    |12                |65        |high     |shared_device,device_burst,subnet_burst|
+---------+--------------------+----------------------+------------------+----------+---------+---------------------------------------+

[evaluate] flagged 1,044 sellers: precision 43.1%, recall 88.9%
```

## Design Choices

- **Bronze keeps raw strings.** If an upstream system sends a bad value, ingestion still succeeds and nothing is lost. Problems are handled in silver, where they can be fixed or flagged.
- **Clean before deduplicating.** Two copies of a record that differ only by spacing or letter case become identical after cleaning, so they are caught as duplicates.
- **Rule based score before machine learning.** Simple rules with readable reasons are easy to explain to reviewers and give a baseline that any later model has to beat.
- **Range windows for velocity.** Counting signups within 24 hours of each seller uses a Spark window over signup time, so bursts are caught even when they cross midnight.
- **Each layer reads from the layer below on disk.** Any stage can be rerun on its own without rerunning the whole pipeline.

## Roadmap

- [x] **Step 1:** Basic pipeline: generator, bronze, silver, gold
- [x] **Step 2:** Plant fraud patterns in the generator (shared bank accounts, near duplicate names, many signups from one device)
- [x] **Step 3:** Seller risk features in gold (shared attribute counts, signup speed, risk score)
- [ ] **Step 4:** Data quality checks with a quarantine table and run report
- [ ] **Step 5:** Entity resolution to link records from the same real person
- [ ] **Step 6:** Fraud ring detection through shared attributes
- [ ] **Step 7:** Unit tests and an Airflow DAG
- [ ] **Step 8:** Run on AWS (S3 and Athena)

All data is synthetic and generated with Faker. No real people or businesses are included.
