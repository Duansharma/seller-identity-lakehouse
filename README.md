# Seller Identity Lakehouse

[![tests](https://github.com/Duansharma/seller-identity-lakehouse/actions/workflows/tests.yml/badge.svg)](https://github.com/Duansharma/seller-identity-lakehouse/actions/workflows/tests.yml)

A PySpark data pipeline for marketplace seller onboarding data, built with the **medallion architecture** (bronze, silver, gold). It turns raw seller signups into clean, trusted datasets that a fraud detection team can use to spot fake or duplicate seller accounts and coordinated fraud rings.

The project was built in 8 stages, each adding one feature on top of a working pipeline (see the [roadmap](#roadmap)). It runs on a laptop, and it is ready to run on AWS with S3, the Glue Data Catalog and Athena (see [Running on AWS](#running-on-aws)).

## Architecture

```mermaid
flowchart LR
    A[Data generator<br/>raw CSV with planted fraud] --> B[Bronze<br/>raw data as Parquet<br/>+ ingest metadata]
    B --> C[Silver<br/>cleaned, deduplicated,<br/>validated sellers]
    B --> Q[Silver quarantine<br/>rows that failed checks<br/>+ failed_checks reason]
    C --> R{{Quality report<br/>table level checks<br/>JSON per run}}
    R --> ER[Silver seller_entities<br/>entity resolution:<br/>accounts linked to real people]
    ER --> FR[Gold fraud_rings<br/>different people linked by<br/>bank, phone, device, IP bursts]
    ER --> D[Gold<br/>daily signups by country<br/>seller risk features + score]
    FR --> D
    A -.-> L[(Fraud labels<br/>kept separate)]
    D --> E[Evaluate<br/>precision and recall]
    L -.-> E
```

| Layer | What it holds | Rules |
|---|---|---|
| **Landing** | Raw CSV from the generator, acting as an upstream system | Messy on purpose: stray spaces, mixed case emails, several phone formats, duplicate rows, and 1.5% broken records. About 5% of sellers are planted fraud |
| **Labels** | Ground truth: `seller_id`, `is_fraud`, `fraud_pattern`, `fraud_group_id` | Written to a separate file, never read by the pipeline. Used later to measure how much fraud the pipeline catches |
| **Bronze** | Exact copy of the raw data stored as Parquet | All columns kept as strings, nothing changed. Adds `_ingested_at` and `_source_file` so every row can be traced back to its source |
| **Silver** | One clean, valid row per seller | Trims text, lowercases emails and device IDs, reduces phones to 10 digits, removes spaces from bank accounts, casts timestamps, removes duplicates, then runs row level quality checks |
| **Silver quarantine** | Rows that failed at least one quality check | Same columns as silver plus `failed_checks` (every check the row failed), the raw timestamp and `_quarantined_at`. Bad data never reaches gold but is never silently dropped |
| **Silver seller_entities** | One row per seller with the `entity_id` of the real person behind it | Built by entity resolution: blocking on address and bank account, name matching, then clustering. Includes `accounts_per_entity` and the evidence for each link |
| **Gold fraud_rings** | One row per ring of 2+ people, plus `fraud_ring_members` (seller to ring) | Built by fraud ring detection: people linked by shared bank account, phone, or device and IP range signups close in time |
| **Gold** | Business ready tables | `daily_signups_by_country`: new sellers per day per country. `seller_risk_features`: one row per seller with fraud signals, entity aware counts, ring membership, a risk score and a risk tier, plus the Step 3 and Step 5 scores for comparison |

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

**Honest sellers overlap too.** If only fraudsters ever shared anything, any detector would look perfect. So the generator also creates honest overlap:

| Honest case | What it looks like | Which naive rule it trips |
|---|---|---|
| Household | 2 or 3 people with one last name at one address, often on one laptop | Shared address, shared device |
| Multi store owner | One person running 2 to 4 storefronts paid into one bank account | Shared bank account |
| Campus network | Students signing up from a few busy IP ranges | IP range bursts |
| Public computer | 3 to 6 neighbours using one library or internet cafe computer over weeks | Shared device |
| Honest re-signup | Someone who made a typo, gave up on that account and signed up again | Duplicate identity |
| Onboarding event | 8 to 15 people signing up together on one venue Wi-Fi within 2 hours, each with their own laptop and address | IP range bursts, fraud rings |

**Why the labels are kept separate.** A real fraud team never receives a column saying which sellers are fraud. Keeping the truth in its own file forces the pipeline to find fraud from the data itself, and lets us score it honestly later. Seller IDs are also assigned in random order after the fraud is planted, so the ID itself gives nothing away.

## Data Quality Checks

Quality is checked at two levels in silver.

**Row level checks** decide where each row goes. A row that fails any check is sent to `silver.sellers_quarantine` instead of `silver.sellers`, with every failed check listed in `failed_checks`.

| Check | Fails when | Caught in default run |
|---|---|---|
| `missing_seller_id` | `seller_id` is empty | 20 |
| `missing_email` | `email` is empty | 27 |
| `invalid_email` | Email does not match `name@domain.tld` | 25 |
| `invalid_signup_ts` | Timestamp can't be parsed (`yesterday`, `2026-13-45 99:00:00`, `01/15/2026`) | 24 |
| `invalid_phone` | Phone is not 10 digits after cleaning | 30 |
| `unknown_country` | Country is not a supported code (`XX`, `United States`) | 24 |

The generator breaks exactly 150 records (1.5%), and all 150 land in quarantine.

```
+---------+----------------------------+-------------+-------+-------------------+-----------------+
|seller_id|email                       |phone        |country|signup_ts_raw      |failed_checks    |
+---------+----------------------------+-------------+-------+-------------------+-----------------+
|S0000256 |kristi.jones516@@hotmail.com|2638279414   |IN     |2026-01-11 05:50:28|invalid_email    |
|S0001001 |tracy.gibson43@yahoo.com    |5685916649379|US     |2026-01-04 05:58:44|invalid_phone    |
|S0000295 |johnny.henry727@hotmail.com |4652809242   |GB     |2026-13-45 99:00:00|invalid_signup_ts|
|S0000128 |NULL                        |1213018974   |US     |2026-01-17 03:08:39|missing_email    |
|NULL     |kristin.simmons287@gmail.com|4951935001   |CA     |2026-01-26 18:11:22|missing_seller_id|
|S0000962 |tammy.santos190@hotmail.com |5813979519   |??     |2026-01-18 18:27:03|unknown_country  |
+---------+----------------------------+-------------+-------+-------------------+-----------------+
```

**Table level checks** look at the whole run. Thresholds live in `src/config.py`.

| Check | Rule | Default run |
|---|---|---|
| `silver_to_bronze_ratio` | Silver keeps at least 90% of bronze rows | 0.956, PASS |
| `quarantine_rate` | At most 5% of rows quarantined | 0.015, PASS |
| `unique_seller_id` | No `seller_id` appears twice in silver | 0 repeats, PASS |
| `null_rate_<column>` | Name, phone, bank account, device and IP at most 1% empty | 0.0 for all, PASS |

**Quality report.** Every run writes `data/quality_reports/latest.json` (pretty printed, read by the quality gate) and keeps its history in `data/quality_reports/runs/run_<timestamp>.json`, one JSON object per line so Athena can query it. Each report has row counts, failures per check and each table check result:

```json
{
  "status": "PASSED",
  "row_counts": {"bronze_rows": 10300, "after_dedup_rows": 10000,
                 "silver_rows": 9850, "quarantined_rows": 150, "duplicates_removed": 300},
  "row_check_failures": {"invalid_phone": 30, "missing_email": 27, "invalid_email": 25, ...},
  "table_checks": [{"check": "quarantine_rate", "value": 0.015, "threshold": 0.05, "passed": true}, ...]
}
```

**Strict mode.** With `--strict`, a failed table check stops the pipeline before gold is built, so fraud scores are never computed from bad data. For example, `--bad-row-rate 0.08 --strict` fails `quarantine_rate` (0.08 vs 0.05) and exits with code 1.

## Entity Resolution

A shared address or bank account alone can't tell one person faking accounts from a family or a business owner. Entity resolution (`src/entity_resolution.py`) links accounts that belong to the same real person, so gold can count **people** instead of accounts.

**1. Blocking.** Comparing every seller with every other seller would mean 48.5 million pairs. Instead, only sellers that already share a strong key are compared: the same street address, or the same bank account. That leaves **1,129 candidate pairs**, about 43,000 times fewer.

**2. Pair matching.** Names are lowercased, middle initials are set aside, and nicknames are mapped to formal names (Chris becomes Christopher). A pair matches when the first names agree and the last names are equal or differ by a small typo: one edit (Spark `levenshtein`), or two swapped letters (Carter vs Catrer). **374 of the 1,129 pairs match.**

**3. Clustering.** Matched pairs are joined into connected groups with min label propagation (`src/graph.py`): each seller repeatedly takes the smallest seller ID among itself and its matches until nothing changes (3 passes here). The smallest ID becomes the `entity_id`.

Result: 9,850 accounts resolve to **9,614 entities**, and 133 entities have more than one account. Each link records its evidence (`nickname`, `last_name_typo`, `middle_initial` or `exact_name`) and which blocking key found it.

```
One person, three accounts (linked):
+---------+---------+---------------+--------------------------+-----------------------------+
|seller_id|entity_id|full_name      |street                    |match_evidence               |
+---------+---------+---------------+--------------------------+-----------------------------+
|S0002634 |S0002634 |David M. Carter|63399 Susan Port Suite 102|last_name_typo,middle_initial|
|S0004636 |S0002634 |David Catrer   |63399 Susan Port Suite 102|last_name_typo,middle_initial|
|S0005738 |S0002634 |David Carter   |63399 Susan Port Suite 102|last_name_typo,middle_initial|
+---------+---------+---------------+--------------------------+-----------------------------+

Nickname (linked):
|S0001757 |S0001757 |Chris Tucker      |227 Joseph Well|nickname|
|S0008969 |S0001757 |Christopher Tucker|227 Joseph Well|nickname|

Two people, one household (not linked):
+---------+---------+--------------+---------------------------+------------------+---------+
|seller_id|entity_id|full_name     |street                     |baseline_risk_tier|risk_tier|
+---------+---------+--------------+---------------------------+------------------+---------+
|S0002377 |S0002377 |William Foster|00383 Kelly Ferry Suite 829|medium            |low      |
|S0004917 |S0004917 |Lisa Foster   |00383 Kelly Ferry Suite 829|medium            |low      |
+---------+---------+--------------+---------------------------+------------------+---------+
```

**Linking accuracy against the labels:** all **51 of 51** planted near duplicate groups were fully linked into one entity each. The other 82 multi account entities are honest people with several accounts (multi store owners and re-signups), which is correct, since they really are one person. No entity mixes two different people.

## Fraud Ring Detection

Entity resolution answers "is this the same person?". Fraud ring detection (`src/fraud_rings.py`) answers the next question: **"are these different people working together?"**

**The graph.** Each node is a person (an entity from Step 5), so one person's several accounts never count as a ring on their own. Two people are linked when they share:

| Link | Rule | Links in default run |
|---|---|---|
| `bank` | The same payout bank account | 399 |
| `phone` | The same phone number | 0 |
| `device` | The same device, with signups within **6 hours** of each other | 604 |
| `ip_burst` | The same /24 IP range, both inside a burst of **5+ signups**, within 6 hours of each other | 1,211 |

**Timing is the key idea.** Device and IP links only count when the signups are close together. Neighbours on a library computer share a device too, but over weeks. A device farm signs up dozens of accounts in a few hours. A campus network has steady traffic, not bursts. Without the time window, all of these would look the same.

**Rings.** Connected people form a ring, found with the same connected components code as entity resolution (`src/graph.py`). The run finds **54 rings** of 2+ people, and **46 suspicious rings** of 3+ people. Each ring gets a readable reason:

- `people_paid_into_shared_account`: fewer bank accounts than people in the ring (30 rings)
- `coordinated_signup_burst`: everyone signed up within about 12 hours (16 rings)

Example from `gold.fraud_rings`: a device farm with 22 different people at 22 addresses, signing up in under 6 hours on only 9 devices. Step 5 missed the accounts that spoofed a new device. The IP burst links pull them into the same ring.

```
+--------+---------+-----------+--------------+------------+----------------------+---------------+-----+------------------------+
|ring_id |ring_size|ring_people|ring_addresses|ring_devices|ring_signup_span_hours|link_types     |links|ring_reason             |
+--------+---------+-----------+--------------+------------+----------------------+---------------+-----+------------------------+
|R0000015|22       |22         |22            |9           |5.9                   |device,ip_burst|231  |coordinated_signup_burst|
+--------+---------+-----------+--------------+------------+----------------------+---------------+-----+------------------------+
```

**Ring accuracy against the labels:**

- All **12 of 12** device farms were found whole, each in exactly one ring.
- **30 of 34** shared bank rings were found whole. The 4 missed are all rings of only 2 people, below the 3 person limit.
- **42 of the 46** suspicious rings are exactly one planted fraud group. No ring merges two fraud groups, and no ring mixes honest people with fraudsters.
- The other **4 suspicious rings are honest**: the two onboarding events and two short bursts on a campus network. On timing and IP alone they look like device farms that spoof device IDs. Telling them apart would need data this project does not have yet, such as whether the event was registered in advance.

## Seller Risk Features (Gold)

`gold.seller_risk_features` has one row per seller. Every feature is built from seller data only. The fraud labels are never read here. Raw account counts sit next to entity aware counts, so you can see what entity resolution changed.

| Feature | How it is computed | Fraud it targets |
|---|---|---|
| `sellers_sharing_bank` | Sellers with the same bank account (window count) | Shared payout rings |
| `sellers_sharing_device` | Sellers with the same device ID | Device farms |
| `sellers_sharing_phone` | Sellers with the same phone number | Reused contact details |
| `sellers_at_address` | Sellers at the same street, city and state | Near duplicate identities |
| `accounts_per_entity` | Accounts belonging to this seller's real person | One person, many accounts |
| `name_variants_per_entity` | Distinct spellings of the name across those accounts | Hiding extra accounts with small name changes |
| `entities_sharing_bank` | Distinct people paid into the same bank account | Shared payout rings |
| `people_at_address` | Distinct people at the same address | Crowded drop addresses |
| `addresses_sharing_device` | Distinct addresses using the same device | Device farms |
| `likely_same_person_at_address` | More accounts than people at the address | Quick reviewer flag |
| `ring_id`, `ring_size`, `ring_people` | The fraud ring this seller belongs to, and its size in accounts and people (1 person when not in a ring) | Coordinated groups |
| `ring_signup_span_hours`, `ring_reason` | How long the ring took to sign up, and what kind of ring it looks like | Bursts vs slow organic overlap |
| `device_signups_24h` | Signups from the same device within 24 hours either side (range window on signup time) | Signup bursts |
| `subnet_signups_24h` | Signups from the same /24 IP range within 24 hours either side | Bursts that rotate devices |

**Risk score.** Each signal adds points when its feature reaches a threshold, capped at 100. The rules live in `src/config.py` so they are easy to tune. The Step 3 and Step 5 rules are still computed (`baseline_risk_score`, `step5_risk_score`) so every run compares all three on the same data.

| Signal | Baseline (Step 3) | Step 5 | Current (Step 6) |
|---|---|---|---|
| `duplicate_identity` | not used | One person's accounts use 2+ name spellings: 35 | same: 35 |
| `shared_bank` | 3+ **accounts** share the bank account: 35 | 3+ **people**: 35 | same: 35 |
| `fraud_ring` | not used | not used | In a ring of 3+ people: **40** |
| `shared_device` | 3+ **accounts** share the device: 30 | Device used at 3+ **addresses**: 30 | same rule, **10** |
| `shared_address` / `crowded_address` | 2+ accounts at the address: 30 | 4+ people at the address: 10 | same: 10 |
| `shared_phone` | 2+ sellers share the phone: 20 | same: 20 | same: 20 |
| `device_burst` | 5+ device signups in 24 hours: 20 | same: 20 | same: 20 |
| `subnet_burst` | 5+ IP range signups in 24 hours: 15 | same: 15 | same: 15 |

`shared_device` drops to 10 points in Step 6. On its own it can't tell a device farm from neighbours on a library computer, because it ignores timing. The `fraud_ring` signal now carries the timing, so a shared device only adds a small amount on top.

Why `duplicate_identity` uses name spellings instead of account count: a multi store owner opens every account under the exact same name, while someone hiding extra accounts keeps changing it slightly. Both are one entity with several accounts, but only one is trying not to be noticed.

Tiers: **high** is 60 or more, **medium** is 30 to 59, **low** is under 30. A seller is flagged for review when the tier is medium or high. Each row also has `risk_reasons`, a readable list of the signals that fired, so a reviewer can see why a seller was flagged.

## Evaluation

`src/evaluate.py` joins the risk table to the hidden labels after the pipeline runs. It is the only code that reads the labels. All three scores are computed on the same data in the same run, so the comparison is fair.

| Score | Sellers flagged | False alarms | Precision | Recall |
|---|---|---|---|---|
| Baseline (Step 3 rules) | 1,154 | 709 | 38.6% | 89.0% |
| Step 5 (entity resolution) | 598 | 155 | 74.1% | 88.6% |
| **Current (Step 6, fraud rings)** | **568** | **78** | **86.3%** | **98.0%** |

Fraud rings raised recall from 88.6% to 98.0% and cut false alarms in half again.

| Fraud pattern | Baseline | Step 5 | Current | Why |
|---|---|---|---|---|
| Device farm | 72.0% | 72.0% | **100%** | IP burst links catch the accounts that spoofed a new device |
| Near duplicate identity | 100% | 98.8% | 98.8% | In one group the original "Daniel Blair" account was quarantined as a broken record, leaving two identical "Dan Blair" copies that look like one honest owner |
| Shared bank account | 95.3% | 95.3% | 95.3% | Rings of only 2 people fall under the 3 person limit |

| Risk tier (current) | Sellers | Actual fraud | Fraud share |
|---|---|---|---|
| High | 283 | 283 | 100% |
| Medium | 285 | 207 | 72.6% |
| Low | 9,282 | 10 | 0.1% |

**Remaining false alarms (78):**

| Reason | Honest sellers | What they are |
|---|---|---|
| `duplicate_identity` | 54 | Honest re-signups after a typo. Correctly linked as one person, but this looks the same as hiding a second account. A real team would check whether the first account was ever used |
| `fraud_ring,subnet_burst` | 24 | Onboarding events and short campus bursts. Many different people on one network within hours, which is exactly how a device farm that spoofs devices looks |

The 103 library computer false alarms from Step 5 are gone, because their signups are weeks apart and never form a ring. Gold has 9,850 sellers because 150 broken records are quarantined. 6 of those were fraud, so they are left out of recall.

## Testing

`tests/` has **126 tests**. 120 run on a laptop in about 80 seconds with a small local Spark session. The other 6 need Airflow or a running S3 stand-in, and run in CI. Each test builds a few rows by hand, so it checks one rule at a time instead of depending on the generated data.

| File | What it covers |
|---|---|
| `test_generate_data.py` | Same seed gives the same data, row counts, fraud rate, labels kept out of the feed, no seller ID leak, every `corrupt()` really breaks the field it reports |
| `test_silver.py` | Every phone format normalizes to 10 digits, cleaning rules, duplicates that differ only in formatting are removed, each bad row is quarantined with the right reason |
| `test_quality.py` | Each table level check fails when it should, and the quality gate raises `DataQualityError` on a failed report |
| `test_entity_resolution.py` | Typos, swapped letters, middle initials and nicknames match. Households, same first name only and short look alike last names do not. Blocking, clustering and connected components |
| `test_gold_and_rings.py` | Household vs same person counts, multi store owners, 24 hour velocity windows, score capping and tiers, device farms link while library computers don't, IP bursts link spoofed devices, slow campus traffic does not |
| `test_dag.py` | The DAG loads with no import errors and runs the 8 stages in order. Skipped when Airflow is not installed |
| `test_storage.py` | Local and S3 path helpers, the generator and quality gate on S3 (moto's in-process fake S3), and Spark's S3 settings: credentials never appear in config |
| `test_athena.py` | Spark to Athena type mapping. Every generated table definition matches its Parquet exactly, and every example query runs on real pipeline output |
| `test_aws_scripts.py` | Setup and teardown scripts in dry-run mode, and both IAM policies: valid JSON, no wildcards, no account IDs, and the pipeline can't delete the bucket or catalog |
| `test_s3_integration.py` | The whole pipeline with every table on S3, through Spark's real S3A connector, against a moto server. Runs in CI |

**A bug the tests found.** `test_name_variant_always_changes_the_name` failed for "Ann Hill". The typo generator sometimes swapped two identical letters (`ll`), so the "typo" name was spelled exactly like the original. It now always swaps two different letters.

**Continuous integration.** `.github/workflows/tests.yml` runs two jobs on every push and pull request:

- `test`: installs Java and Python, runs the tests, then runs the full pipeline on 2,000 sellers with `--strict`, so a failed quality check fails the build.
- `s3-integration`: starts a moto server as a local S3, then runs the whole pipeline with `LAKEHOUSE_DATA_DIR=s3://...`. Spark downloads hadoop-aws and writes every table through S3A. No AWS account is involved.

## Orchestration with Airflow

`dags/seller_identity_lakehouse_dag.py` runs the pipeline daily, one Airflow task per stage:

```mermaid
flowchart LR
    G[generate] --> B[bronze] --> S[silver] --> Q{quality_gate} --> E[entities] --> R[rings] --> GO[gold] --> EV[evaluate]
```

- **One task per stage.** Every stage reads its inputs from disk and writes its outputs to disk, so a failed task can be retried alone without rerunning the whole pipeline.
- **Quality gate.** `quality_gate` reads the report silver wrote and fails the run if any table level check failed. Entity resolution, rings and gold never run on bad data. It has `retries=0`, since bad data won't fix itself on a retry.
- **Shared code.** The DAG and `run_pipeline.py` both call the same functions in `src/tasks.py`, so there is one version of the pipeline logic.
- **Fast DAG parsing.** PySpark is imported inside each task, not at the top of the DAG file. Airflow parses DAG files often, and a heavy import there slows down the scheduler.
- **Airflow 2 and 3.** The operator import works on both versions.

Tested with Airflow 3.1. `airflow dags test seller_identity_lakehouse` ran all 8 tasks successfully, and the results matched a local run exactly (568 flagged, 86.3% precision, 98.0% recall).

## Running on AWS

> **Status: AWS-ready, not deployed.** Everything below is built and tested, but it has not been run against a real AWS account. The S3 code path is tested end to end in CI against moto, a local S3 stand-in, and the Athena SQL is tested with Spark. Real AWS has not been tested for IAM permissions, Athena's own SQL engine, or S3 performance at scale.

### Architecture on AWS

```mermaid
flowchart LR
    subgraph Compute
        SP[Spark<br/>laptop, or EMR Serverless<br/>/ Glue at scale]
        AF[Airflow<br/>locally or MWAA]
    end
    subgraph S3[S3 bucket, private and encrypted]
        L[landing/ labels/]
        B[bronze/]
        S[silver/]
        G[gold/]
        QR[quality_reports/runs/]
    end
    AF --> SP
    SP --> L & B & S & G & QR
    GC[(Glue Data Catalog<br/>seller_identity)] -.table definitions.-> S & G & QR
    AT[Athena<br/>workgroup with scan limit] --> GC
```

| Piece | What it does here | At larger scale |
|---|---|---|
| **S3** | Stores every layer as Parquet, plus the landing CSV, labels and quality reports | Same, with partitioning by signup date |
| **Glue Data Catalog** | Holds the table definitions Athena reads | Same |
| **Athena** | SQL over gold and silver for analysts and reviewers, with no cluster to run | Same, with partition pruning to cut scan costs |
| **Spark** | Runs on a laptop and reads and writes S3 through the S3A connector | EMR Serverless or AWS Glue jobs |
| **Airflow** | The same DAG from Step 7 | Amazon MWAA |

### What makes it AWS-ready

- **One switch.** Set `LAKEHOUSE_DATA_DIR=s3://your-bucket/lakehouse` and the same code writes every table to S3. Local runs are unchanged.
- **Spark on S3** (`src/spark_session.py`). When the data root is on S3, Spark loads `hadoop-aws` 3.3.4 (matching PySpark 3.5.3's Hadoop), which brings AWS SDK 1.12.262. Both `s3://` and `s3a://` paths work.
- **Plain files on S3** (`src/storage.py`). The landing CSV, labels and quality reports go through small helpers that use boto3 on S3 and normal files locally.
- **No keys in code.** Credentials come from the standard AWS chain: environment variables, the `~/.aws` profile, or an IAM role on EC2, EMR or MWAA. A test checks that no secret ever lands in Spark's settings.
- **Athena tables generated from the data** (`src/athena.py`). Each `CREATE EXTERNAL TABLE` in `sql/athena/ddl/` is built from the schema Spark actually wrote, so column types can't drift. Regenerate after a schema change with `python -m src.athena`.
- **Example queries** in `sql/athena/queries/`: the high-risk reviewer queue, a ring summary, the quality trend over runs, duplicate identities, and flag rates by country. They use SQL that both Athena and Spark accept, so the tests run every one of them.

### Setup and teardown

`scripts/aws_setup.sh` creates everything, and `scripts/aws_teardown.sh` deletes it all. Both scripts:

- use the AWS CLI's existing sign-in and never handle keys
- support `DRY_RUN=1`, which prints every command without touching AWS
- skip anything that already exists, so running them twice is safe

```bash
# 1. Preview, no AWS account needed
DRY_RUN=1 LAKEHOUSE_BUCKET=example-bucket ./scripts/aws_setup.sh

# 2. Create the bucket, catalog, workgroup and tables
export LAKEHOUSE_BUCKET=your-globally-unique-name
export AWS_REGION=us-east-1
./scripts/aws_setup.sh

# 3. Run the pipeline into S3
LAKEHOUSE_DATA_DIR=s3://$LAKEHOUSE_BUCKET/lakehouse python run_pipeline.py

# 4. Query in the Athena console: workgroup seller-identity, database seller_identity

# 5. Delete everything when finished
./scripts/aws_teardown.sh
```

What setup creates:

| Resource | Safety settings |
|---|---|
| S3 bucket | All public access blocked, default encryption (SSE-S3), Athena results expire after 7 days, landing files after 30, failed uploads after 1 |
| Glue database `seller_identity` | 7 tables from `sql/athena/ddl/` |
| Athena workgroup `seller-identity` | Results stored encrypted in the bucket, at most **1 GB scanned per query** (`ATHENA_BYTES_LIMIT`), settings enforced on every query |

### Permissions

`infra/iam/` has two least-privilege policies. Replace `${BUCKET}`, `${REGION}` and `${ACCOUNT_ID}` before use.

- `setup_policy.json`: for whoever runs setup and teardown. It can create and delete only this project's bucket, database and workgroup.
- `pipeline_policy.json`: for the pipeline. It can read and write data under `lakehouse/` and query in one workgroup, but it can't delete the bucket, the catalog or the workgroup.

Tests check that neither policy uses wildcard actions or contains a real account ID.

### Cost and safety notes

- At this data size (a few MB of Parquet), S3 storage and Athena queries cost cents. Athena bills by data scanned, and the workgroup's 1 GB limit caps any one query.
- Set an **AWS Budgets alert** (for example $5 a month) before running setup.
- Skip EMR clusters for a project this size. Spark on a laptop writing to S3 shows the same skills for free, while a cluster bills by the hour.
- Keep keys out of the repo. Use `aws configure` or SSO on your machine, and IAM roles on AWS services.
- Run `./scripts/aws_teardown.sh` when you're finished.

### Production notes

These things would change for a real deployment:

- **Faster, safer S3 writes.** Use the S3A magic committer, which needs Spark's `spark-hadoop-cloud` module, or a table format like Apache Iceberg or Delta Lake. They avoid the slow, non-atomic renames that plain Parquet commits do on S3.
- **Partitioning.** Partition the big tables by `signup_date`, so Athena scans only the days a query asks about.
- **Real upstream data.** Replace the generator with an S3 sensor in Airflow that waits for the upstream file.

## Project Structure

```
seller-identity-lakehouse/
├── run_pipeline.py        # runs every stage in order
├── requirements.txt       # pipeline: PySpark, Faker and boto3
├── requirements-dev.txt   # adds pytest and moto (fake S3)
├── requirements-airflow.txt  # adds Airflow
├── pytest.ini
├── .github/workflows/tests.yml  # CI: tests, a small pipeline run, and a full run on fake S3
├── dags/
│   └── seller_identity_lakehouse_dag.py  # daily Airflow DAG
├── tests/                 # 126 tests, see Testing
├── sql/athena/
│   ├── ddl/               # generated CREATE EXTERNAL TABLE statements
│   └── queries/           # example Athena queries
├── scripts/
│   ├── aws_setup.sh       # bucket, Glue database, Athena workgroup and tables
│   └── aws_teardown.sh    # deletes everything setup created
├── infra/iam/             # least-privilege IAM policies for setup and the pipeline
└── src/
    ├── config.py          # paths and risk scoring rules
    ├── spark_session.py   # Spark setup, with S3A when the data is on S3
    ├── storage.py         # file helpers for local folders and S3
    ├── athena.py          # Athena DDL generated from the Parquet schemas
    ├── tasks.py           # one function per stage, used by the CLI and the DAG
    ├── generate_data.py   # fake seller data with planted fraud
    ├── bronze.py          # raw ingestion
    ├── silver.py          # cleaning, deduplication and row level checks
    ├── quality.py         # table level checks and JSON quality report
    ├── names.py           # nickname map shared by generator and matching
    ├── graph.py           # connected components in Spark
    ├── entity_resolution.py  # blocking, name matching and clustering
    ├── fraud_rings.py     # people linked by shared attributes and timing
    ├── gold.py            # daily signups, risk features and score
    └── evaluate.py        # precision and recall for all three scores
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

Run the tests:

```bash
pip install -r requirements-dev.txt
pytest
```

Run with Airflow:

```bash
pip install -r requirements-airflow.txt
export AIRFLOW_HOME=~/airflow
export PYTHONPATH=$(pwd)
export LAKEHOUSE_DATA_DIR=$(pwd)/data
export AIRFLOW__CORE__DAGS_FOLDER=$(pwd)/dags
airflow db migrate
airflow dags test seller_identity_lakehouse     # one full run, no scheduler needed
```

Pipeline options:

```bash
python run_pipeline.py --num-sellers 50000   # generate more data
python run_pipeline.py --fraud-rate 0.10      # plant more fraud (default 0.05)
python run_pipeline.py --bad-row-rate 0.03    # break more records (default 0.015)
python run_pipeline.py --strict               # stop before gold if a quality check fails
python run_pipeline.py --skip-generate        # reuse existing raw data
```

Output tables are written as Parquet under `data/bronze`, `data/silver` (including `seller_entities`) and `data/gold` (including `fraud_rings` and `fraud_ring_members`). Quality reports go to `data/quality_reports`. Set `LAKEHOUSE_DATA_DIR` to write everything somewhere else, including an S3 URI such as `s3://my-bucket/lakehouse`. Fraud labels are written to `data/labels/fraud_labels.csv`.

## Sample Output

With the default 10,000 sellers, the generator writes 10,300 rows (300 duplicates and 150 broken records) and plants 506 fraud sellers in 97 groups.

```
[generate] wrote 10,300 rows (300 duplicates, 150 broken records)
[generate] planted 506 fraud sellers in 97 groups
[bronze] wrote 10,300 rows
[silver] 10,300 rows in, 300 duplicates removed, 150 quarantined, 9,850 valid sellers out

[quality] run status: PASSED
[quality] row check failures:
    invalid_phone             30
    missing_email             27
    invalid_email             25
    invalid_signup_ts         24
    unknown_country           24
    missing_seller_id         20
[quality] table checks:
    PASS  silver_to_bronze_ratio     value=0.9563   threshold=0.9
    PASS  quarantine_rate            value=0.015    threshold=0.05
    PASS  unique_seller_id           value=0        threshold=0
    ...

[entities] connected components converged after 3 passes
[entities] compared 1,129 candidate pairs (instead of 48,506,325 without blocking), 374 matched
[entities] 9,614 entities, 133 with more than one account
[rings] connected components converged after 3 passes
[rings] links between different people: bank=399, device=604, ip_burst=1,211
[rings] 54 rings with 2+ people, 46 suspicious (3+ people), covering 370 sellers
[gold] wrote 210 rows to data/gold/daily_signups_by_country
[gold] wrote 9,850 rows to data/gold/seller_risk_features

[evaluate] Entity resolution:
    near duplicate groups fully linked into one entity: 51/51
    multi account entities: 133 (51 near duplicate fraud, 82 honest same owner, 0 other)
[evaluate] Fraud rings:
    suspicious rings: 46 (42 one planted group each, 0 merging planted groups, 4 all honest, 0 mixing honest and fraud)
    device_farm: 12/12 groups found whole in one ring, 0 not in any suspicious ring
    shared_bank_account: 30/34 groups found whole in one ring, 4 not in any suspicious ring
[evaluate] Score comparison (same data):
                flagged  precision   recall
    baseline      1,154      38.6%    89.0%
    step5           598      74.1%    88.6%
    current         568      86.3%    98.0%
```

## Design Choices

- **Bronze keeps raw strings.** If an upstream system sends a bad value, ingestion still succeeds and nothing is lost. Problems are handled in silver, where they can be fixed or flagged.
- **Clean before deduplicating.** Two copies of a record that differ only by spacing or letter case become identical after cleaning, so they are caught as duplicates.
- **Quarantine instead of drop.** Failed rows are kept with the reason they failed, so an upstream bug can be found and the rows replayed once it is fixed. Silently dropping them would hide the problem.
- **Two levels of checks.** Row checks protect individual records. Table checks catch problems no single row shows, like a feed that suddenly loses half its rows.
- **Rule based score before machine learning.** Simple rules with readable reasons are easy to explain to reviewers and give a baseline that any later model has to beat.
- **Blocking before matching.** Entity resolution only compares sellers that share an address or bank account. That turns 48.5 million comparisons into about 1,100, which is what makes entity resolution practical at Amazon scale.
- **Rules that explain themselves.** Name matching uses edit distance, swapped letters and a nickname map instead of a black box score, and every link stores its evidence, so a reviewer can see why two accounts were joined.
- **Count people, not accounts.** Shared attribute rules now count distinct entities or addresses. A family sharing a laptop is one address, not a device farm.
- **Rings of people, not accounts.** The ring graph uses entities from Step 5 as nodes, so one person with several accounts is never mistaken for a group working together.
- **Time windows on device and IP links.** Sharing alone is weak evidence. Sharing within a few hours is strong. This one condition removed every library computer false alarm.
- **Checkpoint iterative graph jobs.** Label propagation runs a join per pass, and Spark's query plan grows with each one. `localCheckpoint()` cuts the plan every pass so the job doesn't run out of driver memory.
- **Small hand built test data.** Each unit test creates a few rows that isolate one rule. A test like "a household of two is not one person" fails for exactly one reason, which makes failures easy to read.
- **Fail closed on quality.** The quality gate stops the DAG instead of logging a warning. Fraud scores built from half broken data would look trustworthy and be wrong.
- **Range windows for velocity.** Counting signups within 24 hours of each seller uses a Spark window over signup time, so bursts are caught even when they cross midnight.
- **Same code, local or S3.** One environment variable moves the whole lakehouse to S3. There is no separate cloud version of the pipeline to keep in sync.
- **Generate the catalog from the data.** Athena tables are built from the Parquet schemas Spark wrote, and a test checks they match, so a new column can't silently break a query.
- **Test the cloud path without the cloud.** moto stands in for S3 in CI, and Spark stands in for Athena's SQL. That catches most mistakes for free, and the README is clear about what still needs a real account.
- **Guardrails before the first query.** Public access is blocked, data is encrypted, scans are limited per query and old files expire, all set up by the script rather than remembered by hand.
- **Each layer reads from the layer below on disk.** Any stage can be rerun on its own without rerunning the whole pipeline.

## Roadmap

- [x] **Step 1:** Basic pipeline: generator, bronze, silver, gold
- [x] **Step 2:** Plant fraud patterns in the generator (shared bank accounts, near duplicate names, many signups from one device)
- [x] **Step 3:** Seller risk features in gold (shared attribute counts, signup speed, risk score)
- [x] **Step 4:** Data quality checks with a quarantine table and run report
- [x] **Step 5:** Entity resolution to link records from the same real person
- [x] **Step 6:** Fraud ring detection through shared attributes
- [x] **Step 7:** Unit tests and an Airflow DAG
- [x] **Step 8:** AWS-ready: S3 storage, Glue Catalog and Athena tables, setup and teardown scripts, IAM policies (tested in CI against a local S3 stand-in, not deployed to a real account)

All data is synthetic and generated with Faker. No real people or businesses are included.
