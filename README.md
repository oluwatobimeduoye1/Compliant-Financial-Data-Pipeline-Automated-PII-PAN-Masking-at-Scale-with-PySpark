# Compliant Financial Data Pipeline
## Automated PII & PAN Masking at Scale with PySpark

A production-grade PySpark ETL pipeline that ingests one million bank transaction records, enforces PCI DSS and HIPAA compliance through automated data masking, and delivers a clean dimensional model ready for analytics — with no sensitive data ever written to disk in plaintext.

---

## Business Context

NugaBank processes millions of transactions daily across a global customer base spanning dozens of currencies and countries. The data engineering team is responsible for making transaction data available to downstream consumers — analytics, reporting, and ML teams — while ensuring no customer's personal or financial details are ever exposed in an unprotected form.

This pipeline solves three problems the bank faced:

1. **Raw data quality** — roughly 10% of records across most columns arrive with nulls due to upstream system gaps, causing downstream queries and dashboards to fail or return misleading results.
2. **Compliance exposure** — the raw dataset contains full credit card numbers (PANs), IBANs, full names, addresses, emails, and phone numbers in plaintext. Sharing that data with analytics teams without masking violates PCI DSS and HIPAA obligations.
3. **No structured data model** — the raw flat file mixes transaction facts with customer identity and account metadata, making it difficult for different teams to query only what they need.

---

## Pipeline Architecture

```
Raw CSV (1,000,000 rows)
         │
         ▼
  ┌──────────────┐
  │   EXTRACT    │  Load CSV with schema inference via PySpark
  └──────┬───────┘
         │
         ▼
  ┌──────────────┐
  │ TRANSFORM 1  │  Null handling — fill safe defaults, drop unauditable rows
  └──────┬───────┘
         │
         ▼
  ┌──────────────┐
  │ TRANSFORM 2  │  PCI DSS masking — Credit_Card_Number, IBAN
  └──────┬───────┘
         │
         ▼
  ┌──────────────┐
  │ TRANSFORM 3  │  HIPAA masking — Name, Email, Phone, Address
  └──────┬───────┘
         │
         ▼
  ┌──────────────┐
  │ TRANSFORM 4  │  Dimensional split — fact_transactions / dim_customers / dim_accounts
  └──────┬───────┘
         │
         ▼
  ┌──────────────┐
  │   VALIDATE   │  Quality checks — row count, zero plaintext PAN/PII
  └──────┬───────┘
         │
         ▼
  ┌──────────────┐
  │     LOAD     │  Write three masked output tables to storage
  └──────────────┘
```

---

## Dataset

| Property | Value |
|----------|-------|
| Source | `DATA_SET/nuga_bank_transactions.csv` |
| Raw rows | 1,000,000 |
| Columns | 23 |
| Null rate | ~10% across most columns |
| Cleaned rows | 899,679 (rows dropped where `Last_Updated` is null) |

### Column inventory

| Column | Type | Sensitive | Standard |
|--------|------|-----------|----------|
| Transaction_Date | timestamp | No | — |
| Amount | double | No | — |
| Transaction_Type | string | No | — |
| Customer_Name | string | **Yes** | HIPAA #1 |
| Customer_Address | string | **Yes** | HIPAA #3 |
| Customer_City | string | No | — |
| Customer_State | string | No | — |
| Customer_Country | string | No | — |
| Company | string | No | — |
| Job_Title | string | No | — |
| Email | string | **Yes** | HIPAA #5 |
| Phone_Number | string | **Yes** | HIPAA #4 |
| Credit_Card_Number | long | **Yes** | PCI DSS |
| IBAN | string | **Yes** | PCI DSS |
| Currency_Code | string | No | — |
| Random_Number | double | No | — |
| Category | string | No | — |
| Group | string | No | — |
| Is_Active | string | No | — |
| Last_Updated | timestamp | No | — |
| Description | string | No | — |
| Gender | string | No | — |
| Marital_Status | string | No | — |

---

## Compliance Strategy

### PCI DSS — Payment Card Industry Data Security Standard

PCI DSS Requirement 3.5 prohibits storing Primary Account Numbers (PANs) in plaintext. Both `Credit_Card_Number` and `IBAN` are PANs and are masked in-flight before any output is written.

| Field | Before | After | Technique |
|-------|--------|-------|-----------|
| `Credit_Card_Number` | `4761202519057` | `****-****-****-9057` | Last 4 digits retained via `substring` |
| `IBAN` | `GB98RBPP09028527150055` | `GB**************0055` | Country code + last 4 retained via `concat` / `substring` |

### HIPAA — Health Insurance Portability and Accountability Act

HIPAA Safe Harbor (45 CFR §164.514(b)) requires 18 categories of personal identifiers to be removed or de-identified. The pipeline masks all four identifier fields present in this dataset.

| Field | HIPAA Category | Before | After | Technique |
|-------|---------------|--------|-------|-----------|
| `Customer_Name` | #1 Names | `James Neal` | `J**** N***` | Python UDF — first initial per name part |
| `Customer_Address` | #3 Geographic (street) | `54912 Holmes Lodge Suite 720` | `[REDACTED]` | Full redaction via `lit` |
| `Email` | #5 Email addresses | `michellelynch@example.com` | `****@example.com` | Regex — local part replaced |
| `Phone_Number` | #4 Telephone numbers | `(497)554-3317` | `(***)***-3317` | Regex lookahead — last 4 digits retained |

`Customer_City`, `Customer_State`, and `Customer_Country` are retained. HIPAA Safe Harbor permits geographic data at state level and above.

---

## Dimensional Output Model

After masking, the cleaned flat file is split into three purpose-built tables. Each table gets a surrogate key so downstream joins never use a card number, IBAN, name, or email as a join key.

### fact_transactions
Financial facts only. No PII. Safe to share with any analyst.

| Column | Description |
|--------|-------------|
| Transaction_ID | Surrogate key |
| Transaction_Date | Full timestamp |
| Year / Month / Day | Extracted for time-series analytics |
| Amount | Transaction value |
| Transaction_Type | Deposit or Withdrawal |
| Currency_Code | ISO currency code |
| Category / Group | Transaction classification |
| Is_Active | Record active flag |
| Last_Updated | Audit timestamp |
| Description | Free-text transaction note |
| Random_Number | Supplementary numeric field |

### dim_customers
Masked customer identity. HIPAA-compliant.

| Column | Masked? |
|--------|---------|
| Customer_ID | Surrogate key |
| Customer_Name | ✅ `J**** N***` |
| Customer_Address | ✅ `[REDACTED]` |
| Customer_City | Retained |
| Customer_State | Retained |
| Customer_Country | Retained |
| Email | ✅ `****@example.com` |
| Phone_Number | ✅ `(***)***-3317` |
| Gender | Retained |
| Marital_Status | Retained |
| Job_Title | Retained |
| Company | Retained |

### dim_accounts
Masked payment identifiers. PCI DSS-compliant.

| Column | Masked? |
|--------|---------|
| Account_ID | Surrogate key |
| Credit_Card_Number | ✅ `****-****-****-9057` |
| IBAN | ✅ `GB**************0055` |
| Currency_Code | Retained |
| Is_Active | Retained |

---

## Credential & Secret Management

No file paths, database credentials, or personal identifiers appear in source code. All environment-specific values are stored in a `.env` file that is excluded from version control.

```
Spark_job/
├── .env              # Your real values — gitignored, never committed
└── .env.example      # Template showing required keys — safe to commit
```

Required keys in `.env`:

```bash
# Path to the raw transaction CSV on your machine
NUGA_BANK_CSV_PATH=/path/to/DATA_SET/nuga_bank_transactions.csv

# Output directory for the three masked tables
NUGA_BANK_OUTPUT_PATH=/path/to/DATA_SET/

# Database credentials (if loading output to a database)
# DB_HOST=localhost
# DB_PORT=5432
# DB_NAME=nugabank
# DB_USER=your_db_username
# DB_PASSWORD=your_db_password
```

---

## Tech Stack

| Tool | Version | Role |
|------|---------|------|
| Python | 3.13 | Runtime |
| PySpark | 4.3.0 | Distributed data processing |
| Apache Spark | 4.3.0 | Execution engine |
| Java JDK | 17 | Spark runtime dependency |
| python-dotenv | — | Environment variable management |
| SQLAlchemy | — | Database connectivity layer |
| Anaconda | — | Environment management |

---

## Project Structure

```
Spark_job/
├── DATA_SET/                                    # Gitignored — raw and output data
│   ├── nuga_bank_transactions.csv               # Raw source (1M rows, plaintext PII)
│   ├── fact_transactions/                       # Masked output — financial facts
│   ├── dim_customers/                           # Masked output — customer identity
│   └── dim_accounts/                            # Masked output — payment identifiers
├── masking.ipynb                                # Compliance pipeline notebook (published)
├── .env.example                                 # Credential template (published)
├── .env                                         # Real credentials (gitignored)
└── README.md                                    # This file
```

> `etl.ipynb` is excluded from version control because its saved cell outputs contained personal system information (hostname, IP address, plaintext PII in `describe()` output). `masking.ipynb` is the published notebook — it has no saved outputs and loads all paths from `.env`.

---

## Running the Project

### Prerequisites

- Java JDK 17: `/Library/Java/JavaVirtualMachines/jdk-17.jdk/Contents/Home`
- Anaconda with PySpark 4.3.0 installed
- Raw CSV placed in your `DATA_SET/` folder
- `python-dotenv` installed: `pip install python-dotenv`

### Setup

```bash
# 1. Copy the environment template
cp .env.example .env

# 2. Fill in your paths
#    Open .env and set NUGA_BANK_CSV_PATH and NUGA_BANK_OUTPUT_PATH

# 3. Launch the compliance notebook
jupyter notebook masking.ipynb
```

Run all cells top to bottom. The key cells to review:

| Section | What it shows |
|---------|--------------|
| Section 4 | Raw plaintext data loaded — the "before" state |
| Section 5 | Null counts per column |
| Section 8 | Side-by-side before/after for all 6 sensitive fields |
| Section 9 | The three output tables built and previewed |
| Section 10 | Quality checks — all three must print PASS |
| Section 11 | Output written to storage |

---

## Key Engineering Decisions

**Environment variables for all paths and credentials** — no file paths, usernames, IP addresses, or database credentials appear anywhere in source code. All are loaded from `.env` at runtime using `python-dotenv`. This prevents personal system details from being committed to version control.

**Null handling before masking** — roughly 10% of records have nulls in most columns. String columns are filled with `'unknown'` and numeric columns with `0` before masking runs. This prevents masking functions from crashing on null inputs and keeps the row count predictable.

**Masking applied in-flight** — the masking transformations execute between the clean step and the write step. No sensitive data is ever written to disk in plaintext, in any form.

**UDF for name masking** — PySpark's built-in string functions operate at fixed positions and cannot handle variable-length multi-part names. A Python UDF splits each name on spaces and applies initial-preservation to each part independently, handling all name formats correctly.

**Regex lookahead for phone masking** — the pattern `[\d](?=.*\d{4})` masks every digit that is not one of the final four without touching formatting characters (parentheses, dashes, dots), preserving the number's visual structure.

**Surrogate keys on all output tables** — `monotonically_increasing_id()` generates a unique key per row on each table. Downstream joins use these keys rather than card numbers, IBANs, or names, so no PII ever acts as a join key.

**`describe()` restricted to safe columns** — running `describe()` across all columns writes min/max credit card numbers into the notebook's saved cell output. This pipeline restricts `describe()` to a named list of non-sensitive columns, eliminating that leak.

**Saved cell outputs cleared before publishing** — `jupyter nbconvert --ClearOutputPreprocessor.enabled=True` was run on `masking.ipynb` before the notebook was committed, ensuring no hostname, IP address, or personal data is embedded in the published output.

**Three-table dimensional model** — splitting the flat file into `fact_transactions`, `dim_customers`, and `dim_accounts` lets different teams access only the data relevant to their role. Analytics teams query the fact table with no exposure to identity data.

---

## Automated Quality Checks

Before any output is written, three checks run and must all pass:

| Check | What it verifies |
|-------|-----------------|
| Row count integrity | `fact_transactions`, `dim_customers`, and `dim_accounts` each contain exactly 899,679 rows — matching the cleaned source count |
| Zero plaintext PANs | No value in `Credit_Card_Number` matches the pattern `^\d{13,19}$` (a real unmasked card number) |
| Zero plaintext IBANs | No value in `IBAN` matches the pattern `^[A-Z]{2}[0-9]{2}[A-Z0-9]{11,30}$` (a real unmasked IBAN) |

---

## What is and is not Published to GitHub

| File | Published | Reason |
|------|-----------|--------|
| `masking.ipynb` | ✅ Yes | Outputs cleared, no paths or credentials in code |
| `.env.example` | ✅ Yes | Template only — no real values |
| `README.md` | ✅ Yes | No personal details |
| `etl.ipynb` | ❌ No | Gitignored — saved outputs contained hostname, IP, and PII |
| `.env` | ❌ No | Gitignored — contains real file paths |
| `DATA_SET/*.csv` | ❌ No | Gitignored — raw and output data files |
