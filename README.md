# ⚡ Real-Time Inventory Management System
### Serverless Event-Driven Data Pipeline on AWS

<div align="center"># 🛍️ Customer Behavior Analytics Platform
### Clickstream Analytics & Customer Insights Pipeline on AWS

---

## 📖 Project Overview

This project builds a **Customer Behavior Analytics Platform** that processes raw clickstream data from an e-commerce website, transforms it into meaningful insights, and delivers analytics covering customer journeys, conversion funnels, retention cohorts, and product affinity.

Unlike Project 1 (batch ETL) and Project 2 (real-time inventory), this project focuses on **semi-structured JSON event data** and **behavioral analytics** — answering *how* customers interact with a platform, not just *what* they bought.

---

## 🏗️ Architecture

```
[ Kaggle Dataset: RetailRocket (2.7M Events) ]
            ⬇️ (Raw JSON / CSV Upload)
[ Amazon S3 — Raw Zone ]
     s3://your-bucket/raw/clickstream/
            ⬇️ (PySpark Ingestion & Schema Validation)
[ Amazon EC2 (t2.micro) — PySpark Processing ]
     ├── Sessionization Logic (30-min gap rule)
     ├── Funnel Analysis
     ├── Cohort Analysis
     └── Product Affinity (FP-Growth)
            ⬇️ (Transformed Parquet Files)
[ Amazon S3 — Processed Zone ]
     s3://your-bucket/processed/analytics/
            ⬇️ (Load to Warehouse)
[ Amazon RDS — PostgreSQL ]
     ├── sessions              (Sessionized events)
     ├── funnel_analysis       (Conversion stages)
     ├── cohort_retention      (Monthly retention rates)
     └── product_affinity      (Frequent item pairs)
            ⬇️ (Analytical Queries)
[ Amazon Athena — Ad-hoc SQL on S3 ]
```

---

## 🛠️ Tech Stack

| Component        | Technology                          |
|------------------|-------------------------------------|
| Language         | Python 3.9+                         |
| Big Data Engine  | PySpark 3.x                         |
| Cloud Storage    | Amazon S3                           |
| Compute          | Amazon EC2 (t2.micro)               |
| Database         | Amazon RDS (PostgreSQL)             |
| Ad-hoc Queries   | Amazon Athena                       |
| Key Libraries    | `pyspark`, `boto3`, `pandas`, `pg8000` |
| Data Format      | JSON (raw events), Parquet (processed) |

---

## 📂 Project Structure

```
Customer-Behavior-Analytics-Platform/
│
├── scripts/
│   ├── 01_ingest_clickstream.py        # S3 upload + schema validation
│   ├── 02_sessionize_events.py         # PySpark sessionization logic
│   ├── 03_funnel_analysis.py           # Conversion funnel calculations
│   ├── 04_cohort_analysis.py           # Monthly retention cohort queries
│   ├── 05_product_affinity.py          # FP-Growth market basket analysis
│   └── 06_load_to_postgres.py         # Load processed data to RDS
│
├── sql_queries/
│   ├── create_tables.sql               # PostgreSQL schema definitions
│   ├── funnel_analysis.sql             # Funnel conversion SQL
│   ├── cohort_retention.sql            # Cohort retention rate SQL
│   └── customer_journey.sql           # Journey mapping queries
│
├── data/
│   └── sample_events.json              # Sample event data (10K rows)
│
├── requirements.txt
└── README.md
```

---

## 📊 Datasets Used

| Dataset | Source | Size | Description |
|---------|--------|------|-------------|
| RetailRocket E-Commerce Dataset | [Kaggle](https://www.kaggle.com/datasets/retailrocket/ecommerce-dataset) | 2.7M events | Real visitor events: view, addtocart, transaction |
| E-Commerce Events — Cosmetics Shop | [Kaggle](https://www.kaggle.com/datasets/mkechinov/ecommerce-events-history-in-cosmeticsshop) | ~2M events | Additional event types for cross-validation |

**Event Types in Dataset:**

| Event | Meaning |
|-------|---------|
| `view` | Visitor viewed a product page |
| `addtocart` | Visitor added item to cart |
| `transaction` | Visitor completed a purchase |

---

## 🚀 Key Features Built

### 1. 🔗 Sessionization
Groups a visitor's events into sessions using a **30-minute inactivity gap rule**. A new session begins when more than 30 minutes pass between consecutive events from the same visitor.

```python
# PySpark window function approach
window_spec = Window.partitionBy("visitor_id").orderBy("timestamp")
sessionized_df = events_df \
    .withColumn("time_diff_minutes",
        (unix_timestamp("timestamp") - unix_timestamp(lag("timestamp").over(window_spec))) / 60) \
    .withColumn("new_session", when(col("time_diff_minutes") > 30, 1).otherwise(0)) \
    .withColumn("session_id",
        concat(col("visitor_id"), lit("_"), sum("new_session").over(window_spec)))
```

---

### 2. 🔽 Funnel Analysis
Tracks how visitors progress through defined stages and calculates **drop-off rates** at each step.

```
view  →  addtocart  →  transaction
 100%       ~8.5%          ~2.1%
```

---

### 3. 📅 Cohort Retention Analysis
Groups users by their **first visit month** and tracks what percentage return in subsequent months.

```sql
-- Month 0 = 100% (acquisition month)
-- Month 1 = % who returned in the next month
-- Month 3 = % still active after 3 months
```

---

### 4. 🛒 Product Affinity (Market Basket Analysis)
Uses **FP-Growth** (PySpark MLlib) to identify products frequently viewed/purchased together. Powers cross-sell recommendations.

---

### 5. 🗺️ Customer Journey Mapping
Analyzes the most common navigation paths across sessions — identifying where users go before purchasing and where they typically drop off.

---

## ⚙️ How to Run This Project

### Prerequisites
- AWS Account (Free Tier)
- Python 3.9+ and Java 8+ (for PySpark)
- EC2 instance (t2.micro) with PySpark installed

### Step 1: Download the Dataset
Download the RetailRocket dataset from Kaggle and place CSV/JSON files in the `data/` folder.

### Step 2: Upload Raw Data to S3
```bash
python scripts/01_ingest_clickstream.py
```

### Step 3: Run Sessionization
```bash
python scripts/02_sessionize_events.py
```

### Step 4: Run All Analytics
```bash
python scripts/03_funnel_analysis.py
python scripts/04_cohort_analysis.py
python scripts/05_product_affinity.py
```

### Step 5: Load to PostgreSQL
```bash
python scripts/06_load_to_postgres.py
```

### Step 6: Query in Athena
Point Athena at your S3 processed zone and run the queries from `sql_queries/`.

---

## 📈 Sample Output

### Funnel Conversion Rates
```
Stage             Users       Conversion
─────────────────────────────────────────
View              1,407,580      100.0%
Add to Cart         119,756        8.5%
Transaction          28,148        2.0%
```

### Cohort Retention (Month-over-Month)
```
Cohort      M+0    M+1    M+2    M+3
──────────────────────────────────────
2015-05    100%   12.4%   8.1%   5.9%
2015-06    100%   11.8%   7.6%   5.2%
2015-07    100%   13.1%   8.9%   6.4%
```

### Top Product Pairs (Affinity)
```
Product A     Product B        Support   Confidence
────────────────────────────────────────────────────
Item #213     Item #1458        0.032      0.74
Item #472     Item #883         0.028      0.69
```

---

## 🐛 Challenges & Solutions

| Challenge | Solution |
|-----------|----------|
| Large JSON files slow to process | Converted raw events to **Parquet** format for 5–10x faster reads |
| Out-of-order events breaking sessions | Used `orderBy("timestamp")` before window functions |
| Memory errors on t2.micro with 2.7M rows | Enabled **PySpark adaptive query execution** + data sampling for testing |
| Cold-start problem in funnel (new visitors with 1 event) | Filtered sessions with `session_event_count >= 2` before funnel analysis |

---

## 💡 Interview Talking Points

> **"What is this project about?"**
> This project builds a customer behavior analytics platform that processes 2.7 million raw clickstream events from a real e-commerce site. I implemented sessionization using PySpark window functions, built conversion funnel analysis to identify drop-off points, cohort-based retention analysis to track customer loyalty over time, and market basket analysis using FP-Growth to find products frequently viewed together.

> **"What was the hardest part?"**
> Sessionization — correctly assigning session IDs to events using time-gap logic in PySpark required understanding window functions deeply, especially handling the edge case of a user's very first event having a null time difference.

> **"How does this differ from Project 1 and 2?"**
> Project 1 was batch ETL with structured CSV data. Project 2 was real-time event processing. This project focuses on semi-structured behavioral data and analytical modeling — extracting business insights rather than just moving data.

---

## 🗺️ Learning Roadmap Position

```
✅ Project 1 — End-to-End E-Commerce ETL Pipeline     (Batch Processing, Star Schema)
✅ Project 2 — Real-Time Inventory Management         (Serverless, Event-Driven)
🔄 Project 3 — Customer Behavior Analytics           (Clickstream, PySpark, Behavioral ML)
⏳ Project 4 — Recommendation Engine Pipeline        (ALS, Collaborative Filtering)
```

---

## 👤 Author

**Siddhesh Salve**

[![GitHub](https://img.shields.io/badge/GitHub-Profile-black?logo=github)](https://github.com/)
[![LinkedIn](https://img.shields.io/badge/LinkedIn-Connect-blue?logo=linkedin)](https://linkedin.com/)

![Python](https://img.shields.io/badge/Python-3.12-3776AB?style=for-the-badge&logo=python&logoColor=white)
![AWS Lambda](https://img.shields.io/badge/AWS-Lambda-FF9900?style=for-the-badge&logo=aws-lambda&logoColor=white)
![AWS S3](https://img.shields.io/badge/AWS-S3-569A31?style=for-the-badge&logo=amazon-s3&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15-336791?style=for-the-badge&logo=postgresql&logoColor=white)
![Serverless](https://img.shields.io/badge/Architecture-Serverless-FD5750?style=for-the-badge)
![Status](https://img.shields.io/badge/Status-Complete-28a745?style=for-the-badge)

**A production-style serverless pipeline that processes e-commerce inventory events in real-time — the moment a sale or restock happens, Lambda wakes up, processes the event, and updates the database. Zero servers. Zero manual steps.**

[Architecture](#️-architecture) • [How It Works](#-how-it-works) • [Tech Stack](#️-tech-stack) • [Challenges Solved](#-real-world-challenges--solutions) • [Setup Guide](#️-how-to-run-this-project) • [Results](#-sample-output)

</div>

---

## 📖 Project Overview

### The Problem This Solves

Traditional inventory systems update stock levels in **batches** — once every few hours or once a day. This creates a dangerous window where a product shows as "In Stock" even after the last unit is sold, leading to **overselling**, customer complaints, and cancelled orders.

This project solves that with an **Event-Driven Architecture** — every single sale, return, or restock is processed the instant it happens. Stock levels in the database reflect reality within **seconds** of any transaction.

### How It Differs from Batch Processing

| | Batch Pipeline (Project 1) | Real-Time Pipeline (This Project) |
|---|---|---|
| **Trigger** | Manual / Scheduled cron | Automatic — fires on every file upload |
| **Processing** | Runs once on large files | Runs instantly on each small event |
| **Latency** | Hours to days | Seconds |
| **Architecture** | ETL (Extract → Load → Transform) | Event-Driven (Event → Lambda → DB) |
| **Compute** | Always-running scripts | Serverless — runs only when needed |
| **Cost** | Pay for compute time | Pay only per invocation (nearly free) |

### What This Simulates

A real e-commerce platform where:
- A customer buys a **Laptop** → stock drops by 1 immediately
- A supplier delivers 50 **Keyboards** → stock rises by 50 immediately
- A customer returns a **Mouse** → stock rises by 1 immediately
- Every transaction is logged in a history table for auditing

---

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                     LOCAL DATA GENERATOR                            │
│              scripts/data_generator.py (Python + Faker)             │
│                                                                     │
│  Simulates:  SALE  │  RESTOCK  │  RETURN                           │
│  Generates a JSON event file per transaction                        │
└──────────────────────────────┬──────────────────────────────────────┘
                               │
                               │  boto3 — upload JSON to S3
                               ▼
┌─────────────────────────────────────────────────────────────────────┐
│                   AMAZON S3 — EVENT LANDING ZONE                    │
│                  inventory-stream-siddhesh bucket                   │
│                                                                     │
│  transactions/                                                      │
│    └── txn_20240115_143022_P1001.json   ← each file = one event    │
│    └── txn_20240115_143025_P1002.json                               │
│    └── txn_20240115_143031_P1001.json                               │
│                                                                     │
│  ⚡ S3 Event Notification fires on every .json upload               │
└──────────────────────────────┬──────────────────────────────────────┘
                               │
                               │  S3 Trigger → invokes Lambda instantly
                               ▼
┌─────────────────────────────────────────────────────────────────────┐
│                    AWS LAMBDA — SERVERLESS BRAIN                    │
│                   process-inventory-txn (Python 3.12)               │
│                                                                     │
│  Step 1:  Receive S3 event → extract bucket + key                  │
│  Step 2:  Read JSON file from S3 using boto3                       │
│  Step 3:  Parse: product_id, transaction_type, quantity             │
│  Step 4:  Connect to RDS via SSL (pg8000)                          │
│  Step 5:  UPSERT inventory_stock (update or insert stock level)    │
│  Step 6:  INSERT into inventory_transactions (audit log)           │
│  Step 7:  Return success response                                   │
│                                                                     │
│  Runtime: ~500ms per event  │  Memory: 128MB  │  Timeout: 30s      │
└──────────────────────────────┬──────────────────────────────────────┘
                               │
                               │  pg8000 — SSL connection
                               ▼
┌─────────────────────────────────────────────────────────────────────┐
│                 AWS RDS POSTGRESQL — INVENTORY DATABASE             │
│                                                                     │
│  ┌──────────────────────────┐  ┌──────────────────────────────┐    │
│  │    inventory_stock       │  │   inventory_transactions     │    │
│  │──────────────────────────│  │──────────────────────────────│    │
│  │ product_id  PK           │  │ transaction_id  PK           │    │
│  │ product_name             │  │ product_id      FK           │    │
│  │ current_stock            │  │ transaction_type             │    │
│  │ last_updated             │  │ quantity                     │    │
│  │                          │  │ stock_before                 │    │
│  │ UPSERT on every event    │  │ stock_after                  │    │
│  │ Always shows live stock  │  │ event_timestamp              │    │
│  └──────────────────────────┘  │ s3_source_key                │    │
│                                │                              │    │
│                                │ Immutable audit trail        │    │
│                                └──────────────────────────────┘    │
└─────────────────────────────────────────────────────────────────────┘
```

---

## ⚙️ How It Works

### The Event JSON Format

Every transaction the generator creates looks like this:

```json
{
  "transaction_id": "TXN-2024011514302201",
  "product_id": "P1001",
  "product_name": "Laptop",
  "transaction_type": "SALE",
  "quantity": 1,
  "timestamp": "2024-01-15T14:30:22.143Z",
  "source": "web_store"
}
```

Three transaction types are supported:

| Type | Effect on Stock | Example |
|---|---|---|
| `SALE` | `current_stock - quantity` | Customer buys 2 units |
| `RESTOCK` | `current_stock + quantity` | Supplier delivers 50 units |
| `RETURN` | `current_stock + quantity` | Customer returns 1 unit |

### The UPSERT Logic (Core SQL Pattern)

The key SQL that makes real-time updates work — inserts a new product if it doesn't exist, or updates its stock if it does:

```sql
INSERT INTO inventory_stock (product_id, product_name, current_stock, last_updated)
VALUES (%(product_id)s, %(product_name)s, %(quantity)s, %(timestamp)s)
ON CONFLICT (product_id)
DO UPDATE SET
    current_stock = CASE
        WHEN %(transaction_type)s = 'SALE'    THEN inventory_stock.current_stock - %(quantity)s
        WHEN %(transaction_type)s = 'RESTOCK' THEN inventory_stock.current_stock + %(quantity)s
        WHEN %(transaction_type)s = 'RETURN'  THEN inventory_stock.current_stock + %(quantity)s
    END,
    last_updated = %(timestamp)s;
```

**Why UPSERT?** Because on the first transaction for a product, the row doesn't exist yet — `UPDATE` would silently fail. UPSERT handles both cases (new product + existing product) in one atomic operation.

### Lambda Trigger Flow

```
1. Generator runs locally → creates JSON event file
2. boto3 uploads file to s3://inventory-stream-siddhesh/transactions/
3. S3 fires ObjectCreated event → Lambda invoked within 1 second
4. Lambda reads the event: extracts bucket name and object key
5. Lambda calls s3.get_object() → downloads the JSON
6. Lambda parses JSON → extracts product_id, type, quantity
7. Lambda connects to RDS (SSL) → runs UPSERT + INSERT
8. inventory_stock updated → inventory_transactions logged
9. Lambda returns 200 OK → container kept warm for ~15 min
```

---

## 🛠️ Tech Stack

| Layer | Technology | Why This Choice |
|---|---|---|
| **Language** | Python 3.12 | Lambda native runtime, rich library ecosystem |
| **Event Source** | Amazon S3 | Durable storage + native Lambda trigger support |
| **Compute** | AWS Lambda | Serverless — zero idle cost, auto-scales to 1000 concurrent |
| **Database** | AWS RDS PostgreSQL 15 | ACID transactions, UPSERT support, audit trail |
| **DB Driver** | pg8000 | Pure Python — no C compilation needed on Windows/Lambda |
| **AWS SDK** | boto3 | Read S3 files, interact with AWS services from Python |
| **Data Gen** | Faker | Realistic synthetic product names, transaction volumes |
| **Security** | AWS IAM | Least-privilege role for Lambda — S3 read only |

### Why pg8000 Instead of psycopg2?

`psycopg2` is the standard PostgreSQL driver but requires **C compilation** during installation. On Windows, this often fails without Visual C++ build tools. On Lambda, it fails because the compiled binary must match Lambda's Amazon Linux environment.

`pg8000` is written in **pure Python** — no compilation needed, installs anywhere, runs on Lambda without any extra configuration. It adds ~200ms to the initial connection but this is acceptable for an event-driven pipeline.

---

## 📂 Project Structure

```
Real-Time-Inventory-System/
│
├── lambda_package/                    # Lambda deployment package
│   ├── lambda_function.py             # Core Lambda handler — all processing logic
│   └── pg8000/                        # pg8000 library bundled for Lambda
│       └── (pg8000 source files)
│
├── scripts/                           # Local utility scripts
│   ├── data_generator.py              # Simulates real-time sales, restocks, returns
│   ├── setup_db.py                    # Creates inventory_stock + inventory_transactions tables
│   └── check_inventory.py             # Queries RDS to verify real-time updates
│
├── sql_queries/
│   └── create_inventory_tables.sql    # DDL for both tables with constraints
│
├── requirements.txt                   # Python dependen
