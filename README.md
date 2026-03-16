# ⚡ Real-Time Inventory Management System
### Serverless Event-Driven Data Pipeline on AWS

<div align="center">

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
