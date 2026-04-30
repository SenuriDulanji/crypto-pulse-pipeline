# 🚀 Crypto Pulse Pipeline

## 📌 Overview

The **Crypto Pulse Pipeline** is an ETL system built using **Apache Airflow** that collects, processes, validates, and stores real-time cryptocurrency market data from the **CoinGecko API**.

It also performs **historical trend analysis**, stores structured data in **PostgreSQL**, and archives snapshots for offline analysis.

---

## ⚙️ Features

### 📥 Data Extraction

* Fetches real-time crypto market data from CoinGecko API
* Retrieves top 50 cryptocurrencies in a single request
* Uses Airflow HTTP Hooks for API integration

### 🔄 Data Transformation

* Extracts only relevant financial fields
* Renames and standardizes columns
* Converts timestamps to proper datetime format

### ✅ Data Validation

* Ensures no missing or invalid values
* Checks for:

  * Valid coin IDs
  * Positive prices
  * Valid market cap rank
* Prevents bad data from entering the database

### 🗄️ Data Storage (PostgreSQL)

* Stores structured crypto market data
* Uses **upsert (ON CONFLICT)** to avoid duplicates
* Maintains historical records using timestamp-based keys

### 📊 Trend Analysis

* Compares current vs previous market snapshots
* Tracks:

  * Price change
  * Rank movement
  * Market trends (Climbing / Falling / Stable / New Entry)
* Stores insights in `crypto_trends` table

### 📁 Data Archival

* Saves CSV snapshots locally
* Creates time-stamped historical backups

### 📈 Reporting

* Generates live database statistics:

  * Total records
  * Average crypto price
  * Data quality summary

---

## 🧱 Tech Stack

* Apache Airflow
* Python (Pandas)
* PostgreSQL
* CoinGecko API
* Docker (Astro CLI setup)

---

## 📁 Project Structure

```
crypto-pulse-pipeline/
│
├── dags/
│   └── crypto_pulse_pipeline.py   # Main ETL DAG
│
├── include/
│   └── crypto_archive_*.csv       # Archived snapshots
│
├── plugins/
├── tests/
├── docker-compose.yml
├── Dockerfile
├── requirements.txt
└── README.md
```

---

## 🔁 DAG Workflow

### Main Pipeline Flow:

```
Extract → Transform → Validate → Create Tables → Load → Analyze → Archive
```
![AirFlow UI](image.png)

### Parallel Tasks after Load:

* 📊 Generate Quality Report
* 📉 Compare Historical Data
* 📦 Archive CSV Snapshot

### Failure Handling:

* Dedicated failure handler task logs pipeline issues

---

## ⏱️ Scheduling

* Runs every **hour**
* No backfill (`catchup=False`)
* 15-minute DAG timeout

---

## 🗃️ Database Schema

### 📌 crypto_prices

Stores latest + historical crypto snapshots

| Column                      | Type      |
| --------------------------- | --------- |
| id                          | TEXT      |
| symbol                      | TEXT      |
| market_cap_rank             | INT       |
| price_usd                   | NUMERIC   |
| market_cap                  | BIGINT    |
| total_volume                | BIGINT    |
| price_change_percentage_24h | NUMERIC   |
| circulating_supply          | NUMERIC   |
| last_updated_at             | TIMESTAMP |

---

### 📌 crypto_trends

Stores market movement insights

| Column           | Type      |
| ---------------- | --------- |
| id               | TEXT      |
| symbol           | TEXT      |
| price_change_usd | NUMERIC   |
| rank_change      | INT       |
| trend_type       | TEXT      |
| captured_at      | TIMESTAMP |

---

## 📊 Example Insights Generated

* Bitcoin: Price increased by $1200, Rank stable
* Ethereum: Rank improved → Climbing trend
* Altcoins: Mixed volatility detected

---

## 📌 Airflow Requirements

### Connections Required:

* `coingecko_api` → HTTP connection
* `crypto_pulse_vault` → PostgreSQL connection

---

## 🧪 Running the Project

### 1. Start Airflow

```bash
astro dev start
```

### 2. Open UI

```
http://localhost:8080
```

### 3. Enable DAG

* Enable `crypto_pulse_pipeline`

### 4. Trigger manually (optional)

* Click “Trigger DAG”

---

## 📦 Key Concepts You Implemented (Important 🚀)

This project now demonstrates:

* ETL pipeline design
* API integration
* Data validation system
* Time-series database storage
* Trend analytics engine
* Data warehousing basics
* Production-style logging
* Trigger rules & orchestration

---

## 📌 Future Improvements

* Add dashboard (Streamlit / Dash)
* Add real-time alerts (price drop/increase)
* Deploy to cloud (AWS / GCP)
* Add machine learning price prediction

---

## 👨‍💻 Author

P.S.Dulanji
Computer Science Student | Data Engineering & AI Enthusiast
