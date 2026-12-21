# 🌦️ Azure Weather Lakehouse Pipeline — Medallion Architecture

End-to-end weather data pipeline that ingests live weather data for multiple cities from OpenWeather API, transforms it through Bronze → Silver → Gold layers in Databricks, and serves it to Power BI for analytics.

Built with **Azure Data Factory, Azure Databricks, Delta Lake, ADLS Gen2 & Power BI.**

---

## 📊 What It Does

Every hour, the pipeline:
1. Fetches current weather for 5+ cities from OpenWeather API
2. Stores raw JSON in Bronze (ADLS Gen2)
3. Cleans, flattens & validates it in Silver
4. Aggregates daily averages & trends in Gold
5. Power BI reads Gold for live dashboard

**Cities tracked:** Lagos, Abuja, Kano, London, New York


**Dashboard answers:**
- Which city is hottest / coldest right now?
- 7-day temperature trend per city
- Humidity vs Temperature correlation
- Daily average temperature by city

---

## 🎯 Problem Statement & Solutions

Basic data pipelines often break down when moving into production. This project solves four core data engineering challenges:

-  **Rigid Ingestion:** Hardcoding cities slows down scaling. 
Solution: A CSV control list  (`metadata/cities.csv`) drives dynamic pipeline loops so new locations can be added without modifying code.

-  **Exposed Credentials:** Storing API keys inside scripts creates security risks. 
Solution: Passwords stay locked in a central vault and are fetched securely at runtime via managed identities.

-  **Messy & Duplicate Data:** Nested API responses and repeated runs create messy tables. Solution: Automated Spark transformations flatten files, enforce schemas, and merge records to prevent duplicates.

-  **Slow Reporting:** Querying raw JSON degrades dashboard speed. Solution: A dimensional Star Schema with pre-built weather alert flags powers fast visual slicing.


## 🏗️ Architecture Overview

OpenWeather API
      ↓
Azure Data Factory (Web + Lookup + ForEach + Copy)
      ↓
ADLS Gen2 - Bronze (Raw JSON)
      ↓
Databricks - Bronze → Silver (Cleaned Delta)
      ↓
Databricks - Silver → Gold (Aggregated Delta)
      ↓
Power BI (Live Dashboard)

---

## 🔄 Pipeline Flow

### 1. Ingestion - ADF Pipeline: `Weather_Ingestion_Pipeline`

| Activity | Type | What it does |
| :--- | :--- | :--- |
| `Get_Api_Key` | Web | Gets OpenWeather API key from Key Vault |
| `Lookup_cities` | Lookup | Reads list of cities from config file |
| `ForEach_city` | ForEach | Loops through each city |
| `Copy data1` | Copy Data | Calls API per city → Writes raw JSON to Bronze |

**ADLS Path:** `abfss://bronze@<storage>.dfs.core.windows.net/weather/raw/YYYY/MM/DD/HH/city.json`

### 2. Transformation - Databricks Notebooks

**Notebook 1: `bronze_to_silver`**
- Reads raw JSON from Bronze
- Flattens `main.temp`, `main.humidity`, `weather[0].description`, `wind.speed`
- Converts Kelvin → Celsius
- Adds `ingestion_timestamp`, `city_id`
- Writes to Silver Delta table

**Notebook 2: `silver_to_gold`**
- Reads Silver
- Aggregates: Daily Avg Temp, Max Temp, Min Temp, Avg Humidity per city
- Writes to Gold Delta table for Power BI

**Dependency:** `silver_to_gold` is blocked until `bronze_to_silver` succeeds. Bronze must finish before Silver → Gold.

### 3. Serving - Power BI
Power BI connects directly to Gold Delta table via Databricks SQL connector. Refresh: Hourly.

---

## ✅ Data Quality Checks

I don't just clean data, I prove its clean. These checks run in  `01_bronze_to_silver.ipynb` and fail the pipeline if they don't pass.

**What if API returns null tempertaure?**
Rows with null `temperature` are quarantined to `silver_quarantine` and never reach Gold. The pipeline fails fast instead of letting bad data reach Power BI.

**What if city name changes?**
I never join on `city_name`. `city_id` is the stable key. if the name changes from "Lagos" to "Lagos State", the `city_id` stays the same, so no duplicates.

- **Null check:** `temperature` and `humidity` must never be null
- **Duplicate check:** 1 record per `city_id + timestamp` - no duplicates
- **Range check:** `temperature` must be between -20°C and 60°C
- **Row count validation:** Bronze vs Silver count is logged on every run - we know exactly how many rows were dropped and why
- 

## 🔁 Reliability & Failure Handling
 **What happens if OpenWeather API is down at 2am?**
 
 The pipeline doesn't just die silently
 
- **ADF Retry Policy:** 3 retries, 30s interval on Web (API) + Copy activities, Timeout 0.01:00:00 (1 hour)
- **Idempotent Loads:** Delta MERGE ensures re-running after a failure doesn't duplicate data
- **Alerting:** Azure Monitor alerts on Failed Pipeline Runs → Email notification
- **Quarantine:** Rows failing DQ checks go to silver_quarantine table for investigation, not dropped silently
- **Dependency Handling:** silver_to_gold stays Blocked until bronze_to_silver succeeds

## 🛠️ Tech Stack 

| Layer | Technology |
| :--- | :--- |
| **Ingestion** | Azure Data Factory (Web, Lookup, ForEach, Copy) |
| **Storage** | Azure Data Lake Storage Gen2 (ADLS) |
| **Processing** | Azure Databricks (PySpark, Serverless Compute) |
| **Format** | Delta Lake (Bronze / Silver / Gold) |
| **Secrets** | Azure Key Vault |
| **Orchestration** | ADF Triggers (Hourly) + Databricks Workflows |
| **Visualization** | Power BI |
| **Monitoring** | Azure Monitor + ADF Alerts |

- **Data Modeling & BI:** Kimball Star Schema (dim_city, dim_date, fact_weather_hourly) & Power BI Desktop


## 📊 Dimensional Data Model (Gold Layer)

- **City Dimension (`dim_city`):** Stores unique city identifiers, names, countries, and coordinates.

- **Date Dimension (`dim_date`):** Breaks timestamps into year, month, day, and hour attributes for time-based filtering.

- **Hourly Weather Fact `fact_weather_hourly`):** Links to both dimensions and tracks temperature, humidity, wind speed, and derived alert flags (such as extreme heat warnings, high wind alerts, and overall comfort levels).


## 📂 Repository Structure

```text
├── adf/
│   └── Weather_Ingestion_Pipeline.json
├── databricks/
│   ├── bronze_to_silver.ipynb
│   ├── silver_to_gold.ipynb
│   └── 00_data_quality_checks.py
├── powerbi/
│   └── Weather_Dashboard.pbix
├── README.md
```

## 🚀 How To Run It

1. **Deploy ADF Pipeline:** Import<br>
   `adf/Weather_Ingestion_Pipeline.json` into ADF
2. **Set Key Vault:** Store OpenWeather API key in Key Vault as<br>
   `OpenWeather-API-Key`
3. **Run Databricks:** Attach bronze_to_silver and silver_to_gold to Serverless Compute and Run
4. **AllConnect Power BI:** Connect to Databricks SQL → Gold table → Refresh

## 📈 Sample Gold Table

| date | city | avg_temp_c |
| :--- | :--- | :--- |
| 2026-05-01 | Lagos | 29.5 |
| 2026-05-01 | Abuja | 31.2 |
| 2026-05-01 | London | 14.2 |

## 📈 Dashboard Preview

Open `powerbi/skypulse_weather_dashboard.pbix` in Power BI Desktop to explore the interact.





