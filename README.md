# 🌦️ Azure Weather Lakehouse Pipeline — Medallion Architecture

An end-to-end, production-style Data Engineering pipeline on Microsoft Azure that ingests live global weather telemetry from the OpenWeather REST API, processes it through a **Medallion Architecture (Bronze → Silver → Gold)** using Delta Lake, and serves a dimensional **Star Schema** to Power BI.


## 🎯 Problem Statement & Solutions

Basic data pipelines often break down when moving into production. This project solves four core data engineering challenges:

-  **Rigid Ingestion:** Hardcoding cities slows down scaling. 
Solution: A CSV control list  (`metadata/cities.csv`) drives dynamic pipeline loops so new locations can be added without modifying code.

-  **Exposed Credentials:** Storing API keys inside scripts creates security risks. 
Solution: Passwords stay locked in a central vault and are fetched securely at runtime via managed identities.

-  **Messy & Duplicate Data:** Nested API responses and repeated runs create messy tables. Solution: Automated Spark transformations flatten files, enforce schemas, and merge records to prevent duplicates.

-  **Slow Reporting:** Querying raw JSON degrades dashboard speed. Solution: A dimensional Star Schema with pre-built weather alert flags powers fast visual slicing.



## 🏗️ Architecture Overview
```text
[OpenWeather REST API] ──▶ [Azure Data Factory (Metadata-Driven ELT)] ──▶ [ADLS Gen2: Bronze (Raw JSON)]
                                      │                                              │
                             [Azure Key Vault]                                       ▼
                            (Managed Identity)                        [Azure Databricks (Serverless PySpark)]
                                                                                     │
                                                                      [ADLS Gen2: Silver (Cleansed Delta)]
                                                                                     │
                                                                      [ADLS Gen2: Gold (Star Schema)]
                                                                                     │
                                                                                     ▼
                                                                      [Unity Catalog & Power BI Dashboard]



```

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

```python
# Example check from the notebook
assert silver_df.filter(col("temperature").isNull()).count() == 0

```


## 🛠️ Tech Stack & Azure Services

- **Orchestration & Ingestion:** Azure Data Factory (ADF) with parameter-driven datasets, Lookup, and ForEach loops

- **Security & Governance:** Azure Key Vault, System-Assigned Managed Identities, and Unity Catalog External Locations (zero hardcoded secrets or storage keys)

- **Data Lake Storage:** Azure Data Lake Storage Gen2 (bronze, silver, gold containers)

- **Compute & Transformation:** Azure Databricks (Serverless Compute), PySpark, and Delta Lake (MERGE upserts & Window deduplication)

- **Data Modeling & BI:** Kimball Star Schema (dim_city, dim_date, fact_weather_hourly) & Power BI Desktop


## 📊 Dimensional Data Model (Gold Layer)

- **City Dimension (`dim_city`):** Stores unique city identifiers, names, countries, and coordinates.

- **Date Dimension (`dim_date`):** Breaks timestamps into year, month, day, and hour attributes for time-based filtering.

- **Hourly Weather Fact `fact_weather_hourly`):** Links to both dimensions and tracks temperature, humidity, wind speed, and derived alert flags (such as extreme heat warnings, high wind alerts, and overall comfort levels).


## 📂 Repository Structure

```text
├── adf/                            # Auto-synced ADF pipelines, datasets & linked services
├── databricks/
│   ├── 01_bronze_to_silver.ipynb   # JSON flattening, schema casting, deduplication & Delta MERGE
│   └── 02_silver_to_gold.ipynb     # Star Schema modeling, derived metrics & Unity Catalog registration
├── metadata/
│   └── cities.csv                  # Control table driving multi-city API ingestion
├── powerbi/
│   └── skypulse_weather_dashboard.pbix
└── docs/                           # Architecture & dashboard screenshots
```


## 🚀 Key Engineering Highlights

1.  **Zero-Secret Security:** ADF authenticates to Azure Key Vault via Managed Identity to retrieve the OpenWeather API key dynamically at runtime, while Databricks accesses ADLS Gen2 through a Unity Catalog Access Connector.

2.  **Metadata-Driven Scalability:** Adding new global cities requires only a new row in cities.csv—zero pipeline code changes needed.

3.  **Idempotent Delta Lake Pipelines:** Implemented Window-based deduplication and Delta MERGE upserts across Silver and Gold layers to prevent duplicate records across scheduled runs.

4. **Dimensional Star Schema:** Modeled dim_city, dim_date, and fact_weather_hourly with derived business flags (heat_alert_flag, high_wind_flag, comfort_category) for fast BI slicing.


## 📈 Dashboard Preview

Open `powerbi/skypulse_weather_dashboard.pbix` in Power BI Desktop to explore the interact.

## 🚀 Setup & Deployment Guide

1. **Provision Storage & Vault:** Create a Data Lake Gen2 account with bronze, silver, and gold containers, plus a Key Vault holding your weather API key.

2. **Configure Security:** Enable a Managed Identity on your Data Factory instance and grant it read access to your Key Vault secrets.

3. **Upload Control File:** Place your target cities CSV inside the metadata container path.

4. **Connect Databricks:** Link your workspace to storage using Unity Catalog external locations and import the two transformation notebooks.

5. **Trigger Pipeline:** Publish your Data Factory pipeline and run a manual or scheduled trigger to populate all three layers.






