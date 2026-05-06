# weather-etl-pipeline
End-to-end ETL pipeline using Databricks, PySpark, Delta Lake, SQL and Airflow
# 🌤️ Weather ETL Pipeline

End-to-end data pipeline built with modern data engineering tools.

## 🏗️ Architecture
```
Open-Meteo API → Databricks (PySpark) → Delta Lake → SQL Analytics → Airflow
```

## 🛠️ Tech Stack
- **Databricks** — Unified analytics platform
- **PySpark** — Distributed data processing
- **Delta Lake** — ACID transactions & time travel
- **SQL** — Analytics & reporting
- **Apache Airflow** — Pipeline orchestration
- **AWS S3** — Cloud storage (production)
- **GitHub** — Version control

## 📁 Project Structure
```
weather-etl-pipeline/
├── 00_test_connection.py   # Volume & path setup
├── 01_api_ingestion.py     # API fetch & raw storage
├── 02_bronze_layer.py      # Raw JSON → Delta
├── 03_silver_layer.py      # Clean & validate
├── 04_gold_layer.py        # Aggregations & SQL tables
└── dags/
    └── weather_etl_dag.py  # Airflow DAG
```

## 🔄 Pipeline Layers
| Layer | Description |
|---|---|
| **Bronze** | Raw hourly data from API |
| **Silver** | Cleaned, validated, deduplicated |
| **Gold** | Daily & weekly aggregations |

## 🚀 How to Run
1. Run `00_test_connection` to verify setup
2. Run `01_api_ingestion` to fetch fresh data
3. Run `02_bronze_layer` → `03_silver_layer` → `04_gold_layer`
4. Query `weather_db.daily_weather_summary` for insights
