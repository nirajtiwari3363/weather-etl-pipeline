from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime, timedelta
import requests
import json
import time
import os

# ── Config ─────────────────────────────────────────────────────
DATABRICKS_HOST  = os.environ.get("DATABRICKS_HOST", "")
DATABRICKS_TOKEN = os.environ.get("DATABRICKS_TOKEN", "")

HEADERS = {
    "Authorization": f"Bearer {DATABRICKS_TOKEN}",
    "Content-Type":  "application/json"
}
#/Workspace/Users/niraj336333@gmail.com/weather-etl-pipeline/02_bronze_layer
NOTEBOOK_PATHS = {
    "bronze": "/Workspace/Users/niraj336333@gmail.com/weather-etl-pipeline/02_bronze_layer",
    "silver": "/Workspace/Users/niraj336333@gmail.com/weather-etl-pipeline/03_silver_layer",
    "gold":   "/Workspace/Users/niraj336333@gmail.com/weather-etl-pipeline/04_gold_layer",
}

# ── Helper: Run Notebook via REST API ──────────────────────────
def run_databricks_notebook(notebook_path: str, **kwargs):
    task_key = notebook_path.split('/')[-1].replace('-', '_')

    payload = {
        "run_name": f"airflow_{task_key}",
        "tasks": [
            {
                "task_key": task_key,
                "notebook_task": {
                    "notebook_path": notebook_path,
                    "source": "WORKSPACE"
                }
            }
        ]
    }

    print(f"📤 Submitting: {notebook_path}")

    response = requests.post(
        f"{DATABRICKS_HOST}/api/2.1/jobs/runs/submit",
        headers=HEADERS,
        json=payload
    )

    print(f"📥 Status: {response.status_code}")
    print(f"📥 Response: {response.text}")

    if response.status_code != 200:
        raise Exception(f"API Error {response.status_code}: {response.text}")

    run_id = response.json()["run_id"]
    print(f"✅ Submitted! Run ID: {run_id}")

    # Poll until completion
    while True:
        status_response = requests.get(
            f"{DATABRICKS_HOST}/api/2.1/jobs/runs/get?run_id={run_id}",
            headers=HEADERS
        )
        run_data = status_response.json()
        state = run_data["state"]
        life_cycle = state["life_cycle_state"]
        print(f"⏳ Status: {life_cycle}")

        if life_cycle in ["TERMINATED", "SKIPPED", "INTERNAL_ERROR"]:
            result = state.get("result_state", "UNKNOWN")

            tasks = run_data.get("tasks", [])
            for task in tasks:
                task_state = task.get("state", {})
                print(f"📋 Task: {task.get('task_key')}")
                print(f"📋 Result: {task_state.get('result_state', 'unknown')}")
                print(f"📋 Error: {task.get('error', 'none')}")

            if result == "SUCCESS":
                print(f"✅ Notebook completed successfully!")
                return run_id
            else:
                raise Exception(f"❌ Notebook failed: {result}")

        time.sleep(15)
# ── Ingestion Function ─────────────────────────────────────────
def ingest_weather_data(**kwargs):
    import requests as req
    from datetime import datetime

    CITIES = {
        "Mumbai":    {"lat": 19.07, "lon": 72.88},
        "Delhi":     {"lat": 28.61, "lon": 77.21},
        "Bangalore": {"lat": 12.97, "lon": 77.59},
        "Chennai":   {"lat": 13.08, "lon": 80.27},
        "Kolkata":   {"lat": 22.57, "lon": 88.36},
    }

    all_data = []
    for city, coords in CITIES.items():
        url = "https://api.open-meteo.com/v1/forecast"
        params = {
            "latitude":      coords["lat"],
            "longitude":     coords["lon"],
            "hourly":        "temperature_2m,relativehumidity_2m,windspeed_10m,precipitation",
            "timezone":      "Asia/Kolkata",
            "past_days":     1,
            "forecast_days": 1
        }
        r = req.get(url, params=params)
        if r.status_code == 200:
            data = r.json()
            data["city"] = city
            data["ingested_at"] = datetime.utcnow().isoformat()
            all_data.append(data)
            print(f"✅ Fetched: {city}")

    output_path = f"/tmp/weather_raw_{datetime.utcnow().strftime('%Y%m%d')}.json"
    with open(output_path, "w") as f:
        json.dump(all_data, f)

    print(f"✅ Saved to {output_path} — {len(all_data)} cities")
    return output_path

def validate_ingestion(**kwargs):
    ti = kwargs["ti"]
    path = ti.xcom_pull(task_ids="ingest_weather_api")
    with open(path, "r") as f:
        data = json.load(f)
    assert len(data) == 5, f"Expected 5 cities, got {len(data)}"
    print(f"✅ Validation passed: {len(data)} cities")

def run_bronze(**kwargs):
    run_databricks_notebook(NOTEBOOK_PATHS["bronze"])

def run_silver(**kwargs):
    run_databricks_notebook(NOTEBOOK_PATHS["silver"])

def run_gold(**kwargs):
    run_databricks_notebook(NOTEBOOK_PATHS["gold"])

def log_success(**kwargs):
    print("🎉 Weather ETL Pipeline completed successfully!")
    print(f"⏰ {datetime.utcnow().isoformat()}")

# ── Default Args ───────────────────────────────────────────────
default_args = {
    "owner":          "weather-etl-team",
    "retries":        1,
    "retry_delay":    timedelta(minutes=5),
    "email_on_failure": False,
}

# ── DAG Definition ─────────────────────────────────────────────
with DAG(
    dag_id="weather_etl_pipeline",
    default_args=default_args,
    description="Daily Weather ETL Pipeline",
    schedule="0 6 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["weather", "etl", "databricks", "pyspark"],
) as dag:

    ingest_task = PythonOperator(
        task_id="ingest_weather_api",
        python_callable=ingest_weather_data,
    )

    validate_task = PythonOperator(
        task_id="validate_ingestion",
        python_callable=validate_ingestion,
    )

    bronze_task = PythonOperator(
        task_id="run_bronze_layer",
        python_callable=run_bronze,
    )

    silver_task = PythonOperator(
        task_id="run_silver_layer",
        python_callable=run_silver,
    )

    gold_task = PythonOperator(
        task_id="run_gold_layer",
        python_callable=run_gold,
    )

    success_task = PythonOperator(
        task_id="log_pipeline_success",
        python_callable=log_success,
    )

    ingest_task >> validate_task >> bronze_task >> silver_task >> gold_task >> success_task