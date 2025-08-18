# dags/bike_hire_ml_pipeline_v1.py
from datetime import datetime
import os

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import (
    PythonOperator,
    PythonVirtualenvOperator,
    get_current_context,
)
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator


# ---------- Config (Airflow Variables with env fallback) ----------
def _cfg(name: str, default=None):
    try:
        return Variable.get(name, default_var=os.environ.get(name, default))
    except Exception:
        return os.environ.get(name, default)


PROJECT_ID = _cfg("PROJECT_ID")  # required
WORKDATASET = _cfg("WORKDATASET", "ml_demo")  # EU dataset by default
ENV_BUCKET = _cfg("ENV_BUCKET")  # required
ARTIFACTS_PREFIX = _cfg("ARTIFACTS_PREFIX", "artifacts/cycle_hire")
BQ_LOCATION = _cfg("BQ_LOCATION", "EU")  # EU to match public table

TRAIN_TABLE = f"{PROJECT_ID}.{WORKDATASET}.cycle_training"

# ---------- SQL: persist training data in BigQuery ----------
EXTRACT_SQL = f"""
CREATE OR REPLACE TABLE `{TRAIN_TABLE}` AS
SELECT
  duration AS target_seconds,
  EXTRACT(HOUR FROM start_date)       AS start_hour,
  EXTRACT(DAYOFWEEK FROM start_date)  AS day_of_week,
  IF(EXTRACT(DAYOFWEEK FROM start_date) IN (1,7), 1, 0) AS is_weekend
FROM `bigquery-public-data.london_bicycles.cycle_hire`
WHERE duration BETWEEN 60 AND 7200;
"""


# ---------- Python callables ----------
def log_completion():
    """Logs a celebratory message + metrics summary to Cloud Logging."""
    import logging

    ctx = get_current_context()
    metrics = ctx["ti"].xcom_pull(task_ids="train_and_persist")
    logging.info("🎉 Model training complete! Metrics: %s", metrics)
    logging.info("Artifacts saved to: gs://%s/%s", ENV_BUCKET, ARTIFACTS_PREFIX)


def train_model_runtime(
    project_id: str,
    env_bucket: str,
    artifacts_prefix: str,
    bq_location: str,
    train_table: str,
):
    """
    Runs inside an isolated virtualenv.
    Installs only required libs; no Composer env update needed.
    Avoids BigQuery Storage client to skip any pyarrow dependency.
    """
    import io, json, pickle, logging
    from datetime import datetime as dt

    # third-party in the venv:
    import pandas as pd
    from sklearn.linear_model import LinearRegression
    from sklearn.metrics import mean_squared_error, mean_absolute_error, r2_score
    from google.cloud import bigquery, storage

    # Load data from BigQuery (no BQ Storage client -> no pyarrow)
    bq = bigquery.Client(project=project_id)
    df = (
        bq.query(f"SELECT * FROM `{train_table}`", location=bq_location)
        .result()
        .to_dataframe(create_bqstorage_client=False)
    )

    # Train simple model
    X = df[["start_hour", "day_of_week", "is_weekend"]].astype("float32")
    y = df["target_seconds"].astype("float32")
    model = LinearRegression().fit(X, y)
    preds = model.predict(X)

    # Metrics
    metrics = {
        "rows": int(len(df)),
        "metrics": {
            "mse": float(mean_squared_error(y, preds)),
            "mae": float(mean_absolute_error(y, preds)),
            "r2": float(r2_score(y, preds)),
        },
        "timestamp": dt.utcnow().isoformat() + "Z",
    }

    # Persist to GCS
    gcs = storage.Client(project=project_id)
    bucket = gcs.bucket(env_bucket)

    # model
    buf = io.BytesIO()
    pickle.dump(model, buf)
    buf.seek(0)
    bucket.blob(f"{artifacts_prefix}/cycle_model.pkl").upload_from_file(
        buf, content_type="application/octet-stream"
    )

    # metrics
    bucket.blob(f"{artifacts_prefix}/metrics.json").upload_from_string(
        json.dumps(metrics, indent=2), content_type="application/json"
    )

    logging.info(
        "✅ Uploaded model & metrics to gs://%s/%s", env_bucket, artifacts_prefix
    )
    return metrics


# ---------- DAG ----------
default_args = {"owner": "you", "start_date": datetime(2025, 1, 1)}

with DAG(
    dag_id="bike_hire_ml_pipeline_v1",
    default_args=default_args,
    schedule="0 0 * * 0",  # weekly
    catchup=False,
    tags=["ml", "composer", "demo"],
) as dag:
    # Task 1: Extract & persist training data in BigQuery
    data_task = BigQueryInsertJobOperator(
        task_id="extract_transform",
        configuration={"query": {"query": EXTRACT_SQL, "useLegacySql": False}},
        location=BQ_LOCATION,
        gcp_conn_id="google_cloud_default",
    )

    # Task 2: Train/evaluate in an isolated venv; save model + metrics to GCS
    training_task = PythonVirtualenvOperator(
        task_id="train_and_persist",
        python_callable=train_model_runtime,
        op_kwargs={
            "project_id": PROJECT_ID,
            "env_bucket": ENV_BUCKET,
            "artifacts_prefix": ARTIFACTS_PREFIX,
            "bq_location": BQ_LOCATION,
            "train_table": TRAIN_TABLE,
        },
        requirements=[
            "google-cloud-bigquery==3.20.1",
            "google-cloud-storage==2.17.0",
            "numpy==1.26.4",
            "pandas==2.2.2",
            "scikit-learn==1.4.2",
            "scipy==1.11.4",
            "db-dtypes==1.3.1",  # <-- add this line
        ],
        system_site_packages=False,
    )

    # Task 3: Notification (logs metrics summary)
    notify_task = PythonOperator(
        task_id="notify_completion",
        python_callable=log_completion,  # no provide_context in Airflow 2
    )

    data_task >> training_task >> notify_task
