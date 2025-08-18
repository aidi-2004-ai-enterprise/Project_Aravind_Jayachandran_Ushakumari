# Project_Aravind_Jayachandran_Ushakumari
# Composer ML Pipeline — Bike Hire Demo

End-to-end ML demo on **Google Cloud Composer (Airflow)**:
- Extracts bike rides from **BigQuery Public Datasets**
- Trains a simple **scikit-learn Linear Regression**
- Saves the model + metrics to **Cloud Storage (GCS)**

---

## Prereqs

- A GCP project (this guide uses `cloud-composer-ml-pipeline`)
- A running **Composer 2** environment (e.g. `ml-pipeline-env` in `us-central1`)
- `gcloud` and `bq` CLIs authenticated to your project
- You have access to the Composer environment’s **GCS bucket**
  (e.g. `us-central1-ml-pipeline-env-b3198b14-bucket`)

> **Tip (PowerShell env vars used below)**
> ```powershell
> $env:PROJECT_ID   = "cloud-composer-ml-pipeline"
> $env:COMPOSER_ENV = "ml-pipeline-env"
> $env:REGION       = "us-central1"
> ```

---

## Quick Start

### 1) Create a BigQuery dataset (pick a region and stay consistent)

> The source table `bigquery-public-data.london_bicycles.cycle_hire` is in **EU**.
> Using **EU** avoids cross-region issues.

```powershell
# EU (recommended)
bq --location=EU mk -d $env:PROJECT_ID:ml_demo_eu
# (Alternative) US
# bq --location=US mk -d $env:PROJECT_ID:ml_demo
