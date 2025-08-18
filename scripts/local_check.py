from google.cloud import bigquery
import os
PROJECT_ID = os.environ.get("PROJECT_ID", "cloud-composer-ml-pipeline")
client = bigquery.Client(project=PROJECT_ID)
job = client.query("SELECT COUNT(*) AS n FROM `bigquery-public-data.london_bicycles.cycle_hire`", location="EU")
print(job.result().to_dataframe())
