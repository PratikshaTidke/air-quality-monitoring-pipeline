
from dotenv import load_dotenv
from google.cloud import storage, bigquery
import os
from pathlib import Path

# Load .env from project root
PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")

# Read environment variables
project_id = os.getenv("GCP_PROJECT_ID")
region = os.getenv("GCP_REGION")
bucket_name = os.getenv("GCS_BUCKET_NAME")
dataset_id = os.getenv("BIGQUERY_DATASET_ID")
raw_table_id = os.getenv("BIGQUERY_RAW_TABLE_ID")
key_path = os.getenv("GOOGLE_APPLICATION_CREDENTIALS")

# Set credentials
if key_path:
    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = key_path


# ----------------------------------------
# 1. Create GCS bucket
# ----------------------------------------

def create_bucket(
    bucket_name,
    project_id,
    location="asia-south1",
    storage_class="STANDARD"
):
    client = storage.Client(project=project_id)

    bucket = client.bucket(bucket_name)
    bucket.storage_class = storage_class
    bucket.iam_configuration.uniform_bucket_level_access_enabled = True

    new_bucket = client.create_bucket(
        bucket,
        location=location
    )

    print(
        f"Bucket {new_bucket.name} created "
        f"in {new_bucket.location}"
    )


# ----------------------------------------
# 2. Create BigQuery dataset
# ----------------------------------------

def create_dataset(project_id, dataset_id, location="asia-south1"):
    client = bigquery.Client(project=project_id)

    dataset_ref = f"{project_id}.{dataset_id}"
    dataset = bigquery.Dataset(dataset_ref)
    dataset.location = location

    created_dataset = client.create_dataset(
        dataset,
        exists_ok=True
    )

    print(
        f"Dataset {created_dataset.dataset_id} "
        f"available in {created_dataset.location}"
    )


# ----------------------------------------
# 3. Run GCP setup
# ----------------------------------------

if __name__ == "__main__":

    required_values = {
        "GCP_PROJECT_ID": project_id,
        "GCP_REGION": region,
        "GCS_BUCKET_NAME": bucket_name,
        "BIGQUERY_DATASET_ID": dataset_id,
        "BIGQUERY_RAW_TABLE_ID": raw_table_id,
        "GOOGLE_APPLICATION_CREDENTIALS": key_path,
    }

    missing_values = [
        name for name, value in required_values.items()
        if not value or not value.strip()
    ]

    if missing_values:
        raise ValueError(
            f"Missing values in .env: {', '.join(missing_values)}"
        )

    create_bucket(
        bucket_name=bucket_name,
        project_id=project_id,
        location=region
    )

    create_dataset(
        project_id=project_id,
        dataset_id=dataset_id,
        location=region
    )

    print("GCP setup completed successfully!")
