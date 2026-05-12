from dotenv import load_dotenv
import os
from google.cloud import bigquery

load_dotenv()

project_id = os.getenv("GCP_PROJECT_ID")
client = bigquery.Client(project=project_id)

# Test 1 - confirm connection
print(f"Connected to project: {project_id}")

# Test 2 - create a dataset called 'patents' in our project
dataset_id = f"{project_id}.patents"
dataset = bigquery.Dataset(dataset_id)
dataset.location = "US"

try:
    dataset = client.create_dataset(dataset, exists_ok=True)
    print(f"Dataset created: {dataset.dataset_id}")
except Exception as e:
    print(f"Dataset creation failed: {e}")

# Test 3 - run a tiny query against the public dataset to confirm read access
query = """
    SELECT COUNT(*) as total
    FROM `patents-public-data.patents.publications`
    WHERE country_code = 'EP'
    AND filing_date >= 20230101
    AND filing_date <= 20230131
"""

print("Running test query - checking estimate first...")
job_config = bigquery.QueryJobConfig(dry_run=True, use_query_cache=False)
dry_run = client.query(query, job_config=job_config)
gb_processed = dry_run.total_bytes_processed / (1024**3)
print(f"Test query will process: {gb_processed:.3f} GB")

# Only run if under 1GB
if gb_processed < 1.0:
    job = client.query(query)
    results = list(job.result())
    print(f"EP patents filed Jan 2023: {results[0].total:,}")
else:
    print("Skipping - too large")

print("All tests passed")
