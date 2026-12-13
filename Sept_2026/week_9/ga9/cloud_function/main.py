"""Google Cloud Function (Gen 2) triggered on GCS CSV upload.

Submits a PySpark inference job to Google Cloud Dataproc passing:
- Saved Spark ML model GCS path
- Uploaded test CSV GCS path
- Predictions output GCS path
"""

import os
import functions_framework
from google.cloud import dataproc_v1


PROJECT_ID = os.environ["PROJECT_ID"]
REGION = os.environ["REGION"]
CLUSTER_NAME = os.environ["CLUSTER_NAME"]
MODEL_GCS_PATH = os.environ["MODEL_GCS_PATH"]
SCRIPT_GCS_PATH = os.environ["SCRIPT_GCS_PATH"]
WATCH_PREFIX = os.environ.get("WATCH_PREFIX", "")
OUTPUT_BUCKET = os.environ.get("OUTPUT_BUCKET", "")
OUTPUT_PREFIX = os.environ.get("OUTPUT_PREFIX", "week_9/predictions/")


@functions_framework.cloud_event
def trigger_dataproc_inference(cloud_event):
    """Handle GCS object finalize event and submit Dataproc PySpark job."""
    data = cloud_event.data
    bucket_name = data.get("bucket", "")
    file_name = data.get("name", "")

    print(f"GCS event received: gs://{bucket_name}/{file_name}")

    # Prevent infinite trigger loops by processing only CSVs under WATCH_PREFIX (if set)
    if (WATCH_PREFIX and not file_name.startswith(WATCH_PREFIX)) or not file_name.endswith(".csv"):
        print(f"Ignoring file outside {WATCH_PREFIX}*.csv: {file_name}")
        return

    test_csv_gcs_path = f"gs://{bucket_name}/{file_name}"
    dest_bucket = OUTPUT_BUCKET or bucket_name
    base_name = os.path.splitext(os.path.basename(file_name))[0]
    output_gcs_path = f"gs://{dest_bucket}/{OUTPUT_PREFIX}{base_name}_predictions"

    job_client = dataproc_v1.JobControllerClient(
        client_options={"api_endpoint": f"{REGION}-dataproc.googleapis.com:443"}
    )

    job = {
        "placement": {"cluster_name": CLUSTER_NAME},
        "pyspark_job": {
            "main_python_file_uri": SCRIPT_GCS_PATH,
            "args": [MODEL_GCS_PATH, test_csv_gcs_path, output_gcs_path],
        },
    }

    print(
        f"Submitting Dataproc PySpark job to cluster={CLUSTER_NAME}, region={REGION} | "
        f"model={MODEL_GCS_PATH} | test_csv={test_csv_gcs_path}"
    )

    operation = job_client.submit_job_as_operation(
        request={"project_id": PROJECT_ID, "region": REGION, "job": job}
    )
    job_id = operation.metadata.job_id
    print(f"Dataproc job submitted successfully! Job ID: {job_id}")

    try:
        result = operation.result(timeout=240)
        print(
            f"Dataproc job {job_id} finished with state: {result.status.state.name}. "
            f"Predictions written to: {output_gcs_path}"
        )
    except Exception as exc:
        print(
            f"Dataproc job {job_id} still running or timed out waiting in GCF ({exc}). "
            f"Check Dataproc Jobs console for final status."
        )
