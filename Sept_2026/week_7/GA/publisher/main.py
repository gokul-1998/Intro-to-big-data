import base64
import json
import os
from google.cloud import pubsub_v1

# Topic ID configured via environment variable or default
TOPIC_ID = os.environ.get("TOPIC_ID", "projects/{PROJECT_ID}/topics/file-processing-topic")
publisher = pubsub_v1.PublisherClient()

def gcs_trigger_publisher(event, context=None):
    """
    Cloud Function triggered by Cloud Storage object finalized.
    Works for both Gen 1 (event, context) and Gen 2 (CloudEvent).
    """
    # Handle CloudEvent (Gen 2) or standard dict (Gen 1)
    if hasattr(event, "data"):
        data = event.data
    else:
        data = event

    bucket_name = data.get("bucket")
    file_name = data.get("name")

    if not bucket_name or not file_name:
        print("Missing bucket or file name in event data.")
        return "Ignored", 200

    # Avoid processing non-text files or subdirectories
    print(f"[PUBLISHER] Received GCS event: File '{file_name}' uploaded to bucket '{bucket_name}'")

    payload = {
        "bucket": bucket_name,
        "name": file_name,
        "content_type": data.get("contentType", "text/plain")
    }

    message_bytes = json.dumps(payload).encode("utf-8")
    project_id = os.environ.get("GCP_PROJECT") or os.environ.get("PROJECT_ID")
    
    # Determine full topic path
    if "/" in TOPIC_ID:
        topic_path = TOPIC_ID
    else:
        topic_path = publisher.topic_path(project_id, TOPIC_ID)

    future = publisher.publish(topic_path, message_bytes)
    message_id = future.result()

    print(f"[PUBLISHER] Successfully published metadata for '{file_name}' to {topic_path}. Message ID: {message_id}")
    return f"Published {message_id}", 200
