import base64
import json
import os
from google.cloud import storage

OUTPUT_BUCKET = os.environ.get("OUTPUT_BUCKET")
storage_client = storage.Client()

def process_file_content(content_text, file_name, subscriber_label="Cloud Function Subscriber"):
    """
    Core logic: Finds the longest line(s) by character length.
    Handles ties where multiple lines have the same maximum length.
    """
    lines = content_text.splitlines()
    if not lines:
        return 0, []

    # Calculate max length
    max_len = max(len(line) for line in lines)
    longest_lines = [line for line in lines if len(line) == max_len]

    # Format result text
    result_lines = [
        f"--- {subscriber_label} Output ---",
        f"Input File: {file_name}",
        f"Maximum Line Length: {max_len}",
        f"Number of Longest Lines: {len(longest_lines)}",
        "Longest Line(s):"
    ]
    for line in longest_lines:
        result_lines.append(f"- {line}")

    result_output = "\n".join(result_lines)
    return max_len, longest_lines, result_output

def pubsub_subscriber_cf(event, context=None):
    """
    Cloud Function triggered by Pub/Sub message.
    """
    # Parse Pub/Sub payload
    if hasattr(event, "data"):
        # CloudEvent
        pubsub_message = event.data.get("message", {})
    else:
        pubsub_message = event

    encoded_data = pubsub_message.get("data")
    if not encoded_data:
        print("[SUBSCRIBER-CF] No data in Pub/Sub message.")
        return "No data", 200

    raw_payload = base64.b64decode(encoded_data).decode("utf-8")
    metadata = json.loads(raw_payload)
    input_bucket_name = metadata.get("bucket")
    file_name = metadata.get("name")

    print(f"[SUBSCRIBER-CF] Received notification for file: '{file_name}' from bucket: '{input_bucket_name}'")

    # Read the file content from GCS
    input_bucket = storage_client.bucket(input_bucket_name)
    blob = input_bucket.blob(file_name)
    
    if not blob.exists():
        print(f"[SUBSCRIBER-CF] Blob '{file_name}' does not exist in bucket '{input_bucket_name}'.")
        return "File Not Found", 200

    content_text = blob.download_as_text(encoding="utf-8")

    # Process identical logic
    max_len, longest_lines, result_output = process_file_content(
        content_text, file_name, subscriber_label="Cloud Function Subscriber"
    )

    # Print / log to console (Cloud Logging)
    print("\n" + result_output + "\n")

    # Write output to GCS output bucket
    out_bucket_name = OUTPUT_BUCKET or input_bucket_name
    output_bucket = storage_client.bucket(out_bucket_name)
    output_file_name = f"output_cf_{file_name}"
    
    # Prefix output if using the same bucket to avoid recursive loops
    if out_bucket_name == input_bucket_name and not output_file_name.startswith("output/"):
        output_file_name = f"outputs/{output_file_name}"

    out_blob = output_bucket.blob(output_file_name)
    out_blob.upload_from_string(result_output, content_type="text/plain")

    print(f"[SUBSCRIBER-CF] Uploaded results to gs://{out_bucket_name}/{output_file_name}")
    return "OK", 200
