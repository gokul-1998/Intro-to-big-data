import argparse
import base64
import json
import os
import sys
from google.cloud import pubsub_v1
from google.cloud import storage

storage_client = storage.Client()

def process_file_content(content_text, file_name, subscriber_label="Local Machine Subscriber"):
    lines = content_text.splitlines()
    if not lines:
        return 0, []

    max_len = max(len(line) for line in lines)
    longest_lines = [line for line in lines if len(line) == max_len]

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

def callback(message, output_bucket_name):
    try:
        raw_payload = message.data.decode("utf-8")
        metadata = json.loads(raw_payload)
        input_bucket_name = metadata.get("bucket")
        file_name = metadata.get("name")

        print(f"\n[LOCAL SUBSCRIBER] >>> Received message for file '{file_name}' from bucket '{input_bucket_name}'")

        input_bucket = storage_client.bucket(input_bucket_name)
        blob = input_bucket.blob(file_name)

        if not blob.exists():
            print(f"[LOCAL SUBSCRIBER] File '{file_name}' not found in bucket '{input_bucket_name}'.")
            message.ack()
            return

        content_text = blob.download_as_text(encoding="utf-8")
        max_len, longest_lines, result_output = process_file_content(
            content_text, file_name, subscriber_label="Local Machine Subscriber"
        )

        # Log to Local console
        print(result_output)

        # Write result to GCS
        target_bucket_name = output_bucket_name or input_bucket_name
        output_bucket = storage_client.bucket(target_bucket_name)
        output_file_name = f"output_local_{file_name}"
        if target_bucket_name == input_bucket_name and not output_file_name.startswith("outputs/"):
            output_file_name = f"outputs/{output_file_name}"

        out_blob = output_bucket.blob(output_file_name)
        out_blob.upload_from_string(result_output, content_type="text/plain")

        print(f"[LOCAL SUBSCRIBER] Result written to gs://{target_bucket_name}/{output_file_name}")
        message.ack()
        print("[LOCAL SUBSCRIBER] Message acknowledged successfully.\n")

    except Exception as e:
        print(f"[LOCAL SUBSCRIBER] Error processing message: {e}", file=sys.stderr)
        message.nack()

def main():
    parser = argparse.ArgumentParser(description="Local Machine Pub/Sub Subscriber")
    parser.add_argument("--project-id", required=True, help="GCP Project ID")
    parser.add_argument("--subscription-id", default="local-subscriber-sub", help="Pub/Sub subscription ID for Local Machine")
    parser.add_argument("--output-bucket", default=None, help="GCS Bucket to store output results")
    args = parser.parse_args()

    subscriber = pubsub_v1.SubscriberClient()
    subscription_path = subscriber.subscription_path(args.project_id, args.subscription_id)

    print(f"============================================================")
    print(f" Local Machine Subscriber started.")
    print(f" Listening on subscription: {subscription_path}")
    print(f" Output bucket: {args.output_bucket or 'Same as input bucket (under outputs/)'}")
    print(f" Press Ctrl+C to stop.")
    print(f"============================================================")

    streaming_pull_future = subscriber.subscribe(
        subscription_path,
        callback=lambda msg: callback(msg, args.output_bucket)
    )

    with subscriber:
        try:
            streaming_pull_future.result()
        except KeyboardInterrupt:
            streaming_pull_future.cancel()
            streaming_pull_future.result()
            print("\nLocal Subscriber shut down.")

if __name__ == "__main__":
    main()
