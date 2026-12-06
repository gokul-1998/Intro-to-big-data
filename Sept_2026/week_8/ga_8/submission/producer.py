from kafka import KafkaProducer
import csv, json, time
from google.cloud import storage
KAFKA_BROKER = "10.128.0.3:9092"       # your Kafka VM's internal IP
BUCKET = "gokul_ibd_bucket"
GCS_FILE = "week_8/input_data.csv"   # path inside the bucket
LOCAL_FILE = "input_data.csv" 
TOPIC = "stream-topic"

# Download file from GCS
client = storage.Client()
blob = client.bucket(BUCKET).blob(GCS_FILE)
blob.download_to_filename(LOCAL_FILE)

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

with open(LOCAL_FILE) as f:
    rows = list(csv.DictReader(f))

count = 0
for i in range(0, min(1000, len(rows)), 10):
    batch = rows[i:i+10]
    for row in batch:
        producer.send(TOPIC, row)
        count += 1
    producer.flush()
    print(f"Sent {count} records")
    if count >= 1000:
        break
    time.sleep(10)

print("Producer done.")
producer.close()