import base64
import json
import random
import time
from pathlib import Path
from kafka import KafkaProducer

KAFKA_BROKER = "10.128.0.2:9092"
TOPIC = "flower-images"
DATA_DIR = Path("flower_photos")

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    max_request_size=5 * 1024 * 1024,
)

# Shuffle images so live micro-batches show all 5 flower classes
images = sorted(DATA_DIR.glob("*/*.jpg"))
random.seed(42)
random.shuffle(images)
print(f"Found {len(images)} images. Streaming to {KAFKA_BROKER} topic '{TOPIC}'...")

for idx, img_path in enumerate(images, start=1):
    raw_bytes = img_path.read_bytes()
    if len(raw_bytes) > 900_000:  # stay under default 1 MB Kafka broker limit
        continue

    payload = {
        "image_id": idx,
        "path": str(img_path),
        "label": img_path.parent.name,
        "image_b64": base64.b64encode(raw_bytes).decode("utf-8"),
    }
    producer.send(TOPIC, payload)
    producer.flush()
    print(f"[{idx}] Sent {img_path.parent.name}/{img_path.name} ({len(raw_bytes)} bytes)")
    time.sleep(1.5)

producer.close()
