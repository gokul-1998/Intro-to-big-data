# Week 10 GA 9 — Real-Time Image Classification on GCP (Kafka + Spark Structured Streaming)

## 1. Overview: Batch to Streaming Conversion

In [Lecture 10 - DL.ipynb](../Lecture%2010%20-%20DL.ipynb), the batch pipeline:
1. Downloads `flower_photos.tgz` (`daisy`, `dandelion`, `roses`, `sunflowers`, `tulips`).
2. Batch-reads `.jpg` files via `spark.read.format("binaryFile")`.
3. Extracts `label` from the file path and image dimensions (`width`, `height`) via `extract_size_udf`.
4. Runs PyTorch **MobileNetV2** inside a Pandas UDF (`mobilenet_v2_udf`) over raw `content` bytes.

To convert this to **real-time Spark Structured Streaming** on GCP:
- **Streaming Source**: **Apache Kafka** (native `spark.readStream.format("kafka")` support on Dataproc).
- **Producer**: A Python script streams `.jpg` files from `flower_photos` as JSON messages containing `image_id`, `path`, `label`, and base64-encoded image bytes (`image_b64`).
- **Streaming Consumer (Dataproc)**: Spark reads from Kafka, decodes `image_b64` back into binary `content` via `unbase64()`, applies `extract_size_udf` and `mobilenet_v2_udf`, and prints live predictions per micro-batch.

---

## 2. GCP Resource Mapping (`us-central1`)

Keep all resources in the **same region (`us-central1`) and VPC (`default`)** under project **`project-c38127c2-5130-4284-af3`** and bucket **`gokul_ibd_bucket`**:

| GCP Resource | Instance / Name | Role | Internal IP / Spec |
|---|---|---|---|
| **VM 1 (Kafka Broker)** | `instance-20261121-160101` (`us-central1-f`) | Zookeeper + Kafka Broker | `10.128.0.2` |
| **VM 2 (Producer)** | `instance-20261129-223246` (`us-central1-c`) | Streams `flower_photos` `.jpg` images to Kafka | `10.128.0.3` |
| **Dataproc Cluster** | `gokul-s-dataproc-cluster` (`us-central1`) | Spark Structured Streaming + PyTorch MobileNetV2 | Single-node, `e2-standard-4` (16 GB RAM), 50 GB disk |

---

## 3. Step 1: Verify Firewall Rule for Port `9092`

In **GCP Console → VPC Network → Firewall**, ensure there is an ingress rule allowing TCP `9092` on the `default` network (if you still have `allow-kafka-9092` from Week 8, reuse it):
- **Name**: `allow-kafka-9092`
- **Network**: `default`
- **Direction**: `Ingress` | **Action**: `Allow`
- **Targets**: All instances in the network
- **Source IPv4 ranges**: `10.128.0.0/9` *(or `0.0.0.0/0`)*
- **Protocols and ports**: TCP `9092`

---

## 4. Step 2: Set Up Kafka Broker (`instance-20261121-160101` / `10.128.0.2`)

SSH into **`instance-20261121-160101`**:

1. **Install headless Java** (smaller and avoids X11/Mesa packages) and verify `java`:
   ```bash
   sudo apt-get update --fix-missing
   sudo apt-get install -y default-jdk-headless wget
   java -version
   ```

2. **Download and extract Kafka 3.7.0** (skip if `~/kafka_2.13-3.7.0` already exists):
   ```bash
   cd ~
   wget https://archive.apache.org/dist/kafka/3.7.0/kafka_2.13-3.7.0.tgz
   tar -xzf kafka_2.13-3.7.0.tgz
   cd ~/kafka_2.13-3.7.0
   ```

3. **Configure listeners for `10.128.0.2`**, start Zookeeper & Kafka, and create the `flower-images` topic:
   ```bash
   cd ~/kafka_2.13-3.7.0

   sed -i '/^listeners=/d; /^advertised.listeners=/d' config/server.properties
   echo "listeners=PLAINTEXT://0.0.0.0:9092" >> config/server.properties
   echo "advertised.listeners=PLAINTEXT://10.128.0.2:9092" >> config/server.properties

   bin/zookeeper-server-start.sh -daemon config/zookeeper.properties
   sleep 5
   bin/kafka-server-start.sh -daemon config/server.properties
   sleep 5

   bin/kafka-topics.sh --create --topic flower-images \
     --bootstrap-server 10.128.0.2:9092 --partitions 1 --replication-factor 1

   bin/kafka-topics.sh --list --bootstrap-server 10.128.0.2:9092
   ```

---

## 5. Step 3: Set Up Image Stream Producer (`instance-20261129-223246` / `10.128.0.3`)

SSH into **`instance-20261129-223246`**:

1. **Install `kafka-python` and download `flower_photos.tgz`**:
   ```bash
   sudo apt-get update && sudo apt-get install -y python3-pip wget
   pip3 install kafka-python --break-system-packages
   wget https://storage.googleapis.com/download.tensorflow.org/example_images/flower_photos.tgz
   tar -xzf flower_photos.tgz
   ```

2. **Create `producer.py`**:
   ```bash
   cat << 'EOF' > producer.py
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
   EOF
   ```
   *(Wait until Step 4's Dataproc streaming job is running before executing `python3 producer.py`, so you capture live events appearing in real time.)*

---

## 6. Step 4: Set Up Dataproc & Run Spark Structured Streaming (`us-central1`)

1. **Create the single-node Dataproc cluster** in **Cloud Shell (`bash`)**:
   ```bash
   PROJECT_ID="project-c38127c2-5130-4284-af3"
   REGION="us-central1"
   CLUSTER="gokul-s-dataproc-cluster"
   BUCKET="gokul_ibd_bucket"

   gcloud config set project "$PROJECT_ID"

   gcloud dataproc clusters create "$CLUSTER" \
     --project="$PROJECT_ID" \
     --region="$REGION" \
     --image-version=2.2-debian12 \
     --single-node \
     --master-machine-type=e2-standard-4 \
     --master-boot-disk-size=50GB \
     --public-ip-address \
     --delete-max-idle=60m
   ```

2. **SSH into the Dataproc master node** (`gokul-s-dataproc-cluster-m` in Compute Engine → SSH, or `gcloud compute ssh gokul-s-dataproc-cluster-m --zone=<cluster-zone>`) and install **CPU-only PyTorch** + `torchvision`, `pillow`, `pandas`, `pyarrow` into the active `python3`:
   ```bash
   sudo "$(which python3)" -m pip install torch torchvision --index-url https://download.pytorch.org/whl/cpu
   sudo "$(which python3)" -m pip install pillow pandas pyarrow
   spark-submit --version
   ```
   *(Using the CPU PyTorch wheel avoids 2+ GB CUDA downloads, and using `MobileNet_V2_Weights.DEFAULT.meta["categories"]` avoids installing TensorFlow just for `decode_predictions`.)*

3. **Create `stream_classify.py` in Cloud Shell (`~`)**:
   ```bash
   cat << 'EOF' > stream_classify.py
   import io
   import pandas as pd
   import torch
   from PIL import Image
   from torch.utils.data import Dataset, DataLoader
   from torchvision import models, transforms
   from torchvision.models import MobileNet_V2_Weights

   from pyspark.sql import SparkSession
   from pyspark.sql.functions import col, from_json, pandas_udf, unbase64
   from pyspark.sql.types import StructType, StructField, StringType, IntegerType

   KAFKA_BROKER = "10.128.0.2:9092"
   TOPIC = "flower-images"
   CHECKPOINT_DIR = "gs://gokul_ibd_bucket/week_10/checkpoints/flower_stream"

   spark = (
       SparkSession.builder
       .appName("RealTimeFlowerClassification")
       .getOrCreate()
   )
   spark.sparkContext.setLogLevel("WARN")


   def extract_size(content):
       image = Image.open(io.BytesIO(content))
       return image.size


   @pandas_udf("width: int, height: int")
   def extract_size_udf(content_series: pd.Series) -> pd.DataFrame:
       if len(content_series) == 0:
           return pd.DataFrame(columns=["width", "height"])
       sizes = content_series.apply(extract_size)
       return pd.DataFrame(list(sizes), columns=["width", "height"])


   class ImageNetDataset(Dataset):
       def __init__(self, contents):
           self.contents = contents
           self.transform = transforms.Compose([
               transforms.Resize(256),
               transforms.CenterCrop(224),
               transforms.ToTensor(),
               transforms.Normalize(
                   mean=[0.485, 0.456, 0.406],
                   std=[0.229, 0.224, 0.225],
               ),
           ])

       def __len__(self):
           return len(self.contents)

       def __getitem__(self, index):
           image = Image.open(io.BytesIO(self.contents[index])).convert("RGB")
           return self.transform(image)


   _MODEL = None
   _CATEGORIES = None


   def get_mobilenet():
       global _MODEL, _CATEGORIES
       if _MODEL is None:
           torch.hub.set_dir("/tmp/torch_home")
           weights = MobileNet_V2_Weights.DEFAULT
           _CATEGORIES = weights.meta["categories"]
           _MODEL = models.mobilenet_v2(weights=weights)
           _MODEL.eval()
       return _MODEL, _CATEGORIES


   @pandas_udf("predicted_class: string, score: float")
   def mobilenet_v2_udf(content_series: pd.Series) -> pd.DataFrame:
       if len(content_series) == 0:
           return pd.DataFrame(columns=["predicted_class", "score"])

       model, categories = get_mobilenet()
       dataset = ImageNetDataset(list(content_series))
       loader = DataLoader(dataset, batch_size=16)
       results = []
       with torch.no_grad():
           for image_batch in loader:
               logits = model(image_batch)
               probs = torch.softmax(logits, dim=1)
               top_probs, top_idxs = torch.max(probs, dim=1)
               for idx, prob in zip(top_idxs.tolist(), top_probs.tolist()):
                   results.append((categories[idx], float(prob)))

       return pd.DataFrame(results, columns=["predicted_class", "score"])


   schema = StructType([
       StructField("image_id", IntegerType()),
       StructField("path", StringType()),
       StructField("label", StringType()),
       StructField("image_b64", StringType()),
   ])

   raw_stream = (
       spark.readStream
       .format("kafka")
       .option("kafka.bootstrap.servers", KAFKA_BROKER)
       .option("subscribe", TOPIC)
       .option("startingOffsets", "latest")
       .load()
   )

   parsed_df = (
       raw_stream
       .select(
           from_json(col("value").cast("string"), schema).alias("data"),
           col("timestamp").alias("kafka_timestamp"),
       )
       .select("data.*", "kafka_timestamp")
       .filter(col("image_b64").isNotNull())
       .withColumn("content", unbase64(col("image_b64")))
       .withColumn("size", extract_size_udf(col("content")))
       .withColumn("prediction", mobilenet_v2_udf(col("content")))
       .select(
           "image_id",
           "path",
           "label",
           "size",
           "prediction",
           "kafka_timestamp",
       )
   )

   query = (
       parsed_df.writeStream
       .outputMode("append")
       .format("console")
       .option("truncate", "false")
       .option("checkpointLocation", CHECKPOINT_DIR)
       .trigger(processingTime="5 seconds")
       .start()
   )

   query.awaitTermination()
   EOF
   ```

4. **Upload `stream_classify.py` to GCS and submit the Dataproc job** in Cloud Shell (match `3.5.3` to your cluster's `spark-submit --version` if needed):
   ```bash
   gcloud storage cp stream_classify.py "gs://${BUCKET}/week_10/stream_classify.py"

   gcloud dataproc jobs submit pyspark "gs://${BUCKET}/week_10/stream_classify.py" --project="$PROJECT_ID" --region="$REGION" --cluster="$CLUSTER" --properties="spark.jars.packages=org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
   ```
   *(Tip: To save the live console logs in Cloud Shell as evidence while watching them, append `2>&1 | tee dataproc_stream.log`.)*

---

## 7. Step 5: Run Live & Collect Submission Evidence

1. Keep **Terminal 1 (`instance-20261121-160101`)** running Zookeeper + Kafka. Optionally inspect messages with:
   ```bash
   cd ~/kafka_2.13-3.7.0
   bin/kafka-console-consumer.sh --bootstrap-server 10.128.0.2:9092 --topic flower-images --max-messages 2
   ```
2. Start **Dataproc streaming job** (`gcloud dataproc jobs submit pyspark ...`) and wait until it begins polling micro-batches.
3. In **Terminal 2 (`instance-20261129-223246`)**, start the producer:
   ```bash
   python3 producer.py
   ```
4. Watch **Dataproc console output**: every 5 seconds, a micro-batch table (`Batch: 0`, `Batch: 1`, ...) prints with `image_id`, `path`, `label`, `size`, `prediction` (`{predicted_class, score}`), and `kafka_timestamp`.

### Submission Checklist (per [ga_9.md](../ga_9.md))
- [ ] **Streaming code**: `stream_classify.py` and `producer.py`.
- [ ] **Logs / Console evidence**: Saved Dataproc job output (`dataproc_stream.log`) showing live micro-batch predictions.
- [ ] **Screenshots**:
  - GCP Compute Engine VMs (`10.128.0.2`, `10.128.0.3`) and Dataproc cluster in `us-central1`.
  - Kafka broker & `flower-images` topic on `instance-20261121-160101`.
  - Producer terminal streaming images on `instance-20261129-223246`.
  - Dataproc driver console showing live classification micro-batches.
- [ ] **Screencast video (5–10 minutes, WITH audio)**:
  - Resource setup in GCP (VMs, firewall `9092`, Dataproc cluster, GCS bucket).
  - Code walkthrough explaining how [Lecture 10 - DL.ipynb](../Lecture%2010%20-%20DL.ipynb) was converted from `binaryFile` batching to Kafka + Spark Structured Streaming (`unbase64`, `extract_size_udf`, `mobilenet_v2_udf`).
  - Live demo showing producer sending images and Dataproc predicting labels in real time.

---

## 8. Clean Up Resources After Demo (Save Credits)

```bash
gcloud dataproc clusters delete gokul-s-dataproc-cluster --project=project-c38127c2-5130-4284-af3 --region=us-central1 --quiet
```
Also stop `instance-20261121-160101` and `instance-20261129-223246` from **GCP Console → Compute Engine → VM instances** once your screencast and screenshots are complete.
