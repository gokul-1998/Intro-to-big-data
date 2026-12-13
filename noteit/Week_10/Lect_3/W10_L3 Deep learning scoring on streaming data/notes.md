# W10_L3: Deep learning scoring on streaming data

## Quick Summary

- **Solving the Fourth Big-Data DL Challenge ([00:13](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=13s)):** Building on Horovod (which handled distributed training challenges), this lecture solves how to score fast-moving streaming data with large deep learning models without reloading the model on every invocation.
- **Why Batch Bridges Don't Fit Streaming ([01:30](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=90s)):** While batch training can exchange Spark DataFrames with TFRecords/Parquet via RPC and Horovod's Petastorm-style loaders, streaming inference passes individual records across Spark's **JVM** and DL libraries' **Python** runtimes.
- **Load-Once, Score-Many Architecture ([04:12](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=252s)):** Using Spark **Pandas UDFs** (`SCALAR_ITER`), scoring is split into **model load** (once when the long-running streaming executor's Python worker starts) and **model scoring** (repeatedly per incoming record/batch from RAM).
- **Apache Arrow Vectorization ([02:34](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=154s)):** Spark uses **Apache Arrow** under the hood to exchange vectorized Pandas Series/DataFrames efficiently between JVM Spark DataFrames and Python workers.
- **Hands-On Flower Classification Pipeline ([06:07](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=367s)):** In Google Colab (`DL.ipynb`), raw JPEGs from `flower_photos` are ingested with Spark's `binaryFile` reader, labeled via `regexp_extract`, inspected via `@pandas_udf`, and scored with a pre-trained PyTorch **MobileNetV2** model.
- **Batch-to-Streaming Conversion ([08:35](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=515s)):** Although demonstrated on a static batch of flower photos, swapping the input reader to a streaming source like **Kafka** turns the exact same Pandas UDF pipeline into real-time streaming scoring.
- **MobileNetV2 Efficiency ([23:51](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=1431s)):** Pairing the load-once Pandas UDF pattern with a compressed vision architecture like **MobileNetV2** keeps each streaming executor fast and memory-efficient.

---

## 1. The Streaming Deep Learning Scoring Problem & JVM–Python Bridge

![Challenges: DL on Big Data recap slide](./assets/frame-006.png)

![Distributed Deep Learning recap slide](./assets/frame-005.png)

![Horovod - Introduction recap slide](./assets/frame-007.png)

![Horovod - Usage recap slide](./assets/frame-004.png)

![Data-parallel distributed DL slide](./assets/frame-008.png)

After reviewing how **Horovod on Spark** resolves distributed training challenges via `KerasEstimator` and `horovod.spark.run` ([00:13](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=13s)), the lecture tackles the **fourth challenge**: scoring large deep learning models on fast-moving **streaming data** ([00:32](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=32s)).

![DL Scoring on streaming data slide](./assets/frame-003.png)

A core architectural reason this problem arises is the language boundary: **Apache Spark is JVM-based**, whereas virtually all deep learning frameworks (TensorFlow, PyTorch, Keras) are **Python-based** ([01:30](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=90s)). For **batch** workloads, Spark can transfer large chunks of data from the JVM to Python via Remote Procedure Calls (**RPC**) or scalable data loaders from Horovod (such as Petastorm, transcribed as "Peta scale" in the captions) that bridge Spark DataFrames with **TFRecords** or **Parquet** ([01:47](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=107s)).

For **streaming** data, however, records arrive continuously one by one or in small bursts, so batch file conversion doesn't apply ([02:21](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=141s)). Worse, streaming engines expose **model-agnostic parallelism** across executors—assuming every invocation is independent and triggering a fresh model load on each call ([03:51](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=231s)). For a lightweight model like a Decision Tree, reloading is negligible; for a massive deep neural network, reloading weights per record is a complete non-starter ([04:05](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=245s)). Instead, Spark enables **vectorizing** incoming elements into **Pandas** batches and running custom Python logic via **Pandas UDFs** (User Defined Functions) ([02:34](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=154s)).

### Key Concepts

- **JVM-to-Python Boundary ([01:30](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=90s)):** Bridging Spark's Java Virtual Machine execution engine with Python-only deep learning runtimes.
- **Batch RPC vs. Streaming Vectorization ([01:47](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=107s)):** Batch pipelines convert Spark DataFrames to TFRecords/Parquet via RPC/Petastorm, whereas streaming pipelines vectorize data elements using **Pandas UDFs**.
- **Model-Agnostic Reload Penalty ([03:51](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=231s)):** Parallel streaming tasks reload stateless functions afresh per invocation, which is acceptable for Decision Trees but prohibitive for large deep learning models.
- **Pandas UDF ([02:57](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=177s)):** A PySpark user-defined function operating on vectorized Pandas Series/DataFrames rather than one Python scalar row at a time.

### Examples

- **Decision Tree vs. Deep Neural Network Reloading ([04:05](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=245s)):** Loading a tiny Decision Tree per scoring call adds minimal delay, whereas loading hundreds of megabytes or gigabytes of deep neural network weights per streaming record destroys throughput.

### Code Snippets

*Horovod on Spark recap from the opening slide ([00:34](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=34s)) showing the batch training pipeline that precedes streaming scoring:*

```python
from tensorflow import keras
import tensorflow as tf
import horovod.spark.keras as hvd

model = keras.models.Sequential() \
    .add(keras.layers.Dense(8, input_dim=2)) \
    .add(keras.layers.Activation('tanh')) \
    .add(keras.layers.Dense(1)) \
    .add(keras.layers.Activation('sigmoid'))

# NOTE: unscaled learning rate
optimizer = keras.optimizers.SGD(lr=0.1)
loss = 'binary_crossentropy'

store = HDFSStore('/user/username/experiments')
keras_estimator = hvd.KerasEstimator(
    num_proc=4,
    store=store,
    model=model,
    optimizer=optimizer,
    loss=loss,
    feature_cols=['features'],
    label_cols=['y'],
    batch_size=32,
    epochs=10,
)

keras_model = keras_estimator.fit(train_df) \
    .setOutputCols(['predict'])
predict_df = keras_model.transform(test_df)
```

### Key Takeaways

- Streaming DL scoring cannot rely on batch TFRecord/Parquet conversion or per-invocation model reloading.
- Vectorized **Pandas UDFs** provide the high-speed bridge between Spark's JVM DataFrames and Python DL models.

---

## 2. Splitting Model Loading from Model Scoring on Long-Running Executors

To eliminate per-record reload overhead, the Pandas UDF architecture splits scoring into two distinct phases ([04:44](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=284s)):
1. **Model Load (Once per Python process / Spark executor):** When the Python worker process starts up inside a Spark executor, it reads the heavy deep learning model weights from disk and loads them into memory **once** ([04:24](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=264s)).
2. **Model Scoring (Once per data element / batch in real time):** Every subsequent scoring invocation reuses the model already resident in that Python process's memory ([04:33](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=273s)).

This separation pairs naturally with streaming engines such as **Spark Streaming** and **Google Cloud Dataflow**, because a streaming application is a **long-running (never-ending) job** ([05:15](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=315s)). The Spark executors and their associated Python worker processes spin up once at job launch—incurring the disk-to-memory model load overhead only on that initial startup—and remain resident in memory to serve every incoming streaming event thereafter ([05:23](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=323s)).

### Key Concepts

- **Two-Phase Scoring Decomposition ([04:44](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=284s)):** Separating **model load** (per Python process initialization) from **model scoring** (per incoming data batch/element).
- **Persistent Executor Python Processes ([05:15](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=315s)):** Because streaming jobs run continuously, executors and their Python workers stay alive across incoming micro-batches, keeping the DL model warm in RAM.

### Examples

- **First Micro-Batch vs. Steady-State Streaming ([05:23](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=323s)):** When a Spark Streaming job first boots, each executor starts a Python process that pays the one-time latency of loading weights from disk; every scoring request afterward runs directly against the already-loaded in-memory model.

### Code Snippets

*Conceptual pattern showing why initialization sits outside the scoring loop in an iterator-based Pandas UDF:*

```python
def predict_udf(content_series_iter):
    # Phase 1: Model Load — runs ONCE when the executor's Python worker starts
    model = load_pretrained_model()
    model.eval()

    # Phase 2: Model Scoring — runs for EVERY incoming batch in the stream
    for content_series in content_series_iter:
        yield score_batch(model, content_series)
```

### Key Takeaways

- Decoupling **model loading** from **model scoring** confines expensive disk I/O to worker startup.
- Long-running Spark Streaming executors keep the Python process—and the loaded neural network—warm in memory for all future records.

---

## 3. Colab Environment Setup & Loading Image Data into Spark

To demonstrate the pattern hands-on without requiring a paid GCP cluster, the instructor walks through a self-contained Google Colab Jupyter notebook (`DL.ipynb`) ([06:07](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=367s)). The setup cell installs **OpenJDK 8**, **Spark 3.1.1 (Hadoop 3.2)**, **`findspark`**, **`pyarrow`**, and **TensorFlow**, configures `JAVA_HOME` and `SPARK_HOME`, and creates a local `SparkSession` using `master("local[*]")` ([06:36](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=396s)).

![Colab notebook setup](./assets/frame-013.png)

![Initializing SparkSession and reading flower_photos JPEGs](./assets/frame-012.png)

The demo tackles image classification on the **`flower_photos`** dataset downloaded via `tf.keras.utils.get_file`, which organizes JPEGs into subdirectories by flower category (`daisy`, `dandelion`, `roses`, `sunflowers`) ([07:01](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=421s)).

![Flower photos directory structure and file sizes](./assets/frame-020.png)

![Sample sunflower image from flower_photos](./assets/frame-024.png)

Spark ingests the raw JPEG bytes directly using `spark.read.format("binaryFile")` with `recursiveFileLookup=true` and `pathGlobFilter="*.jpg"` ([08:56](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=536s)). Note that although this demo runs as a batch notebook over downloaded files, switching the reader to ingest from a streaming broker like **Apache Kafka** turns it directly into a streaming pipeline ([08:35](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=515s)).

![Colab code for extract_label, extract_size, @pandas_udf, and decode_predictions import](./assets/frame-011.png)

Before running deep learning inference, the notebook extracts two metadata columns ([09:14](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=554s)):
- **`label`** via Spark's built-in `regexp_extract(path_col, "flower_photos/([^/]+)", 1)` to pull the supervised class name from each file's parent folder ([09:18](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=558s)).
- **`size`** (`width: int, height: int`, e.g., `320 × 213` pixels) using a `@pandas_udf("width: int, height: int")` decorator over raw binary `content` via PIL (`Image.open(io.BytesIO(content))`)—demonstrating how **Apache Arrow** executes vectorized Pandas operations directly over Spark DataFrame columns ([10:00](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=600s)).

### Key Concepts

- **Spark `binaryFile` Data Source ([09:03](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=543s)):** Reads raw binary files (such as JPEGs) into a Spark DataFrame with columns like `path`, `modificationTime`, and `content` (raw bytes).
- **Apache Arrow (`pyarrow`) ([10:48](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=648s)):** The columnar in-memory format Spark uses behind the scenes to power `@pandas_udf` data transfer between JVM and Python.
- **Batch-to-Streaming Portability ([08:35](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=515s)):** Replacing batch `spark.read` with a streaming input (e.g., Kafka) reuses the exact same Pandas UDF transformation logic.

### Examples

- **`flower_photos` Metadata Extraction ([09:18](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=558s)–[11:18](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=678s)):** File sizes vary widely (e.g., 31 KB to 100+ KB), and `extract_size_udf` parses each image's dimensions (such as `width=320, height=213`) into a structured Spark column alongside `label` (`daisy`, `dandelion`, `roses`, `sunflowers`).

### Code Snippets

*Exact notebook code from `DL.ipynb` ([frame-013.png](./assets/frame-013.png), [frame-012.png](./assets/frame-012.png), [frame-011.png](./assets/frame-011.png)) for Spark ingestion and `@pandas_udf` metadata extraction:*

```python
import os, io, pathlib
import findspark
import tensorflow as tf
from PIL import Image
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, pandas_udf, regexp_extract

os.environ["JAVA_HOME"] = "/usr/lib/jvm/java-8-openjdk-amd64"
os.environ["SPARK_HOME"] = "/content/spark-3.1.1-bin-hadoop3.2"
findspark.init()
spark = SparkSession.builder.master("local[*]").getOrCreate()

data_dir = tf.keras.utils.get_file(
    origin="https://storage.googleapis.com/download.tensorflow.org/example_images/flower_photos.tgz",
    fname="flower_photos",
    untar=True,
)

images = (
    spark.read.format("binaryFile")
    .option("recursiveFileLookup", "true")
    .option("pathGlobFilter", "*.jpg")
    .load(data_dir)
)

def extract_label(path_col):
    """Extract label from file path using built-in SQL functions."""
    return regexp_extract(path_col, "flower_photos/([^/]+)", 1)

def extract_size(content):
    """Extract image size from its raw content."""
    image = Image.open(io.BytesIO(content))
    return image.size

@pandas_udf("width: int, height: int")
def extract_size_udf(content_series):
    sizes = content_series.apply(extract_size)
    return pd.DataFrame(list(sizes))

df = images.select(
    col("path"),
    col("modificationTime"),
    extract_label(col("path")).alias("label"),
    extract_size_udf(col("content")).alias("size"),
    col("content"),
)
```

### Key Takeaways

- Spark's `binaryFile` format ingests raw JPEG payloads alongside file paths so SQL functions and `@pandas_udf` can extract labels and image dimensions seamlessly.
- Installing `pyarrow` enables Arrow-backed `@pandas_udf` execution in Spark, bridging batch prototypes to streaming sources like Kafka.

---

## 4. Vectorized Scoring with PyTorch, MobileNetV2, and `SCALAR_ITER` Pandas UDFs

With images loaded into `df`, the notebook applies a pre-trained PyTorch **MobileNetV2** model (`models.mobilenet_v2(pretrained=True)`) directly without retraining ([12:50](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=770s)). Because MobileNetV2 was trained on **ImageNet**, an **`ImageNetDataset`** (subclassing PyTorch's `Dataset`) preprocesses every raw JPEG into a standardized tensor—resizing to 256 pixels, center-cropping, converting to a tensor, and normalizing pixel values—and feeds batches through a PyTorch **`DataLoader`** ([12:23](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=743s), [21:17](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=1277s)).

The core engineering pattern is a **UDF factory function**, `imagenet_model_udf(model_fn)` ([16:05](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=965s)):
- The caller passes a factory lambda—`lambda: models.mobilenet_v2(pretrained=True)`—so the model is **not** instantiated or serialized on the driver; instead, each Spark executor creates its own model instance locally ([16:15](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=975s)).
- `imagenet_model_udf` wraps an inner `predict(content_series_iter)` function inside `@pandas_udf(..., PandasUDFType.SCALAR_ITER)` and returns that UDF function ([18:39](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=1119s)).
- Inside `predict`, the very first step calls `model = model_fn()` and `model.eval()` **before** entering the `for content_series in content_series_iter:` loop ([20:03](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=1203s)). Thus, the model is loaded into memory **once per Python worker**, then reused across every `content_series` batch yielded by the iterator ([20:26](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=1226s)).
- For each batch, PyTorch scores the images via `DataLoader`, decodes the predicted class labels, and `yield`s a Pandas DataFrame/Series back to Spark, appended as a new `prediction` column via `df.withColumn("prediction", mobilenet_v2_udf(col("content")))` ([15:01](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=901s), [21:54](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=1314s)).

### Key Concepts

- **`ImageNetDataset` & `DataLoader` ([12:23](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=743s)):** PyTorch abstractions that normalize arbitrary-sized JPEGs (resize to 256 px, center crop, tensorize, normalize) and iterate in mini-batches.
- **`SCALAR_ITER` Pandas UDF ([18:50](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=1130s)):** A Pandas UDF variant receiving an *iterator* of Pandas Series (`content_series_iter`), enabling one-time initialization (`model.eval()`) before looping over incoming batches.
- **UDF Factory Function (`imagenet_model_udf`) ([17:38](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=1058s)):** A higher-order Python function taking `model_fn` (e.g., `lambda: models.mobilenet_v2(pretrained=True)`) and returning a configured `SCALAR_ITER` Pandas UDF.
- **`model.eval()` ([20:18](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=1218s)):** Switches the PyTorch model into inference/evaluation mode and ensures weights are loaded and ready in memory prior to scoring batches.

### Examples

- **Scoring `flower_photos` with MobileNetV2 ([15:34](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=934s)):** Calling `df.withColumn("prediction", mobilenet_v2_udf(col("content")))` passes raw JPEG bytes to the UDF and appends the decoded prediction (e.g., classifying sample image `11939491` as `"daisy"`).

### Code Snippets

*Illustrative reconstruction of the PyTorch `SCALAR_ITER` Pandas UDF factory pattern explained in the lecture ([16:05](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=965s)–[22:14](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=1334s)):*

```python
import torch
from torch.utils.data import Dataset, DataLoader
import torchvision.models as models
from tensorflow.keras.applications.imagenet_utils import decode_predictions
from pyspark.sql.functions import col, pandas_udf, PandasUDFType
import pandas as pd

def imagenet_model_udf(model_fn):
    @pandas_udf("string", PandasUDFType.SCALAR_ITER)
    def predict(content_series_iter):
        # Loaded ONCE per Python worker process before iterating batches
        model = model_fn()
        model.eval()

        with torch.no_grad():
            for content_series in content_series_iter:
                dataset = ImageNetDataset(list(content_series))
                loader = DataLoader(dataset, batch_size=64)
                preds = []
                for batch in loader:
                    outputs = model(batch)
                    # Decode top predicted class labels
                    preds.extend(decode_predictions(outputs))
                yield pd.Series(preds)

    return predict

mobilenet_v2_udf = imagenet_model_udf(lambda: models.mobilenet_v2(pretrained=True))
predictions_df = df.withColumn("prediction", mobilenet_v2_udf(col("content")))
```

### Key Takeaways

- Passing a `model_fn` lambda into a `SCALAR_ITER` Pandas UDF factory lets each executor instantiate and `.eval()` the model **once** before iterating over any number of batches.
- Preprocessing via `ImageNetDataset` + `DataLoader` standardizes diverse JPEG dimensions into uniform tensors for fast batch inference.

---

## 5. Apache Arrow Serialization & End-to-End Week 10 Summary

Behind the scenes, **Apache Arrow** manages the high-speed serialization between Spark's JVM DataFrames and the Python Pandas Series/DataFrames consumed and yielded by the `predict` UDF ([22:17](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=1337s)). Developers write standard Python/Pandas code inside `predict` and yield a Pandas Series or DataFrame, while Spark and Arrow automatically convert the result back into a distributed Spark DataFrame column ([22:31](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=1351s)).

Furthermore, choosing **MobileNetV2**—a highly compressed ImageNet architecture—ensures each streaming executor scores incoming images rapidly with minimal memory pressure ([23:51](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=1431s)). Taken together across Week 10, **Horovod on Spark** (for data-parallel distributed training) and **Arrow-backed `SCALAR_ITER` Pandas UDFs** (for load-once streaming scoring) solve all four big-data deep learning challenges natively inside Spark ([24:10](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=1450s)).

### Key Concepts

- **Apache Arrow Zero/Low-Overhead Exchange ([22:25](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=1345s)):** Handles columnar data serialization between JVM Spark DataFrames and Python Pandas objects inside Pandas UDFs.
- **Compressed Model + Load-Once Executor Synergy ([23:51](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=1431s)):** Combining a compressed architecture like MobileNetV2 with executor-cached Pandas UDFs yields both low memory footprint and low per-record latency on streams.
- **Unified Spark DL Stack ([24:23](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=1463s)):** **Horovod** covers distributed DL training inside Spark, while **Pandas UDFs** cover optimal distributed and streaming DL scoring inside Spark.

### Examples

- **End-to-End Spark Big-Data DL Workflow ([24:15](https://www.youtube.com/watch?v=y5rCCnt0O_s&t=1455s)):**
  - *Training:* **Horovod on Spark** (`KerasEstimator` / `horovod.spark.run`) handles data-parallel GPU weight averaging and Spark DataFrame conversion.
  - *Streaming Scoring:* **`SCALAR_ITER` Pandas UDF + Apache Arrow + MobileNetV2** loads the pre-trained model once per long-running Spark Streaming executor and scores Kafka/streamed events in real time.

### Key Takeaways

- **Apache Arrow** eliminates manual JVM–Python conversion boilerplate for vectorized Pandas UDFs.
- Combining **Horovod** for distributed training and **`SCALAR_ITER` Pandas UDFs** for streaming scoring delivers a complete deep learning lifecycle inside Apache Spark.
