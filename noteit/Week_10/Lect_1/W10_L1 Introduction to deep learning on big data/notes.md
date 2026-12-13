# W10_L1: Introduction to deep learning on big data

## Quick Summary

- **Course Culmination ([00:13](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=13s)):** Week 10 introduces deep learning at large scale in the cloud, building toward deploying a deep learning model on streaming data (which also previews the final programming test).
- **Deep Learning Primer ([01:53](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=113s)):** Deep learning is a specialized machine learning technique—not a separate class of algorithms—that layers many neural network nodes to recognize and reproduce complex patterns at accuracies often surpassing average human cognition.
- **Data, GPUs, and Transfer Learning ([04:20](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=260s)):** Training deep networks from scratch requires millions of labeled examples and heavy matrix-multiplication compute on GPUs, though **transfer learning** lets practitioners reuse pre-trained inner layers and retrain only the outer layer(s).
- **Automation Over Hand-Crafted Features ([08:24](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=504s)):** Unlike classical ML (e.g., SVMs, Decision Trees) that stalls behind tedious manual feature engineering, deep learning discovers hierarchical patterns automatically via GPU-accelerated **task parallelism** across training **epochs**.
- **Pre-Trained Models & Compression ([12:18](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=738s)):** Organizations and frameworks (OpenAI, fast.ai, PyTorch, TensorFlow, MXNet) publish ready-to-score pre-trained models (e.g., GPT-3, ResNet, VGG13, AlexNet), while compressed variants like **MobileNet** trade some accuracy for smaller memory footprints and faster inference.
- **Big Data Training Bottlenecks ([17:29](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=1049s)):** Scaling DL across distributed clusters introduces data-parallel weight synchronization issues, GPU underutilization in naive Spark (due to data skew and driver-side TensorBoard loops), and JVM-to-Python conversion bottlenecks gated by the **Python GIL**.
- **Streaming Inference Challenge ([23:28](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=1408s)):** Stateless divide-and-conquer streaming engines (Spark Streaming, Dataflow) risk reloading multi-gigabyte models on every invocation if used naively, creating prohibitive latency and cost.

---

## 1. Course Roadmap and What Is Deep Learning?

![Week 10: Deep Learning with Big Data on Cloud title slide](./assets/frame-004.png)

This lecture opens Week 10—the final week of the course—focused on executing **deep learning at large scale in the cloud** ([00:13](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=13s)). Rather than ending with another weekly graded assignment, the week culminates in a practical big-data workflow: taking a trained deep learning model and applying it to **streaming data**, which closely mirrors what the final programming test evaluates ([00:44](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=44s)).

Before diving into big-data scaling obstacles, the instructor provides a conceptual primer on deep learning ([01:16](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=76s)). Deep learning is **not** a fundamentally different paradigm from machine learning; rather, it is a specific **technique within machine learning** that excels at **pattern-mining** problems ([01:53](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=113s)). Its defining characteristic is neural network architecture: stacking a vast number of nodes across many interconnected layers ([02:24](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=144s)).

![Deep Learning overview slide](./assets/frame-005.png)

Because of this depth and capacity, deep learning models do more than classify or recognize patterns—they can also **play back** (reproduce or generate) learned patterns at accuracies that, over the past decade, have frequently outperformed average human cognition ([02:56](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=176s)). Notably, despite these empirical breakthroughs in computer vision and pattern recognition, there is still no complete formal academic proof explaining why deep architectures generalize as well as they do ([08:01](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=481s)).

### Key Concepts

- **Deep Learning ([01:53](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=113s)):** A technique within machine learning that arranges large numbers of neural network nodes into many layers to learn, recognize, and reproduce complex patterns.
- **Pattern Recognition & Playback ([02:56](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=176s)):** The dual ability of deep architectures to both detect intricate structures in data and generate/reproduce plausible outputs from learned distributions.
- **Cloud-Scale Streaming Culmination ([00:44](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=44s)):** Applying a deep learning model to real-time, fast-moving data streams as the capstone big-data ML workload.

### Examples

- **Image Recognition ([03:38](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=218s)):** Looking at a photograph and identifying the subject or object inside it.
- **Generative Design Reproduction ([03:44](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=224s)):** Observing a collection of images and generalizing to produce new visual designs (e.g., DALL-E, Midjourney) ([07:43](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=463s)).
- **Text Understanding & Summarization ([03:51](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=231s)):** Reading massive text corpora and producing succinct, human-readable summaries (e.g., ChatGPT) ([07:43](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=463s)).

### Key Takeaways

- Deep learning is a layered neural-network **technique inside machine learning**, specialized for pattern mining and generation.
- Its multi-layer scale allows it to match or exceed average human performance on vision and language tasks.
- Week 10 connects these models to cloud-scale big data and real-time streaming inference.

---

## 2. Data, Compute, and Hardware Foundations

Deep learning's layered architecture creates a double-edged challenge: tuning millions of interconnected weights across many layers requires **massive labeled datasets**—often running into millions of labeled examples ([04:20](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=260s)). One practical exception is **transfer learning**, where you take an already trained deep network, strip off its outer decision layer(s), keep the earlier feature-extracting layers intact, and retrain only the final layer connections for a new, related task ([05:01](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=301s)). Because the earlier weights already capture general patterns in similar data, transfer learning needs far fewer labeled examples ([05:50](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=350s)).

Alongside data volume, deep learning demands enormous **compute power** ([06:14](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=374s)). During training, the fundamental unit of computation is **error propagation** (backpropagation)—adjusting inter-node weights based on prediction errors—which reduces mathematically to large-scale **matrix multiplication** ([06:23](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=383s)). Hardware originally built for gaming and video rendering—**Graphics Processing Units (GPUs)**—excels at parallel matrix math and executes deep learning orders of magnitude faster than standard laptop CPUs ([06:56](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=416s)).

This hardware-friendly architecture also explains why deep learning displaced **classical machine learning** on perceptual tasks ([08:22](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=502s)). Classical ML workflows require manual feature engineering, model selection, and hyperparameter tuning, which quickly hit diminishing returns on complex inputs ([08:24](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=504s)). In contrast, a deep network naturally supports **task parallelism** on a multi-core single machine with one or more GPUs, assigning weight-update computations across GPU cores so each training pass—called an **epoch**—completes rapidly ([11:31](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=691s)).

### Key Concepts

- **Massive Labeled Data ([04:50](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=290s)):** Deep networks generally require millions of labeled records to calibrate weights across many layers from scratch.
- **Transfer Learning ([05:04](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=304s)):** Reusing the pre-trained inner layers and weights of an existing network while replacing and retraining only the final output layer(s) for a related objective.
- **Error Propagation & Matrix Math ([06:30](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=390s)):** Updating network weights from prediction errors via large-scale matrix multiplications.
- **GPU (Graphics Processing Unit) ([07:21](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=441s)):** Specialized processors originally designed for gaming/video that dominate AI workloads because of their massive parallelism on matrix operations.
- **Task Parallelism ([11:41](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=701s)):** Parallelizing different parts of a single training computation (such as weight updates) across multi-core GPUs on a single machine.
- **Epoch ([12:01](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=721s)):** One full iteration of weight training over the training dataset.

### Examples

- **Facial Recognition: Classical ML vs. Deep Learning ([08:41](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=521s)):** Building a classifier to identify professors (e.g., Rangarajan) from camera photos using classical models like a **Support Vector Machine (SVM)** or **Decision Tree** forces you to hand-engineer features—glasses, mustache, hair, formal vs. informal T-shirt, ear length, facial asymmetry, headgear ([09:16](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=556s)). After 2–3 trial-and-error iterations adding edge-case features, accuracy plateaus ([10:54](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=654s)). Deep learning learns those visual abstractions directly from pixels.

### Code Snippets

*Illustrative PyTorch snippet demonstrating **transfer learning**: freezing inner pre-trained layers and replacing only the final classification layer for a smaller target dataset (e.g., professor photos).*

```python
import torch.nn as nn
import torchvision.models as models

# Load a pre-trained ResNet model (inner weights already learned on massive data)
model = models.resnet18(weights=models.ResNet18_Weights.DEFAULT)

# Freeze inner layers so existing pattern-recognition weights are preserved
for param in model.parameters():
    param.requires_grad = False

# Replace only the final layer for a new task (e.g., 10 professors)
num_classes = 10
model.fc = nn.Linear(model.fc.in_features, num_classes)
```

### Key Takeaways

- Training deep networks from scratch demands millions of labeled examples and GPU matrix-math acceleration; transfer learning dramatically reduces data needs for related tasks.
- Classical ML stalls on unstructured pattern tasks because hand-crafting features hits a quick accuracy ceiling.
- Single-machine multi-GPU setups accelerate each training **epoch** through **task parallelism**.

---

## 3. Pre-Trained Models, Model Compression, and Accessibility

![Pre-trained models in DL frameworks slide](./assets/frame-006.png)

Because most individuals and teams cannot afford massive labeled datasets or expensive GPU clusters, major organizations and academia—such as Google, Microsoft, Meta/Facebook, fast.ai, and OpenAI—invest capital, proprietary/web-scale datasets, and research talent into building and releasing **pre-trained models** ([12:20](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=740s)). A pre-trained model ships as a packaged file containing already-trained and tested weights along with execution documentation, and is frequently open-source so developers can inspect individual layers or deploy the model directly ([13:29](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=809s)).

For example, **ChatGPT** is powered by **GPT-3** (a Large Language Model with billions of parameters) trained on web-scale corpora and exposed over an API that returns answers within seconds ([14:13](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=853s)). However, hosting a billion-parameter model locally requires gigabytes of RAM just to load the weights into memory, which is impossible on constrained hardware like a mobile phone ([15:26](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=926s)).

To address memory and latency constraints, researchers apply **model compression**—eliminating certain weights or layers while preserving overall functionality ([15:48](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=948s)). Compression significantly shrinks model size and speeds up scoring, at the cost of a **size–accuracy trade-off** ([16:12](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=972s)). In computer vision, **ResNet** is powerful but heavy for mobile devices, whereas **MobileNet** provides a compressed, mobile-friendly alternative; frameworks like **PyTorch** (`torchvision`), **TensorFlow**, and **MXNet** distribute variants across architectures including **AlexNet**, **VGG13**, and **ResNet** ([16:25](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=985s)).

### Key Concepts

- **Pre-Trained Model ([13:29](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=809s)):** A packaged neural network whose weights have already been trained on massive datasets, ready to be deployed for scoring or fine-tuned via transfer learning.
- **Large Language Model (LLM) / GPT ([15:13](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=913s)):** A class of massive deep learning architectures (such as GPT-3 with billions of parameters) trained on web-scale text data.
- **Model Compression ([15:48](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=948s)):** Removing weights or layers from a deep network to reduce memory footprint and inference latency, accepting a controlled reduction in accuracy.

### Examples

- **GPT-3 / ChatGPT API ([14:13](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=853s)):** Billions of pre-trained weights hosted remotely so users get responses in 5–10 seconds without needing gigabytes of local model RAM.
- **ResNet vs. MobileNet ([16:37](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=997s)):** ResNet offers strong image-recognition accuracy but is large; **MobileNet** compresses the architecture to fit mobile devices with faster scoring and slightly lower accuracy.
- **PyTorch Vision Model Zoo ([17:06](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=1026s)):** Standardized pre-trained models such as **AlexNet**, **VGG13**, and **ResNet** listed at `https://pytorch.org/vision/stable/models.html` (with counterparts in TensorFlow and MXNet).

### Code Snippets

*Illustrative PyTorch snippet comparing standard vs. mobile-friendly pre-trained vision models from `torchvision.models` (referencing the lecture's PyTorch models link).*

```python
import torchvision.models as models

# Larger pre-trained vision models
alexnet = models.alexnet(weights=models.AlexNet_Weights.DEFAULT)
vgg13 = models.vgg13(weights=models.VGG13_Weights.DEFAULT)
resnet = models.resnet50(weights=models.ResNet50_Weights.DEFAULT)

# Compressed, mobile-friendly model trading some accuracy for speed and low RAM
mobilenet = models.mobilenet_v2(weights=models.MobileNet_V2_Weights.DEFAULT)
mobilenet.eval()
```

### Key Takeaways

- Pre-trained models democratize deep learning by packaging massive GPU training runs into reusable weights.
- Memory-constrained deployments use compressed models (like MobileNet instead of ResNet), trading a small drop in accuracy for much lower RAM and faster inference.

---

## 4. Challenges of Training Deep Learning Models on Big Data

When datasets grow so large that they **cannot fit on a single machine**—and practitioners rely on distributed clusters of GPUs or Apache Spark rather than mega-servers—deep learning runs into three core architectural challenges ([17:29](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=1049s)).

First is **moving from task parallelism to data parallelism** ([18:18](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=1098s)). Divide-and-conquer big-data processing partitions the data across nodes, yet deep learning continuously updates shared network weights from prediction errors ([18:33](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=1113s)). Deciding whether the neural network itself should be partitioned or how distributed workers synchronize weight updates becomes highly complex ([18:57](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=1137s)).

Second, naively running DL training on Spark leads to severe **GPU underutilization** ([19:18](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=1158s)):
- **Stage barriers and data skew ([19:41](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=1181s)):** Spark finishes an entire stage across all executors before advancing. If skew makes one executor a straggler, all other executors' GPUs sit idle waiting for it.
- **Driver-side visualization loops ([20:18](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=1218s)):** Iterative workflows (e.g., Keras paired with **TensorBoard**) pull results back to the **driver program** for inspection and tuning; while the driver serves visualizations and the user analyzes them, worker GPUs remain idle.

Third is the **JVM-to-Python impedance mismatch and the Python GIL** ([21:26](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=1286s)). Spark is fundamentally a **JVM** engine with Spark DataFrames optimized for JVM memory, whereas DL frameworks like TensorFlow and Keras run in **Python** and expect specialized formats such as **Parquet** or **TFRecords** ([21:29](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=1289s)). Converting large datasets in memory across the JVM–Python boundary hits Python's **Global Interpreter Lock (GIL)**, which serializes multi-threaded Python execution and turns data handoff into a major bottleneck ([22:25](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=1345s)).

### Key Concepts

- **Data Parallelism ([18:28](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=1108s)):** Splitting massive datasets across cluster nodes (divide and conquer) rather than fitting the entire dataset on one multi-GPU machine.
- **Weight Synchronization Problem ([18:33](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=1113s)):** Coordinating continuous error-driven weight updates across distributed workers when data is partitioned.
- **GPU Underutilization via Skew & Driver Loops ([19:39](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=1179s)):** Idle worker GPUs caused either by Spark stage stragglers under data skew or by iterative visualization (e.g., TensorBoard) running on the Spark driver.
- **JVM vs. Python Serialization & Formats ([21:29](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=1289s)):** The friction of converting JVM-backed Spark DataFrames into Python DL formats such as **Parquet** or **TFRecords**.
- **Python GIL (Global Interpreter Lock) ([22:42](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=1362s)):** A Python runtime lock that restricts multi-threaded execution in a single Python process, bottlenecking large JVM-to-Python data conversions.

### Examples

- **Keras + TensorBoard on Spark ([20:32](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=1232s)):** Executors run training iterations on partitioned data and send metrics to the driver running TensorBoard; while the driver renders charts for hyperparameter tuning, expensive worker GPUs sit completely idle.
- **Spark DataFrames to TFRecords ([22:05](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=1325s)):** Attempting an in-memory converter between Spark's JVM DataFrame representation and TensorFlow's custom TFRecord format stalls under Python's GIL when data volume is large.

### Code Snippets

*Illustrative PySpark pattern highlighting the boundary between JVM-managed Spark DataFrames and Python-based DL pipelines (e.g., writing to Parquet/TFRecords on storage rather than converting giant datasets row-by-row inside GIL-bound Python threads).*

```python
# Anti-pattern: pulling/converting huge JVM Spark DataFrames into Python memory
# hits serialization overhead and Python's GIL bottleneck.
# pdf = spark_df.toPandas()  # Risky at big-data scale!

# Preferred staging boundary: materialize Spark DataFrames into columnar/DL-friendly files
spark_df.write.mode("overwrite").parquet("gs://bucket/training_data.parquet")
```

### Key Takeaways

- Distributed DL training must solve **weight updates across data-parallel partitions** without wasting expensive GPU cycles.
- Naive Spark orchestration starves GPUs during **skewed stage barriers** and **driver-side TensorBoard iterations**.
- Bridging Spark's **JVM** DataFrames to **Python** DL libraries triggers heavy format conversion costs worsened by the **Python GIL**.

---

## 5. Challenges of Deep Learning Inference on Streaming Data

Even after a deep learning model is trained, deploying it for **scoring (inference) on fast-moving streaming data** poses a distinct scalability hurdle ([23:28](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=1408s)). Distributed streaming frameworks such as **Spark Streaming** and **Google Cloud Dataflow** achieve massive parallelism through a decoupled, stateless divide-and-conquer execution model ([23:51](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=1431s)).

Under this model, the streaming engine assumes every task invocation is completely **standalone and independent** of every other invocation ([24:14](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=1454s)). Because deep learning models have very large memory footprints, a naive Python scoring function will load the entire neural network **afresh on every single invocation**, making real-time scoring prohibitively expensive in both **latency** and **compute cost** ([24:05](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=1445s)). Solving both distributed training and efficient streaming scoring is the focus of the remaining Week 10 lectures ([24:48](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=1488s)).

### Key Concepts

- **Streaming Model Scoring ([23:28](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=1408s)):** Running inference with a trained deep learning model continuously over high-velocity incoming records.
- **Stateless Standalone Invocation Assumption ([24:14](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=1454s)):** Streaming engines (like Spark Streaming and Dataflow) treat each parallel execution unit independently, which can inadvertently force repeated initialization of large model weights.
- **Model-Reloading Latency & Cost ([24:31](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=1471s)):** Re-reading a multi-hundred-megabyte or multi-gigabyte DL network into Python memory per invocation makes streaming inference unacceptably slow and costly.

### Examples

- **Spark Streaming / Dataflow Per-Record Reload Trap ([24:01](https://www.youtube.com/watch?v=0TGGYjpCQbQ&t=1441s)):** If a Spark Streaming or Dataflow pipeline calls a Python scoring function that instantiates a large pre-trained DL model inside the function body, every event or micro-task pays the full model-loading penalty before making a single prediction.

### Code Snippets

*Illustrative PySpark snippet contrasting naive per-row model loading against loading/broadcasting once per worker or partition (previewing how big-data engines avoid repeated initialization).*

```python
# ANTI-PATTERN: Loads the large DL model from disk on EVERY record/invocation
def score_naive(image_bytes):
    model = load_large_dl_model()  # Prohibitive latency & memory cost!
    return model.predict(image_bytes)

# BETTER PATTERN: Initialize the model once per partition/worker, not per record
def score_partition(records):
    model = load_large_dl_model()  # Loaded once for the whole partition batch
    for rec in records:
        yield model.predict(rec)
```

### Key Takeaways

- Streaming engines like **Spark Streaming** and **Dataflow** assume independent, stateless function invocations.
- Large DL models cannot be reloaded per invocation without ruining streaming latency and cost—later Week 10 lectures examine the tools and patterns that solve both distributed training and streaming scoring.
