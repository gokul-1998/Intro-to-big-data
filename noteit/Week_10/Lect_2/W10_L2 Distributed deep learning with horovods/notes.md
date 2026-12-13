# W10_L2: Distributed deep learning with horovods

## Quick Summary

- **Distributed DL Goal ([00:48](https://www.youtube.com/watch?v=zzkOcE0g29I&t=48s)):** Writing distributed training code across multiple GPUs on one machine—or across a cluster—should require virtually the same coding effort as training on a single GPU.
- **Parameter Server Bottleneck ([01:40](https://www.youtube.com/watch?v=zzkOcE0g29I&t=100s)):** Earlier frameworks like Google's Distributed TensorFlow relied on centralized **parameter servers**, whose heavy network chatter quickly bottlenecked against much faster GPU compute speeds.
- **Horovod & MPI Foundations ([03:25](https://www.youtube.com/watch?v=zzkOcE0g29I&t=205s)):** Open-sourced by Uber, **Horovod** eliminates parameter servers, works neutrally across TensorFlow, Keras, PyTorch, and Apache MXNet, and coordinates processes via **MPI** (`rank`, `local_rank`, `Allreduce`, `Allgather`, `Broadcast`).
- **Core Horovod Usage Rules ([10:05](https://www.youtube.com/watch?v=zzkOcE0g29I&t=605s)):** Map 1 process per GPU, use **batch learning** with a cluster-scaled learning rate, wrap gradient descent in `DistributedOptimizer`, checkpoint only on **worker 0**, and enable **autotuning**.
- **Horovod on Spark ([15:44](https://www.youtube.com/watch?v=zzkOcE0g29I&t=944s)):** Integrates natively into Spark via the high-level `KerasEstimator` (`fit` / `transform`) or low-level `horovod.spark.run` API, automating JVM-to-DL data exchange without managing a separate cluster.
- **What Horovod Solves vs. Leaves Open ([21:11](https://www.youtube.com/watch?v=zzkOcE0g29I&t=1271s)):** Horovod solves distributed weight updates and Spark-to-DL data exchange and softens MapReduce stage barriers via MPI, while driver-side TensorBoard loops and **streaming DL scoring** require additional solutions.

---

## 1. Distributed Deep Learning Goal and Parameter Server Limitations

![Distributed Deep Learning slide](./assets/frame-004.png)

Continuing from the big-data deep learning challenges introduced in the previous lecture, this session examines how to achieve **data parallelism** cleanly when training neural networks across large datasets ([00:14](https://www.youtube.com/watch?v=zzkOcE0g29I&t=14s)). The overarching design goal is developer ergonomics: the coding effort required to train a model on a **single GPU** should be nearly identical to training on **multiple GPUs on one machine** or **multiple GPUs across a cluster** ([00:48](https://www.youtube.com/watch?v=zzkOcE0g29I&t=48s)). When that holds, the incremental engineering cost of scaling from small data to big data becomes negligible ([01:15](https://www.youtube.com/watch?v=zzkOcE0g29I&t=75s)).

An early open-source attempt at this was Google's **Distributed TensorFlow**, which ran TensorFlow across multiple machines using a dedicated **Parameter Server** (either a single server or a cluster of servers) ([01:40](https://www.youtube.com/watch?v=zzkOcE0g29I&t=100s)). The parameter server held all shared model weights, and worker machines asynchronously pushed weight updates back to it without waiting for one another ([02:14](https://www.youtube.com/watch?v=zzkOcE0g29I&t=134s)). However, because every weight exchange traversed network interfaces—which have much higher latency than GPU compute—the constant network "chatter" caused severe scaling bottlenecks ([02:41](https://www.youtube.com/watch?v=zzkOcE0g29I&t=161s)).

To eliminate that bottleneck, Uber created and open-sourced **Horovod** ([03:25](https://www.youtube.com/watch?v=zzkOcE0g29I&t=205s)). Horovod provides a framework-generalizable distributed deep learning layer without requiring any extra external servers such as parameter servers ([03:41](https://www.youtube.com/watch?v=zzkOcE0g29I&t=221s)).

### Key Concepts

- **Zero-Friction Scaling Goal ([00:52](https://www.youtube.com/watch?v=zzkOcE0g29I&t=52s)):** Writing single-GPU, multi-GPU, and multi-node distributed training code with nearly identical effort.
- **Parameter Server ([02:14](https://www.youtube.com/watch?v=zzkOcE0g29I&t=134s)):** An external server (or server pool) in early Distributed TensorFlow that stored global model weights and received asynchronous updates from training workers.
- **Network Chatter Bottleneck ([02:47](https://www.youtube.com/watch?v=zzkOcE0g29I&t=167s)):** High-volume weight traffic crossing slow network interfaces to and from parameter servers, failing to keep pace with fast GPUs.
- **Horovod ([03:25](https://www.youtube.com/watch?v=zzkOcE0g29I&t=205s)):** An open-source distributed deep learning framework originated at Uber that removes parameter servers and generalizes across major DL libraries.

### Examples

- **Distributed TensorFlow vs. Horovod ([01:54](https://www.youtube.com/watch?v=zzkOcE0g29I&t=114s)):** In Distributed TensorFlow, every worker continually sends weight updates over the network to dedicated parameter servers; in Horovod, worker processes coordinate weight synchronization directly with one another without extra parameter server nodes ([03:54](https://www.youtube.com/watch?v=zzkOcE0g29I&t=234s)).

### Key Takeaways

- Distributed DL frameworks aim to make multi-node GPU scaling require minimal code changes beyond single-GPU scripts.
- Centralized **parameter servers** create a network communication bottleneck relative to GPU speed; **Horovod** removes those extra servers entirely.

---

## 2. Horovod Architecture and MPI Foundations

![Horovod - Introduction slide](./assets/frame-005.png)

Horovod was built around two foundational architectural decisions. First, it acts as a **framework-neutral layer**—much as Keras abstracts over TensorFlow or PyTorch—providing cross-compatibility across **TensorFlow, Keras, PyTorch, and Apache MXNet** so users can scale on 1 GPU or a multi-GPU cluster with minimal code edits ([04:12](https://www.youtube.com/watch?v=zzkOcE0g29I&t=252s)).

Second, Horovod leverages **MPI (Message Passing Interface)**—specifically implementations like **Open MPI**—a long-standing open standard for distributed-memory parallel computing in scientific workloads ([05:01](https://www.youtube.com/watch?v=zzkOcE0g29I&t=301s)). Like MapReduce, MPI operates on clusters where memory is **distributed** rather than shared, exchanging in-memory data across machines ([05:34](https://www.youtube.com/watch?v=zzkOcE0g29I&t=334s)). However, unlike MapReduce/MPP (Massively Parallel Processing) where every machine is treated equally behind strict all-or-nothing stage barriers, MPI supports **point-to-point communication** and allows certain nodes to take specialized coordination roles alongside collective scatter/gather primitives ([06:17](https://www.youtube.com/watch?v=zzkOcE0g29I&t=377s)).

Within MPI and Horovod, every parallel process is identified by two indices ([07:38](https://www.youtube.com/watch?v=zzkOcE0g29I&t=458s)):
- **`rank` ([07:45](https://www.youtube.com/watch?v=zzkOcE0g29I&t=465s)):** A globally unique process identifier across the entire cluster (`size` = total parallel processes).
- **`local_rank` ([08:48](https://www.youtube.com/watch?v=zzkOcE0g29I&t=528s)):** The process identifier local to a single physical worker machine.

To synchronize weights and tensors across processes, MPI specifies five standard collective operations: **Allreduce** (aggregate across all ranks), **Allgather** (collect values from all ranks), **Broadcast** (send from one machine to all ranks), **Reducescatter**, and **Alltoall** ([09:02](https://www.youtube.com/watch?v=zzkOcE0g29I&t=542s)).

### Key Concepts

- **Framework Neutrality ([04:12](https://www.youtube.com/watch?v=zzkOcE0g29I&t=252s)):** Horovod supports TensorFlow, Keras, PyTorch, and Apache MXNet through consistent distributed primitives.
- **MPI / Open MPI ([05:09](https://www.youtube.com/watch?v=zzkOcE0g29I&t=309s)):** A distributed-memory message-passing specification (implemented by Open MPI) supporting both collective operations and point-to-point messaging.
- **Rank vs. Local Rank ([07:38](https://www.youtube.com/watch?v=zzkOcE0g29I&t=458s)):** `rank` uniquely identifies a process across the whole cluster (`size` total processes), while `local_rank` identifies the process within its host machine.
- **MPI Collective Primitives ([09:26](https://www.youtube.com/watch?v=zzkOcE0g29I&t=566s)):** `Allreduce`, `Allgather`, `Broadcast`, `Reducescatter`, and `Alltoall` facilitate message exchanges for gradient and weight updates.

### Examples

- **3-Node × 5-Executor Cluster Numbering ([07:49](https://www.youtube.com/watch?v=zzkOcE0g29I&t=469s)):** Suppose a Spark cluster has 3 worker nodes with 5 executors (1 GPU per executor) each, giving `size = 15`. Global `rank` spans 1–15 across the three machines (1–5 on node 1, 6–10 on node 2, 11–15 on node 3), while `local_rank` is 1–5 on *each* of the three machines (0-indexed in standard code APIs).

### Code Snippets

*Illustrative Horovod initialization showing how `size`, `rank`, and `local_rank` are queried at runtime (e.g., to pin a process to its local GPU).*

```python
import horovod.tensorflow as hvd

# Initialize Horovod / MPI runtime
hvd.init()

print(f"Cluster size={hvd.size()}, global rank={hvd.rank()}, local_rank={hvd.local_rank()}")
```

### Key Takeaways

- Horovod sits neutrally atop **TensorFlow, Keras, PyTorch, and MXNet** and uses **Open MPI** for distributed-memory communication.
- Unlike strict MapReduce/MPP barriers, MPI supports both collective reductions (`Allreduce`, `Allgather`) and **point-to-point** messaging, identifying workers by `rank` and `local_rank`.

---

## 3. Horovod Best Practices and Usage Mechanics

![Horovod - Usage slide](./assets/frame-006.png)

In practice, running Horovod effectively relies on five key operational patterns ([10:05](https://www.youtube.com/watch?v=zzkOcE0g29I&t=605s)):

1. **1:1 Process-to-GPU Mapping ([10:09](https://www.youtube.com/watch?v=zzkOcE0g29I&t=609s)):** Assign one Horovod training process to one GPU (`size` = total GPUs in the cluster). Cluster CPUs (such as Spark CPU stages) typically perform **ETL and data preparation** before handing prepared training data off to GPUs ([10:39](https://www.youtube.com/watch?v=zzkOcE0g29I&t=639s)).
2. **Batch Learning & Scaled Learning Rate ([10:59](https://www.youtube.com/watch?v=zzkOcE0g29I&t=659s)):** Because Horovod replicates a full copy of the model onto every GPU process and each GPU updates weights on its own data shard, **online learning** (syncing after every single record) would flood the network with chatter ([11:27](https://www.youtube.com/watch?v=zzkOcE0g29I&t=687s)). **Batch learning** is therefore mandatory, and to compensate for coarser batch updates, the **learning rate should be scaled up**—typically multiplied by the cluster size (number of workers) ([12:40](https://www.youtube.com/watch?v=zzkOcE0g29I&t=760s)).
3. **`DistributedOptimizer` & Gradient Averaging ([13:07](https://www.youtube.com/watch?v=zzkOcE0g29I&t=787s)):** Rather than re-implementing gradient descent algorithms (which minimize prediction loss toward a minimum), Horovod wraps the native DL framework's optimizer in `DistributedOptimizer`, delegates local gradient computation to it, and runs **Allreduce / Allgather** to average gradients so all model copies retain identical synchronized weights ([13:35](https://www.youtube.com/watch?v=zzkOcE0g29I&t=815s)).
4. **Checkpointing Only on Worker 0 ([14:47](https://www.youtube.com/watch?v=zzkOcE0g29I&t=887s)):** Since every worker holds an identical synchronized model copy after averaging, saving checkpoints on every worker wastes storage and creates duplicate versions; checkpoint only on **worker node 0** (`rank == 0`) for recovery ([14:57](https://www.youtube.com/watch?v=zzkOcE0g29I&t=897s)).
5. **Autotuning ([15:08](https://www.youtube.com/watch?v=zzkOcE0g29I&t=908s)):** Horovod exposes internal distribution parameters (such as when and how much to fuse/distribute tensors); enabling its built-in **autotuning** automatically tunes runtime parameters for peak throughput ([15:14](https://www.youtube.com/watch?v=zzkOcE0g29I&t=914s)).

### Key Concepts

- **1:1 Process–GPU Mapping ([10:12](https://www.youtube.com/watch?v=zzkOcE0g29I&t=612s)):** Binding each Horovod process to a single GPU so total MPI `size` equals the available GPU count, while CPUs handle upstream ETL.
- **Batch Learning & Learning-Rate Scaling ([10:59](https://www.youtube.com/watch?v=zzkOcE0g29I&t=659s)):** Training on mini-batches rather than per-record online updates to avoid network saturation, scaling the learning rate by the number of workers.
- **`DistributedOptimizer` ([13:11](https://www.youtube.com/watch?v=zzkOcE0g29I&t=791s)):** Horovod's optimizer wrapper that delegates local gradient computation to the underlying DL library and synchronizes weights via `Allreduce` / `Allgather`.
- **Worker-0 Checkpointing ([14:57](https://www.youtube.com/watch?v=zzkOcE0g29I&t=897s)):** Saving recovery checkpoints solely from `rank == 0` because all workers stay synchronized.
- **Autotuning ([15:08](https://www.youtube.com/watch?v=zzkOcE0g29I&t=908s)):** Automated runtime optimization of Horovod's internal communication and batching parameters.

### Examples

- **15-GPU Model Divergence & Resynchronization ([11:36](https://www.youtube.com/watch?v=zzkOcE0g29I&t=696s)):** On a 15-GPU cluster, Horovod places 15 independent model copies in GPU memory. During an epoch, each GPU updates its copy using its distinct partition of training data, causing the 15 copies to diverge temporarily until `DistributedOptimizer` runs `Allreduce` / `Allgather` to average their gradients and bring all 15 copies back to identical weights ([14:18](https://www.youtube.com/watch?v=zzkOcE0g29I&t=858s)).

### Code Snippets

*Illustrative Python snippet reflecting Horovod's five usage rules: learning-rate scaling by `hvd.size()`, `DistributedOptimizer` wrapping, and checkpointing only on `hvd.rank() == 0`.*

```python
import tensorflow as tf
import horovod.tensorflow.keras as hvd

hvd.init()

# Scale learning rate by cluster size (number of Horovod workers/GPUs)
base_lr = 0.01
opt = tf.keras.optimizers.SGD(learning_rate=base_lr * hvd.size())

# Wrap native optimizer so gradients are averaged via Allreduce/Allgather
opt = hvd.DistributedOptimizer(opt)

callbacks = [hvd.callbacks.BroadcastGlobalVariablesCallback(0)]
if hvd.rank() == 0:
    # Checkpoint only on worker node 0
    callbacks.append(tf.keras.callbacks.ModelCheckpoint("./checkpoint-{epoch}.keras"))
```

### Key Takeaways

- Each GPU runs a dedicated Horovod process holding a full copy of the model, trained via **batch learning** with a worker-scaled learning rate.
- `DistributedOptimizer` keeps all copies synchronized via gradient averaging, while **worker-0 checkpointing** and **autotuning** prevent redundant I/O and optimize cluster performance.

---

## 4. Integrating Horovod with Apache Spark (`horovod.spark`)

Combining **Horovod with Apache Spark** enables end-to-end data-parallel distributed deep learning directly inside a Spark cluster without provisioning or managing a separate DL cluster ([15:44](https://www.youtube.com/watch?v=zzkOcE0g29I&t=944s)). Horovod's Spark integration handles both **data exchange** between Spark DataFrames and DL library formats as well as **model training and evaluation** natively within Spark ([16:01](https://www.youtube.com/watch?v=zzkOcE0g29I&t=961s)).

Horovod on Spark exposes two API tiers ([16:51](https://www.youtube.com/watch?v=zzkOcE0g29I&t=1011s)):
- **High-level Estimator API (e.g., `KerasEstimator`):** Fits seamlessly into Spark ML workflows using `.fit(train_df)` and `.transform(test_df)` while hiding distributed plumbing ([16:54](https://www.youtube.com/watch?v=zzkOcE0g29I&t=1014s)).
- **Lower-level `horovod.spark.run` API:** Allows custom distributed training functions when the Estimator abstraction needs fine-grained overrides ([17:14](https://www.youtube.com/watch?v=zzkOcE0g29I&t=1034s)).

In the lecture's walkthrough ([17:27](https://www.youtube.com/watch?v=zzkOcE0g29I&t=1047s)), the instructor imports `horovod.spark.keras as hvd`, defines a compact 4-layer Keras neural network, configures an **SGD** optimizer (noting an unscaled learning rate of `0.1` that should ideally be scaled by cluster size) and **binary cross-entropy** loss, and wires everything into `KerasEstimator`—specifying 4 processes (`num_proc=4`), an experiment/checkpoint store on **HDFS** (or GCS), feature columns (`features`), label column (`y`), and batch size ([18:14](https://www.youtube.com/watch?v=zzkOcE0g29I&t=1094s)). Calling `estimator.fit(train_df)` trains the model across Spark executors and returns a transformer whose `.transform(test_df)` outputs predictions into a `predict` column ([20:03](https://www.youtube.com/watch?v=zzkOcE0g29I&t=1203s)). Aside from configuring the Horovod estimator, the Keras model definition itself remains virtually unchanged from single-machine Keras ([20:38](https://www.youtube.com/watch?v=zzkOcE0g29I&t=1238s)).

### Key Concepts

- **`horovod.spark.keras.KerasEstimator` ([19:21](https://www.youtube.com/watch?v=zzkOcE0g29I&t=1161s)):** A Spark ML–compatible Estimator wrapping Keras models, optimizers, loss functions, distributed storage (`store`), and process count (`num_proc`).
- **`horovod.spark.run` ([17:14](https://www.youtube.com/watch?v=zzkOcE0g29I&t=1034s)):** The lower-level Horovod-on-Spark API for custom training loops not covered by the Estimator API.
- **Fit / Transform Lifecycle ([20:05](https://www.youtube.com/watch?v=zzkOcE0g29I&t=1205s)):** Training on a Spark DataFrame via `estimator.fit(train_df)` produces a fitted model transformer scored via `model.transform(test_df)`.
- **Distributed Store (HDFS / GCS) ([19:09](https://www.youtube.com/watch?v=zzkOcE0g29I&t=1149s)):** Shared storage path where Horovod on Spark persists intermediate experiment runs, logs, and checkpoints.

### Examples

- **4-Layer Keras Binary Classifier on Spark ([18:14](https://www.youtube.com/watch?v=zzkOcE0g29I&t=1094s)):** A Keras model trained with `SGD(lr=0.1)` and `binary_crossentropy` loss via `hvd.KerasEstimator` using `num_proc=4`, HDFS logging, `features` input column, and `y` target column, producing predictions in `predict` on `test_df`.

### Code Snippets

*Illustrative Horovod-on-Spark (`horovod.spark.keras`) pipeline reconstructing the structure walked through in the lecture ([18:14](https://www.youtube.com/watch?v=zzkOcE0g29I&t=1094s)–[20:38](https://www.youtube.com/watch?v=zzkOcE0g29I&t=1238s)).*

```python
import tensorflow as tf
import horovod.spark.keras as hvd
from horovod.spark.common.store import Store

# 1. Define standard Keras model, optimizer, and loss
model = tf.keras.Sequential([
    tf.keras.layers.Dense(64, activation="relu", input_shape=(num_features,)),
    tf.keras.layers.Dense(32, activation="relu"),
    tf.keras.layers.Dense(16, activation="relu"),
    tf.keras.layers.Dense(1, activation="sigmoid"),
])
optimizer = tf.keras.optimizers.SGD(learning_rate=0.1)  # Should scale by num_proc in practice
loss = "binary_crossentropy"

# 2. Configure Horovod KerasEstimator on Spark
store = Store.create("hdfs:///user/spark/horovod_logs")
keras_estimator = hvd.KerasEstimator(
    num_proc=4,
    store=store,
    model=model,
    optimizer=optimizer,
    loss=loss,
    feature_cols=["features"],
    label_cols=["y"],
    batch_size=32,
    epochs=10,
)

# 3. Train on Spark DataFrame and score test Spark DataFrame
keras_model = keras_estimator.fit(train_df)
predictions_df = keras_model.setOutputCols(["predict"]).transform(test_df)
```

### Key Takeaways

- `horovod.spark` eliminates separate cluster setup by embedding distributed DL training and evaluation inside Spark's `fit()`/`transform()` workflow.
- Your Keras model code stays largely identical to single-machine code; `KerasEstimator` abstracts away distributed orchestration, while `horovod.spark.run` remains available for custom needs.

---

## 5. Reconciling W10_L1 Big Data Challenges with Horovod on Spark

Closing the loop on the four big-data deep learning challenges raised in Lecture 1, Horovod on Spark addresses most—but not all—of them ([21:05](https://www.youtube.com/watch?v=zzkOcE0g29I&t=1265s)):

- **1. Partitioning the DL Network & Weight Updates — Solved ([21:11](https://www.youtube.com/watch?v=zzkOcE0g29I&t=1271s)):** The neural network architecture itself is **not partitioned**; instead, Horovod places a full copy on every GPU and coordinates weight synchronization seamlessly via `DistributedOptimizer` inside `KerasEstimator` ([21:29](https://www.youtube.com/watch?v=zzkOcE0g29I&t=1289s)).
- **2. JVM-to-Python Data Conversion & GIL Bottleneck — Solved ([21:54](https://www.youtube.com/watch?v=zzkOcE0g29I&t=1314s)):** Horovod on Spark handles the data exchange between JVM-backed Spark DataFrames and Python deep learning libraries automatically using Horovod's dedicated data loader ([22:03](https://www.youtube.com/watch?v=zzkOcE0g29I&t=1323s)).
- **3. GPU Underutilization on Spark — Partially Mitigated ([22:26](https://www.youtube.com/watch?v=zzkOcE0g29I&t=1346s)):**
  - *Stage Skew:* Unlike MapReduce's rigid all-worker synchronization barriers, MPI supports **point-to-point** weight exchanges and differentiated machine roles, softening the impact of skew (though skew still affects training to some extent) ([22:37](https://www.youtube.com/watch?v=zzkOcE0g29I&t=1357s)).
  - *TensorBoard Driver Visualization:* Horovod **does not** fix idle GPU cycles caused by pulling metrics back to the Spark driver for front-end TensorBoard visualization and manual tuning—other strategies are required for that ([23:08](https://www.youtube.com/watch?v=zzkOcE0g29I&t=1388s)).
- **4. Deep Learning Scoring on Streaming Big Data — Open (Next Lecture) ([23:22](https://www.youtube.com/watch?v=zzkOcE0g29I&t=1402s)):** Efficiently scoring fast-moving streaming data with large DL models without reloading them per invocation is the remaining challenge addressed in the next lecture ([23:28](https://www.youtube.com/watch?v=zzkOcE0g29I&t=1408s)).

### Key Concepts

- **Replicated-Model Data Parallelism ([21:29](https://www.youtube.com/watch?v=zzkOcE0g29I&t=1289s)):** Avoiding complex model partitioning by replicating the full network per GPU and synchronizing gradients via `DistributedOptimizer`.
- **Spark-to-DL Data Exchange Automation ([21:54](https://www.youtube.com/watch?v=zzkOcE0g29I&t=1314s)):** Horovod's built-in Spark integration bridging Spark DataFrames to DL training workers.
- **MPI Barrier Relaxation vs. TensorBoard Bottleneck ([22:37](https://www.youtube.com/watch?v=zzkOcE0g29I&t=1357s)):** MPI's point-to-point flexibility reduces strict MapReduce barrier stalls, whereas driver-bound TensorBoard visualization pauses remain outside Horovod's scope.

### Examples

- **Challenge Resolution Matrix ([21:11](https://www.youtube.com/watch?v=zzkOcE0g29I&t=1271s)–[23:30](https://www.youtube.com/watch?v=zzkOcE0g29I&t=1410s)):**
  - Distributed weight updates -> **Solved** by replicated model copies + `DistributedOptimizer`.
  - Spark DataFrame <-> DL format conversion -> **Solved** by Horovod's Spark data-exchange loader.
  - Skewed stage barriers -> **Reduced** (not eliminated) by MPI point-to-point communication.
  - Driver TensorBoard idle loops & streaming DL scoring -> **Not solved by Horovod** (streaming scoring covered next).

### Key Takeaways

- Horovod on Spark resolves distributed weight synchronization and Spark DataFrame-to-DL data handoff cleanly.
- MPI softens Spark stage-barrier rigidity under skew, but iterative **TensorBoard** driver loops and **streaming DL scoring** require separate solutions.
