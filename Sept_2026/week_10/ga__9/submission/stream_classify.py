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