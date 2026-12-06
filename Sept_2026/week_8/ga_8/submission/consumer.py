from pyspark.sql import SparkSession
from pyspark.sql.functions import window, count, col, from_json
from pyspark.sql.types import StructType, StringType

KAFKA_BROKER = "10.128.0.3:9092"  # Kafka VM internal IP (same VPC: Dataproc=us-central1, Kafka=us-central1)
TOPIC = "stream-topic"

spark = SparkSession.builder \
    .appName("KafkaStreamConsumer") \
    .getOrCreate()
spark.sparkContext.setLogLevel("WARN")

schema = StructType() \
    .add("id", StringType()) \
    .add("value", StringType()) \
    .add("category", StringType())

df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BROKER) \
    .option("subscribe", TOPIC) \
    .option("startingOffsets", "earliest") \
    .load()

parsed = df.select(
    from_json(col("value").cast("string"), schema).alias("data"),
    col("timestamp")
).select("data.*", "timestamp")

# Count rows seen in 10-second windows, trigger every 5 seconds
windowed = parsed \
    .groupBy(window("timestamp", "10 seconds")) \
    .agg(count("*").alias("row_count"))

query = windowed.writeStream \
    .outputMode("complete") \
    .format("console") \
    .trigger(processingTime="5 seconds") \
    .option("truncate", False) \
    .option("checkpointLocation", "/tmp/spark-checkpoints") \
    .start()

query.awaitTermination()