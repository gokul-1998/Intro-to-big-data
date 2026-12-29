import time
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

RAW_GCS_PATH = "gs://gokul_ibd_bucket/oppe2/globalAirQuality.csv"
KAFKA_BROKER = "10.128.0.8:9092"
TOPIC = "air-quality-stream"
SLEEP_SECONDS = 2.0

VALUE_COLS = ["aqi", "pm25", "pm10", "no2", "so2", "o3", "co"]

spark = SparkSession.builder.appName("AirQualityBatchProducer").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# 1. Read raw CSV from GCS
raw_df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "false")
    .option("mode", "PERMISSIVE")
    .option("columnNameOfCorruptRecord", "_corrupt_record")
    .csv(RAW_GCS_PATH)
)

for c in raw_df.columns:
    norm = c.strip().lower().replace(".", "_")
    if norm != c:
        raw_df = raw_df.withColumnRenamed(c, norm)

raw_count = raw_df.count()
print(f"[RAW] Rows loaded from GCS: {raw_count}", flush=True)

# 2. Filter corrupt / malformed rows
df = raw_df.filter(F.col("_corrupt_record").isNull()) if "_corrupt_record" in raw_df.columns else raw_df

df = df.select(
    F.trim(F.col("city")).alias("city"),
    F.date_trunc("hour", F.to_timestamp(F.trim(F.col("timestamp")))).alias("event_time"),
    *[F.col(c).cast(DoubleType()).alias(c) for c in VALUE_COLS],
)

valid_cond = F.col("city").isNotNull() & (F.col("city") != "") & F.col("event_time").isNotNull()
for c in VALUE_COLS:
    valid_cond = valid_cond & F.col(c).isNotNull() & (~F.isnan(F.col(c))) & (F.col(c) >= 0)

clean_df = (
    df.filter(valid_cond)
    .groupBy("city", "event_time")
    .agg(*[F.avg(c).alias(c) for c in VALUE_COLS])
)

clean_count = clean_df.count()
city_count = clean_df.select("city").distinct().count()
print(f"[CLEAN] Valid rows: {clean_count} | Dropped corrupt/invalid: {raw_count - clean_count} | Cities: {city_count}", flush=True)

# 3. Complete hourly spine & forward-fill missing hours per city
min_ts, max_ts = clean_df.agg(F.min("event_time"), F.max("event_time")).first()
print(f"[RANGE] {min_ts} -> {max_ts}", flush=True)

cities_df = clean_df.select("city").distinct()
hours_df = (
    spark.createDataFrame([(min_ts, max_ts)], ["min_ts", "max_ts"])
    .select(F.explode(F.sequence("min_ts", "max_ts", F.expr("INTERVAL 1 HOUR"))).alias("event_time"))
)
joined_df = cities_df.crossJoin(hours_df).join(clean_df, on=["city", "event_time"], how="left")
missing_before = joined_df.filter(F.col("aqi").isNull()).count()

w_fill = Window.partitionBy("city").orderBy("event_time").rowsBetween(Window.unboundedPreceding, 0)
filled_df = joined_df
for c in VALUE_COLS:
    filled_df = filled_df.withColumn(c, F.last(F.col(c), ignorenulls=True).over(w_fill))

filled_df = (
    filled_df.filter(F.col("aqi").isNotNull())
    .withColumn("event_time_str", F.date_format("event_time", "yyyy-MM-dd HH:mm:ss"))
    .orderBy("event_time", "city")
    .cache()
)

print(f"[FILLED] Missing hours filled: {missing_before} | Total records to publish: {filled_df.count()}", flush=True)

# 4. Publish chronologically, 1 simulated hour at a time
hours = [
    r["event_time_str"]
    for r in filled_df.select("event_time_str").distinct().orderBy("event_time_str").collect()
]

for idx, h_str in enumerate(hours, start=1):
    hour_batch = filled_df.filter(F.col("event_time_str") == h_str)
    cnt = hour_batch.count()
    (
        hour_batch
        .select(
            F.col("city").cast("string").alias("key"),
            F.to_json(F.struct("event_time_str", "city", *VALUE_COLS)).alias("value"),
        )
        .write
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("topic", TOPIC)
        .save()
    )
    print(f"[PRODUCED {idx}/{len(hours)}] {h_str} -> {cnt} cities sent to '{TOPIC}'", flush=True)
    time.sleep(SLEEP_SECONDS)

print("[DONE] All cleaned hourly records published.", flush=True)
spark.stop()