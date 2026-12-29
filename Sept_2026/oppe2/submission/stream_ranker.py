from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

KAFKA_BROKER = "10.128.0.8:9092"
TOPIC = "air-quality-stream"
CHECKPOINT_DIR = "gs://gokul_ibd_bucket/oppe2/checkpoints/air_quality_rank"

WINDOW_DURATION = "8 hours"
SLIDE_DURATION = "1 hour"
EXPECTED_CITIES = 50

spark = SparkSession.builder.appName("AirQualityStreamingRanker").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("event_time_str", StringType(), True),
    StructField("city", StringType(), True),
    StructField("aqi", DoubleType(), True),
    StructField("pm25", DoubleType(), True),
    StructField("pm10", DoubleType(), True),
    StructField("no2", DoubleType(), True),
    StructField("so2", DoubleType(), True),
    StructField("o3", DoubleType(), True),
    StructField("co", DoubleType(), True),
])

raw_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BROKER)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "latest")
    .option("failOnDataLoss", "false")
    .load()
)

parsed_stream = (
    raw_stream
    .select(F.from_json(F.col("value").cast("string"), schema).alias("d"))
    .select("d.*")
    .withColumn("event_time", F.to_timestamp(F.col("event_time_str"), "yyyy-MM-dd HH:mm:ss"))
    .filter(F.col("event_time").isNotNull() & F.col("city").isNotNull())
    .withColumn("max_pollutant", F.greatest("pm25", "pm10", "no2", "so2", "o3", "co"))
)

windowed_metrics = (
    parsed_stream
    .groupBy(
        F.window(F.col("event_time"), WINDOW_DURATION, SLIDE_DURATION).alias("win"),
        F.col("city"),
    )
    .agg(
        F.round(F.avg("aqi"), 2).alias("V1_avg_aqi"),
        F.round(F.max("max_pollutant"), 2).alias("V2_max_spike"),
    )
    .select(
        F.col("win.start").alias("window_start"),
        F.col("win.end").alias("window_end"),
        "city",
        "V1_avg_aqi",
        "V2_max_spike",
    )
)

printed_windows = set()

def rank_and_print(batch_df, batch_id):
    if batch_df.rdd.isEmpty():
        return

    batch_df.persist()
    try:
        complete_wins = (
            batch_df.groupBy("window_start", "window_end")
            .agg(F.countDistinct("city").alias("city_cnt"))
            .filter(F.col("city_cnt") == EXPECTED_CITIES)
            .orderBy("window_start")
            .collect()
        )

        new_wins = [
            (r["window_start"], r["window_end"])
            for r in complete_wins
            if (r["window_start"], r["window_end"]) not in printed_windows
        ]

        if not new_wins:
            print(f"[Batch {batch_id}] Accumulating records ({batch_df.count()} window-city rows)...", flush=True)
            return

        rank_spec = (
            Window.partitionBy("window_start", "window_end")
            .orderBy(F.col("V1_avg_aqi").asc(), F.col("V2_max_spike").asc())
        )

        for ws, we in new_wins:
            win_df = (
                batch_df
                .filter((F.col("window_start") == ws) & (F.col("window_end") == we))
                .withColumn("rank", F.row_number().over(rank_spec))
                .select("rank", "city", "V1_avg_aqi", "V2_max_spike")
                .orderBy("rank")
            )
            print(f"\n========== [Batch {batch_id}] Window: {ws} to {we} (All {EXPECTED_CITIES} Cities) ==========", flush=True)
            win_df.show(EXPECTED_CITIES, truncate=False)
            printed_windows.add((ws, we))
    finally:
        batch_df.unpersist()

query = (
    windowed_metrics.writeStream
    .outputMode("complete")
    .foreachBatch(rank_and_print)
    .option("checkpointLocation", CHECKPOINT_DIR)
    .trigger(processingTime="3 seconds")
    .start()
)

query.awaitTermination()