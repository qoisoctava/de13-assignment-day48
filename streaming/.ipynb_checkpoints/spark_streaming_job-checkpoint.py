from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from datetime import datetime

spark = SparkSession.builder \
    .appName("TransactionStreaming") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")  # ngefilter output supaya console ga terlalu banyak output

schema = StructType([
    StructField("user_id", StringType()),
    StructField("amount", LongType()),
    StructField("timestamp", StringType()),
    StructField("source", StringType())
])

df_raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "transactions") \
    .option("startingOffsets", "latest") \
    .load()

df = df_raw.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

df_with_watermark = df \
    .withColumn("event_time", to_timestamp("timestamp")) \
    .withWatermark("event_time", "3 minutes") # Penerapan Watermark, Event terlambat lebih dari 3 menit dianggap invalid (3)

# Validasi data stream
df_validated = df_with_watermark \
    .withColumn(
        "error_reason",
        when(col("user_id").isNull(), "missing user_id")
        .when(col("amount").isNull(), "missing amount")
        .when(col("timestamp").isNull(), "missing timestamp")
        .when(col("event_time").isNull(), "invalid timestamp format")   # gagal di-parse to_timestamp
        .when((col("amount") < 1) | (col("amount") > 10000000), "amount out of range")
        .when(~col("source").isin("mobile", "web", "pos"), "invalid source")
        .otherwise(None)
    ) \
    .withColumn(
        "is_valid",
        col("error_reason").isNull()
    )


windowed = df_validated \
    .filter(col("is_valid") == True) \
    .groupBy(window("event_time", "1 minute")) \ # Penerapan Thumbling Windows dengan Window Size 1 Menit (4)
    .agg(count("*").alias("total_transaksi"))

running_total = 0

def process_batch(batch_df, batch_id):
    global running_total

    # Pisahkan valid dan invalid
    valid_df = batch_df.filter(col("is_valid") == True)
    invalid_df = batch_df.filter(col("is_valid") == False)

    valid_df.select(
        to_json(struct("user_id", "amount", "timestamp", "source", "is_valid")).alias("value")
    ).write \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:9092") \
        .option("topic", "transactions_valid") \
        .save()

    invalid_df.select(
        to_json(struct("user_id", "amount", "timestamp", "source", "error_reason")).alias("value")
    ).write \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:9092") \
        .option("topic", "transactions_dlq") \
        .save()

    batch_valid_count = valid_df.count()
    running_total += batch_valid_count

    print("=" * 50)
    print(f"timestamp     : {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"running_total : {running_total}")
    print(f"batch valid   : {batch_valid_count}")
    print(f"batch invalid : {invalid_df.count()}")
    print("=" * 50)


query = df_validated.writeStream \
    .foreachBatch(process_batch) \ # Penerapan Output dengan foreachBatch (5)
    .option("checkpointLocation", "/tmp/checkpoint/transactions") \
    .start()

window_query = windowed.writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", False) \
    .option("checkpointLocation", "/tmp/checkpoint/windowed") \
    .start()

query.awaitTermination()
window_query.awaitTermination()