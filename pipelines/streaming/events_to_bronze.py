#!/usr/bin/env python
"""
Read JSON events from Kafka OR tail a file → write partitioned Bronze parquet.
"""
import os, argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("event_ts", StringType()),
    StructField("session_id", StringType()),
    StructField("user_id", StringType()),
    StructField("product_id", StringType()),
    StructField("event_type", StringType()),
    StructField("price", DoubleType()),
    StructField("device", StringType()),
    StructField("country", StringType()),
])

def spark():
    return (SparkSession.builder
            .appName("events_to_bronze")
            .config("spark.sql.shuffle.partitions","4")
            .getOrCreate())

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--checkpoint", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--mode", choices=["kafka","file"], default="file")
    # Spark file streaming watches a DIRECTORY for new files
    ap.add_argument("--file_source_dir", default="./data/raw/web_events")
    args = ap.parse_args()

    s = spark()

    if args.mode == "kafka":
        bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS","localhost:9092")
        topic = os.getenv("KAFKA_TOPIC_WEB_EVENTS","web_events")
        df = (s.readStream.format("kafka")
              .option("kafka.bootstrap.servers", bootstrap)
              .option("subscribe", topic)
              .option("startingOffsets","latest").load())
        raw = df.selectExpr("CAST(value AS STRING) as json")
    else:
        # Watch the directory where the generator writes a fresh .jsonl each second
        raw = (
            s.readStream
            .format("text")
            .load(args.file_source_dir)         # directory, not a single file
            .selectExpr("CAST(value AS STRING) AS json")
        )

    parsed = (raw.select(from_json(col("json"), SCHEMA).alias("e"))
                  .select("e.*")
                  .withColumn("event_time", to_timestamp("event_ts"))
                  .withColumn("event_date", col("event_time").cast("date")))

    (parsed.writeStream
           .format("parquet")
           .option("path", os.path.join(args.out, "web_events"))
           .option("checkpointLocation", os.path.join(args.checkpoint, "web_events"))
           .partitionBy("event_date")
           .outputMode("append")
           .start()
           .awaitTermination())
