#!/usr/bin/env python
"""
Minimal batch job: read Bronze parquet → write partitioned Gold fact_events.
Later: add Silver cleaning, dedupe, late-event handling.
"""
import os, argparse
from pyspark.sql import SparkSession

def spark():
    return (SparkSession.builder
            .appName("silver_to_gold_fact_events")
            .config("spark.sql.shuffle.partitions","4")
            .getOrCreate())

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--in", dest="inp", default="./data/bronze/web_events")
    ap.add_argument("--out", dest="out", default="./data/gold/fact_events")
    args = ap.parse_args()
    s = spark()
    df = s.read.parquet(args.inp)
    (df.write.mode("overwrite")
       .partitionBy("event_date")
       .parquet(args.out))
