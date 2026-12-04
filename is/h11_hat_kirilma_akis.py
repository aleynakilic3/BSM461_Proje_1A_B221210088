# -*- coding: utf-8 -*-
"""Real Kafka -> Spark -> S3 evidence stream for H11 failure experiments."""
import argparse
from pyspark.sql import SparkSession, functions as F

p = argparse.ArgumentParser()
p.add_argument("--konu", required=True)
p.add_argument("--run-saniye", type=int, default=240)
p.add_argument("--cikti", required=True)
p.add_argument("--checkpoint", required=True)
a = p.parse_args()

spark = SparkSession.builder.appName("bsm461-h11-hat-kirilma").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
source = (spark.readStream.format("kafka")
          .option("kafka.bootstrap.servers", "kafka:29092")
          .option("subscribe", a.konu)
          .option("startingOffsets", "earliest")
          .option("failOnDataLoss", "false")
          .option("maxOffsetsPerTrigger", 2000)
          .load())
sink = (source.select(F.col("value").cast("string").alias("payload"),
                       "topic", "partition", "offset", "timestamp")
        .writeStream.format("parquet").outputMode("append")
        .option("path", a.cikti).option("checkpointLocation", a.checkpoint)
        .trigger(processingTime="5 seconds").start())
print(f"STREAM_BASLADI topic={a.konu} cikti={a.cikti} checkpoint={a.checkpoint}", flush=True)
sink.awaitTermination(a.run_saniye)
sink.stop()
spark.stop()
print("STREAM_TAMAMLANDI", flush=True)
