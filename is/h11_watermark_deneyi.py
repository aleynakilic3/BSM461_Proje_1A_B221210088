# -*- coding: utf-8 -*-
"""Replay real Kafka sales records through Spark event-time watermark state."""
import argparse
import csv
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, "/kit")
from pyspark.sql import SparkSession, functions as F, types as T

p = argparse.ArgumentParser()
p.add_argument("--konu", required=True)
p.add_argument("--dakika", required=True, type=int, choices=[2, 10, 30])
p.add_argument("--kaynak", required=True, help="Önceki gerçek Spark/S3 Kafka sink yolu")
p.add_argument("--cikti", required=True)
p.add_argument("--checkpoint", required=True)
a = p.parse_args()

spark = SparkSession.builder.appName(f"bsm461-h11-watermark-{a.dakika}m").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
schema = T.StructType([
    T.StructField("olay_zamani", T.StringType()), T.StructField("siparis_id", T.StringType()),
    T.StructField("magaza_id", T.IntegerType()), T.StructField("urun_id", T.IntegerType()),
    T.StructField("adet", T.IntegerType()), T.StructField("birim_fiyat", T.DoubleType()),
    T.StructField("tur", T.StringType()),
])
raw = spark.read.parquet(f"s3a://islenmis/{a.kaynak.strip('/')}")
payloads = raw.select(F.from_json("payload", schema).alias("e")).select("e.*")
source_unique = payloads.filter(F.col("siparis_id").isNotNull()).select("siparis_id").distinct().count()

incoming = (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", "kafka:29092")
            .option("subscribe", a.konu).option("startingOffsets", "earliest")
            .option("failOnDataLoss", "false").option("maxOffsetsPerTrigger", 1000).load())
events = (incoming.select(F.from_json(F.col("value").cast("string"), schema).alias("e"))
          .select("e.*").withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
          .filter(F.col("siparis_id").isNotNull() & F.col("olay_zamani").isNotNull()))
accepted = (events.withWatermark("olay_zamani", f"{a.dakika} minutes")
            .dropDuplicates(["siparis_id"]))
query = (accepted.writeStream.format("parquet").outputMode("append")
         .option("path", f"s3a://islenmis/{a.cikti.strip('/')}")
         .option("checkpointLocation", f"s3a://islenmis/{a.checkpoint.strip('/')}")
         .trigger(availableNow=True).start())
query.awaitTermination()
result = spark.read.parquet(f"s3a://islenmis/{a.cikti.strip('/')}")
accepted_count = result.select("siparis_id").distinct().count()
dropped = source_unique - accepted_count
if dropped < 0:
    raise RuntimeError(f"Beklenmeyen sonuç: girdide {source_unique}, çıktıda {accepted_count}")
print(f"Watermark {a.dakika} dk: gerçek tekil girdi={source_unique}, çıktı={accepted_count}, watermark/tekrar nedeniyle çıktıda olmayan={dropped}", flush=True)

now = datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")
os.makedirs("kanit", exist_ok=True)
with open("kanit/kirilma_sonuclari.csv", "a", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    note = f"girdi={source_unique}; Kafka topic={a.konu}; aynı gerçek olay girdisi"
    w.writerow([now, f"Deney 2: Gerçek Spark watermark {a.dakika} dk",
                "Kafka replay → Spark withWatermark + dropDuplicates → S3",
                "çıktıda olmayan tekil sipariş", dropped, "kayıt", note])
    w.writerow([now, f"Deney 2: Gerçek Spark watermark {a.dakika} dk",
                "Kafka replay → Spark withWatermark + dropDuplicates → S3",
                "girdi içindeki çıktı-dışı oran", round(100*dropped/source_unique, 4) if source_unique else 0,
                "%", note])
with open("kanit/olcumler.csv", "a", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    data = f"{source_unique} gerçek Kafka olayı"
    w.writerow([now, "Z11", f"watermark_{a.dakika}dk_cikti_disi_tekil_kayit",
                dropped, "kayıt", 1, data, "Spark withWatermark + dropDuplicates replay"])
    w.writerow([now, "Z11", f"watermark_{a.dakika}dk_cikti_disi_oran",
                round(100*dropped/source_unique, 4) if source_unique else 0, "%", 1, data,
                "çıktıda olmayan tekil sipariş / gerçek tekil girdi"])
spark.stop()
