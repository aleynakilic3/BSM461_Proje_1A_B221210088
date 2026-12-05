# -*- coding: utf-8 -*-
"""Prepare, interrupt, or inspect the Delta/Parquet atomic-write experiment."""
import argparse
import sys
sys.path.insert(0, "/kit")
from pyspark.sql import SparkSession

p = argparse.ArgumentParser()
p.add_argument("action", choices=["hazirla", "yaz", "dogrula"])
p.add_argument("format", choices=["delta", "parquet"])
a = p.parse_args()

spark = SparkSession.builder.appName(f"bsm461-atomik-{a.action}-{a.format}").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
base = spark.read.parquet("s3a://islenmis/satis_parquet")
path = f"s3a://islenmis/atomik_deney_{a.format}"
try:
    if a.action == "hazirla":
        base.limit(1000).write.format(a.format).mode("overwrite").save(path)
        print(f"HAZIR: {a.format} başlangıç=1000", flush=True)
    elif a.action == "yaz":
        print(f"YAZIM BAŞLADI: {a.format}", flush=True)
        base.repartition(48).write.format(a.format).mode("append").save(path)
        print("YAZIM TAMAMLANDI", flush=True)
    else:
        df = spark.read.format(a.format).load(path)
        print(f"SONUÇ: {a.format} satır={df.count()}", flush=True)
except KeyboardInterrupt:
    print(f"YAZIM KESİLDİ: {a.format} (Ctrl+C)", flush=True)
    raise
finally:
    spark.stop()
