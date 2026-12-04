# -*- coding: utf-8 -*-
"""Codec and JSON/Parquet query measurements for the sales dataset."""
import csv
import os
import sys
import time
from datetime import datetime

sys.path.insert(0, "/kit")
from pyspark.sql import SparkSession, functions as F, types as T

spark = SparkSession.builder.appName("bsm461-ek-olcumler").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
sc = None
stamp = datetime.now().astimezone().isoformat(timespec="seconds")
rows = []

def add(metric, value, unit, data, note=""):
    rows.append([stamp, "Z2", metric, round(float(value), 3), unit, 1, data, note])

def size_mb(prefix):
    path = spark._jvm.org.apache.hadoop.fs.Path(f"s3a://islenmis/{prefix}")
    fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
    return fs.getContentSummary(path).getLength() / (1024 * 1024)

try:
    clean = spark.read.parquet("s3a://islenmis/satis_parquet")
    clean.cache()
    n = clean.count()
    data = f"{n} temiz satır"
    print(f"Codec karşılaştırması: {data}", flush=True)
    for codec in ("snappy", "zstd", "gzip"):
        path = f"s3a://islenmis/deney_codec_{codec}"
        t0 = time.perf_counter()
        clean.write.mode("overwrite").option("compression", codec).partitionBy("tarih").parquet(path)
        write_s = time.perf_counter() - t0
        size = size_mb(f"deney_codec_{codec}/")
        t0 = time.perf_counter()
        spark.read.parquet(path).groupBy("magaza_id").agg(F.sum("adet")).collect()
        read_s = time.perf_counter() - t0
        print(f"{codec}: {size:.2f} MB, yazma {write_s:.2f} sn, okuma {read_s:.2f} sn", flush=True)
        add(f"codec_{codec}_boyut", size, "MB", data, "partitionBy(tarih)")
        add(f"codec_{codec}_yazma_suresi", write_s, "sn", data)
        add(f"codec_{codec}_okuma_suresi", read_s, "sn", data, "magaza_id bazında adet toplamı")

    schema = T.StructType([
        T.StructField("olay_zamani", T.StringType()), T.StructField("siparis_id", T.StringType()),
        T.StructField("magaza_id", T.IntegerType()), T.StructField("urun_id", T.IntegerType()),
        T.StructField("adet", T.IntegerType()), T.StructField("birim_fiyat", T.DoubleType()),
        T.StructField("tur", T.StringType()),
    ])
    raw_path = "s3a://ham/satis/tarih=*/*.jsonl"
    parquet_path = "s3a://islenmis/deney_codec_zstd"
    query = lambda df: df.filter(F.col("tur") == "satis").groupBy("urun_id").agg(
        F.sum(F.col("adet") * F.col("birim_fiyat")).alias("ciro")).collect()
    t0 = time.perf_counter()
    query(spark.read.schema(schema).json(raw_path))
    json_s = time.perf_counter() - t0
    t0 = time.perf_counter()
    query(spark.read.parquet(parquet_path))
    parquet_s = time.perf_counter() - t0
    print(f"JSON aynı sorgu: {json_s:.2f} sn; Parquet/Zstd: {parquet_s:.2f} sn; hızlanma {json_s/parquet_s:.2f}x", flush=True)
    add("ayni_sorgu_json", json_s, "sn", "ham satış JSONL", "urun_id bazında satış cirosu")
    add("ayni_sorgu_parquet_zstd", parquet_s, "sn", data, "urun_id bazında satış cirosu")

    os.makedirs("kanit", exist_ok=True)
    with open("kanit/olcumler.csv", "a", newline="", encoding="utf-8") as f:
        csv.writer(f).writerows(rows)
finally:
    spark.stop()
