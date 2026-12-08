# -*- coding: utf-8 -*-
"""BSM 461 - Şablon 2 (Satış ve Stok) Gerçek Zamanlı Akış İşleme Hattı
Kapsanan Zorunlu Bileşenler: Z8 (Kafka & Streaming), Z3 (Bölümleme), Z10 (Veri Kalitesi)
Senaryo Kartı (B221210088): SLA <= 600 sn, Geç veri %1 (<=30 dk), Kayıp <= %0.1
"""
import argparse
import json
import time
from pyspark.sql import SparkSession, functions as F, types as T

ap = argparse.ArgumentParser()
ap.add_argument("--cikti", default="konsol", choices=["konsol", "s3"],
                help="konsol: ekrana yaz | s3: Parquet olarak s3a://islenmis/akis/")
ap.add_argument("--esik", type=int, default=200,
                help="Kritik stok uyarı eşiği (varsayılan: 200)")
ap.add_argument("--watermark", default="30 minutes",
                help="Watermark süresi (varsayılan: 30 minutes)")
# Deney seçenekleri — varsayılanlarla iş eskisi gibi çalışır
ap.add_argument("--konu", default="satislar", help="Kafka konusu (varsayılan: satislar)")
ap.add_argument("--yol", default="s3a://islenmis/akis/satis_olaylar/",
                help="--cikti s3: tekilleştirilmiş olayların yazılacağı yer")
ap.add_argument("--checkpoint", default="s3a://islenmis/_checkpoint/satis_olaylar/",
                help="--cikti s3: checkpoint klasörü")
ap.add_argument("--sure", type=int, default=0,
                help="kaç saniye sonra kendiliğinden dursun (0 = Ctrl+C'ye kadar)")
ap.add_argument("--gecikme-olc", default=None, metavar="DOSYA",
                help="her yığının ilerleme raporunu (Kafka ofset aralığı, başlangıç zamanı, süre) "
                     "JSON satırı olarak bu dosyaya yazar; is/uyari_gecikmesi.py bununla gecikmeyi hesaplar")
a = ap.parse_args()

spark = (SparkSession.builder
         .appName("bsm461-akis-satis")
         .config("spark.sql.shuffle.partitions", "4")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# ── 0. (İsteğe bağlı) gecikme ölçümü: her yığının ilerleme raporunu kaydet ────
# Sorgu mantığına dokunmaz. Spark her yığın bitince hangi Kafka ofsetlerini işlediğini, yığının ne zaman
# başladığını ve ne kadar sürdüğünü bildirir; bir olay, onu içeren yığın bittiğinde çıktıda görünür.
if a.gecikme_olc:
    from pyspark.sql.streaming import StreamingQueryListener

    class IlerlemeKaydi(StreamingQueryListener):
        def __init__(self, yol):
            self.f = open(yol, "a", encoding="utf-8")

        def onQueryStarted(self, event):
            pass

        def onQueryProgress(self, event):
            p = event.progress
            self.f.write(json.dumps({"kayit_ms": int(time.time() * 1000), "ad": p.name, "yigin": p.batchId,
                                     "baslangic": p.timestamp, "sure_ms": p.durationMs,
                                     "girdi": p.numInputRows,
                                     "kaynaklar": [{"bas": s.startOffset, "son": s.endOffset,
                                                    "en_son": s.latestOffset, "metrik": s.metrics}
                                                   for s in p.sources]}, ensure_ascii=False) + "\n")
            self.f.flush()

        def onQueryIdle(self, event):
            pass

        def onQueryTerminated(self, event):
            pass

    spark.streams.addListener(IlerlemeKaydi(a.gecikme_olc))

# ── 1. Şema ve Başlangıç Stok Tablosu ────────────────────────────────────────
SEMA = T.StructType([
    T.StructField("olay_zamani", T.StringType(), True),
    T.StructField("siparis_id", T.StringType(), True),
    T.StructField("magaza_id", T.IntegerType(), True),
    T.StructField("urun_id", T.IntegerType(), True),
    T.StructField("adet", T.IntegerType(), True),
    T.StructField("birim_fiyat", T.DoubleType(), True),
    T.StructField("tur", T.StringType(), True),
])

baslangic_stok = (spark.read.option("header", True).option("inferSchema", True)
                  .csv("s3a://ham/satis_baslangic_stok.csv"))

# ── 2. Kafka'dan Olayları Oku (Z8) ───────────────────────────────────────────
ham = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:29092")
       .option("subscribe", a.konu)
       .option("startingOffsets", "earliest")
       .option("failOnDataLoss", "false")
       .load())

olaylar = (ham.select(F.from_json(F.col("value").cast("string"), SEMA).alias("o"),
                      F.col("timestamp").alias("kafka_zamani"))
           .select("o.*", "kafka_zamani")
           .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
           .filter(
               F.col("olay_zamani").isNotNull() &
               F.col("siparis_id").isNotNull() &
               F.col("magaza_id").isNotNull() &
               F.col("urun_id").isNotNull() &
               (F.col("adet") > 0) &
               (F.col("birim_fiyat") > 0)
           ))

# ── 3. Watermark ve Tekrar Önleme (Idempotentlik) ────────────────────────────
tekil_olaylar = (olaylar
                 .withWatermark("olay_zamani", a.watermark)
                 .dropDuplicates(["olay_zamani", "siparis_id"]))

# ── Akış Sorusu 1: Mağaza Başına 10 Dakikalık Pencerede Net Ciro ─────────────
# Update modu sayesinde 30 dk watermark korunurken 600 sn SLA içinde ara sonuç üretilir
magaza_ciro_akis = (tekil_olaylar
                    .filter(F.col("tur").isin("satis", "iade"))
                    .withColumn("tutar_etkisi",
                                F.when(F.col("tur") == "satis", F.col("adet") * F.col("birim_fiyat"))
                                 .otherwise(-F.col("adet") * F.col("birim_fiyat")))
                    .groupBy(
                        F.window("olay_zamani", "10 minutes"),
                        F.col("magaza_id")
                    )
                    .agg(
                        F.count("siparis_id").alias("islem_sayisi"),
                        F.round(F.sum("tutar_etkisi"), 2).alias("net_pencere_ciro")
                    ))

# ── Akış Sorusu 2: Ürün Bazında Kümülatif Net Stok ve Kritik Stok Uyarısı ────
kumulatif_stok_akis = (tekil_olaylar
                       .withColumn("net_degisim",
                                   F.when(F.col("tur") == "stok_girisi", F.col("adet"))
                                    .when(F.col("tur") == "iade", F.col("adet"))
                                    .when(F.col("tur") == "satis", -F.col("adet"))
                                    .otherwise(0))
                       .groupBy("urun_id")
                       .agg(F.sum("net_degisim").alias("akis_kumulatif_degisim"))
                       .join(F.broadcast(baslangic_stok), on="urun_id", how="left")
                       .withColumn("anlik_stok", F.coalesce(F.col("baslangic_stok"), F.lit(0)) + F.col("akis_kumulatif_degisim"))
                       .filter(F.col("anlik_stok") <= a.esik)
                       .orderBy(F.asc("anlik_stok")))

# ── 4. Çıktı Akışlarını Başlat ───────────────────────────────────────────────
if a.cikti == "konsol":
    q1 = (magaza_ciro_akis.writeStream
          .queryName("magaza_ciro")
          .outputMode("update")
          .format("console")
          .option("truncate", False)
          .option("numRows", 10)
          .trigger(processingTime="15 seconds")
          .start())

    q2 = (kumulatif_stok_akis.writeStream
          .queryName("kritik_stok")
          .outputMode("complete")
          .format("console")
          .option("truncate", False)
          .option("numRows", 10)
          .trigger(processingTime="15 seconds")
          .start())
else:
    q1 = (tekil_olaylar.writeStream
          .queryName("tekil_olaylar_s3")
          .outputMode("append")
          .format("parquet")
          .option("path", a.yol)
          .option("checkpointLocation", a.checkpoint)
          .trigger(processingTime="20 seconds")
          .start())

print(f"AKIS_BASLADI konu={a.konu} cikti={a.cikti}", flush=True)
if a.sure:
    spark.streams.awaitAnyTermination(a.sure)
    for q in spark.streams.active:
        q.stop()
    print("AKIS_DURDU (--sure doldu)", flush=True)
else:
    spark.streams.awaitAnyTermination()
