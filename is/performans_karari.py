# -*- coding: utf-8 -*-
"""BSM 461 · Z5 — performans kararı (ölçümlü, önce/sonra)  → rapor Bölüm 7
İki karar ölçülür; her koşul 1 ısınma + 3 ölçüm, koşullar sırayla dönüşümlü çalışır:
  A) Join stratejisi: broadcast hash join (şimdiki) ↔ sort-merge join (autoBroadcastJoinThreshold = -1)
  B) Shuffle bölüm sayısı: 8 (kitin ayarı) ↔ 200 (Spark varsayılanı)
Adaptif sorgu yürütme (AQE) kapalıdır: AQE bölümleri kendiliğinden birleştirip farkı gizler.
Sorgu = toplu soru 1 (en çok ciro yapan ürünler + urunler tablosuyla join + sıralama).
Sonuç hedefi "noop": S3'e yazma maliyeti karışmasın, yalnızca sorgu ölçülür.

Çalıştırma (kit/ klasöründen):  docker compose exec spark spark-submit is/performans_karari.py
Spark UI için: iş çalışırken http://localhost:4040 → Stages / SQL sekmelerinin ekran görüntüsünü alın.
"""
import argparse, statistics, time
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--tablo", default="s3a://tablolar/satis_delta")
ap.add_argument("--format", default="delta")
ap.add_argument("--urunler", default="s3a://ham/boyut/satis/urunler.csv")
ap.add_argument("--tekrar", type=int, default=3)
ap.add_argument("--kaydetme", action="store_true", help="olcumler.csv'ye yazma (deneme için)")
a = ap.parse_args()

if a.kaydetme:
    def kaydet(*x, **k): print("   ", x[1], "=", x[2], x[3])
else:
    from olcum import kaydet

spark = (SparkSession.builder.appName("bsm461-performans-karari")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.adaptive.enabled", "false")

satis = spark.read.format(a.format).load(a.tablo)
urunler = spark.read.option("header", True).option("inferSchema", True).csv(a.urunler)

def sorgu(ipucu):
    u = F.broadcast(urunler) if ipucu else urunler
    return (satis.filter(F.col("tur") == "satis").groupBy("urun_id")
            .agg(F.sum("adet").alias("satis_adet"),
                 F.round(F.sum(F.col("adet") * F.col("birim_fiyat")), 2).alias("satis_ciro"))
            .join(u, on="urun_id", how="left")
            .withColumn("brut_kar", F.round(F.col("satis_ciro") - F.col("satis_adet") * F.col("birim_maliyet"), 2))
            .orderBy(F.desc("satis_ciro")))

def olc(kosul):
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", kosul["esik"])
    spark.conf.set("spark.sql.shuffle.partitions", kosul["bolum"])
    df = sorgu(kosul["ipucu"])
    t0 = time.time(); df.write.format("noop").mode("overwrite").save(); return time.time() - t0

def deney(ad, kosullar):
    sure = {k: [] for k in kosullar}
    for k, c in kosullar.items(): olc(c)                      # ısınma (ölçülmez)
    for _ in range(a.tekrar):
        for k, c in kosullar.items(): sure[k].append(olc(c))  # dönüşümlü
    print(f"\n[{ad}]")
    for k, v in sure.items():
        ort = statistics.mean(v)
        print(f"  {k:<26} süreler = {[round(x, 2) for x in v]}  ortalama = {ort:.2f} sn")
        kaydet("Z5", f"perf_{ad}_{k}_ortalama", round(ort, 2), "sn", tekrar=a.tekrar,
               veri="toplu soru 1, AQE kapalı", aciklama="süreler: " + "; ".join(f"{x:.2f}" for x in v))
    return {k: statistics.mean(v) for k, v in sure.items()}

BC = {"esik": 10 * 1024 * 1024, "bolum": 8, "ipucu": True}
A = deney("join", {"broadcast": BC,
                   "sortmerge": {"esik": -1, "bolum": 8, "ipucu": False}})
B = deney("bolum", {"8bolum": BC,
                    "200bolum": {"esik": 10 * 1024 * 1024, "bolum": 200, "ipucu": True}})
print(f"\nJoin: sort-merge / broadcast = {A['sortmerge'] / A['broadcast']:.2f}x   "
      f"Bölüm: 200 / 8 = {B['200bolum'] / B['8bolum']:.2f}x")