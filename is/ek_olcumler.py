# -*- coding: utf-8 -*-
"""Z2 ek ölçümleri: Parquet kodek karşılaştırması ve aynı sorgunun JSON ↔ Parquet süresi.

Ölçüm düzeni (Bölüm 4, ölçüm kuralı): 1 ısınma turu + 3 ölçüm turu. Kodek sırası her turda döner
(snappy, zstd, gzip → zstd, gzip, snappy → gzip, snappy, zstd → …) ki ilk çalışan kodek ısınma bedelini
tek başına ödemesin. Isınma turu kaydedilmez; açıklamaya yazılır.

İki tarafta aynı satırlar: temiz veri (2.987.943 satır, s3://islenmis/satis_parquet) bir kez JSON olarak da
yazılır (s3://islenmis/deney_temiz_json, tarih bölümlü); aynı sorgu JSON ve Parquet kopyalarında ölçülür.

Sonuçlar kanit/olcumler.csv'ye: değer = 3 turun ortalaması, tekrar = 3, açıklama = tekil süreler.
Çalıştırma (toplu_is.py'den sonra):  docker compose exec spark spark-submit is/ek_olcumler.py   (~8 dk)
"""
import statistics
import sys
import time

sys.path.insert(0, "/kit/is")
from pyspark.sql import SparkSession, functions as F, types as T

from olcum import kaydet, boyut

spark = SparkSession.builder.appName("bsm461-ek-olcumler").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

KODEKLER = ["snappy", "zstd", "gzip"]
TUR = 3                                                 # ölçüm turu (ısınma hariç)
TEMIZ = "s3a://islenmis/satis_parquet"
JSON_TEMIZ = "s3a://islenmis/deney_temiz_json"
SEMA = T.StructType([
    T.StructField("olay_zamani", T.TimestampType()), T.StructField("siparis_id", T.StringType()),
    T.StructField("magaza_id", T.IntegerType()), T.StructField("urun_id", T.IntegerType()),
    T.StructField("adet", T.IntegerType()), T.StructField("birim_fiyat", T.DoubleType()),
    T.StructField("tur", T.StringType()),
])

temiz = spark.read.parquet(TEMIZ)
n = temiz.count()
veri = f"{n} temiz satır"
print(f"Veri: {veri}", flush=True)


def sure(is_):
    t0 = time.perf_counter()
    is_()
    return time.perf_counter() - t0


def kodek_yolu(k):
    return f"s3a://islenmis/deney_codec_{k}"


def oku_sorgusu(k):            # kodek karşılaştırmasındaki okuma: mağaza bazında adet toplamı
    return lambda: spark.read.parquet(kodek_yolu(k)).groupBy("magaza_id").agg(F.sum("adet")).collect()


def ciro_sorgusu(df):          # JSON ↔ Parquet: ürün bazında satış cirosu (toplu soru 1'in çekirdeği)
    return lambda: (df().filter(F.col("tur") == "satis").groupBy("urun_id")
                    .agg(F.sum(F.col("adet") * F.col("birim_fiyat")).alias("ciro")).collect())


def ozet(degerler):
    return round(statistics.mean(degerler), 3), " / ".join(f"{d:.3f}" for d in degerler)


# ── 1. Kodek karşılaştırması ──────────────────────────────────────────────────
yazma = {k: [] for k in KODEKLER}
okuma = {k: [] for k in KODEKLER}
mb = {k: [] for k in KODEKLER}
isinma = {}
siralar = []
for tur in range(TUR + 1):                              # tur 0 = ısınma
    sira = KODEKLER[tur % 3:] + KODEKLER[:tur % 3]
    siralar.append(",".join(sira))
    for k in sira:
        y = sure(lambda: temiz.write.mode("overwrite").option("compression", k)
                 .partitionBy("tarih").parquet(kodek_yolu(k)))
        o = sure(oku_sorgusu(k))
        b = boyut(spark, kodek_yolu(k))[0] / 1024 ** 2
        print(f"tur {tur}{' (ısınma)' if tur == 0 else ''} {k}: {b:.2f} MB, yazma {y:.2f} sn, okuma {o:.2f} sn", flush=True)
        if tur == 0:
            isinma[k] = (y, o)
        else:
            yazma[k].append(y); okuma[k].append(o); mb[k].append(b)

for k in KODEKLER:
    ort, tekil = ozet(mb[k])
    kaydet("Z2", f"codec_{k}_boyut", ort, "MB", TUR, veri, f"partitionBy(tarih); tekil: {tekil} MB")
    ort, tekil = ozet(yazma[k])
    kaydet("Z2", f"codec_{k}_yazma_suresi", ort, "sn", TUR, veri,
           f"3 tur ortalaması; tekil: {tekil} sn; ısınma {isinma[k][0]:.3f} sn (kaydedilmedi); tur sıraları: {' | '.join(siralar)}")
    ort, tekil = ozet(okuma[k])
    kaydet("Z2", f"codec_{k}_okuma_suresi", ort, "sn", TUR, veri,
           f"magaza_id bazında adet toplamı; tekil: {tekil} sn; ısınma {isinma[k][1]:.3f} sn")

# ── 2. Aynı sorgu: JSON ↔ Parquet, aynı 2.987.943 temiz satır ─────────────────
t = sure(lambda: temiz.write.mode("overwrite").partitionBy("tarih").json(JSON_TEMIZ))
json_bayt, json_dosya = boyut(spark, JSON_TEMIZ)
json_satir = spark.read.schema(SEMA).json(JSON_TEMIZ).count()
assert json_satir == n, (json_satir, n)
kaydet("Z2", "temiz_json_boyut", round(json_bayt / 1024 ** 2, 2), "MB", 1, f"{json_satir} temiz satır",
       f"temiz veri JSON olarak, tarih bölümlü, {json_dosya} dosya; yazma {t:.2f} sn")

bicimler = {
    "json": ciro_sorgusu(lambda: spark.read.schema(SEMA).json(JSON_TEMIZ)),
    "parquet_snappy": ciro_sorgusu(lambda: spark.read.parquet(kodek_yolu("snappy"))),
    "parquet_zstd": ciro_sorgusu(lambda: spark.read.parquet(kodek_yolu("zstd"))),
}
adlar = list(bicimler)
olcum = {b: [] for b in adlar}
isinma_s = {}
siralar = []
for tur in range(TUR + 1):
    sira = adlar[tur % 3:] + adlar[:tur % 3]
    siralar.append(",".join(sira))
    for b in sira:
        s = sure(bicimler[b])
        print(f"tur {tur}{' (ısınma)' if tur == 0 else ''} aynı sorgu {b}: {s:.2f} sn", flush=True)
        (isinma_s.__setitem__(b, s) if tur == 0 else olcum[b].append(s))
for b in adlar:
    ort, tekil = ozet(olcum[b])
    kaydet("Z2", f"ayni_sorgu_{b}", ort, "sn", TUR, f"{n} temiz satır (iki biçimde aynı satırlar)",
           f"urun_id bazında satış cirosu; tekil: {tekil} sn; ısınma {isinma_s[b]:.3f} sn; tur sıraları: {' | '.join(siralar)}")
spark.stop()
