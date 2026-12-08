# -*- coding: utf-8 -*-
"""Z4 küçük dosya problemi: Delta tablosunda OPTIMIZE (bin-packing) ile dosyaları birleştir, önce/sonra ölç.

Zaman yolculuğu sayıları (sürüm 0 / 1) değişmesin diye asıl tabloya (s3a://tablolar/satis_delta) dokunulmaz:
tablonun dosyaları ve _delta_log'u birebir s3a://tablolar/satis_delta_optimize'a kopyalanır (sürüm 0 ve 1 aynı),
OPTIMIZE kopyada sürüm 2'yi oluşturur. Önce = versionAsOf 1 (birleştirmeden önceki hâl), sonra = sürüm 2.

Ölçülen: etkin dosya sayısı, ortalama dosya boyutu (DESCRIBE DETAIL ve sürümün dosya listesi) ve toplu soru 1'in
çekirdeğinin (tur = satis, urun_id bazında ciro) süresi. Süreler 1 ısınma + 3 tur, önce/sonra her turda sırası
değişerek ölçülür. DESCRIBE HISTORY kanit/delta-history-optimize.txt'ye yazılır.

Çalıştırma (toplu_is.py'den sonra):  docker compose exec spark spark-submit is/kucuk_dosya_birlestirme.py   (~3 dk)
"""
import statistics
import sys
import time

sys.path.insert(0, "/kit/is")
from pyspark.sql import SparkSession, functions as F

from olcum import kaydet, sil, metin_yaz

spark = SparkSession.builder.appName("bsm461-kucuk-dosya").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
KAYNAK = "s3a://tablolar/satis_delta"
HEDEF = "s3a://tablolar/satis_delta_optimize"
TUR = 3

# ── 1. Birebir kopya ─────────────────────────────────────────────────────────
jvm = spark._jvm
conf = spark._jsc.hadoopConfiguration()
kp, hp = jvm.org.apache.hadoop.fs.Path(KAYNAK), jvm.org.apache.hadoop.fs.Path(HEDEF)
fs = kp.getFileSystem(conf)
sil(spark, HEDEF)
jvm.org.apache.hadoop.fs.FileUtil.copy(fs, kp, fs, hp, False, conf)
print(f"kopyalandı: {KAYNAK} → {HEDEF}", flush=True)


def dosyalar(surum):
    """Bir sürümdeki etkin veri dosyaları: (sayı, toplam bayt)."""
    df = spark.read.format("delta").option("versionAsOf", surum).load(HEDEF)
    yollar = df.inputFiles()
    toplam = 0
    for y in yollar:
        p = jvm.org.apache.hadoop.fs.Path(y)
        toplam += p.getFileSystem(conf).getFileStatus(p).getLen()
    return len(yollar), toplam


once_n, once_b = dosyalar(1)
print(f"önce (sürüm 1): {once_n} dosya, ortalama {once_b / once_n / 1024:.1f} KB", flush=True)

# ── 2. OPTIMIZE ──────────────────────────────────────────────────────────────
t0 = time.perf_counter()
metrik = spark.sql(f"OPTIMIZE delta.`{HEDEF}`").select("metrics.*").first().asDict()
opt_sure = time.perf_counter() - t0
print(f"OPTIMIZE {opt_sure:.1f} sn: eklenen {metrik['numFilesAdded']}, kaldırılan {metrik['numFilesRemoved']}", flush=True)
sonra_surum = spark.sql(f"DESCRIBE HISTORY delta.`{HEDEF}`").agg(F.max("version")).first()[0]
sonra_n, sonra_b = dosyalar(sonra_surum)
detay = spark.sql(f"DESCRIBE DETAIL delta.`{HEDEF}`").select("numFiles", "sizeInBytes").first()
print(f"sonra (sürüm {sonra_surum}): {sonra_n} dosya (DESCRIBE DETAIL {detay.numFiles}), "
      f"ortalama {sonra_b / sonra_n / 1024:.1f} KB", flush=True)

# ── 3. Aynı sorgunun süresi: önce ↔ sonra, dönüşümlü ─────────────────────────
def sorgu(surum):
    return lambda: (spark.read.format("delta").option("versionAsOf", surum).load(HEDEF)
                    .filter(F.col("tur") == "satis").groupBy("urun_id")
                    .agg(F.sum(F.col("adet") * F.col("birim_fiyat")).alias("ciro")).collect())


kosullar = {"once": sorgu(1), "sonra": sorgu(sonra_surum)}
olcum = {k: [] for k in kosullar}
isinma = {}
for tur in range(TUR + 1):
    sira = ["once", "sonra"] if tur % 2 == 0 else ["sonra", "once"]
    for k in sira:
        t0 = time.perf_counter()
        kosullar[k]()
        s = time.perf_counter() - t0
        print(f"tur {tur}{' (ısınma)' if tur == 0 else ''} {k}: {s:.3f} sn", flush=True)
        (isinma.__setitem__(k, s) if tur == 0 else olcum[k].append(s))

veri = f"{spark.read.format('delta').load(HEDEF).count()} satır, satis_delta'nın birebir kopyası"
kaydet("Z7", "delta_surum1_boyut", round(once_b / 1024 ** 2, 2), "MB", 1, veri,
       f"s3a://tablolar/satis_delta sürüm 1'in etkin dosyaları, {once_n} dosya, {once_b} bayt (birebir kopyadan)")
kaydet("Z4", "delta_dosya_sayisi_once", once_n, "dosya", 1, veri, "OPTIMIZE öncesi etkin dosya (sürüm 1)")
kaydet("Z4", "delta_ortalama_dosya_once", round(once_b / once_n / 1024, 1), "KB", 1, veri, f"toplam {once_b} bayt")
kaydet("Z4", "delta_dosya_sayisi_sonra", sonra_n, "dosya", 1, veri,
       f"OPTIMIZE sonrası etkin dosya (sürüm {sonra_surum}); DESCRIBE DETAIL numFiles {detay.numFiles}")
kaydet("Z4", "delta_ortalama_dosya_sonra", round(sonra_b / sonra_n / 1024, 1), "KB", 1, veri, f"toplam {sonra_b} bayt")
kaydet("Z4", "delta_optimize_suresi", round(opt_sure, 2), "sn", 1, veri,
       f"numFilesAdded {metrik['numFilesAdded']}, numFilesRemoved {metrik['numFilesRemoved']}")
for k, ad in (("once", "OPTIMIZE öncesi (sürüm 1)"), ("sonra", f"OPTIMIZE sonrası (sürüm {sonra_surum})")):
    kaydet("Z4", f"delta_sorgu_suresi_{k}", round(statistics.mean(olcum[k]), 3), "sn", TUR, veri,
           f"{ad}; tur=satis, urun_id bazında ciro; tekil: {' / '.join(f'{s:.3f}' for s in olcum[k])} sn; "
           f"ısınma {isinma[k]:.3f} sn; önce/sonra sırası her turda değişti")

gecmis = spark.sql(f"DESCRIBE HISTORY delta.`{HEDEF}`").select("version", "timestamp", "operation", "operationMetrics")
metin_yaz("delta-history-optimize.txt",
          f"# {HEDEF} — {KAYNAK}'ın birebir kopyası; sürüm {sonra_surum} = OPTIMIZE (is/kucuk_dosya_birlestirme.py)\n"
          + gecmis._jdf.showString(20, 0, False))
spark.stop()
