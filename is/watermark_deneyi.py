# -*- coding: utf-8 -*-
"""Z8 watermark ve geç veri deneyi (Adım 11.4): bir Kafka konusundaki olayları akis_is.py'nin süzgeci,
watermark'ı ve tekilleştirmesiyle yeniden oynatır; çıktıya girmeyen olayları sayar.

Girdi tarafı doğrudan Kafka'dan sayılır (S3 kopyası gerekmez):
  gönderilen      üreticinin "✓ toplam N olay" satırı (--gonderilen); tekrarları saymaz, kirli kayıtları sayar
  kafka_mesaj     konudaki mesaj sayısı = gönderilen + üreticinin bilerek gönderdiği tekrarlar
  gecerli_tekil   akis_is.py süzgecinden geçen, (olay_zamani, siparis_id) çiftine göre tekil olay
  cikti_tekil     watermark + dropDuplicates sonrası çıktıya giren tekil olay
  kacirilan       gecerli_tekil − cikti_tekil  (watermark'ın attığı geç olaylar)

Yeniden oynatma, canlı akışı taklit etsin diye yığın başına --tetik mesaj alır (varsayılan 750 = 50 olay/s ×
akis_is.py'nin 15 sn tetiği); watermark her yığın sonunda o ana kadar görülen en yeni olay zamanına göre ilerler.

Çalıştırma (is/watermark_deneyi.sh hepsini sırayla yapar):
  docker compose exec spark spark-submit is/watermark_deneyi.py --konu K --dakika 30 --gonderilen 15000 \\
      --etiket "senaryo %1" --ilk
"""
import argparse
import sys

sys.path.insert(0, "/kit/is")
from pyspark.sql import SparkSession, functions as F, types as T

from olcum import kaydet, sil

ap = argparse.ArgumentParser()
ap.add_argument("--konu", required=True)
ap.add_argument("--dakika", required=True, type=int)
ap.add_argument("--gonderilen", required=True, type=int, help="üreticinin bildirdiği gönderilen olay sayısı")
ap.add_argument("--etiket", required=True, help="geç veri oranı etiketi, ör. 'senaryo %%1' ya da '%%30'")
ap.add_argument("--tetik", type=int, default=750, help="yığın başına en fazla mesaj (maxOffsetsPerTrigger)")
ap.add_argument("--veri", default="", help="olcumler.csv 'veri' sütununa eklenecek not (hız, süre)")
ap.add_argument("--ilk", action="store_true", help="girdi sayılarını (gönderilen, Kafka, geçerli) da kaydet")
a = ap.parse_args()

spark = SparkSession.builder.appName(f"bsm461-watermark-{a.dakika}dk").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

SEMA = T.StructType([
    T.StructField("olay_zamani", T.StringType(), True),
    T.StructField("siparis_id", T.StringType(), True),
    T.StructField("magaza_id", T.IntegerType(), True),
    T.StructField("urun_id", T.IntegerType(), True),
    T.StructField("adet", T.IntegerType(), True),
    T.StructField("birim_fiyat", T.DoubleType(), True),
    T.StructField("tur", T.StringType(), True),
])


def ayristir(df):
    """akis_is.py ile birebir aynı ayrıştırma ve geçerlilik süzgeci."""
    return (df.select(F.from_json(F.col("value").cast("string"), SEMA).alias("o"))
            .select("o.*")
            .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
            .filter(F.col("olay_zamani").isNotNull() & F.col("siparis_id").isNotNull() &
                    F.col("magaza_id").isNotNull() & F.col("urun_id").isNotNull() &
                    (F.col("adet") > 0) & (F.col("birim_fiyat") > 0)))


kafka = dict(**{"kafka.bootstrap.servers": "kafka:29092", "subscribe": a.konu, "startingOffsets": "earliest"})

# ── Girdi: Kafka'daki bütün mesajlar (toplu okuma) ───────────────────────────
ham = spark.read.format("kafka").options(**kafka).option("endingOffsets", "latest").load()
kafka_mesaj = ham.count()
farkli_deger = ham.select("value").distinct().count()
gecerli = ayristir(ham)
gecerli_mesaj = gecerli.count()
gecerli_tekil = gecerli.select("olay_zamani", "siparis_id").distinct().count()
gecersiz_tekil = farkli_deger - gecerli_tekil

# ── Yeniden oynatma: akis_is.py'nin watermark + tekilleştirmesi ─────────────
yol = f"s3a://islenmis/watermark_deneyi/{a.konu}/w{a.dakika}"
sil(spark, yol)
sil(spark, yol + "_checkpoint")
akis = (spark.readStream.format("kafka").options(**kafka).option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", a.tetik).load())
tekil = ayristir(akis).withWatermark("olay_zamani", f"{a.dakika} minutes").dropDuplicates(["olay_zamani", "siparis_id"])
q = (tekil.writeStream.format("parquet").outputMode("append").option("path", yol)
     .option("checkpointLocation", yol + "_checkpoint").trigger(availableNow=True).start())
q.awaitTermination()
cikti = spark.read.parquet(yol)
cikti_satir = cikti.count()
cikti_tekil = cikti.select("olay_zamani", "siparis_id").distinct().count()
kacirilan = gecerli_tekil - cikti_tekil
oran = round(100 * kacirilan / gecerli_tekil, 4) if gecerli_tekil else 0

print(f"[{a.etiket}] watermark {a.dakika} dk · gönderilen {a.gonderilen} · Kafka mesaj {kafka_mesaj} "
      f"(üretici tekrarı {kafka_mesaj - farkli_deger}) · geçersiz (süzgeç) {gecersiz_tekil} · "
      f"geçerli tekil {gecerli_tekil} · çıktı {cikti_tekil} (satır {cikti_satir}) · kaçırılan {kacirilan} (%{oran})",
      flush=True)

veri = f"{a.konu}; geç oranı {a.etiket}; {a.veri}".strip("; ")
if a.ilk:
    kaydet("Z8", "watermark_deneyi_gonderilen", a.gonderilen, "olay", 1, veri, "üreticinin 'toplam N olay' satırı; tekrarlar hariç")
    kaydet("Z8", "watermark_deneyi_kafka_mesaj", kafka_mesaj, "kayıt", 1, veri,
           f"üretici tekrarı (aynı mesajın ikinci kopyası) {kafka_mesaj - farkli_deger}")
    kaydet("Z8", "watermark_deneyi_gecersiz", gecersiz_tekil, "olay", 1, veri,
           "akis_is.py geçerlilik süzgecine takılan kirli kayıt (eksik/boş sipariş, mağaza, ürün, adet, fiyat)")
    kaydet("Z8", "watermark_deneyi_gecerli_tekil", gecerli_tekil, "olay", 1, veri,
           f"süzgeçten geçen tekil (olay_zamani, siparis_id); geçerli mesaj {gecerli_mesaj}")
kaydet("Z8", f"watermark_{a.dakika}dk_cikti_tekil", cikti_tekil, "olay", 1, veri,
       f"çıktı satırı {cikti_satir}; yığın başına {a.tetik} mesaj (availableNow)")
kaydet("Z8", f"watermark_{a.dakika}dk_kacirilan", kacirilan, "olay", 1, veri, "geçerli tekil − çıktı tekil")
kaydet("Z8", f"watermark_{a.dakika}dk_kacirilan_oran", oran, "%", 1, veri, "kaçırılan / geçerli tekil; kayıp sınırı %0,1")
spark.stop()
