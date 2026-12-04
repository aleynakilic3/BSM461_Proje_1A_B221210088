# -*- coding: utf-8 -*-
"""BSM 461 · Z3 (bölümleme) ölçümleri — Bölüm 6 için
 1) Aday bölüm anahtarlarının dengesi: en büyük anahtar toplamın %kaçı? hash ile N bölüme dağıtınca
    en dolu bölüm ÷ ortalama kaç?  (Spark'ın shuffle'ı da hash(anahtar) mod N kullanır)
 2) Sıcak nokta çözümü: tuzlama (anahtar + rastgele ek) ile önce/sonra
 3) İdempotentlik: aynı veriyi tekilleştirmeden ve tekilleştirerek toplayınca ciro/adet farkı

Çalıştırma (kit/ klasöründen):
  docker compose exec spark spark-submit is/bolum_olcumu.py
Ölçümler kanit/olcumler.csv'ye yazılır (bileşen Z3).
"""
import argparse
from pyspark.sql import SparkSession, functions as F, types as T

ap = argparse.ArgumentParser()
ap.add_argument("--ham", default="s3a://ham/satis/tarih=*/*.jsonl")
ap.add_argument("--bolum", type=int, default=8, help="hash ile dağıtılacak bölüm sayısı (spark.sql.shuffle.partitions gibi)")
ap.add_argument("--tuz", type=int, default=8, help="tuzlama kovası sayısı")
ap.add_argument("--kaydetme", action="store_true", help="olcumler.csv'ye yazma (deneme için)")
a = ap.parse_args()

if a.kaydetme:
    def kaydet(*x, **k): print("   ", x[1], "=", x[2], x[3])
else:
    from olcum import kaydet

spark = (SparkSession.builder.appName("bsm461-bolum-olcumu")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", str(a.bolum)).getOrCreate())
spark.sparkContext.setLogLevel("WARN")

SEMA = T.StructType([
    T.StructField("olay_zamani", T.StringType()), T.StructField("siparis_id", T.StringType()),
    T.StructField("magaza_id", T.IntegerType()), T.StructField("urun_id", T.IntegerType()),
    T.StructField("adet", T.IntegerType()), T.StructField("birim_fiyat", T.DoubleType()),
    T.StructField("tur", T.StringType())])
TURLER = ["satis", "iade", "stok_girisi"]

ham = (spark.read.text(a.ham).select(F.from_json("value", SEMA).alias("o")).select("o.*")
       .withColumn("olay_zamani", F.to_timestamp("olay_zamani")))
gecerli = ham.filter(F.col("olay_zamani").isNotNull() & F.col("siparis_id").isNotNull()
                     & F.col("magaza_id").isNotNull() & F.col("urun_id").isNotNull()
                     & (F.col("adet") > 0) & (F.col("birim_fiyat") > 0) & F.col("tur").isin(TURLER))
temiz = gecerli.dropDuplicates(["siparis_id"]).withColumn("tarih", F.to_date("olay_zamani")).cache()
N = temiz.count()
print(f"\nTemiz tekil kayıt: {N}")

def denge(df, anahtar_ifade, ad):
    """en büyük anahtarın payı, anahtar sayısı ve N bölümde en dolu bölüm ÷ ortalama"""
    k = df.select(anahtar_ifade.alias("k")).cache()
    ust = k.groupBy("k").count().orderBy(F.desc("count")).first()
    anahtar_sayisi = k.select("k").distinct().count()
    pay = 100.0 * ust["count"] / N
    b = k.groupBy(F.pmod(F.hash("k"), F.lit(a.bolum)).alias("b")).count().agg(
        F.max("count").alias("mx"), F.avg("count").alias("ort")).first()
    oran = b["mx"] / b["ort"]
    print(f"{ad:<22} anahtar={anahtar_sayisi:>8}  en büyük anahtar=%{pay:6.2f}  "
          f"{a.bolum} bölümde en dolu ÷ ortalama = {oran:5.2f}")
    kaydet("Z3", f"en_buyuk_anahtar_payi_{ad}", round(pay, 3), "%", veri=f"{N} temiz kayıt")
    kaydet("Z3", f"en_dolu_bolum_ort_orani_{ad}_{a.bolum}bolum", round(oran, 3), "kat", veri=f"{N} temiz kayıt",
           aciklama="hash(anahtar) mod N; 1,00 = mükemmel denge")
    k.unpersist()

print("\n[1] Aday anahtarların dengesi")
denge(temiz, F.col("urun_id"), "urun_id")
denge(temiz, F.col("magaza_id"), "magaza_id")
denge(temiz, F.col("tarih"), "tarih")
denge(temiz, F.col("siparis_id"), "siparis_id")

print("\n[2] Tuzlama (sıcak nokta çözümü) — önce / sonra")
# Önce: urun_id.  Sonra: (urun_id, rastgele 0..tuz-1).  Not: tuzlama ürün başına sıra garantisini böler.
tuzlu = temiz.withColumn("tuz", (F.rand(seed=221210088) * a.tuz).cast("int"))
denge(tuzlu, F.concat_ws("_", F.col("urun_id"), F.col("tuz")), f"urun_id_tuz{a.tuz}")

print("\n[3] İdempotentlik: tekilleştirmesiz ve tekilleştirmeli toplam")
def toplamlar(df):
    return df.agg(
        F.sum(F.when(F.col("tur") == "satis", F.col("adet") * F.col("birim_fiyat"))
              .when(F.col("tur") == "iade", -F.col("adet") * F.col("birim_fiyat")).otherwise(0.0)).alias("ciro"),
        F.sum(F.when(F.col("tur") == "satis", -F.col("adet"))
              .when(F.col("tur").isin("iade", "stok_girisi"), F.col("adet")).otherwise(0)).alias("stok_degisimi"),
        F.count(F.lit(1)).alias("n")).first()
t_dedup = toplamlar(gecerli.dropDuplicates(["siparis_id"]))
t_ham = toplamlar(gecerli)
for ad, v in (("tekilsiz", t_ham), ("tekilli", t_dedup)):
    print(f"{ad:<9} kayıt={v['n']:>9}  net ciro={v['ciro']:,.2f}  net stok değişimi={v['stok_degisimi']:,}")
    kaydet("Z3", f"net_ciro_{ad}", round(v["ciro"], 2), "TL", veri=f"{v['n']} kayıt")
    kaydet("Z3", f"net_stok_degisimi_{ad}", int(v["stok_degisimi"]), "adet", veri=f"{v['n']} kayıt")
sapma = 100.0 * (t_ham["ciro"] - t_dedup["ciro"]) / t_dedup["ciro"]
print(f"Tekilleştirmesiz net ciro sapması: %{sapma:.3f}; stok farkı: {t_ham['stok_degisimi'] - t_dedup['stok_degisimi']:,} adet")
kaydet("Z3", "tekrarin_net_ciro_sapmasi", round(sapma, 4), "%", veri=f"{t_ham['n'] - t_dedup['n']} tekrar kayıt")