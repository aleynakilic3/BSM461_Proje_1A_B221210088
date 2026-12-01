# -*- coding: utf-8 -*-
"""BSM 461 · Şablon 2 (Satış ve Stok) · Toplu hat
Grup B221210088

Akış:  S3 ham JSONL → kirli veri sayımı ve karantina → tekrar ayıklama → Parquet
       → Delta (sürüm 0: ilk 13 gün, sürüm 1: 14. gün eklenir) → boyut tablolarıyla join → analizler

Kapsadığı bileşenler: Z2 (biçim), Z4 (dosya düzeni), Z5 (toplu iş), Z7 (Delta), Z10 (kirli veri)
Bütün ölçümler kanit/olcumler.csv'ye, planlar kanit/explain-*.txt'ye yazılır.

Çalıştırma:
  docker compose exec spark spark-submit is/toplu_is.py
"""
import argparse
import time

from pyspark.sql import SparkSession, functions as F, types as T

from olcum import kaydet, boyut, sil, plan_metni, metin_yaz

ap = argparse.ArgumentParser()
ap.add_argument("--sablon", default="satis", choices=["satis"])
a = ap.parse_args()

spark = (SparkSession.builder
         .appName("bsm461-toplu-satis")
         # Üretici zamanı UTC yazıyor ve tarih=… klasörleri UTC gününe göre; tarih sütunu da aynı olsun.
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

HAM_KLASOR = "s3a://ham/satis"
HAM_OLAY = "s3a://ham/satis/tarih=*/*.jsonl"
HAM_URUN = "s3a://ham/boyut/satis/urunler.csv"
HAM_MAGAZA = "s3a://ham/boyut/satis/magazalar.csv"
HAM_STOK = "s3a://ham/satis_baslangic_stok.csv"

PARQUET = "s3a://islenmis/satis_parquet"
KARANTINA = "s3a://islenmis/satis_karantina"
DELTA_TABLO = "s3a://tablolar/satis_delta"
SONUC = "s3a://islenmis/sonuclar"

ALANLAR = ["siparis_id", "magaza_id", "urun_id", "adet", "birim_fiyat", "tur"]
TURLER = ["satis", "iade", "stok_girisi"]

SEMA = T.StructType([
    T.StructField("olay_zamani", T.StringType(), True),
    T.StructField("siparis_id", T.StringType(), True),
    T.StructField("magaza_id", T.IntegerType(), True),
    T.StructField("urun_id", T.IntegerType(), True),
    T.StructField("adet", T.IntegerType(), True),
    T.StructField("birim_fiyat", T.DoubleType(), True),
    T.StructField("tur", T.StringType(), True),
])

t_is = time.time()

# ── 1. Ham veri: boyut ve okuma ──────────────────────────────────────────────
print("\n[1] Ham veri")
ham_bayt, ham_dosya = boyut(spark, HAM_KLASOR)
kaydet("Z2", "ham_json_boyut", round(ham_bayt / 1024**2, 2), "MB", veri="s3://ham/satis")
kaydet("Z4", "ham_json_dosya_sayisi", ham_dosya, "dosya", veri="s3://ham/satis")

ham_metin = spark.read.text(HAM_OLAY)                       # value = ham JSON satırı
olaylar = (ham_metin
           .select(F.col("value").alias("ham_satir"), F.from_json("value", SEMA).alias("o"))
           .select("ham_satir", "o.*")
           .withColumn("olay_zamani", F.to_timestamp("olay_zamani")))

# ── 2. Kirli veri sayımı (Z10) — tek geçişte ────────────────────────────────
# Üretici bir alanı ya tamamen siler (eksik alan) ya da null yapar (boş değer). Ayrıştırılmış satırda
# ikisi de null görünür; ayırmak için ham metne bakıyoruz.
print("\n[2] Kirli veri sayımı (Z10)")
ifadeler = [F.count(F.lit(1)).alias("toplam"),
            F.round(F.avg(F.octet_length("ham_satir") + 1), 1).alias("olay_bayt_ort"),
            F.sum(F.when(F.col("olay_zamani").isNull(), 1).otherwise(0)).alias("zaman_bozuk")]
for alan in ALANLAR:
    yok = F.col(alan).isNull()
    ifadeler += [
        F.sum(F.when(yok & ~F.col("ham_satir").contains(f'"{alan}"'), 1).otherwise(0)).alias(f"eksik_{alan}"),
        F.sum(F.when(yok & F.col("ham_satir").rlike(f'"{alan}"\\s*:\\s*null'), 1).otherwise(0)).alias(f"bos_{alan}"),
    ]
ifadeler += [
    F.sum(F.when((F.col("adet") <= 0) | (F.col("birim_fiyat") <= 0) | ~F.col("tur").isin(TURLER), 1)
          .otherwise(0)).alias("gecersiz_deger"),
]
t0 = time.time()
s = olaylar.agg(*ifadeler).first().asDict()
toplam = s["toplam"]
kaydet("Z1", "olay_basina_bayt_json", s["olay_bayt_ort"], "bayt/olay", veri=f"{toplam} satır",
       aciklama="ham JSONL satır uzunluğu + satır sonu")
kaydet("Z10", "ham_satir_sayisi", toplam, "satır")
for alan in ALANLAR:
    kaydet("Z10", f"eksik_alan_{alan}", s[f"eksik_{alan}"], "kayıt")
    kaydet("Z10", f"bos_deger_{alan}", s[f"bos_{alan}"], "kayıt")
kaydet("Z10", "olay_zamani_bozuk", s["zaman_bozuk"], "kayıt")
kaydet("Z10", "gecersiz_deger", s["gecersiz_deger"], "kayıt", aciklama="adet<=0, fiyat<=0 ya da bilinmeyen tur")
print(f"    sayım süresi {time.time() - t0:.1f} sn")

# Tam aynı satırın ikinci kez yazılması (üreticinin "tekrar" kusuru) — üreticinin yazdığı sayıyla karşılaştırın
tam_tekrar = toplam - ham_metin.distinct().count()
kaydet("Z10", "tam_ayni_satir_tekrari", tam_tekrar, "satır",
       aciklama="üreticinin çıktısındaki 'içinde N tekrar' sayısıyla karşılaştır")

# ── 3. Karar: kirli kayıt → karantina, tekrar → ayıkla ──────────────────────
# Kirli kaydı düzeltemeyiz (eksik adet/fiyat/ürün tahmin edilemez); sessizce atmak da kanıtı yok eder.
# Bu yüzden nedeniyle birlikte ayrı bir tabloya alıyoruz: sayılabilir, sonradan incelenebilir.
print("\n[3] Temizleme")
gecerli_kosul = F.col("olay_zamani").isNotNull()
for alan in ALANLAR:
    gecerli_kosul = gecerli_kosul & F.col(alan).isNotNull()
gecerli_kosul = gecerli_kosul & (F.col("adet") > 0) & (F.col("birim_fiyat") > 0) & F.col("tur").isin(TURLER)

neden = F.concat_ws(",", *[F.when(F.col(alan).isNull(), F.lit(f"{alan}_yok")) for alan in ["olay_zamani"] + ALANLAR],
                    F.when((F.col("adet") <= 0) | (F.col("birim_fiyat") <= 0), F.lit("gecersiz_deger")))
karantina = olaylar.filter(~gecerli_kosul).withColumn("neden", neden).select("ham_satir", "neden")
t0 = time.time()
karantina.write.mode("overwrite").parquet(KARANTINA)
karantina_sayisi = spark.read.parquet(KARANTINA).count()
kaydet("Z10", "karantinaya_alinan", karantina_sayisi, "kayıt", veri=KARANTINA)

# Tekrar: siparis_id olay kimliğidir (üretici her olaya yeni numara verir) → aynı kimlik = aynı olay
gecerli = olaylar.filter(gecerli_kosul).drop("ham_satir")
temiz = (gecerli.dropDuplicates(["siparis_id"])
         .withColumn("tarih", F.to_date("olay_zamani")))
temiz.persist()
temiz_sayisi = temiz.count()
gecerli_sayisi = toplam - karantina_sayisi
kaydet("Z10", "ayiklanan_tekrar_siparis_id", gecerli_sayisi - temiz_sayisi, "kayıt")
kaydet("Z10", "temiz_tekil_kayit", temiz_sayisi, "kayıt")
print(f"    temizleme süresi {time.time() - t0:.1f} sn")

# ── 4. Parquet (Z2, Z4) ──────────────────────────────────────────────────────
# Kodek karşılaştırması ve JSON↔Parquet sorgu süresi Faz 2'deki ayrı deneyde.
print("\n[4] Parquet")
t0 = time.time()
temiz.write.mode("overwrite").partitionBy("tarih").parquet(PARQUET)
kaydet("Z2", "parquet_yazma_suresi", round(time.time() - t0, 2), "sn", veri=PARQUET, aciklama="snappy")
pq_bayt, pq_dosya = boyut(spark, PARQUET)
kaydet("Z2", "parquet_snappy_boyut", round(pq_bayt / 1024**2, 2), "MB", veri=PARQUET)
kaydet("Z2", "parquet_json_orani", round(100 * pq_bayt / ham_bayt, 2), "%", aciklama="Parquet / ham JSON")
kaydet("Z4", "parquet_dosya_sayisi", pq_dosya, "dosya", veri=PARQUET)
kaydet("Z4", "parquet_ortalama_dosya", round(pq_bayt / max(pq_dosya, 1) / 1024, 1), "KB", veri=PARQUET)

# ── 5. Delta Lake: iki sürüm ve zaman yolculuğu (Z7) ─────────────────────────
# Sürüm 0 = ilk 13 gün, sürüm 1 = 14. gün eklenir ("yeni bir gün eklemek", Adım 10).
# Tablo her çalıştırmada silinip baştan kurulur ki sürüm numaraları hep 0 ve 1 olsun.
print("\n[5] Delta Lake (Z7)")
sil(spark, DELTA_TABLO)
son_gun = temiz.agg(F.max("tarih")).first()[0]

t0 = time.time()
temiz.filter(F.col("tarih") < son_gun).write.format("delta").mode("overwrite") \
     .partitionBy("tarih").save(DELTA_TABLO)
kaydet("Z7", "delta_surum0_yazma_suresi", round(time.time() - t0, 2), "sn", aciklama=f"{son_gun} öncesi")
t0 = time.time()
temiz.filter(F.col("tarih") == son_gun).write.format("delta").mode("append") \
     .partitionBy("tarih").save(DELTA_TABLO)
kaydet("Z7", "delta_surum1_ekleme_suresi", round(time.time() - t0, 2), "sn", aciklama=f"{son_gun} eklendi")

gecmis = spark.sql(f"DESCRIBE HISTORY delta.`{DELTA_TABLO}`") \
              .select("version", "timestamp", "operation", "operationMetrics")
gecmis.show(truncate=False)
metin_yaz("delta-history.txt", gecmis._jdf.showString(20, 0, False))

v0 = spark.read.format("delta").option("versionAsOf", 0).load(DELTA_TABLO).count()
v1 = spark.read.format("delta").option("versionAsOf", 1).load(DELTA_TABLO).count()
kaydet("Z7", "delta_surum0_satir", v0, "satır")
kaydet("Z7", "delta_surum1_satir", v1, "satır", aciklama=f"fark = {v1 - v0} ({son_gun})")

# ── 6. Toplu sorular: boyut tablolarıyla join (Z5) ───────────────────────────
print("\n[6] Toplu sorular (Z5)")
delta_df = spark.read.format("delta").load(DELTA_TABLO)
oku_csv = lambda yol: spark.read.option("header", True).option("inferSchema", True).csv(yol)
urunler, magazalar, baslangic_stok = oku_csv(HAM_URUN), oku_csv(HAM_MAGAZA), oku_csv(HAM_STOK)


def calistir(ad, df, explain_dosyasi=None, goster=10):
    """Planı kaydeder, sorguyu çalıştırır, süreyi ölçer, küçük sonucu S3'e yazar."""
    if explain_dosyasi:
        metin_yaz(explain_dosyasi, plan_metni(df))
    t0 = time.time()
    df.write.mode("overwrite").parquet(f"{SONUC}/{ad}")
    kaydet("Z5", f"sorgu_suresi_{ad}", round(time.time() - t0, 2), "sn", veri="delta güncel sürüm")
    spark.read.parquet(f"{SONUC}/{ad}").show(goster, truncate=False)


# Toplu soru 1: En çok ciro yapan ürünler ve kategorileri (ürünler tablosuyla join)
urun_ciro = (delta_df.filter(F.col("tur") == "satis")
             .groupBy("urun_id")
             .agg(F.sum("adet").alias("satis_adet"),
                  F.round(F.sum(F.col("adet") * F.col("birim_fiyat")), 2).alias("satis_ciro"))
             .join(F.broadcast(urunler), on="urun_id", how="left")
             .withColumn("brut_kar", F.round(F.col("satis_ciro") - F.col("satis_adet") * F.col("birim_maliyet"), 2))
             .orderBy(F.desc("satis_ciro")))
print("\n--- Soru 1: En çok ciro yapan ürünler ---")
calistir("urun_ciro", urun_ciro, explain_dosyasi="explain-1.txt")

# Toplu soru 2: Mağaza karşılaştırması ve iade oranı (mağazalar tablosuyla join)
satis_mi, iade_mi = F.col("tur") == "satis", F.col("tur") == "iade"
tutar = F.col("adet") * F.col("birim_fiyat")
magaza = (delta_df.groupBy("magaza_id")
          .agg(F.sum(F.when(satis_mi, F.col("adet")).otherwise(0)).alias("satis_adet"),
               F.sum(F.when(iade_mi, F.col("adet")).otherwise(0)).alias("iade_adet"),
               F.round(F.sum(F.when(satis_mi, tutar).otherwise(0)), 2).alias("satis_ciro"),
               F.round(F.sum(F.when(iade_mi, tutar).otherwise(0)), 2).alias("iade_tutar"))
          .withColumn("net_ciro", F.round(F.col("satis_ciro") - F.col("iade_tutar"), 2))
          .withColumn("iade_orani_yuzde",
                      F.when(F.col("satis_adet") > 0,
                             F.round(100 * F.col("iade_adet") / F.col("satis_adet"), 2)))
          .join(F.broadcast(magazalar), on="magaza_id", how="left")
          .withColumn("m2_basina_ciro", F.round(F.col("net_ciro") / F.col("metrekare"), 2))
          .orderBy(F.desc("net_ciro")))
print("\n--- Soru 2: Mağaza karşılaştırması ve iade oranı ---")
calistir("magaza_karsilastirma", magaza, explain_dosyasi="explain-2.txt", goster=20)

# Ek: dönem sonu stok = başlangıç + stok girişi + iade − satış (akış hattının doğrulaması için de kullanılır)
hareket = (delta_df.groupBy("urun_id")
           .agg(F.sum(F.when(F.col("tur") == "stok_girisi", F.col("adet")).otherwise(0)).alias("giris"),
                F.sum(F.when(iade_mi, F.col("adet")).otherwise(0)).alias("iade"),
                F.sum(F.when(satis_mi, F.col("adet")).otherwise(0)).alias("satis")))
stok = (baslangic_stok.join(hareket, on="urun_id", how="left").fillna(0)
        .withColumn("donem_sonu_stok", F.col("baslangic_stok") + F.col("giris") + F.col("iade") - F.col("satis"))
        .join(F.broadcast(urunler.select("urun_id", "kategori", "marka")), on="urun_id", how="left")
        .orderBy("donem_sonu_stok"))
print("\n--- Ek: Stoğu en düşük ürünler ---")
calistir("donem_sonu_stok", stok)
negatif = spark.read.parquet(f"{SONUC}/donem_sonu_stok").filter(F.col("donem_sonu_stok") < 0).count()
kaydet("Z10", "negatif_stoklu_urun", negatif, "ürün", aciklama="satış > başlangıç+giriş+iade")

kaydet("Z5", "toplu_is_toplam_suresi", round(time.time() - t_is, 1), "sn", veri=f"{toplam} ham satır")
temiz.unpersist()
spark.stop()
print("\n✅ Toplu iş bitti. Ölçümler: kanit/olcumler.csv")
