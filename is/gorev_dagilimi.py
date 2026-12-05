# -*- coding: utf-8 -*-
"""Z5 Spark UI görev süresi dağılımı (Adım 8.3).

toplu_is.py'nin iki ağır adımını aynı veriyle yeniden çalıştırır (S3'e yazmadan):
  A) ham JSONL → geçerlilik süzgeci → dropDuplicates(siparis_id)  (temizleme aşaması)
  B) Delta güncel sürüm → tur='satis' → groupBy(urun_id)           (toplu soru 1)
ve iş bitince Spark UI'nin REST API'sinden (http://localhost:4040/api/v1) her
tamamlanan aşamanın görev sayısını, shuffle boyutunu ve görev süresi
çeyreklerini (min / %25 / medyan / %75 / maks) okur.

Çalıştırma:
  docker compose exec spark spark-submit is/gorev_dagilimi.py > kanit/spark-ui-gorev-dagilimi.txt
"""
import json
import urllib.request

from pyspark.sql import SparkSession, functions as F, types as T

spark = (SparkSession.builder.appName("bsm461-gorev-dagilimi")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

SEMA = T.StructType([
    T.StructField("olay_zamani", T.StringType()), T.StructField("siparis_id", T.StringType()),
    T.StructField("magaza_id", T.IntegerType()), T.StructField("urun_id", T.IntegerType()),
    T.StructField("adet", T.IntegerType()), T.StructField("birim_fiyat", T.DoubleType()),
    T.StructField("tur", T.StringType())])
ALANLAR = ["siparis_id", "magaza_id", "urun_id", "adet", "birim_fiyat", "tur"]

sc = spark.sparkContext

# A) temizleme: geçerlilik + siparis_id tekilleştirme
sc.setJobGroup("A", "A: ham JSONL -> dropDuplicates(siparis_id)")
olaylar = (spark.read.text("s3a://ham/satis/tarih=*/*.jsonl")
           .select(F.from_json("value", SEMA).alias("o")).select("o.*")
           .withColumn("olay_zamani", F.to_timestamp("olay_zamani")))
kosul = F.col("olay_zamani").isNotNull()
for a in ALANLAR:
    kosul = kosul & F.col(a).isNotNull()
kosul = kosul & (F.col("adet") > 0) & (F.col("birim_fiyat") > 0)
temiz = olaylar.filter(kosul).dropDuplicates(["siparis_id"])
temiz.write.format("noop").mode("overwrite").save()

# B) toplu soru 1'in toplulaştırma kısmı
sc.setJobGroup("B", "B: Delta -> groupBy(urun_id)")
(spark.read.format("delta").load("s3a://tablolar/satis_delta")
 .filter(F.col("tur") == "satis").groupBy("urun_id")
 .agg(F.sum(F.col("adet") * F.col("birim_fiyat")).alias("ciro"))
 .write.format("noop").mode("overwrite").save())

ui = sc.uiWebUrl.replace(sc.uiWebUrl.split(":")[1], "//localhost")
api = f"{ui}/api/v1/applications/{sc.applicationId}"


def al(yol):
    with urllib.request.urlopen(api + yol, timeout=30) as r:
        return json.load(r)


jobs = {j["jobId"]: j for j in al("/jobs")}
print(f"Uygulama {sc.applicationId} · Spark {spark.version} · ham veri 3.000.000 satır")
print("Görev süresi = executorRunTime (ms). Çeyrekler: min / %25 / medyan / %75 / maks\n")
for st in sorted(al("/stages?status=complete"), key=lambda s: s["stageId"]):
    grup = next((j.get("jobGroup", "?") for j in jobs.values() if st["stageId"] in j.get("stageIds", [])), "?")
    oz = al(f"/stages/{st['stageId']}/{st['attemptId']}/taskSummary?quantiles=0,0.25,0.5,0.75,1.0")
    q = [round(x) for x in oz["executorRunTime"]]
    oran = q[4] / q[2] if q[2] else float("nan")
    print(f"[{grup}] aşama {st['stageId']:>3} · {st['numCompleteTasks']:>3} görev · "
          f"girdi {st['inputBytes']/1024**2:8.1f} MiB · shuffle oku {st['shuffleReadBytes']/1024**2:7.1f} MiB · "
          f"shuffle yaz {st['shuffleWriteBytes']/1024**2:7.1f} MiB")
    print(f"        görev süresi ms: {q[0]} / {q[1]} / {q[2]} / {q[3]} / {q[4]}  (maks/medyan = {oran:.2f})")
    print(f"        {st['name'][:110]}")
spark.stop()
