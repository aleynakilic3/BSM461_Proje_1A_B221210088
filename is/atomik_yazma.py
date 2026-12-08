# -*- coding: utf-8 -*-
"""Z7 atomik yazma deneyi: Delta ↔ çıplak Parquet, yazma yarıda (Ctrl+C) kesilince tablo ne olur?

  hazirla  başlangıç tablosunu yazar
  yaz      üzerine yazar — çalışırken Ctrl+C (SIGINT) ile kesin
  dogrula  tabloyu okur: satır sayısı, okunabilir mi, klasörde ne kaldı; Delta için DESCRIBE HISTORY

--kip append    (ilk deney) başlangıç 1.000 satır, üzerine ~3 milyon satır eklenir
--kip overwrite başlangıç 2.987.943 satır (temiz verinin tamamı), üzerine 5.975.886 satır overwrite edilir.
                Çıplak Parquet overwrite eski dosyaları İŞ BAŞLARKEN siler; Delta yeni sürümü ancak iş bitince
                commit eder. Kesinti sonrası fark burada görünür.

Çalıştırma (README Bölüm 3; is/atomik_deney.sh hepsini zamanlı SIGINT ile yapar):
  docker compose exec spark spark-submit is/atomik_yazma.py hazirla delta --kip overwrite
  docker compose exec spark spark-submit is/atomik_yazma.py yaz delta --kip overwrite     # çalışırken Ctrl+C
  docker compose exec spark spark-submit is/atomik_yazma.py dogrula delta --kip overwrite
"""
import argparse
import sys
import time

sys.path.insert(0, "/kit/is")
from pyspark.sql import SparkSession

p = argparse.ArgumentParser()
p.add_argument("action", choices=["hazirla", "yaz", "dogrula"])
p.add_argument("format", choices=["delta", "parquet"])
p.add_argument("--kip", choices=["append", "overwrite"], default="append")
p.add_argument("--kaydet", action="store_true", help="dogrula: sonucu kanit/olcumler.csv'ye yaz (Z7)")
p.add_argument("--asama", default="", help="dogrula --kaydet: ölçüm adı eki, ör. once / sonra")
a = p.parse_args()
spark = SparkSession.builder.appName(f"bsm461-atomik-{a.kip}-{a.action}-{a.format}").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
base = spark.read.parquet("s3a://islenmis/satis_parquet")
path = f"s3a://islenmis/atomik_deney_{a.format}" + ("" if a.kip == "append" else "_overwrite")


def klasor_ozeti():
    jp = spark._jvm.org.apache.hadoop.fs.Path(path)
    fs = jp.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(jp):
        return "klasör yok"
    it = fs.listFiles(jp, True)
    veri = gecici = 0
    basari = False
    while it.hasNext():
        yol = it.next().getPath().toString()
        if "/_temporary/" in yol or "/_delta_log/" in yol:
            gecici += "/_temporary/" in yol
            continue
        basari |= yol.endswith("/_SUCCESS")
        veri += yol.endswith(".parquet")
    return f"veri dosyası {veri}, _temporary altında {gecici}, _SUCCESS {'var' if basari else 'yok'}"


try:
    if a.action == "hazirla":
        df = base.limit(1000) if a.kip == "append" else base
        df.write.format(a.format).mode("overwrite").save(path)
        n = spark.read.format(a.format).load(path).count()
        print(f"HAZIR: {a.format} kip={a.kip} başlangıç={n}", flush=True)
    elif a.action == "yaz":
        df = base if a.kip == "append" else base.union(base)
        print(f"YAZIM BAŞLADI: {a.format} kip={a.kip} {time.strftime('%H:%M:%S')} UTC", flush=True)
        df.repartition(48).write.format(a.format).mode(a.kip).save(path)
        print("YAZIM TAMAMLANDI", flush=True)
    else:
        print(f"KLASÖR: {a.format} kip={a.kip} {klasor_ozeti()}", flush=True)
        try:
            n = spark.read.format(a.format).load(path).count()
            okunur, sonuc = 1, f"satır={n}"
        except Exception as e:                       # çıplak Parquet boş/yarım kalırsa okunamaz
            n, okunur = -1, 0
            sonuc = "OKUNAMADI: " + str(e).splitlines()[0][:200]
        print(f"SONUÇ: {a.format} kip={a.kip} {sonuc}", flush=True)
        if a.format == "delta":
            gecmis = spark.sql(f"DESCRIBE HISTORY delta.`{path}`").select("version", "timestamp", "operation",
                                                                          "operationParameters")
            print(gecmis._jdf.showString(20, 0, False), flush=True)
        if a.kaydet:
            from olcum import kaydet
            ek = f"_{a.asama}" if a.asama else ""
            kaydet("Z7", f"atomik_{a.kip}_{a.format}_satir{ek}", n, "satır", 1, path,
                   "-1 = tablo okunamadı; " + klasor_ozeti())
            kaydet("Z7", f"atomik_{a.kip}_{a.format}_okunabilir{ek}", okunur, "1/0", 1, path, sonuc)
finally:
    spark.stop()
