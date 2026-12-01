# -*- coding: utf-8 -*-
"""Ölçüm yardımcıları — bütün işler ölçümlerini kanit/olcumler.csv dosyasına aynı biçimde yazar.

Yönerge (Bölüm 4, ölçüm kuralı): raporda geçen her sayı bu dosyada olmalı — ne ölçüldü, kaç kez, sonuç.
"""
import csv
import datetime
import os

DOSYA = os.environ.get("OLCUM_DOSYA", "/kit/kanit/olcumler.csv")
BASLIK = ["zaman_utc", "bilesen", "olcum", "deger", "birim", "tekrar", "veri", "aciklama"]


def kaydet(bilesen, olcum, deger, birim, tekrar=1, veri="", aciklama=""):
    """Bir ölçümü csv'ye ekler ve ekrana da yazar."""
    os.makedirs(os.path.dirname(DOSYA), exist_ok=True)
    yeni = not os.path.exists(DOSYA) or os.path.getsize(DOSYA) == 0
    with open(DOSYA, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if yeni:
            w.writerow(BASLIK)
        w.writerow([datetime.datetime.utcnow().isoformat(timespec="seconds"),
                    bilesen, olcum, deger, birim, tekrar, veri, aciklama])
    print(f"    📏 [{bilesen}] {olcum} = {deger} {birim}")


def boyut(spark, yol):
    """S3 (s3a://) ya da yerel bir klasörün toplam bayt ve dosya sayısı."""
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    ozet = fs.getContentSummary(p)
    return int(ozet.getLength()), int(ozet.getFileCount())


def sil(spark, yol):
    """Bir S3 klasörünü siler (deneyleri sıfırdan, tekrarlanabilir başlatmak için)."""
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    if fs.exists(p):
        fs.delete(p, True)


def plan_metni(df, kip="formatted"):
    """df.explain() çıktısını ekrana basmak yerine metin olarak döndürür (kanit/explain-*.txt için)."""
    return df._sc._jvm.PythonSQLUtils.explainString(df._jdf.queryExecution(), kip)


def metin_yaz(ad, metin):
    """kanit/ altına düz metin kanıt dosyası yazar."""
    yol = os.path.join(os.path.dirname(DOSYA), ad)
    with open(yol, "w", encoding="utf-8") as f:
        f.write(metin)
    print(f"    💾 kanit/{ad} yazıldı")
