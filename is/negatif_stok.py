# -*- coding: utf-8 -*-
"""Panodaki (A2) negatif stoğun nedeni — Z10.

A2'nin anlık stoğu = 14 günlük dönemin BAŞINDAKİ stok (s3://ham/satis_baslangic_stok.csv) + akıştaki net değişim
(satış −, iade ve stok girişi +). Betik iki şeyi sayar ve kanit/olcumler.csv'ye (Z10) yazar:

  1. Toplu veride (temiz Parquet, 14 gün): aynı başlangıç stoğuyla, olay sırasıyla yürütülen stok en az bir an
     negatife düşen ürün sayısı ve dönem sonunda negatif kalan ürün sayısı; olay türü başına ortalama adet.
  2. Akış çıktısında (varsa): anlık stoğu negatif olan ürün sayısı, en düşük ürünün dökümü ve türü boş olay sayısı.

  docker compose exec araclar python is/negatif_stok.py
"""
import argparse
import sys

import duckdb

sys.path.insert(0, "/kit")
sys.path.insert(0, "/kit/is")
from araclar.ortak import S3_ADRES, S3_ANAHTAR, S3_GIZLI  # noqa: E402
from olcum import kaydet  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--akis-yol", default="s3://islenmis/akis/satis_olaylar")
ap.add_argument("--kaydetme", action="store_true", help="yalnızca ekrana bas")
a = ap.parse_args()

db = duckdb.connect()
db.execute("INSTALL httpfs; LOAD httpfs")
db.execute(f"SET s3_endpoint='{S3_ADRES.removeprefix('http://')}'; SET s3_url_style='path'; SET s3_use_ssl=false")
db.execute(f"SET s3_access_key_id='{S3_ANAHTAR}'; SET s3_secret_access_key='{S3_GIZLI}'")
STOK = "read_csv_auto('s3://ham/satis_baslangic_stok.csv')"
TOPLU = "read_parquet('s3://islenmis/satis_parquet/**/*.parquet', hive_partitioning=true)"
AKIS = f"read_parquet('{a.akis_yol.rstrip('/')}/*.parquet')"
DEGISIM = "CASE WHEN tur = 'satis' THEN -adet WHEN tur IN ('iade', 'stok_girisi') THEN adet ELSE 0 END"


def yaz(olcum, deger, birim, veri, aciklama=""):
    print(f"{olcum:40s} {deger} {birim}")
    if not a.kaydetme:
        kaydet("Z10", olcum, deger, birim, 1, veri, aciklama)


mn, md, mx = db.sql(f"SELECT min(baslangic_stok), median(baslangic_stok), max(baslangic_stok) FROM {STOK}").fetchone()
yaz("baslangic_stok_min", mn, "adet", "500 ürün", "s3://ham/satis_baslangic_stok.csv")
yaz("baslangic_stok_medyan", md, "adet", "500 ürün")
yaz("baslangic_stok_maks", mx, "adet", "500 ürün")

for tur, n, toplam in db.sql(f"SELECT tur, count(*), sum(adet) FROM {TOPLU} GROUP BY tur ORDER BY tur").fetchall():
    yaz(f"ortalama_adet_{tur}", round(toplam / n, 1), "adet/olay", "2987943 temiz satır", f"{n} olay, {toplam} adet")

an, son = db.sql(f"""
    WITH d AS (SELECT urun_id, sum({DEGISIM}) OVER (PARTITION BY urun_id ORDER BY olay_zamani, siparis_id
                                                     ROWS UNBOUNDED PRECEDING) AS k FROM {TOPLU}),
         y AS (SELECT d.urun_id, min(s.baslangic_stok + d.k) AS en_dusuk FROM d JOIN {STOK} s USING (urun_id)
               GROUP BY d.urun_id),
         t AS (SELECT s.urun_id, s.baslangic_stok + coalesce(sum({DEGISIM}), 0) AS son FROM {STOK} s
               LEFT JOIN {TOPLU} USING (urun_id) GROUP BY s.urun_id, s.baslangic_stok)
    SELECT (SELECT count(*) FROM y WHERE en_dusuk < 0), (SELECT count(*) FROM t WHERE son < 0)""").fetchone()
yaz("negatif_stok_toplu_en_az_bir_an_urun", an, "ürün", "2987943 temiz satır",
    "başlangıç stoğu + olay sırasıyla net değişim; 14 gün içinde en az bir an < 0")
yaz("negatif_stok_toplu_donem_sonu_urun", son, "ürün", "2987943 temiz satır", "dönem sonunda < 0")

try:
    n, ilk, son_z, bos = db.sql(f"SELECT count(*), min(olay_zamani), max(olay_zamani), "
                                f"count(*) FILTER (WHERE tur IS NULL) FROM {AKIS}").fetchone()
except duckdb.Error as e:
    print(f"akış çıktısı okunamadı ({str(e).splitlines()[0][:100]}); akış sayımı atlandı")
    sys.exit(0)
veri = f"akış çıktısı {n} tekil olay, {ilk:%Y-%m-%d %H:%M}–{son_z:%H:%M} UTC"
neg = db.sql(f"""SELECT count(*) FROM {STOK} s LEFT JOIN (SELECT urun_id, sum({DEGISIM}) AS d FROM {AKIS}
                 GROUP BY urun_id) x USING (urun_id) WHERE s.baslangic_stok + coalesce(x.d, 0) < 0""").fetchone()[0]
yaz("negatif_stok_akis_urun", neg, "ürün", veri, "A2: başlangıç stoğu + akıştaki net değişim < 0 (500 ürün)")
yaz("akis_tur_bos_olay", bos, "olay", veri, "akis_is.py geçerlilik süzgeci tur alanını denetlemez")
u, b, sat, iad, gir = db.sql(f"""
    SELECT s.urun_id, s.baslangic_stok,
           coalesce(sum(adet) FILTER (WHERE tur = 'satis'), 0), coalesce(sum(adet) FILTER (WHERE tur = 'iade'), 0),
           coalesce(sum(adet) FILTER (WHERE tur = 'stok_girisi'), 0)
    FROM {STOK} s LEFT JOIN {AKIS} USING (urun_id) GROUP BY s.urun_id, s.baslangic_stok
    ORDER BY s.baslangic_stok + coalesce(sum({DEGISIM}), 0), s.urun_id LIMIT 1""").fetchone()
yaz("negatif_stok_akis_en_dusuk_urun", u, "urun_id", veri)
yaz("negatif_stok_akis_en_dusuk_baslangic", b, "adet", veri, f"urun_id={u}")
yaz("negatif_stok_akis_en_dusuk_satis", sat, "adet", veri, f"urun_id={u}")
yaz("negatif_stok_akis_en_dusuk_iade", iad, "adet", veri, f"urun_id={u}")
yaz("negatif_stok_akis_en_dusuk_giris", gir, "adet", veri, f"urun_id={u}")
yaz("negatif_stok_akis_en_dusuk_anlik", b - sat + iad + gir, "adet", veri, f"urun_id={u}")
