# -*- coding: utf-8 -*-
"""BSM 461 - Z6 Servis Deposu (MongoDB) Yükleme ve p99 Gecikme Ölçümü
Senaryo Kartı (B221210088): Servis sorgusu p99 en fazla 50 ms olmalıdır.
"""
import time
import random
import duckdb
from pymongo import MongoClient
import sys
sys.path.insert(0, "/kit")
from araclar.ortak import MONGO_ADRES

# 1. DuckDB ile S3'teki işlenmiş verilerden servis özet tablolarını hesapla
con = duckdb.connect()
con.execute("""
    INSTALL httpfs; LOAD httpfs;
    SET s3_endpoint='s3:8333';
    SET s3_url_style='path';
    SET s3_use_ssl=false;
    SET s3_access_key_id='bsm461';
    SET s3_secret_access_key='bsm461-gizli';
""")

urun_ozet_df = con.execute("""
    WITH hareket AS (
        SELECT
            urun_id,
            SUM(CASE WHEN tur = 'stok_girisi' THEN adet ELSE 0 END) AS giris,
            SUM(CASE WHEN tur = 'iade' THEN adet ELSE 0 END) AS iade,
            SUM(CASE WHEN tur = 'satis' THEN adet ELSE 0 END) AS satis,
            ROUND(SUM(CASE WHEN tur = 'satis' THEN adet * birim_fiyat ELSE 0 END), 2) AS toplam_ciro
        FROM read_parquet('s3://islenmis/satis_parquet/tarih=*/*.parquet')
        GROUP BY urun_id
    )
    SELECT
        b.urun_id,
        u.kategori,
        u.marka,
        u.birim_maliyet,
        b.baslangic_stok,
        COALESCE(h.giris, 0) AS giris,
        COALESCE(h.iade, 0) AS iade,
        COALESCE(h.satis, 0) AS satis,
        (b.baslangic_stok + COALESCE(h.giris, 0) + COALESCE(h.iade, 0) - COALESCE(h.satis, 0)) AS guncel_stok,
        COALESCE(h.toplam_ciro, 0.0) AS toplam_ciro
    FROM 's3://ham/satis_baslangic_stok.csv' b
    LEFT JOIN 's3://ham/boyut/satis/urunler.csv' u ON b.urun_id = u.urun_id
    LEFT JOIN hareket h ON b.urun_id = h.urun_id
""").df()

magaza_ozet_df = con.execute("""
    SELECT
        m.magaza_id,
        m.sehir,
        m.metrekare,
        COALESCE(SUM(CASE WHEN p.tur = 'satis' THEN p.adet ELSE 0 END), 0) AS satis_adet,
        COALESCE(SUM(CASE WHEN p.tur = 'iade' THEN p.adet ELSE 0 END), 0) AS iade_adet,
        -- net ciro = satış − iade (toplu_is.py ile aynı tanım; önceki sürüm iadeyi düşmüyordu)
        ROUND(COALESCE(SUM(CASE WHEN p.tur = 'satis' THEN p.adet * p.birim_fiyat
                                WHEN p.tur = 'iade'  THEN -p.adet * p.birim_fiyat ELSE 0 END), 0), 2) AS net_ciro
    FROM 's3://ham/boyut/satis/magazalar.csv' m
    LEFT JOIN read_parquet('s3://islenmis/satis_parquet/tarih=*/*.parquet') p
        ON m.magaza_id = p.magaza_id
    GROUP BY m.magaza_id, m.sehir, m.metrekare
""").df()

# 2. MongoDB'ye yaz ve indeksle (Z6)
client = MongoClient(MONGO_ADRES)
db = client["bsm461_satis"]

db.urun_ozet.drop()
db.magaza_ozet.drop()

db.urun_ozet.insert_many(urun_ozet_df.to_dict(orient="records"))
db.magaza_ozet.insert_many(magaza_ozet_df.to_dict(orient="records"))

# Nokta sorguların O(log N) hızında çalışması için indeksleme
db.urun_ozet.create_index("urun_id", unique=True)
db.magaza_ozet.create_index("magaza_id", unique=True)

print(f"✅ MongoDB'ye yazıldı: {db.urun_ozet.count_documents({})} ürün, {db.magaza_ozet.count_documents({})} mağaza.")

# 3. 1.000 Adet Sorgu ile p50, p95, p99 Gecikme Ölçümü (Senaryo Kartı SLA: p99 <= 50 ms)
random.seed(42)
test_urunleri = [random.randint(1, 500) for _ in range(1000)]

# Isınma (warm-up) sorgusu
db.urun_ozet.find_one({"urun_id": 1})

sureler_ms = []
for uid in test_urunleri:
    t0 = time.perf_counter()
    sonuc = db.urun_ozet.find_one({"urun_id": uid}, {"_id": 0})
    t1 = time.perf_counter()
    sureler_ms.append((t1 - t0) * 1000.0)

sureler_ms.sort()
p50 = sureler_ms[int(len(sureler_ms) * 0.50)]
p95 = sureler_ms[int(len(sureler_ms) * 0.95)]
p99 = sureler_ms[int(len(sureler_ms) * 0.99)]
maks = sureler_ms[-1]

print("\n📊 Z6 MongoDB Servis Sorgusu Gecikme Ölçümü (1.000 Nokta Sorgu):")
print(f"   - p50 (Medyan) : {p50:.3f} ms")
print(f"   - p95          : {p95:.3f} ms")
print(f"   - p99          : {p99:.3f} ms  (Hedef: <= 50.000 ms)")
print(f"   - Maksimum     : {maks:.3f} ms")
print("\nÖrnek MongoDB Kaydı (urun_id=1):")
print("  ", db.urun_ozet.find_one({"urun_id": 1}, {"_id": 0}))
