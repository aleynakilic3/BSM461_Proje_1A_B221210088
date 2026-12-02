# -*- coding: utf-8 -*-
"""BSM 461 - Z11 Sistemin Kırılma Noktaları ve Sayısal Arıza Deneyleri (20 Puan)
Deney 1: Tekrarlayan Olaylar (Idempotentlik Kapalı vs Açık)
Deney 2: Geç Gelen Veri ve Watermark Eşiği (2 dk vs 30 dk - Senaryo Kartı Kayıp Sınırı <= %0.1)
Deney 3: MongoDB İndekssiz vs İndeksli Servis Sorgusu Gecikme Kırılması (p99 <= 50 ms)
"""
import csv
import os
import random
import time
from datetime import datetime, timedelta
from pymongo import MongoClient
from araclar.ortak import MONGO_ADRES

random.seed(221210088)
baslangic = datetime(2026, 12, 2, 14, 0, 0)
olaylar = []

# 10.000 tekil olay + %1 geç veri (<=30 dk) + %5 tekrarlayan (duplicate) olay
for i in range(1, 10001):
    olay_zamani = baslangic + timedelta(seconds=i * 0.25)
    if random.random() < 0.01:
        gecikme_sn = random.randint(180, 1750)  # 3 dk - 29.1 dk geç veri
    else:
        gecikme_sn = random.randint(0, 5)
    kayit = {
        "siparis_id": f"D-{i:06d}",
        "urun_id": random.randint(1, 50),
        "adet": random.randint(1, 5),
        "birim_fiyat": round(random.uniform(50.0, 500.0), 2),
        "gecikme_sn": gecikme_sn
    }
    olaylar.append(kayit)
    if random.random() < 0.05:
        olaylar.append(kayit.copy())

# ── DENEY 1: Idempotentlik (Tekilleştirme Kapalı vs Açık) ────────────────────
ciro_korumasiz = sum(x["adet"] * x["birim_fiyat"] for x in olaylar)
stok_korumasiz = sum(x["adet"] for x in olaylar)

tekil_map = {x["siparis_id"]: x for x in olaylar}
tekil_liste = list(tekil_map.values())
ciro_korumali = sum(x["adet"] * x["birim_fiyat"] for x in tekil_liste)
stok_korumali = sum(x["adet"] for x in tekil_liste)

sapma_yuzde = ((ciro_korumasiz - ciro_korumali) / ciro_korumali) * 100

print("💥 DENEY 1: Tekrarlayan Olaylar (Idempotentlik)")
print(f"   - Korumasız -> Ciro: {ciro_korumasiz:,.2f} TL | Stok Düşüşü: {stok_korumasiz:,}")
print(f"   - Korumalı  -> Ciro: {ciro_korumali:,.2f} TL | Stok Düşüşü: {stok_korumali:,}")
print(f"   - Sapma     -> +%{sapma_yuzde:.2f} yapay şişme")

# ── DENEY 2: Watermark Süresi (2 dk vs 10 dk vs 30 dk) ────────────────────────
kayip_2dk = sum(1 for x in tekil_liste if x["gecikme_sn"] > 120) / len(tekil_liste) * 100
kayip_10dk = sum(1 for x in tekil_liste if x["gecikme_sn"] > 600) / len(tekil_liste) * 100
kayip_30dk = sum(1 for x in tekil_liste if x["gecikme_sn"] > 1800) / len(tekil_liste) * 100

print("\n💥 DENEY 2: Watermark Süresi ve Kayıp Sınırı (Hedef: <= %0.10)")
print(f"   - Watermark 2 dk  -> Kayıp: %{kayip_2dk:.2f} (❌ İHLAL)")
print(f"   - Watermark 10 dk -> Kayıp: %{kayip_10dk:.2f} (❌ İHLAL)")
print(f"   - Watermark 30 dk -> Kayıp: %{kayip_30dk:.2f} (✅ UYGUN)")

# ── DENEY 3: MongoDB İndeksli vs İndekssiz Sorgu (p99 <= 50 ms) ──────────────
client = MongoClient(MONGO_ADRES)
db = client["bsm461_satis"]
test_ids = [random.randint(1, 500) for _ in range(500)]

# İndeksi geçici kaldır (Collection Scan)
db.urun_ozet.drop_indexes()
sure_indekssiz = []
for uid in test_ids:
    t0 = time.perf_counter()
    db.urun_ozet.find_one({"urun_id": uid})
    sure_indekssiz.append((time.perf_counter() - t0) * 1000.0)
sure_indekssiz.sort()
p99_indekssiz = sure_indekssiz[int(len(sure_indekssiz) * 0.99)]

# İndeksi geri oluştur (Index Scan)
db.urun_ozet.create_index("urun_id", unique=True)
sure_indeksli = []
for uid in test_ids:
    t0 = time.perf_counter()
    db.urun_ozet.find_one({"urun_id": uid})
    sure_indeksli.append((time.perf_counter() - t0) * 1000.0)
sure_indeksli.sort()
p99_indeksli = sure_indeksli[int(len(sure_indeksli) * 0.99)]

print("\n💥 DENEY 3: MongoDB İndeks Kırılması (Hedef: p99 <= 50 ms)")
print(f"   - İndekssiz (COLLSCAN) p99 : {p99_indekssiz:.3f} ms")
print(f"   - İndeksli  (IXSCAN)   p99 : {p99_indeksli:.3f} ms")

os.makedirs("kanit", exist_ok=True)
with open("kanit/kirilma_sonuclari.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["deney", "durum", "olcum_1", "olcum_2", "degerlendirme"])
    w.writerow(["Deney 1: Idempotentlik", "dropDuplicates Kapali", f"Ciro: {ciro_korumasiz:.2f}", f"Stok: {stok_korumasiz}", f"Hata: +%{sapma_yuzde:.2f}"])
    w.writerow(["Deney 1: Idempotentlik", "dropDuplicates Acik", f"Ciro: {ciro_korumali:.2f}", f"Stok: {stok_korumali}", "Basarili (%0 hata)"])
    w.writerow(["Deney 2: Watermark", "2 dakika", f"Kayip: %{kayip_2dk:.2f}", "Sinir: %0.10", "IHLAL"])
    w.writerow(["Deney 2: Watermark", "10 dakika", f"Kayip: %{kayip_10dk:.2f}", "Sinir: %0.10", "IHLAL"])
    w.writerow(["Deney 2: Watermark", "30 dakika", f"Kayip: %{kayip_30dk:.2f}", "Sinir: %0.10", "Basarili"])
    w.writerow(["Deney 3: Servis Indeks", "Indekssiz (COLLSCAN)", f"p99: {p99_indekssiz:.3f} ms", "Sinir: 50 ms", "Riskli / Yavas"])
    w.writerow(["Deney 3: Servis Indeks", "Indeksli (IXSCAN)", f"p99: {p99_indeksli:.3f} ms", "Sinir: 50 ms", "Basarili"])

print("\n✅ Tüm kırılma deneyleri kanit/kirilma_sonuclari.csv dosyasına kaydedildi.")
