# -*- coding: utf-8 -*-
"""BSM 461 - Rapor ve Sunum Grafikleri Üreticisi (Z9 & Z10)

Grafik 1 ve 2 ölçüm değerlerini kanit/olcumler.csv'den okur; grafik 3 ve 4 S3'teki temiz Parquet'ten hesaplanır.
Çalıştırma: docker compose exec araclar python is/grafik_uret.py
"""
import csv
import os

import duckdb
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

plt.rcParams["figure.dpi"] = 180
plt.rcParams["font.sans-serif"] = "DejaVu Sans"
os.makedirs("kanit", exist_ok=True)

con = duckdb.connect()
con.execute("""
    INSTALL httpfs; LOAD httpfs;
    SET s3_endpoint='s3:8333';
    SET s3_url_style='path';
    SET s3_use_ssl=false;
    SET s3_access_key_id='bsm461';
    SET s3_secret_access_key='bsm461-gizli';
""")

# ── Ölçüm değerleri betiğe elle yazılmaz: kanit/olcumler.csv'den okunur (her ölçümün son kaydı) ──
OLCUMLER = list(csv.DictReader(open("kanit/olcumler.csv", encoding="utf-8")))


def olcum(ad, bilesen=None, veri_icerir=None):
    """Ölçümün kanit/olcumler.csv'deki son değeri; yoksa None."""
    satirlar = [r for r in OLCUMLER if r["olcum"] == ad and (bilesen is None or r["bilesen"] == bilesen)
                and (veri_icerir is None or veri_icerir in r["veri"])]
    return float(satirlar[-1]["deger"]) if satirlar else None


# 1. Grafik: Ham JSONL vs Parquet vs Delta boyutu (Z1 & Z2) — olcumler.csv: Z2, Z4, Z7
ham_mb, pq_mb, delta_mb = olcum("ham_json_boyut"), olcum("parquet_snappy_boyut"), olcum("delta_surum1_boyut")
ham_dosya, pq_dosya = int(olcum("ham_json_dosya_sayisi")), int(olcum("parquet_dosya_sayisi"))
bicimler = [f"Ham JSONL\n({ham_dosya} dosya)", f"Parquet snappy\n({pq_dosya} dosya)", "Delta Lake\n(sürüm 1)"]
boyutlar = [ham_mb, pq_mb, delta_mb]
fig, ax = plt.subplots(figsize=(7, 4))
bars = ax.bar(bicimler, boyutlar, color=["#d9534f", "#2e7d32", "#1565c0"], width=0.5)
ax.set_ylabel("Depolama boyutu (MiB)")
ax.set_title(f"3.000.000 ham satır: depolama boyutu (Parquet/JSON = %{100 * pq_mb / ham_mb:.1f})")
ax.set_ylim(0, ham_mb * 1.15)
for bar, val in zip(bars, boyutlar):
    ax.text(bar.get_x() + bar.get_width() / 2, val + ham_mb * 0.02, f"{val:.2f} MiB", ha="center", fontweight="bold")
ax.text(0.99, -0.16, "kaynak: kanit/olcumler.csv", transform=ax.transAxes, ha="right", fontsize=7, color="#666")
plt.tight_layout()
plt.savefig("kanit/grafik_1_depolama_boyut.png")
plt.close()

# 2. Grafik: Watermark süresine göre kaçırılan olay oranı, iki geç veri oranı (Z8 & Z11) — olcumler.csv: Z8
sureler = [2, 10, 30]
oranlar = {}
for etiket, anahtar in (("Senaryo kartı (%1 geç)", "geç oranı senaryo"), ("--gec-orani 0.3 (%30 geç)", "geç oranı %30")):
    oranlar[etiket] = [olcum(f"watermark_{d}dk_kacirilan_oran", "Z8", anahtar) for d in sureler]
if any(v is None for vs in oranlar.values() for v in vs):          # yeni deney yoksa eski (Z11) ölçüm
    oranlar = {"Senaryo kartı (%1 geç)": [olcum(f"watermark_{d}dk_cikti_disi_oran", "Z11") for d in sureler]}
fig, ax = plt.subplots(figsize=(7.5, 4.2))
genislik = 0.8 / len(oranlar)
for i, (etiket, degerler) in enumerate(oranlar.items()):
    xs = [j + (i - (len(oranlar) - 1) / 2) * genislik for j in range(len(sureler))]
    bars = ax.bar(xs, degerler, genislik, label=etiket, color=["#ef6c00", "#6a1b9a"][i])
    for x, v in zip(xs, degerler):
        ax.text(x, v + 0.3, f"%{v:.2f}", ha="center", fontsize=8, fontweight="bold")
ax.axhline(0.10, color="#111111", linestyle="--", linewidth=1.2, label="Kayıp sınırı (%0,1)")
ax.set_xticks(range(len(sureler)), [f"{d} dk" + (" (seçilen)" if d == 30 else "") for d in sureler])
ax.set_ylabel("Kaçırılan geçerli olay (%)")
ax.set_title("Watermark süresine göre kaçırılan olaylar")
ax.set_ylim(0, max(max(v) for v in oranlar.values()) * 1.2 + 0.5)
ax.legend(fontsize=8)
ax.text(0.99, -0.14, "kaynak: kanit/olcumler.csv (Z8, watermark_*dk_kacirilan_oran)", transform=ax.transAxes,
        ha="right", fontsize=7, color="#666")
plt.tight_layout()
plt.savefig("kanit/grafik_2_watermark_kayip.png")
plt.close()

# 3. Grafik: Mağaza Bazında Net Ciro (İlk 10 Mağaza - Z5 & Z9)
magaza_df = con.execute("""
    SELECT
        CAST(m.magaza_id AS VARCHAR) || ' (' || m.sehir || ')' AS magaza_etiket,
        ROUND(SUM(CASE WHEN p.tur = 'satis' THEN p.adet * p.birim_fiyat
                       WHEN p.tur = 'iade' THEN -p.adet * p.birim_fiyat ELSE 0 END) / 1e6, 2) AS net_ciro_milyon
    FROM read_parquet('s3://islenmis/satis_parquet/tarih=*/*.parquet') p
    JOIN 's3://ham/boyut/satis/magazalar.csv' m ON p.magaza_id = m.magaza_id
    GROUP BY m.magaza_id, m.sehir
    ORDER BY net_ciro_milyon DESC
    LIMIT 10
""").df()

fig, ax = plt.subplots(figsize=(8, 4.5))
ax.barh(magaza_df["magaza_etiket"][::-1], magaza_df["net_ciro_milyon"][::-1], color="#1976d2")
ax.set_xlabel("Net Ciro (Milyon TL)")
ax.set_title("En Yüksek Net Ciroya Sahip İlk 10 Mağaza (14 Günlük Toplam)")
for idx, val in enumerate(magaza_df["net_ciro_milyon"][::-1]):
    ax.text(val + 10, idx, f"{val:.1f}M TL", va="center", fontsize=8.5)
ax.set_xlim(0, max(magaza_df["net_ciro_milyon"]) * 1.15)
plt.tight_layout()
plt.savefig("kanit/grafik_3_magaza_ciro.png")
plt.close()

# 4. Grafik: Ürün Bazında Anahtar Çarpıklığı / Skew (İlk 10 Ürün - Z3)
skew_df = con.execute("""
    SELECT 'Ürün ' || CAST(urun_id AS VARCHAR) AS urun_etiket, COUNT(*) AS kayit_sayisi
    FROM read_parquet('s3://islenmis/satis_parquet/tarih=*/*.parquet')
    GROUP BY urun_id
    ORDER BY kayit_sayisi DESC
    LIMIT 10
""").df()

fig, ax = plt.subplots(figsize=(8, 4.2))
ax.bar(skew_df["urun_etiket"], skew_df["kayit_sayisi"] / 1000.0, color="#6a1b9a")
ax.set_ylabel("Kayıt Sayısı (Bin)")
ax.set_title("Anahtar Çarpıklığı (Skew) Analizi: En Yoğun İlk 10 Ürün")
for idx, val in enumerate(skew_df["kayit_sayisi"] / 1000.0):
    ax.text(idx, val + 15, f"{val:.1f}K", ha="center", fontsize=8.5)
ax.set_ylim(0, max(skew_df["kayit_sayisi"] / 1000.0) * 1.15)
plt.tight_layout()
plt.savefig("kanit/grafik_4_urun_skew.png")
plt.close()

print("✅ 4 grafik başarıyla kanit/ klasörüne üretildi.")
