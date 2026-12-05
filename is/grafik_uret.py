# -*- coding: utf-8 -*-
"""BSM 461 - Rapor ve Sunum Grafikleri Üreticisi (Z9 & Z10)"""
import os
import duckdb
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

# 1. Grafik: Ham JSONL vs Parquet Boyut Karşılaştırması (Z1 & Z2)
fig, ax = plt.subplots(figsize=(7, 4))
bicimler = ["Ham JSONL\n(14 Dosya)", "Parquet Snappy\n(113 Dosya)", "Delta Lake\n(Sürüm 1)"]
boyutlar = [439.89, 53.61, 53.61]
renkler = ["#d9534f", "#2e7d32", "#1565c0"]
bars = ax.bar(bicimler, boyutlar, color=renkler, width=0.5)
ax.set_ylabel("Depolama Boyutu (MB)")
ax.set_title("3.000.000 Satır Veri Depolama Boyutu Karşılaştırması (%87.8 Tasarruf)")
ax.set_ylim(0, 500)
for bar, val in zip(bars, boyutlar):
    ax.text(bar.get_x() + bar.get_width()/2, val + 10, f"{val:.2f} MB", ha="center", fontweight="bold")
plt.tight_layout()
plt.savefig("kanit/grafik_1_depolama_boyut.png")
plt.close()

# 2. Grafik: Watermark Süresine Göre Veri Kaybı ve SLA Sınırı (Z8 & Z11)
fig, ax = plt.subplots(figsize=(7, 4))
wm_etiketler = ["2 Dakika", "10 Dakika", "30 Dakika (Seçilen)"]
kayip_oranlari = [0.69, 0.51, 0.00]  # ölçüm: kanit/olcumler.csv watermark_*_cikti_disi_oran
wm_renkler = ["#c62828", "#ef6c00", "#2e7d32"]
bars = ax.bar(wm_etiketler, kayip_oranlari, color=wm_renkler, width=0.45)
ax.axhline(0.10, color="#111111", linestyle="--", linewidth=1.5, label="Senaryo Kartı Kayıp Sınırı (%0.10)")
ax.set_ylabel("Kaybedilen Geç Veri Oranı (%)")
ax.set_title("Z11 Kırılma Deneyi 2: Watermark Süresine Göre Veri Kaybı")
ax.set_ylim(0, 0.95)
ax.legend()
for bar, val in zip(bars, kayip_oranlari):
    ax.text(bar.get_x() + bar.get_width()/2, val + 0.03, f"%{val:.2f}", ha="center", fontweight="bold")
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
