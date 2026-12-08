# -*- coding: utf-8 -*-
"""Z10 — İki toplu sorunun grafikleri ve zaman deseni (Adım 8.6 / 13).

Toplu işin S3'e yazdığı küçük sonuç tablolarını (s3://islenmis/sonuclar/...) ve temiz
Parquet'i DuckDB ile okur; grafikleri kanit/ altına, grafiklerin dayandığı sayıları
kanit/grafik-verileri.txt dosyasına yazar.

Çalıştırma (toplu_is.py'den sonra):
  docker compose exec araclar python analiz/grafik_toplu_sorular.py
"""
import duckdb
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

plt.rcParams["figure.dpi"] = 160
plt.rcParams["font.sans-serif"] = "DejaVu Sans"

con = duckdb.connect()
con.execute("""INSTALL httpfs; LOAD httpfs; SET s3_endpoint='s3:8333'; SET s3_url_style='path';
SET s3_use_ssl=false; SET s3_access_key_id='bsm461'; SET s3_secret_access_key='bsm461-gizli';""")
URUN = "read_parquet('s3://islenmis/sonuclar/urun_ciro/*.parquet')"
MAGAZA = "read_parquet('s3://islenmis/sonuclar/magaza_karsilastirma/*.parquet')"
TEMIZ = "read_parquet('s3://islenmis/satis_parquet/tarih=*/*.parquet', hive_partitioning=true)"
kayit = open("kanit/grafik-verileri.txt", "w", encoding="utf-8")

# ── Grafik 5: Toplu soru 1 — en çok ciro yapan ürünler ve kategoriler ─────────
ilk10 = con.sql(f"SELECT urun_id, kategori, satis_ciro/1e6 AS ciro_m FROM {URUN} ORDER BY satis_ciro DESC LIMIT 10").df()
kat = con.sql(f"""SELECT kategori, SUM(satis_ciro)/1e6 AS ciro_m,
                  100*SUM(satis_ciro)/(SELECT SUM(satis_ciro) FROM {URUN}) AS pay
                  FROM {URUN} GROUP BY 1 ORDER BY 2 DESC""").df()
pay10 = con.sql(f"""SELECT 100*SUM(satis_ciro)/(SELECT SUM(satis_ciro) FROM {URUN}) FROM
                   (SELECT satis_ciro FROM {URUN} ORDER BY satis_ciro DESC LIMIT 10)""").fetchone()[0]
kayit.write(f"[Grafik 5] ilk 10 ürünün toplam satış cirosundaki payı: %{pay10:.2f}\n")
kayit.write(ilk10.to_string(index=False) + "\n\n" + kat.to_string(index=False) + "\n\n")

renkler = dict(zip(kat["kategori"], plt.cm.tab10.colors))
fig, (a1, a2) = plt.subplots(1, 2, figsize=(11, 4.4), gridspec_kw={"width_ratios": [1.3, 1]})
etiket = [f"Ürün {u}" for u in ilk10["urun_id"]]
a1.barh(etiket[::-1], ilk10["ciro_m"][::-1], color=[renkler[k] for k in ilk10["kategori"][::-1]])
for i, (v, k) in enumerate(zip(ilk10["ciro_m"][::-1], ilk10["kategori"][::-1])):
    a1.text(v + 10, i, f"{v:,.0f} M TL · {k}", va="center", fontsize=8)
a1.set_xlim(0, ilk10["ciro_m"].max() * 1.45)
a1.set_xlabel("Satış cirosu (milyon TL)")
a1.set_title(f"En çok ciro yapan 10 ürün (toplamın %{pay10:.1f}'i)")
a2.bar(kat["kategori"], kat["pay"], color=[renkler[k] for k in kat["kategori"]])
for i, v in enumerate(kat["pay"]):
    a2.text(i, v + 0.5, f"%{v:.1f}", ha="center", fontsize=8)
a2.set_ylabel("Satış cirosundaki pay (%)")
a2.set_title("Kategori bazında satış cirosu payı")
a2.tick_params(axis="x", rotation=35)
fig.suptitle("Toplu soru 1 · 14 gün, 2.987.943 temiz kayıt (Delta güncel sürüm)", fontsize=10)
plt.tight_layout()
plt.savefig("kanit/grafik_5_urun_kategori_ciro.png")
plt.close()

# ── Grafik 6: Toplu soru 2 — mağaza karşılaştırması: net ciro ve iade oranı ───
m = con.sql(f"SELECT magaza_id, sehir, metrekare, net_ciro/1e6 AS net_m, iade_orani_yuzde, m2_basina_ciro FROM {MAGAZA} ORDER BY net_ciro DESC").df()
genel_iade = con.sql(f"SELECT 100*SUM(iade_adet)/SUM(satis_adet) FROM {MAGAZA}").fetchone()[0]
kor = con.sql(f"SELECT corr(metrekare, net_ciro), corr(metrekare, iade_orani_yuzde) FROM {MAGAZA}").fetchone()
kayit.write(f"[Grafik 6] genel iade oranı (adet): %{genel_iade:.2f} · iade oranı aralığı %{m.iade_orani_yuzde.min()}–%{m.iade_orani_yuzde.max()}\n")
kayit.write(f"           korelasyon(metrekare, net ciro) = {kor[0]:.3f} · korelasyon(metrekare, iade oranı) = {kor[1]:.3f}\n")
kayit.write(m.to_string(index=False) + "\n\n")

fig, ax = plt.subplots(figsize=(11, 4.4))
x = range(len(m))
ax.bar(x, m["net_m"], color="#1976d2", label="Net ciro (milyon TL, sol eksen)")
ax.set_xticks(list(x), [f"{i}\n{s}" for i, s in zip(m["magaza_id"], m["sehir"])], fontsize=7)
ax.set_ylabel("Net ciro (milyon TL)")
ax2 = ax.twinx()
ax2.plot(list(x), m["iade_orani_yuzde"], "o-", color="#c62828", label="İade oranı (%, sağ eksen)")
ax2.axhline(genel_iade, color="#c62828", ls="--", lw=1)
ax2.set_ylim(0, 6)
ax2.set_ylabel("İade oranı (iade adet / satış adet, %)")
h1, l1 = ax.get_legend_handles_labels()
h2, l2 = ax2.get_legend_handles_labels()
ax.legend(h1 + h2, l1 + l2, loc="upper right", fontsize=8)
ax.set_title("Toplu soru 2 · Mağaza karşılaştırması: net ciro ve iade oranı (20 mağaza, 14 gün)")
plt.tight_layout()
plt.savefig("kanit/grafik_6_magaza_iade_orani.png")
plt.close()

# ── Grafik 7: Zaman deseni — günlük ve saatlik olay sayısı ────────────────────
gun = con.sql(f"SELECT tarih, dayname(tarih) AS gun, COUNT(*) AS n FROM {TEMIZ} GROUP BY 1,2 ORDER BY 1").df()
saat = con.sql(f"SELECT hour(olay_zamani) AS saat, COUNT(*)/14.0 AS n FROM {TEMIZ} GROUP BY 1 ORDER BY 1").df()
kayit.write("[Grafik 7] günlük olay sayısı (temiz kayıt)\n" + gun.to_string(index=False) + "\n")
kayit.write("saat başına günlük ortalama olay (UTC)\n" + saat.to_string(index=False) + "\n")
kayit.close()

fig, (a1, a2) = plt.subplots(1, 2, figsize=(11, 3.8))
renk = ["#ef6c00" if g in ("Saturday", "Sunday") else "#1976d2" for g in gun["gun"]]
a1.bar([str(t)[5:10] for t in gun["tarih"]], gun["n"] / 1000, color=renk)
a1.set_ylabel("Olay sayısı (bin)")
a1.set_title("Günlük olay sayısı (turuncu: cumartesi ve pazar)")
a1.tick_params(axis="x", rotation=60, labelsize=7)
a2.plot(saat["saat"], saat["n"] / 1000, "o-", color="#2e7d32")
a2.set_xticks(range(0, 24, 2))
a2.set_xlabel("Günün saati (UTC)")
a2.set_ylabel("Günlük ortalama olay (bin)")
a2.set_title("Saatlik desen (14 günün ortalaması)")
plt.tight_layout()
plt.savefig("kanit/grafik_7_zaman_deseni.png")
plt.close()
print("✅ grafik_5, grafik_6, grafik_7 ve kanit/grafik-verileri.txt yazıldı")
