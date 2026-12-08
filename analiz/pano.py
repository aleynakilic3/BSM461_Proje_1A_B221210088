# -*- coding: utf-8 -*-
"""Z9 — Kendi kendini yenileyen pano (Şablon 2: satış ve stok).

Her --aralik saniyede bir (varsayılan 60) iki kaynaktan okur, grafikleri yeniden çizer ve tek bir HTML sayfası
yazar (pano/index.html). Sayfa <meta http-equiv="refresh"> ile aynı aralıkta kendini yeniden yükler.

  Akış görünümleri — s3://islenmis/akis/satis_olaylar/ (akis_is.py --cikti s3'ün tekilleştirilmiş olayları, DuckDB):
    1. Mağaza başına net ciro (satış − iade), son 10 dakikalık olay zamanı penceresi      → akış sorusu A1
    2. Kritik stok: başlangıç stoğu (s3://ham/satis_baslangic_stok.csv) + akıştaki net değişim ≤ eşik  → A2
    3. Dakika başına işlenen olay sayısı (akışın canlı olduğunun göstergesi)
  Servis deposu görünümleri — MongoDB bsm461_satis (toplu hattın özetleri, servis_yukle_ve_olc.py):
    4. 14 günlük net ciroda ilk 10 mağaza (magaza_ozet)
    5. Toplu hatta dönem sonu stoğu en düşük 10 ürün (urun_ozet.guncel_stok)

Çalıştırma (akış işi --cikti s3 ile ve üretici çalışırken; README Bölüm 7):
  docker compose exec araclar python analiz/pano.py            # Ctrl+C ile durur
  tarayıcıda deponun içindeki pano/index.html dosyasını açın
"""
import argparse
import base64
import io
import sys
import time
from datetime import datetime, timezone

import duckdb
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from pymongo import MongoClient

sys.path.insert(0, "/kit")
from araclar.ortak import MONGO_ADRES, S3_ADRES, S3_ANAHTAR, S3_GIZLI

ap = argparse.ArgumentParser()
ap.add_argument("--aralik", type=int, default=60, help="kaç saniyede bir yenilensin")
ap.add_argument("--esik", type=int, default=200, help="kritik stok eşiği (akis_is.py ile aynı)")
ap.add_argument("--akis-yol", default="s3://islenmis/akis/satis_olaylar")
ap.add_argument("--cikti", default="/kit/pano/index.html")
ap.add_argument("--tek", action="store_true", help="bir kez üret ve çık")
a = ap.parse_args()

plt.rcParams["figure.dpi"] = 110
plt.rcParams["font.sans-serif"] = "DejaVu Sans"
db = duckdb.connect()
db.execute("INSTALL httpfs; LOAD httpfs")
db.execute(f"SET s3_endpoint='{S3_ADRES.removeprefix('http://')}'; SET s3_url_style='path'; SET s3_use_ssl=false")
db.execute(f"SET s3_access_key_id='{S3_ANAHTAR}'; SET s3_secret_access_key='{S3_GIZLI}'")
mongo = MongoClient(MONGO_ADRES, serverSelectionTimeoutMS=3000)["bsm461_satis"]
AKIS = f"read_parquet('{a.akis_yol.rstrip('/')}/*.parquet')"
STOK = "read_csv_auto('s3://ham/satis_baslangic_stok.csv')"


def png(fig):
    b = io.BytesIO()
    fig.savefig(b, format="png", bbox_inches="tight")
    plt.close(fig)
    return base64.b64encode(b.getvalue()).decode()


def yatay(etiketler, degerler, baslik, xetiket, renk):
    fig, ax = plt.subplots(figsize=(6, 3.4))
    if len(degerler):
        ax.barh(etiketler[::-1], degerler[::-1], color=renk)
    else:
        ax.text(0.5, 0.5, "veri yok", ha="center", va="center", transform=ax.transAxes)
    ax.set_title(baslik, fontsize=10)
    ax.set_xlabel(xetiket)
    return png(fig)


def akis_gorunumleri():
    ozet = db.sql(f"SELECT count(*), min(olay_zamani), max(olay_zamani) FROM {AKIS}").fetchone()
    n, ilk, son = ozet
    # 1. Son 10 dakikalık pencere (akis_is.py'deki 10 dk tumbling pencereyle aynı hizalama)
    ciro = db.sql(f"""
        WITH p AS (SELECT time_bucket(INTERVAL 10 MINUTE, olay_zamani) AS pencere, * FROM {AKIS}
                   WHERE tur IN ('satis', 'iade'))
        SELECT magaza_id, count(*) AS islem,
               sum(CASE WHEN tur = 'satis' THEN adet * birim_fiyat ELSE -adet * birim_fiyat END) / 1e3 AS net_bin
        FROM p WHERE pencere = (SELECT max(pencere) FROM p)
        GROUP BY magaza_id ORDER BY net_bin DESC""").fetchall()
    pencere = db.sql(f"SELECT max(time_bucket(INTERVAL 10 MINUTE, olay_zamani)) FROM {AKIS}").fetchone()[0]
    g1 = yatay([f"mağaza {r[0]}" for r in ciro], [r[2] for r in ciro],
               f"A1 · Mağaza başına net ciro, pencere {pencere:%H:%M} UTC'den itibaren 10 dk", "net ciro (bin TL)", "#1565c0")
    # 2. Kritik stok: başlangıç + akıştaki net değişim
    kritik = db.sql(f"""
        SELECT s.urun_id, s.baslangic_stok + coalesce(d.degisim, 0) AS anlik
        FROM {STOK} s LEFT JOIN (
            SELECT urun_id, sum(CASE WHEN tur = 'satis' THEN -adet WHEN tur IN ('iade', 'stok_girisi') THEN adet
                                     ELSE 0 END) AS degisim FROM {AKIS} GROUP BY urun_id) d USING (urun_id)
        WHERE s.baslangic_stok + coalesce(d.degisim, 0) <= {a.esik} ORDER BY anlik LIMIT 15""").fetchall()
    kritik_say = db.sql(f"""SELECT count(*) FROM {STOK} s LEFT JOIN (SELECT urun_id, sum(CASE WHEN tur = 'satis' THEN -adet
        WHEN tur IN ('iade', 'stok_girisi') THEN adet ELSE 0 END) AS degisim FROM {AKIS} GROUP BY urun_id) d USING (urun_id)
        WHERE s.baslangic_stok + coalesce(d.degisim, 0) <= {a.esik}""").fetchone()[0]
    g2 = yatay([f"ürün {r[0]}" for r in kritik], [r[1] for r in kritik],
               f"A2 · Kritik stok (≤ {a.esik} adet): {kritik_say} ürün, en düşük 15", "anlık stok (adet)", "#c62828")
    # 3. Dakika başına olay
    dk = db.sql(f"""SELECT date_trunc('minute', olay_zamani) AS d, count(*) FROM {AKIS}
                    WHERE olay_zamani >= (SELECT max(olay_zamani) FROM {AKIS}) - INTERVAL 30 MINUTE
                    GROUP BY d ORDER BY d""").fetchall()
    fig, ax = plt.subplots(figsize=(6, 3))
    ax.plot([r[0] for r in dk], [r[1] for r in dk], marker="o", color="#2e7d32")
    ax.set_title("Dakika başına tekil olay (olay zamanına göre, son 30 dk)", fontsize=10)
    ax.set_ylabel("olay")
    fig.autofmt_xdate()
    g3 = png(fig)
    return n, ilk, son, kritik_say, [g1, g2, g3]


def servis_gorunumleri():
    m = list(mongo.magaza_ozet.find({}, {"_id": 0, "magaza_id": 1, "sehir": 1, "net_ciro": 1}).sort("net_ciro", -1).limit(10))
    u = list(mongo.urun_ozet.find({}, {"_id": 0, "urun_id": 1, "guncel_stok": 1}).sort("guncel_stok", 1).limit(10))
    g4 = yatay([f"{r['magaza_id']} {r['sehir']}" for r in m], [r["net_ciro"] / 1e6 for r in m],
               "Servis deposu · 14 günlük net ciroda ilk 10 mağaza", "net ciro (milyon TL)", "#6a1b9a")
    g5 = yatay([f"ürün {r['urun_id']}" for r in u], [r["guncel_stok"] for r in u],
               "Servis deposu · dönem sonu stoğu en düşük 10 ürün", "dönem sonu stok (adet)", "#ef6c00")
    return mongo.urun_ozet.count_documents({}), mongo.magaza_ozet.count_documents({}), [g4, g5]


def uret():
    simdi = datetime.now(timezone.utc)
    try:
        n, ilk, son, kritik, ga = akis_gorunumleri()
        if not n or son is None:
            akis_not = "akış çıktısında henüz olay yok (akış işi ilk yığını yazınca görünür)"
        else:
            akis_not = (f"{n:,} tekil olay; olay zamanı {ilk:%H:%M:%S}–{son:%H:%M:%S} UTC; "
                        f"en yeni olay şimdiden {(simdi - son.replace(tzinfo=timezone.utc)).total_seconds():.0f} sn önce").replace(",", ".")
    except Exception as e:
        ga, akis_not, kritik = [], f"akış çıktısı okunamadı: {str(e).splitlines()[0][:150]}", "-"
    try:
        nu, nm, gs = servis_gorunumleri()
        servis_not = f"urun_ozet {nu} belge, magaza_ozet {nm} belge"
    except Exception as e:
        gs, servis_not = [], f"MongoDB okunamadı: {str(e).splitlines()[0][:150]}"
    resim = lambda g: f'<img src="data:image/png;base64,{g}">'
    html = f"""<!DOCTYPE html>
<html lang="tr"><head><meta charset="utf-8"><meta http-equiv="refresh" content="{a.aralik}">
<title>BSM461 · Satış ve stok panosu</title>
<style>body{{font-family:sans-serif;margin:16px;background:#fafafa}} h1{{font-size:20px;margin:0}}
.ust{{color:#444;font-size:13px;margin:4px 0 12px}} .izgara{{display:flex;flex-wrap:wrap;gap:12px}}
.kart{{background:#fff;border:1px solid #ddd;border-radius:6px;padding:8px}} img{{max-width:600px}}
h2{{font-size:15px;margin:14px 0 6px}} .kaynak{{font-size:12px;color:#555}}</style></head><body>
<h1>Grup B221210088 · Satış ve stok panosu</h1>
<div class="ust">Son güncelleme: <b>{simdi:%Y-%m-%d %H:%M:%S} UTC</b> · sayfa {a.aralik} sn'de bir kendini yeniler,
analiz/pano.py grafikleri {a.aralik} sn'de bir yeniden üretir · kritik stoktaki ürün (akış): <b>{kritik}</b></div>
<h2>Akış (Kafka → Spark akis_is.py → S3)</h2>
<div class="kaynak">Kaynak: {a.akis_yol}/ (tekilleştirilmiş olaylar) + s3://ham/satis_baslangic_stok.csv · {akis_not}</div>
<div class="izgara">{''.join(f'<div class="kart">{resim(g)}</div>' for g in ga)}</div>
<h2>Servis deposu (MongoDB, toplu hat)</h2>
<div class="kaynak">Kaynak: mongodb://mongo:27017/bsm461_satis · {servis_not}</div>
<div class="izgara">{''.join(f'<div class="kart">{resim(g)}</div>' for g in gs)}</div>
</body></html>"""
    import os
    os.makedirs(os.path.dirname(a.cikti), exist_ok=True)
    gecici = a.cikti + ".tmp"
    with open(gecici, "w", encoding="utf-8") as f:
        f.write(html)
    os.replace(gecici, a.cikti)                 # tarayıcı yarım dosya görmesin
    print(f"{simdi:%H:%M:%S} pano yenilendi · {akis_not} · {servis_not}", flush=True)


while True:
    uret()
    if a.tek:
        break
    time.sleep(a.aralik)
