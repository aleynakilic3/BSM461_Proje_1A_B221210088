# -*- coding: utf-8 -*-
"""Z6 servis deposu gecikme ölçümü (salt okuma).

servis_yukle_ve_olc.py ile doldurulmuş MongoDB koleksiyonlarına, senaryo kartındaki
erişim desenlerini taklit eden nokta sorguları gönderir ve p50/p95/p99 ölçer.
Veriyi değiştirmez. Sonucu ekrana basar ve kanit/olcumler.csv'ye ekler.

Çalıştırma:
  docker compose exec araclar python is/servis_olc.py > kanit/servis-olcum.txt
"""
import csv
import random
import sys
import time
from datetime import datetime, timezone

from pymongo import MongoClient

sys.path.insert(0, "/kit")
from araclar.ortak import MONGO_ADRES

N = 1000
TEKRAR = 3
db = MongoClient(MONGO_ADRES)["bsm461_satis"]


def yuzdelik(v, q):
    v = sorted(v)
    return v[min(len(v) - 1, int(len(v) * q))]


def olc(koleksiyon, alan, kimlikler):
    sureler = []
    for k in kimlikler:
        t0 = time.perf_counter()
        doc = koleksiyon.find_one({alan: k}, {"_id": 0})
        sureler.append((time.perf_counter() - t0) * 1000)
        assert doc is not None, (alan, k)
    return sureler


desenler = [
    ("urun_ozet nokta sorgusu (urun_id)", db.urun_ozet, "urun_id", 500),
    ("magaza_ozet nokta sorgusu (magaza_id)", db.magaza_ozet, "magaza_id", 20),
]
print(f"MongoDB {MONGO_ADRES} · bsm461_satis · {N} sorgu x {TEKRAR} tekrar, ısınma sonrası")
print(f"urun_ozet belge: {db.urun_ozet.count_documents({})} · magaza_ozet belge: {db.magaza_ozet.count_documents({})}")
print(f"urun_ozet indeksleri: {list(db.urun_ozet.index_information())}")
satirlar = []
for ad, kol, alan, ust in desenler:
    random.seed(42)
    kimlikler = [random.randint(1, ust) for _ in range(N)]
    olc(kol, alan, kimlikler[:50])  # ısınma
    for t in range(1, TEKRAR + 1):
        s = olc(kol, alan, kimlikler)
        p50, p95, p99 = yuzdelik(s, .50), yuzdelik(s, .95), yuzdelik(s, .99)
        print(f"{ad} · tekrar {t}: p50={p50:.3f} ms  p95={p95:.3f} ms  p99={p99:.3f} ms  maks={max(s):.3f} ms")
        satirlar.append((ad, t, p50, p95, p99))

an = datetime.now(timezone.utc).isoformat(timespec="seconds")
with open("/kit/kanit/olcumler.csv", "a", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    for ad, t, p50, p95, p99 in satirlar:
        kisa = "urun" if "urun" in ad else "magaza"
        for q, v in (("p50", p50), ("p95", p95), ("p99", p99)):
            w.writerow([an, "Z6", f"mongo_{kisa}_nokta_{q}_tekrar{t}", round(v, 3), "ms", 1,
                        f"{N} sorgu", "servis_olc.py; araclar kapsayıcısından, ısınma sonrası"])
