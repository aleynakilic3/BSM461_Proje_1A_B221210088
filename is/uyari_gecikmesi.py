# -*- coding: utf-8 -*-
"""Z8 — Uyarı gecikmesi: bir olayın Kafka'ya yazılmasından akış çıktısında görünmesine kadar geçen süre.

akis_is.py --gecikme-olc DOSYA ile çalıştırılınca her yığının ilerleme raporu (hangi Kafka ofsetlerini
işlediği, ne zaman başladığı, ne kadar sürdüğü) DOSYA'ya yazılır. Bu betik konudaki bütün mesajları
(bölüm, ofset, Kafka zaman damgası) okur ve her mesajı onu işleyen yığınla eşleştirir:

    gecikme = yığının bitiş anı (başlangıç + triggerExecution) − mesajın Kafka zaman damgası

Yığın bitince sonuç konsola (A1 mağaza cirosu, A2 kritik stok) basılmış olur; yani bu, uyarının
çıktıda görünme süresidir. Mesaj başına ölçülür; p50 / p95 / maks iki sorgu için ayrı hesaplanır.
Ayrıca yığın süresi, 15 sn'lik tetiği aşan yığın sayısı ve her yığın bitiminde henüz işlenmemiş mesaj
sayısı (tüketici gecikmesi) çıkarılır.

İki kip:
  tek çalıştırma:  --konu K --ilerleme kanit/gecikme/K.jsonl --hiz 40 --tekrar 1
                   → sonucu kanit/gecikme/ozet.jsonl'a ekler (olcumler.csv'ye yazmaz)
  özet:            --ozet
                   → ozet.jsonl'daki tekrarları hız ve sorgu başına toplayıp kanit/olcumler.csv'ye yazar

Çalıştırma: is/gecikme_deneyi.sh (README Bölüm 5).
"""
import argparse
import json
import os
import statistics
import sys
import time
from datetime import datetime

sys.path.insert(0, "/kit/is")
from olcum import kaydet

KLASOR = "/kit/kanit/gecikme"
OZET = os.path.join(KLASOR, "ozet.jsonl")
SINIR_SN = 600          # senaryo kartı: uyarı en geç 600 sn
TETIK_MS = 15000        # akis_is.py konsol tetiği
SORGULAR = {"magaza_ciro": "A1 mağaza cirosu (update)", "kritik_stok": "A2 kritik stok (complete)"}


def yuzdelik(siralı, q):
    """En yakın sıra yöntemi (nearest-rank)."""
    k = max(0, min(len(siralı) - 1, int(round(q / 100 * len(siralı) + 0.5)) - 1))
    return siralı[k]


def kafka_mesajlari(konu):
    from confluent_kafka import Consumer, TopicPartition
    c = Consumer({"bootstrap.servers": "kafka:29092", "group.id": f"gecikme-{int(time.time())}",
                  "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    parts = sorted(c.list_topics(konu, timeout=15).topics[konu].partitions)
    uclar = {p: c.get_watermark_offsets(TopicPartition(konu, p), timeout=15) for p in parts}
    c.assign([TopicPartition(konu, p, uclar[p][0]) for p in parts])
    kalan = {p: hi - lo for p, (lo, hi) in uclar.items()}
    mesajlar, bos = [], 0
    while sum(kalan.values()) > 0 and bos < 20:
        m = c.poll(1.0)
        if m is None:
            bos += 1
            continue
        if m.error():
            continue
        kalan[m.partition()] -= 1
        mesajlar.append((m.partition(), m.offset(), m.timestamp()[1]))
    c.close()
    return mesajlar


def ms(iso):
    return int(datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp() * 1000)


def tek_calistirma(a):
    mesajlar = kafka_mesajlari(a.konu)
    ilerleme = [json.loads(s) for s in open(a.ilerleme, encoding="utf-8") if s.strip()]
    sonuc = {"konu": a.konu, "hiz": a.hiz, "tekrar": a.tekrar, "kafka_mesaj": len(mesajlar), "sorgular": {}}
    for ad in SORGULAR:
        yiginlar = []
        for p in ilerleme:
            if p["ad"] != ad or not p["kaynaklar"]:
                continue
            k = p["kaynaklar"][0]
            bas = json.loads(k["bas"])[a.konu] if k["bas"] not in (None, "None", "") else {}   # ilk yığın: "None"
            son = json.loads(k["son"])[a.konu]
            bitis = ms(p["baslangic"]) + p["sure_ms"]["triggerExecution"]
            yiginlar.append({"yigin": p["yigin"], "bas": {int(x): v for x, v in bas.items()},
                             "son": {int(x): v for x, v in son.items()}, "bitis": bitis,
                             "sure": p["sure_ms"]["triggerExecution"], "girdi": p["girdi"],
                             "metrik": k.get("metrik") or {}})
        gecikmeler, eslesmeyen = [], 0
        for (bolum, ofset, ts) in mesajlar:
            y = next((y for y in yiginlar if y["bas"].get(bolum, 0) <= ofset < y["son"].get(bolum, 0)), None)
            if y is None:
                eslesmeyen += 1
                continue
            gecikmeler.append((y["bitis"] - ts) / 1000)
        gecikmeler.sort()
        dolu = [y for y in yiginlar if y["girdi"] > 0]
        bekleyen = []                       # yığın bittiğinde Kafka'da olup henüz işlenmemiş mesaj
        for y in dolu:
            bekleyen.append(sum(1 for (b, o, ts) in mesajlar if ts <= y["bitis"] and o >= y["son"].get(b, 0)))
        sonuc["sorgular"][ad] = {
            "mesaj": len(gecikmeler), "eslesmeyen": eslesmeyen,
            "p50": round(yuzdelik(gecikmeler, 50), 2) if gecikmeler else None,
            "p95": round(yuzdelik(gecikmeler, 95), 2) if gecikmeler else None,
            "maks": round(gecikmeler[-1], 2) if gecikmeler else None,
            "yigin_sayisi": len(dolu),
            "yigin_sure_ort_ms": round(statistics.mean(y["sure"] for y in dolu)) if dolu else None,
            "yigin_sure_maks_ms": max((y["sure"] for y in dolu), default=None),
            "tetigi_asan_yigin": sum(1 for y in dolu if y["sure"] > TETIK_MS),
            "bekleyen_maks": max(bekleyen, default=0),
            "spark_maxOffsetsBehindLatest": max((int(float(y["metrik"].get("maxOffsetsBehindLatest", 0)))
                                                 for y in dolu), default=0),
        }
        s = sonuc["sorgular"][ad]
        print(f"{a.konu} · {ad}: {s['mesaj']} mesaj (eşleşmeyen {eslesmeyen}) · gecikme p50 {s['p50']} sn, "
              f"p95 {s['p95']} sn, maks {s['maks']} sn · {s['yigin_sayisi']} yığın, süre ort "
              f"{s['yigin_sure_ort_ms']} ms / maks {s['yigin_sure_maks_ms']} ms, tetiği aşan {s['tetigi_asan_yigin']} · "
              f"bekleyen maks {s['bekleyen_maks']} mesaj", flush=True)
    os.makedirs(KLASOR, exist_ok=True)
    with open(OZET, "a", encoding="utf-8") as f:
        f.write(json.dumps(sonuc, ensure_ascii=False) + "\n")


def ozet():
    kayitlar = [json.loads(s) for s in open(OZET, encoding="utf-8") if s.strip()]
    for hiz in sorted({k["hiz"] for k in kayitlar}):
        grup = sorted([k for k in kayitlar if k["hiz"] == hiz], key=lambda k: k["tekrar"])
        n = len(grup)
        mesaj = "/".join(str(k["kafka_mesaj"]) for k in grup)
        for ad, etiket in SORGULAR.items():
            s = [k["sorgular"][ad] for k in grup]
            veri = f"{hiz} olay/s; {n} tekrar × ~{grup[0]['kafka_mesaj']} Kafka mesajı; {etiket}"
            tekil = lambda alan: " / ".join(f"{x[alan]}" for x in s)
            p50 = round(statistics.mean(x["p50"] for x in s), 2)
            p95 = round(statistics.mean(x["p95"] for x in s), 2)
            mx = max(x["maks"] for x in s)
            kaydet("Z8", "uyari_gecikmesi_p50", p50, "sn", n, veri,
                   f"tekrarların ortalaması; tekil: {tekil('p50')} sn; mesaj başına Kafka zaman damgası → yığın bitişi; "
                   f"600 sn sınırının %{100 * p50 / SINIR_SN:.1f}'i; ısınma çalıştırması hariç; konular: {mesaj} mesaj")
            kaydet("Z8", "uyari_gecikmesi_p95", p95, "sn", n, veri,
                   f"tekrarların ortalaması; tekil: {tekil('p95')} sn; 600 sn sınırının %{100 * p95 / SINIR_SN:.1f}'i")
            kaydet("Z8", "uyari_gecikmesi_maks", mx, "sn", n, veri,
                   f"tekrarların en büyüğü; tekil: {tekil('maks')} sn; 600 sn sınırının %{100 * mx / SINIR_SN:.1f}'i; "
                   f"{'sınır içinde' if mx <= SINIR_SN else 'SINIR AŞILDI'}")
            kaydet("Z8", "yigin_suresi_ort", round(statistics.mean(x["yigin_sure_ort_ms"] for x in s) / 1000, 2), "sn",
                   n, veri, f"triggerExecution; tekil ortalamalar: "
                            f"{' / '.join(str(round(x['yigin_sure_ort_ms'] / 1000, 2)) for x in s)} sn; tetik 15 sn")
            kaydet("Z8", "yigin_suresi_maks", round(max(x["yigin_sure_maks_ms"] for x in s) / 1000, 2), "sn", n, veri,
                   f"tekil: {' / '.join(str(round(x['yigin_sure_maks_ms'] / 1000, 2)) for x in s)} sn; "
                   f"15 sn tetiği aşan yığın: {sum(x['tetigi_asan_yigin'] for x in s)}")
            kaydet("Z8", "tuketici_gecikmesi_maks", max(x["bekleyen_maks"] for x in s), "mesaj", n, veri,
                   f"yığın bittiği anda Kafka'da olup işlenmemiş mesaj; tekil: {tekil('bekleyen_maks')}; "
                   f"Spark maxOffsetsBehindLatest tekil: {tekil('spark_maxOffsetsBehindLatest')}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--konu")
    ap.add_argument("--ilerleme")
    ap.add_argument("--hiz", type=int)
    ap.add_argument("--tekrar", type=int, default=1)
    ap.add_argument("--ozet", action="store_true")
    a = ap.parse_args()
    ozet() if a.ozet else tek_calistirma(a)
