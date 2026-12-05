# -*- coding: utf-8 -*-
"""Z8 yeniden başlatma deneyi mutabakatı (salt okuma).

Kafka 'satislar' konusundaki bütün mesajları okur, akis_is.py'nin geçerlilik
süzgecinden geçenleri (olay_zamani, siparis_id) çiftine göre tekilleştirir ve
akış işinin S3'e yazdığı s3://islenmis/akis/satis_olaylar/ çıktısıyla karşılaştırır.
Hiçbir şey yazmaz/silmez; sonucu ekrana basar.

Çalıştırma:
  docker compose exec araclar python is/restart_mutabakat.py > kanit/restart-mutabakat.txt
"""
import json
import sys
import time
from datetime import datetime

import duckdb
from confluent_kafka import Consumer, TopicPartition

sys.path.insert(0, "/kit")
from araclar.ortak import S3_ADRES, S3_ANAHTAR, S3_GIZLI

KONU = "satislar"

c = Consumer({"bootstrap.servers": "kafka:29092",
              "group.id": f"restart-mutabakat-{int(time.time())}",
              "enable.auto.commit": False, "auto.offset.reset": "earliest"})
parts = sorted(c.list_topics(KONU, timeout=15).topics[KONU].partitions)
uclar = {p: c.get_watermark_offsets(TopicPartition(KONU, p), timeout=15) for p in parts}
c.assign([TopicPartition(KONU, p, uclar[p][0]) for p in parts])
kalan = {p: hi - lo for p, (lo, hi) in uclar.items()}
mesajlar = []
bos = 0
while sum(kalan.values()) > 0 and bos < 20:
    m = c.poll(1.0)
    if m is None:
        bos += 1
        continue
    if m.error():
        continue
    kalan[m.partition()] -= 1
    mesajlar.append(m.value().decode("utf-8"))
c.close()


def gecerli(o):
    try:
        datetime.fromisoformat(str(o.get("olay_zamani")).replace("Z", "+00:00"))
    except Exception:
        return False
    return (o.get("siparis_id") and o.get("magaza_id") is not None and o.get("urun_id") is not None
            and isinstance(o.get("adet"), (int, float)) and o["adet"] > 0
            and isinstance(o.get("birim_fiyat"), (int, float)) and o["birim_fiyat"] > 0)


olaylar = [json.loads(s) for s in mesajlar]
gecerli_olaylar = [o for o in olaylar if gecerli(o)]
kafka_siparis = {o["siparis_id"] for o in gecerli_olaylar}

db = duckdb.connect()
db.execute("INSTALL httpfs; LOAD httpfs")
db.execute(f"SET s3_endpoint='{S3_ADRES.removeprefix('http://')}'")
db.execute("SET s3_url_style='path'; SET s3_use_ssl=false")
db.execute(f"SET s3_access_key_id='{S3_ANAHTAR}'; SET s3_secret_access_key='{S3_GIZLI}'")
s3 = db.execute("SELECT siparis_id, olay_zamani FROM read_parquet('s3://islenmis/akis/satis_olaylar/*.parquet')").fetchall()
s3_siparis = {r[0] for r in s3}
s3_cift = {(r[0], r[1]) for r in s3}

print(f"Kafka konusu: {KONU}")
for p in parts:
    print(f"  bölüm {p}: ofset {uclar[p][0]}..{uclar[p][1]} ({uclar[p][1] - uclar[p][0]} mesaj)")
print(f"Kafka toplam mesaj                     : {len(mesajlar)}")
print(f"Geçerlilik süzgecinden geçen mesaj      : {len(gecerli_olaylar)}")
print(f"Kafka tekil geçerli siparis_id          : {len(kafka_siparis)}")
print(f"S3 akış çıktısı satır                   : {len(s3)}")
print(f"S3 tekil (olay_zamani, siparis_id)      : {len(s3_cift)}")
print(f"S3'te olup Kafka'da olmayan siparis_id  : {len(s3_siparis - kafka_siparis)}")
print(f"Kafka'da olup S3'te olmayan siparis_id  : {len(kafka_siparis - s3_siparis)}")
