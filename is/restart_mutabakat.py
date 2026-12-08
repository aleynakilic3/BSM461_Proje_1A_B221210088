# -*- coding: utf-8 -*-
"""Z8 / Z11 akış mutabakatı (salt okuma): Kafka konusu ↔ akis_is.py'nin S3 çıktısı.

Kafka konusundaki bütün mesajları okur, akis_is.py'nin geçerlilik süzgecinden geçenleri ayırır ve
akış işinin S3'e yazdığı tekilleştirilmiş olaylarla sipariş sipariş karşılaştırır:

  kayıp  = Kafka'da geçerli olup S3'te hiç olmayan sipariş
  fazla  = S3'te iki ya da daha çok kez yazılmış sipariş (fazladan satır sayısı)
           + S3'te olup Kafka'da olmayan sipariş
Üreticinin bilerek gönderdiği tekrarlar Kafka'da iki mesajdır; tekilleştirme doğruysa S3'te bir kez görünür.
Kayıp bir olay watermark'tan dolayı atılmışsa (olay zamanı, o ana kadar görülen en yeni olay zamanının
watermark süresinden daha gerisindeyse) ayrıca sayılır. Hiçbir şey yazmaz/silmez; --kaydet verilirse
sonuçları kanit/olcumler.csv'ye ekler.

Çalıştırma:
  docker compose exec araclar python is/restart_mutabakat.py > kanit/restart-mutabakat.txt
  docker compose exec araclar python is/restart_mutabakat.py --konu K --yol islenmis/deney/cikti \\
      --kaydet Z11 --on kesinti_akis_is --veri "..."
"""
import argparse
import json
import sys
import time
from collections import Counter
from datetime import datetime, timedelta

import duckdb
from confluent_kafka import Consumer, TopicPartition

sys.path.insert(0, "/kit")
sys.path.insert(0, "/kit/is")
from araclar.ortak import S3_ADRES, S3_ANAHTAR, S3_GIZLI

ap = argparse.ArgumentParser()
ap.add_argument("--konu", default="satislar")
ap.add_argument("--yol", default="islenmis/akis/satis_olaylar", help="S3 çıktı klasörü, s3:// olmadan")
ap.add_argument("--watermark-dk", type=int, default=30)
ap.add_argument("--kaydet", default=None, metavar="BILESEN", help="sonuçları olcumler.csv'ye bu bileşenle yaz")
ap.add_argument("--on", default="mutabakat", help="olcumler.csv'deki ölçüm adlarının öneki")
ap.add_argument("--veri", default="", help="olcumler.csv 'veri' sütunu")
a = ap.parse_args()
KONU = a.konu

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
    mesajlar.append((m.value().decode("utf-8"), m.timestamp()[1]))
c.close()


def zaman(o):
    try:
        return datetime.fromisoformat(str(o.get("olay_zamani")).replace("Z", "+00:00"))
    except Exception:
        return None


def gecerli(o):
    return (zaman(o) is not None and o.get("siparis_id") and o.get("magaza_id") is not None
            and o.get("urun_id") is not None
            and isinstance(o.get("adet"), (int, float)) and o["adet"] > 0
            and isinstance(o.get("birim_fiyat"), (int, float)) and o["birim_fiyat"] > 0)


olaylar = [(json.loads(s), ts) for s, ts in mesajlar]
gecerli_olaylar = [(o, ts) for o, ts in olaylar if gecerli(o)]
kafka_siparis = {o["siparis_id"] for o, _ in gecerli_olaylar}
kafka_tekrar = len(gecerli_olaylar) - len(kafka_siparis)

db = duckdb.connect()
db.execute("INSTALL httpfs; LOAD httpfs")
db.execute(f"SET s3_endpoint='{S3_ADRES.removeprefix('http://')}'")
db.execute("SET s3_url_style='path'; SET s3_use_ssl=false")
db.execute(f"SET s3_access_key_id='{S3_ANAHTAR}'; SET s3_secret_access_key='{S3_GIZLI}'")
yol = a.yol.removeprefix("s3a://").removeprefix("s3://").strip("/")
s3 = db.execute(f"SELECT siparis_id, olay_zamani FROM read_parquet('s3://{yol}/*.parquet')").fetchall()
s3_sayac = Counter(r[0] for r in s3)
s3_siparis = set(s3_sayac)
s3_cift = {(r[0], r[1]) for r in s3}
kayip = kafka_siparis - s3_siparis
fazla_satir = sum(n - 1 for n in s3_sayac.values() if n > 1)
yabanci = s3_siparis - kafka_siparis

# Kayıpların watermark yüzünden mi olduğunu ayır: Kafka sırasıyla (zaman damgası) giderken o ana kadar
# görülen en yeni olay zamanı − watermark'tan eski olaylar watermark'ın atabileceği olaylardır.
en_yeni, wm_ile_atilabilir = None, set()
for o, ts in sorted(gecerli_olaylar, key=lambda x: x[1]):
    t = zaman(o)
    if en_yeni is not None and t < en_yeni - timedelta(minutes=a.watermark_dk):
        wm_ile_atilabilir.add(o["siparis_id"])
    en_yeni = t if en_yeni is None or t > en_yeni else en_yeni
kayip_wm = len(kayip & wm_ile_atilabilir)

print(f"Kafka konusu: {KONU}")
for p in parts:
    print(f"  bölüm {p}: ofset {uclar[p][0]}..{uclar[p][1]} ({uclar[p][1] - uclar[p][0]} mesaj)")
print(f"Kafka toplam mesaj                     : {len(mesajlar)}")
print(f"Geçerlilik süzgecinden geçen mesaj      : {len(gecerli_olaylar)}")
print(f"Kafka tekil geçerli siparis_id          : {len(kafka_siparis)}")
print(f"Kafka'daki tekrar (geçerli, aynı sipariş): {kafka_tekrar}")
print(f"S3 akış çıktısı ({yol}) satır : {len(s3)}")
print(f"S3 tekil (olay_zamani, siparis_id)      : {len(s3_cift)}")
print(f"S3'te olup Kafka'da olmayan siparis_id  : {len(yabanci)}")
print(f"Kafka'da olup S3'te olmayan siparis_id  : {len(kayip)} (bunların watermark'ın atabileceği: {kayip_wm})")
print(f"S3'te birden çok kez yazılan sipariş    : {sum(1 for n in s3_sayac.values() if n > 1)} "
      f"(fazladan satır {fazla_satir})")
print(f"SONUÇ: kayıp {len(kayip)} · fazla {fazla_satir + len(yabanci)}")

if a.kaydet:
    from olcum import kaydet
    acik = f"{KONU} → s3://{yol}; restart_mutabakat.py"
    kaydet(a.kaydet, f"{a.on}_kafka_mesaj", len(mesajlar), "kayıt", 1, a.veri, acik + "; tekrarlar dahil")
    kaydet(a.kaydet, f"{a.on}_kafka_tekil_gecerli", len(kafka_siparis), "kayıt", 1, a.veri,
           f"{acik}; geçerli mesaj {len(gecerli_olaylar)}, Kafka'daki tekrar {kafka_tekrar}")
    kaydet(a.kaydet, f"{a.on}_s3_satir", len(s3), "kayıt", 1, a.veri, acik)
    kaydet(a.kaydet, f"{a.on}_kayip", len(kayip), "kayıt", 1, a.veri,
           f"Kafka'da geçerli olup S3'te olmayan sipariş; watermark'ın atabileceği {kayip_wm}")
    kaydet(a.kaydet, f"{a.on}_fazla", fazla_satir + len(yabanci), "kayıt", 1, a.veri,
           f"S3'te fazladan satır {fazla_satir} + Kafka'da olmayan {len(yabanci)}")
