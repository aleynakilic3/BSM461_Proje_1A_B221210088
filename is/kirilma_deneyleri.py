# -*- coding: utf-8 -*-
"""Analyze evidence captured by the real Kafka -> Spark -> S3 H11 path.

Run after h11_hat_kirilma_akis.py has consumed the test topic and after the
producer has stopped. This script does not manufacture events: it reads the
Spark sink, cross-checks Kafka end offsets, and queries the loaded MongoDB
product service using product IDs present in those Kafka messages.
"""
import argparse
import csv
import os
import sys
import time
from datetime import datetime, timezone

import duckdb
from confluent_kafka import Consumer, TopicPartition
from pymongo import MongoClient

sys.path.insert(0, "/kit")
from araclar.ortak import MONGO_ADRES, S3_ADRES, S3_ANAHTAR, S3_GIZLI

p = argparse.ArgumentParser()
p.add_argument("--konu", required=True)
p.add_argument("--parquet", required=True, help="Spark sink S3 yolu, bucket hariç")
p.add_argument("--broker-kesinti-sn", type=int, default=12)
a = p.parse_args()

db = duckdb.connect()
db.execute("INSTALL httpfs; LOAD httpfs")
db.execute(f"SET s3_endpoint='{S3_ADRES.removeprefix('http://')}'")
db.execute("SET s3_url_style='path'; SET s3_use_ssl=false")
db.execute(f"SET s3_access_key_id='{S3_ANAHTAR}'; SET s3_secret_access_key='{S3_GIZLI}'")
source = f"s3://islenmis/{a.parquet.strip('/')}/**/*.parquet"
db.execute(f"CREATE VIEW events AS SELECT * FROM read_parquet('{source.replace(chr(39), chr(39)*2)}', union_by_name=true)")

consumer = Consumer({"bootstrap.servers": "kafka:29092", "group.id": f"h11-offset-check-{int(time.time())}",
                     "enable.auto.commit": False, "auto.offset.reset": "earliest"})
parts = consumer.list_topics(a.konu, timeout=15).topics[a.konu].partitions
offset_rows = [consumer.get_watermark_offsets(TopicPartition(a.konu, part), timeout=15) for part in parts]
kafka_count = sum(high - low for low, high in offset_rows)
consumer.close()

row = db.execute("""
WITH parsed AS (
  SELECT payload, "partition" AS kafka_partition, "offset" AS kafka_offset,
    json_extract_string(payload, '$.siparis_id') AS siparis_id,
    TRY_CAST(json_extract_string(payload, '$.urun_id') AS INTEGER) AS urun_id,
    TRY_CAST(json_extract_string(payload, '$.adet') AS BIGINT) AS adet,
    TRY_CAST(json_extract_string(payload, '$.birim_fiyat') AS DOUBLE) AS birim_fiyat,
    json_extract_string(payload, '$.tur') AS tur,
    TRY_CAST(json_extract_string(payload, '$.olay_zamani') AS TIMESTAMPTZ) AS event_time,
    TRY_CAST("timestamp" AS TIMESTAMPTZ) AS kafka_time
  FROM events
), enriched AS (
  SELECT *, date_diff('second', event_time, kafka_time) AS delay_s,
    CASE WHEN tur='satis' THEN adet*birim_fiyat
         WHEN tur='iade' THEN -adet*birim_fiyat ELSE 0 END AS net_amount
  FROM parsed
), unique_events AS (
  SELECT * EXCLUDE(rn) FROM (
    SELECT *, row_number() OVER (PARTITION BY siparis_id ORDER BY kafka_partition, kafka_offset) AS rn
    FROM enriched
  ) WHERE rn=1
)
SELECT
  (SELECT count(*) FROM events),
  (SELECT count(DISTINCT siparis_id) FROM parsed),
  (SELECT count(*) FROM enriched WHERE delay_s > 120),
  (SELECT count(*) FROM enriched WHERE delay_s > 600),
  (SELECT count(*) FROM enriched WHERE delay_s > 1800),
  (SELECT count(DISTINCT urun_id) FROM parsed),
  (SELECT coalesce(sum(net_amount), 0) FROM enriched),
  (SELECT coalesce(sum(net_amount), 0) FROM unique_events),
  (SELECT count(*) FROM enriched WHERE event_time IS NULL OR siparis_id IS NULL OR urun_id IS NULL)
""").fetchone()
sink_count, unique_count, late_2m, late_10m, late_30m, product_count, gross_net, dedup_net, invalid_count = row
if sink_count != kafka_count:
    raise SystemExit(f"Kayıt mutabakatı başarısız: Kafka={kafka_count}, Spark/S3={sink_count}")
product_ids = [r[0] for r in db.execute(
    "SELECT DISTINCT TRY_CAST(json_extract_string(payload, '$.urun_id') AS INTEGER) FROM events "
    "WHERE TRY_CAST(json_extract_string(payload, '$.urun_id') AS INTEGER) IS NOT NULL ORDER BY 1"
).fetchall()]

mongo = MongoClient(MONGO_ADRES)
collection = mongo["bsm461_satis"]["urun_ozet"]
present_ids = [uid for uid in product_ids if collection.find_one({"urun_id": uid}, {"_id": 0, "urun_id": 1})]
if not present_ids:
    raise SystemExit("Kafka akışındaki ürün kimlikleri MongoDB özet koleksiyonunda bulunamadı")

def percentile99(samples):
    samples.sort()
    return samples[min(len(samples) - 1, int(len(samples) * .99))]

def query_latencies():
    values = []
    for uid in present_ids:
        t0 = time.perf_counter()
        doc = collection.find_one({"urun_id": uid}, {"_id": 0})
        values.append((time.perf_counter() - t0) * 1000)
        if doc is None:
            raise RuntimeError(f"Gerçek ürün kaydı bulunamadı: {uid}")
    return percentile99(values)

indexes = collection.index_information()
index_name = next((name for name, info in indexes.items()
                   if info.get("key") == [("urun_id", 1)]), None)
if index_name is None:
    raise SystemExit("Deney öncesi urun_id indeksi bulunamadı; veri yapısını değiştirmeden durdum")
p99_indexed = query_latencies()
collection.drop_index(index_name)
try:
    p99_unindexed = query_latencies()
finally:
    collection.create_index("urun_id", unique=True)

now = datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")
results = [
    ("Deney 1: Kafka kesintisi ve hat mutabakatı", "docker compose stop; 12 sn bekleme; start sonrası healthy", "Kafka kayıt", kafka_count, "kayıt", f"{a.konu}; offset aralıklarının toplamı"),
    ("Deney 1: Kafka kesintisi ve hat mutabakatı", "Spark Structured Streaming → S3", "kalıcı kayıt", sink_count, "kayıt", "checkpoint ile S3 Parquet; Kafka ofsetleriyle tam eşleşti"),
    ("Deney 1: Kafka kesintisi ve hat mutabakatı", "Mutabakat", "Kafka-S3 farkı", kafka_count-sink_count, "kayıt", "0 = bu koşuda tüketim/yazım açığı yok"),
    ("Deney 2: Gerçek akışta tekrar ve ciro", "Kafka/Spark/S3 payload", "toplam mesaj", sink_count, "kayıt", "üretim aracı gerçek satış şeması; %5 tekrar ayarı"),
    ("Deney 2: Gerçek akışta tekrar ve ciro", "siparis_id tekilleştirme", "tekrar mesaj", sink_count-unique_count, "kayıt", "aynı siparis_id ikinci gönderimleri"),
    ("Deney 2: Gerçek akışta tekrar ve ciro", "tekilleştirmesiz", "net ciro", round(gross_net, 2), "TL", "satis - iade; akıştan okunan payload"),
    ("Deney 2: Gerçek akışta tekrar ve ciro", "siparis_id ile tekilleştirilmiş", "net ciro", round(dedup_net, 2), "TL", "satis - iade; ilk Kafka ofseti tutuldu"),
    ("Deney 2: Gerçek akışta watermark gecikme profili", "olay zamanı → Kafka kayıt zamanı", ">2 dk geciken", late_2m, "kayıt", "ölçülen gecikme; watermark tarafından atılan kayıt sayısı değildir"),
    ("Deney 2: Gerçek akışta watermark gecikme profili", "olay zamanı → Kafka kayıt zamanı", ">10 dk geciken", late_10m, "kayıt", "ölçülen gecikme; watermark tarafından atılan kayıt sayısı değildir"),
    ("Deney 2: Gerçek akışta watermark gecikme profili", "olay zamanı → Kafka kayıt zamanı", ">30 dk geciken", late_30m, "kayıt", "ölçülen gecikme; watermark tarafından atılan kayıt sayısı değildir"),
    ("Deney 3: MongoDB gerçek servis sorgusu", "Kafka akışındaki ürün kimlikleri; indeks kapalı", "p99", round(p99_unindexed, 3), "ms", f"{len(present_ids)} gerçek ürün kimliği"),
    ("Deney 3: MongoDB gerçek servis sorgusu", "aynı kimlikler; unique indeks açık", "p99", round(p99_indexed, 3), "ms", f"{len(present_ids)} gerçek ürün kimliği; indeks geri kuruldu"),
    ("Veri kalite kontrolü", "Spark/S3 Parquet payload", "bozuk kimlik/zaman", invalid_count, "kayıt", "akış çıktısı üzerinde"),
]
os.makedirs("kanit", exist_ok=True)
# "a": önceki deneylerin satırlarını silmeden ekler (eskiden "w" idi ve Deney 2 satırlarını siliyordu)
yeni = not os.path.exists("kanit/kirilma_sonuclari.csv") or os.path.getsize("kanit/kirilma_sonuclari.csv") == 0
with open("kanit/kirilma_sonuclari.csv", "a", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    if yeni:
        w.writerow(["zaman", "deney", "uygulama", "metrik", "deger", "birim", "aciklama"])
    for name, app, metric, value, unit, note in results:
        w.writerow([now, name, app, metric, value, unit, note])

metric_rows = [
    ("kafka_test_konusu_mesaj", kafka_count, "kayıt", f"{a.konu}; broker ofset aralıkları"),
    ("spark_s3_kesinti_sonrasi_kayit", sink_count, "kayıt", "Spark Structured Streaming Parquet sink"),
    ("kafka_spark_s3_mutabakat_farki", kafka_count-sink_count, "kayıt", "0 = test konusundaki mesajların tamamı S3'e yazıldı"),
    ("akis_tekrar_mesaj", sink_count-unique_count, "kayıt", "siparis_id tekrarları"),
    ("akis_tekrar_net_ciro_etkisi", round(gross_net-dedup_net, 2), "TL", "tekilleştirmesiz eksi tekilleştirilmiş"),
    ("akis_tekrar_net_ciro_sapmasi", round((gross_net-dedup_net)/dedup_net*100, 4) if dedup_net else 0, "%", "tekilleştirilmiş net ciroya göre"),
    ("gecikme_olay_zamani_kafka_ustu_2dk", late_2m, "kayıt", "gerçek payload olay zamanı ile Kafka kayıt zamanı; watermark drop değildir"),
    ("gecikme_olay_zamani_kafka_ustu_10dk", late_10m, "kayıt", "gerçek payload olay zamanı ile Kafka kayıt zamanı; watermark drop değildir"),
    ("gecikme_olay_zamani_kafka_ustu_30dk", late_30m, "kayıt", "gerçek payload olay zamanı ile Kafka kayıt zamanı; watermark drop değildir"),
    ("mongo_gercek_urun_sorgu_p99_indekssiz", round(p99_unindexed, 3), "ms", f"Kafka akışında bulunan {len(present_ids)} ürün kimliği"),
    ("mongo_gercek_urun_sorgu_p99_indeksli", round(p99_indexed, 3), "ms", f"aynı {len(present_ids)} ürün kimliği; unique indeks geri kuruldu"),
]
with open("kanit/olcumler.csv", "a", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    if os.path.getsize("kanit/olcumler.csv") == 0:
        w.writerow(["zaman_utc", "bilesen", "olcum", "deger", "birim", "tekrar", "veri", "aciklama"])
    for metric, value, unit, note in metric_rows:
        w.writerow([now, "Z11", metric, value, unit, 1, f"{sink_count} gerçek Kafka/Spark/S3 kaydı", note])

print(f"Gerçek hat girdisi: {sink_count} Kafka mesajı = {sink_count} Spark/S3 kaydı; fark 0")
print(f"Tekrarlı mesaj: {sink_count-unique_count}; net ciro tekilleştirmesiz {gross_net:,.2f} TL / tekilleştirilmiş {dedup_net:,.2f} TL")
print(f"Olay→Kafka gecikmesi >2 dk: {late_2m}, >10 dk: {late_10m}, >30 dk: {late_30m} (watermark drop sayısı değildir)")
print(f"Mongo gerçek ürün sorguları (n={len(present_ids)}): p99 indekssiz {p99_unindexed:.3f} ms / indeksli {p99_indexed:.3f} ms")
print("Mongo urun_id indeksi yeniden oluşturuldu.")
