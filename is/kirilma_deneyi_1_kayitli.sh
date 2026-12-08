#!/usr/bin/env bash
# Z11 Deney 1 (Kafka kesintisi) — üretici ve akış işinin çıktısını zaman damgasıyla kaydeden yeniden çalıştırma.
# Kit klasöründe çalıştırın:  bash is/kirilma_deneyi_1_kayitli.sh
# Çıktılar: kanit/kirilma-deneyi-1-zaman-cizelgesi.log · -uretici.log · -akis.log · -mutabakat.log
set -u
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."

GRUP=B221210088
DAMGA=$(date -u +%Y%m%d-%H%M%S)
KONU="z11-satis-kesinti-tekrar-$DAMGA"
CIKTI="s3a://islenmis/z11_kesinti_tekrar/$DAMGA/cikti"
CP="s3a://islenmis/z11_kesinti_tekrar/$DAMGA/checkpoint"
HIZ=30; SURE=90; KESINTI_SN=12; KESINTIDEN_ONCE_SN=30
L=kanit/kirilma-deneyi-1
ZC="$L-zaman-cizelgesi.log"

# macOS'un date komutu %N (milisaniye) desteklemez; o zaman saniye çözünürlüğüyle yaz
case "$(date -u +%3N)" in *N*) ZBICIM='+%H:%M:%S' ;; *) ZBICIM='+%H:%M:%S.%3N' ;; esac
damgala() { while IFS= read -r satir; do printf '%s %s\n' "$(date -u "$ZBICIM")" "$satir"; done; }
olay() { printf '%s [DENEY] %s\n' "$(date -u "$ZBICIM")" "$*" | tee -a "$ZC"; }

: > "$ZC"
olay "Yeniden çalıştırma başladı (UTC). grup=$GRUP konu=$KONU hız=$HIZ olay/s süre=$SURE sn kesinti=$KESINTI_SN sn"
olay "Not: Bu, 2026-12-04 tarihli Deney 1'in aynı düzenekle tekrarıdır; o çalıştırmanın süreç çıktıları kaydedilmemişti."

docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic "$KONU" --partitions 4 2>&1 | grep -v JAVA_TOOL_OPTIONS | damgala | tee -a "$ZC"

olay "Akış işi başlatılıyor: is/h11_hat_kirilma_akis.py (Kafka → Spark Structured Streaming → S3 Parquet, checkpoint S3'te); Kafka istemci günlüğü WARN (is/log4j2-kafka-warn.properties)"
docker compose exec -T spark /opt/spark/bin/spark-submit \
  --driver-java-options "-Dlog4j.configurationFile=file:/kit/is/log4j2-kafka-warn.properties" \
  is/h11_hat_kirilma_akis.py \
  --konu "$KONU" --run-saniye 240 --cikti "$CIKTI" --checkpoint "$CP" 2>&1 \
  | grep --line-buffered -v -E "^\s*$|Ivy Default Cache|resolving dependencies|found .* in central|:: |confs: |---|artifacts copied|downloading|retrieving" \
  | damgala > "$L-akis.log" &
AKIS_PID=$!

for _ in $(seq 1 120); do grep -q STREAM_BASLADI "$L-akis.log" 2>/dev/null && break; sleep 1; done
olay "Akış işi hazır (STREAM_BASLADI görüldü)"; sleep 10

olay "Üretici başlatılıyor: uretici.py --grup $GRUP --sablon satis --hiz $HIZ --sure $SURE --konu $KONU"
docker compose exec -T araclar python -u araclar/uretici.py --grup "$GRUP" --sablon satis \
  --hiz "$HIZ" --sure "$SURE" --konu "$KONU" 2>&1 | damgala > "$L-uretici.log" &
URETICI_PID=$!

sleep "$KESINTIDEN_ONCE_SN"
olay "KESİNTİ: docker compose stop kafka"
docker compose stop kafka 2>&1 | damgala | tee -a "$ZC"
olay "Kafka durdu; $KESINTI_SN sn bekleniyor"
sleep "$KESINTI_SN"
olay "GERİ DÖNÜŞ: docker compose start kafka"
docker compose start kafka 2>&1 | damgala | tee -a "$ZC"
for _ in $(seq 1 90); do
  [ "$(docker inspect -f '{{.State.Health.Status}}' bsm461-kafka 2>/dev/null)" = healthy ] && break; sleep 1
done
olay "Kafka sağlık durumu: $(docker inspect -f '{{.State.Health.Status}}' bsm461-kafka)"

wait "$URETICI_PID"; olay "Üretici bitti"
wait "$AKIS_PID"; olay "Akış işi bitti (run-saniye doldu)"

olay "Mutabakat: Kafka ofsetleri ↔ S3 Parquet ↔ üreticinin 'gönderilen' sayısı"
GONDERILEN=$(grep -o 'toplam [0-9.]* olay' "$L-uretici.log" | tr -dc '0-9')
docker compose exec -T araclar python - "$KONU" "${CIKTI#s3a://}" "${GONDERILEN:-0}" <<'PY' 2>&1 | damgala | tee "$L-mutabakat.log" | tee -a "$ZC"
import sys, time, duckdb
sys.path.insert(0, "/kit")
from confluent_kafka import Consumer, TopicPartition
from araclar.ortak import S3_ADRES, S3_ANAHTAR, S3_GIZLI
konu, yol, gonderilen = sys.argv[1], sys.argv[2], int(sys.argv[3])
c = Consumer({"bootstrap.servers": "kafka:29092", "group.id": f"mutabakat-{int(time.time())}"})
parts = sorted(c.list_topics(konu, timeout=15).topics[konu].partitions)
uclar = [c.get_watermark_offsets(TopicPartition(konu, p), timeout=15) for p in parts]
c.close()
kafka = sum(h - l for l, h in uclar)
db = duckdb.connect()
db.execute("INSTALL httpfs; LOAD httpfs")
db.execute(f"SET s3_endpoint='{S3_ADRES.removeprefix('http://')}'; SET s3_url_style='path'; SET s3_use_ssl=false")
db.execute(f"SET s3_access_key_id='{S3_ANAHTAR}'; SET s3_secret_access_key='{S3_GIZLI}'")
s3, tekil = db.execute(f"SELECT count(*), count(DISTINCT (partition, \"offset\")) FROM read_parquet('s3://{yol}/*.parquet')").fetchone()
print(f"konu {konu}: bölüm ofset aralıkları {uclar}")
print(f"üreticinin bildirdiği gönderilen olay (tekrarlar hariç): {gonderilen}")
print(f"Kafka'daki mesaj (ofset aralıklarının toplamı, tekrarlar dahil): {kafka}")
print(f"S3 Parquet satır: {s3} · tekil (bölüm, ofset): {tekil}")
print(f"Kafka − S3 farkı: {kafka - s3} · S3'te aynı ofsetin tekrarı: {s3 - tekil}")
print(f"gönderilen − Kafka farkı: {gonderilen - kafka} (negatifse fark üreticinin bilerek gönderdiği tekrarlardır)")
PY
olay "Deney bitti"
