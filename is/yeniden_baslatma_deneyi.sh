#!/usr/bin/env bash
# Z8 yeniden başlatma deneyi (Adım 11.5) — binlerce mesaj, üretici tekrarları açık, kesinti anındaki ofset kayıtlı.
#   1. Üretici (--hiz 50 --sure 180 --tekrar-orani 0.05) yeni bir konuya yazar (~9.000 olay, ~%5 tekrar)
#   2. akis_is.py --cikti s3 çalışır; 70. saniyede Ctrl+C ile aynı sinyal (SIGINT) gönderilerek durdurulur
#   3. Checkpoint'teki son commit edilen yığın ve ofsetler okunur (is/checkpoint_ofset.py)
#   4. 30 sn sonra (üretici yazmaya devam ederken) aynı komutla yeniden başlatılır
#   5. Kafka ↔ S3 mutabakatı: kayıp ve iki kez yazılan sipariş (is/restart_mutabakat.py)
# Deponun kökünde:  bash is/yeniden_baslatma_deneyi.sh      (~6 dk)
# Çıktılar: kanit/yeniden-baslatma-*.log, kanit/yeniden-baslatma-ofset.txt, kanit/restart-mutabakat.txt
set -u
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."

GRUP=B221210088
DAMGA=$(date -u +%Y%m%d-%H%M%S)
KONU="z8-yeniden-baslatma-$DAMGA"
KOK="islenmis/z8_yeniden_baslatma/$DAMGA"
HIZ=${HIZ:-50}; SURE=${SURE:-180}; TEKRAR_ORANI=${TEKRAR_ORANI:-0.05}; DURDUR_SN=${DURDUR_SN:-70}; BEKLE_SN=${BEKLE_SN:-30}
L=kanit/yeniden-baslatma
ZC="$L-zaman-cizelgesi.log"
AKIS_ARG="is/akis_is.py --cikti s3 --konu $KONU --yol s3a://$KOK/cikti --checkpoint s3a://$KOK/checkpoint"

olay() { printf '%s [DENEY] %s\n' "$(date -u +%H:%M:%S)" "$*" | tee -a "$ZC"; }
kafka_uclari() {
  docker compose exec -T araclar python - "$KONU" <<'PY' 2>&1
import sys, time
from confluent_kafka import Consumer, TopicPartition
k = sys.argv[1]
c = Consumer({"bootstrap.servers": "kafka:29092", "group.id": f"uc-{time.time()}"})
u = {p: c.get_watermark_offsets(TopicPartition(k, p), timeout=15)[1] for p in sorted(c.list_topics(k, timeout=15).topics[k].partitions)}
print(f"Kafka'daki son ofsetler {u} (toplam {sum(u.values())})")
PY
}

: > "$ZC"
olay "Yeniden başlatma deneyi. konu=$KONU hız=$HIZ olay/s süre=$SURE sn tekrar oranı=$TEKRAR_ORANI çıktı=s3://$KOK/cikti"
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic "$KONU" --partitions 4 2>&1 | grep -v JAVA_TOOL_OPTIONS | tee -a "$ZC"

olay "1. çalıştırma: spark-submit $AKIS_ARG"
docker compose exec -T spark spark-submit $AKIS_ARG > "$L-akis-1.log" 2>&1 &
AKIS1=$!
for _ in $(seq 1 180); do grep -q AKIS_BASLADI "$L-akis-1.log" 2>/dev/null && break; sleep 1; done
olay "Akış işi hazır; üretici başlıyor"
docker compose exec -T araclar python -u araclar/uretici.py --grup "$GRUP" --sablon satis --hiz "$HIZ" \
  --sure "$SURE" --tekrar-orani "$TEKRAR_ORANI" --konu "$KONU" > "$L-uretici.log" 2>&1 &
URETICI=$!

sleep "$DURDUR_SN"
olay "DURDURMA: akış işine SIGINT (Ctrl+C) gönderiliyor"
docker compose exec -T spark pkill -INT -f "akis_is.py --cikti s3 --konu $KONU"
wait "$AKIS1"
olay "1. çalıştırma durdu (çıkış kodu $?)"
kafka_uclari | tee -a "$ZC"
{
  echo "=== Durdurma sonrası checkpoint ($(date -u +%H:%M:%S) UTC) ==="
  docker compose exec -T araclar python is/checkpoint_ofset.py --checkpoint "$KOK/checkpoint" \
    --kaydet Z8 --on yeniden_baslatma_durdurma --veri "$KONU; ${DURDUR_SN}. sn'de SIGINT"
} 2>&1 | tee "$L-ofset.txt" | tee -a "$ZC"

olay "$BEKLE_SN sn bekleniyor (üretici yazmaya devam ediyor)"
sleep "$BEKLE_SN"
olay "2. çalıştırma (aynı komut, aynı checkpoint)"
docker compose exec -T spark spark-submit $AKIS_ARG --sure $((SURE - DURDUR_SN - BEKLE_SN + 75)) > "$L-akis-2.log" 2>&1 &
AKIS2=$!
wait "$URETICI"; olay "Üretici bitti: $(grep -o 'toplam [0-9.]* olay' "$L-uretici.log")"
wait "$AKIS2"; olay "2. çalıştırma bitti (--sure doldu)"
kafka_uclari | tee -a "$ZC"
{
  echo
  echo "=== 2. çalıştırma bittikten sonra checkpoint ($(date -u +%H:%M:%S) UTC) ==="
  docker compose exec -T araclar python is/checkpoint_ofset.py --checkpoint "$KOK/checkpoint"
} 2>&1 | tee -a "$L-ofset.txt" | tee -a "$ZC"

GONDERILEN=$(grep -o 'toplam [0-9.]* olay' "$L-uretici.log" | tr -dc '0-9')
olay "Mutabakat (üreticinin bildirdiği gönderilen: $GONDERILEN; tekrarlar hariç)"
docker compose exec -T araclar python is/restart_mutabakat.py --konu "$KONU" --yol "$KOK/cikti" \
  --kaydet Z8 --on yeniden_baslatma --veri "$GONDERILEN gönderilen, $HIZ olay/s, tekrar oranı $TEKRAR_ORANI, ${DURDUR_SN}. sn'de durdurma" \
  2>&1 | tee kanit/restart-mutabakat.txt | tee -a "$ZC"
olay "Deney bitti"
