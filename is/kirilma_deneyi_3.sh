#!/usr/bin/env bash
# Z11 Deney 3 — Kafka kesintisi, asıl akış işiyle (is/akis_is.py --cikti s3: geçerlilik süzgeci,
# 30 dk watermark, dropDuplicates, checkpoint'li Parquet çıktısı). Deney 1'in (test akışı) aynısı.
# Deponun kökünde:  bash is/kirilma_deneyi_3.sh      (~5 dk)
# Çıktılar: kanit/kirilma-deneyi-3-zaman-cizelgesi.log · -uretici.log · -akis.log · -s3-yazim.log · -mutabakat.log
set -u
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."

GRUP=B221210088
DAMGA=$(date -u +%Y%m%d-%H%M%S)
KONU="z11-akis-is-kesinti-$DAMGA"
KOK="islenmis/z11_akis_is_kesinti/$DAMGA"
HIZ=${HIZ:-50}; SURE=${SURE:-120}; KESINTI_SN=${KESINTI_SN:-18}; KESINTIDEN_ONCE_SN=${KESINTIDEN_ONCE_SN:-40}
L=kanit/kirilma-deneyi-3
ZC="$L-zaman-cizelgesi.log"

case "$(date -u +%3N)" in *N*) ZBICIM='+%H:%M:%S' ;; *) ZBICIM='+%H:%M:%S.%3N' ;; esac
damgala() { while IFS= read -r satir; do printf '%s %s\n' "$(date -u "$ZBICIM")" "$satir"; done; }
olay() { printf '%s [DENEY] %s\n' "$(date -u "$ZBICIM")" "$*" | tee -a "$ZC"; }

: > "$ZC"
olay "Deney 3 başladı (UTC). grup=$GRUP konu=$KONU hız=$HIZ olay/s süre=$SURE sn kesinti=$KESINTI_SN sn çıktı=s3://$KOK/cikti"
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic "$KONU" --partitions 4 2>&1 | grep -v JAVA_TOOL_OPTIONS | damgala | tee -a "$ZC"

olay "Akış işi başlatılıyor: is/akis_is.py --cikti s3 (Kafka istemci günlüğü WARN: is/log4j2-kafka-warn.properties)"
docker compose exec -T spark /opt/spark/bin/spark-submit \
  --driver-java-options "-Dlog4j.configurationFile=file:/kit/is/log4j2-kafka-warn.properties" \
  is/akis_is.py --cikti s3 --konu "$KONU" --yol "s3a://$KOK/cikti" --checkpoint "s3a://$KOK/checkpoint" \
  --sure $((SURE + 120)) 2>&1 \
  | grep --line-buffered -v -E "^\s*$|Ivy Default Cache|resolving dependencies|found .* in central|:: |confs: |---|artifacts copied|downloading|retrieving|JAVA_TOOL_OPTIONS" \
  | damgala > "$L-akis.log" &
AKIS_PID=$!
for _ in $(seq 1 180); do grep -q AKIS_BASLADI "$L-akis.log" 2>/dev/null && break; sleep 1; done
olay "Akış işi hazır (AKIS_BASLADI görüldü)"; sleep 10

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

wait "$URETICI_PID"; olay "Üretici bitti: $(grep -o 'toplam [0-9.]* olay' "$L-uretici.log")"
wait "$AKIS_PID"; olay "Akış işi bitti (--sure doldu); 'falling behind' uyarısı $(grep -c 'falling behind' "$L-akis.log") kez"

olay "S3 yazım zamanları (Parquet dosyalarının LastModified değeri, UTC)"
docker compose exec -T araclar python - "$KOK/cikti/" <<'PY' 2>&1 | tee "$L-s3-yazim.log" | tail -3 | tee -a "$ZC"
import sys
sys.path.insert(0, "/kit/araclar")
from ortak import s3
kova, onek = sys.argv[1].split("/", 1)
nes = [o for s in s3().get_paginator("list_objects_v2").paginate(Bucket=kova, Prefix=onek) for o in s.get("Contents", [])
       if o["Key"].endswith(".parquet")]
nes.sort(key=lambda o: o["LastModified"])
onceki = None
for o in nes:
    t = o["LastModified"]
    bosluk = f"  (öncekinden {int((t - onceki).total_seconds())} sn sonra)" if onceki else ""
    print(f"{t:%H:%M:%S} {o['Size']:>7} bayt {o['Key'].rsplit('/', 1)[1]}{bosluk}")
    onceki = t
print(f"toplam {len(nes)} Parquet dosyası")
PY

GONDERILEN=$(grep -o 'toplam [0-9.]* olay' "$L-uretici.log" | tr -dc '0-9')
olay "Mutabakat: Kafka ↔ S3 (üreticinin bildirdiği gönderilen: $GONDERILEN)"
docker compose exec -T araclar python is/restart_mutabakat.py --konu "$KONU" --yol "$KOK/cikti" \
  --kaydet Z11 --on kesinti_akis_is --veri "$GONDERILEN gönderilen, $HIZ olay/s, $KESINTI_SN sn Kafka kesintisi" \
  2>&1 | damgala | tee "$L-mutabakat.log" | tee -a "$ZC"
olay "Deney bitti"
