#!/usr/bin/env bash
# Z8 watermark ve geç veri deneyi (Adım 11.4): iki geç veri oranı, AYNI --hiz ve AYNI --sure ile,
# her biri 2, 10 ve 30 dk watermark'la. İki üretici aynı anda iki ayrı konuya yazar:
#   wm-senaryo-…  senaryo kartındaki oran (%1, en fazla 30 dk geç)
#   wm-gec30-…    --gec-orani 0.3
# Sonra her konu is/watermark_deneyi.py ile üç watermark süresinde yeniden oynatılır.
# Deponun kökünde:  bash is/watermark_deneyi.sh        (~20 dk; HIZ=50 SURE=300 varsayılan)
# Çıktılar: kanit/watermark-deneyi.log, kanit/watermark-deneyi-*-uretici.log, sonuçlar kanit/olcumler.csv (Z8)
set -u
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."

GRUP=B221210088
HIZ=${HIZ:-50}; SURE=${SURE:-300}
DAMGA=$(date -u +%Y%m%d-%H%M%S)
L=kanit/watermark-deneyi
not() { printf '%s %s\n' "$(date -u +%H:%M:%S)" "$*" | tee -a "$L.log"; }

declare -a KONULAR=("wm-senaryo-$DAMGA" "wm-gec30-$DAMGA")
declare -a ETIKET=("senaryo %1" "%30")
declare -a EKARG=("" "--gec-orani 0.3")

not "Watermark deneyi: hız $HIZ olay/s, süre $SURE sn, iki oran aynı anda üretiliyor"
for i in 0 1; do
  docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --create --topic "${KONULAR[$i]}" --partitions 4 2>&1 | grep -v JAVA_TOOL_OPTIONS | tee -a "$L.log"
done
for i in 0 1; do
  docker compose exec -T araclar python -u araclar/uretici.py --grup "$GRUP" --sablon satis --hiz "$HIZ" \
    --sure "$SURE" --konu "${KONULAR[$i]}" ${EKARG[$i]} > "$L-${KONULAR[$i]}-uretici.log" 2>&1 &
done
wait
for i in 0 1; do
  G=$(grep -o 'toplam [0-9.]* olay' "$L-${KONULAR[$i]}-uretici.log" | tr -dc '0-9')
  not "${ETIKET[$i]}: $(grep -o 'geç oranı [0-9.]*' "$L-${KONULAR[$i]}-uretici.log" | head -1) · gönderilen $G"
  ilk="--ilk"
  for d in 2 10 30; do
    docker compose exec -T spark spark-submit is/watermark_deneyi.py --konu "${KONULAR[$i]}" --dakika "$d" \
      --gonderilen "$G" --etiket "${ETIKET[$i]}" --veri "$HIZ olay/s, $SURE sn" $ilk 2>&1 \
      | grep -E "^\[|📏|Error|Exception" | tee -a "$L.log"
    ilk=""
  done
done
not "Deney bitti"
