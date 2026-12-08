#!/usr/bin/env bash
# Z8 uyarı gecikmesi (Madde 5) ve tepe yük deneyi (Z11, Madde 6).
# Her hız için: 1 ısınma (yalnızca ilk hızdan önce, kaydedilmez) + TEKRAR ölçüm. Her ölçüm yeni bir konuda:
#   konu (4 bölüm) → akis_is.py --gecikme-olc (konsol, iki sorgu, 15 sn tetik) → üretici --hiz H --sure SURE
#   → is/uyari_gecikmesi.py (mesaj başına gecikme, yığın süresi, tüketici gecikmesi)
# Sonunda özet kanit/olcumler.csv'ye yazılır.
#
# Deponun kökünde:  bash is/gecikme_deneyi.sh            (varsayılan: 40 80 104 olay/s × 3 tekrar, ~45 dk)
#                   HIZLAR="80" TEKRAR=1 SURE=60 bash is/gecikme_deneyi.sh   (kısa deneme)
set -u
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."

HIZLAR=${HIZLAR:-"40 80 104"}
TEKRAR=${TEKRAR:-3}
SURE=${SURE:-150}            # üretici kaç saniye gönderir
ISINMA=${ISINMA:-1}
GRUP=B221210088
K=kanit/gecikme
mkdir -p "$K"
DAMGA=$(date -u +%Y%m%d-%H%M%S)
GUNLUK="$K/deney-$DAMGA.log"

not() { printf '%s %s\n' "$(date -u +%H:%M:%S)" "$*" | tee -a "$GUNLUK"; }

calistir() {   # $1 = hız, $2 = tekrar no (0 = ısınma)
  local hiz=$1 t=$2 konu="gecikme-h$1-t$2-$DAMGA"
  local ilerleme="$K/$konu.jsonl" akislog="$K/$konu-akis.log" ureticilog="$K/$konu-uretici.log"
  not "── hız $hiz olay/s, tekrar $t ($([ "$t" = 0 ] && echo ısınma || echo ölçüm)) · konu $konu"
  docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --create --topic "$konu" --partitions 4 2>&1 | grep -v JAVA_TOOL_OPTIONS | tee -a "$GUNLUK"
  docker compose exec -T spark spark-submit is/akis_is.py --konu "$konu" \
    --gecikme-olc "/kit/$ilerleme" --sure $((SURE + 45)) > "$akislog" 2>&1 &
  local akis=$!
  for _ in $(seq 1 180); do grep -q AKIS_BASLADI "$akislog" 2>/dev/null && break; sleep 1; done
  not "akış işi hazır; üretici başlıyor"
  sleep 5
  docker compose exec -T araclar python -u araclar/uretici.py --grup "$GRUP" --sablon satis \
    --hiz "$hiz" --sure "$SURE" --konu "$konu" > "$ureticilog" 2>&1
  not "üretici bitti: $(grep -o 'toplam [0-9.]* olay' "$ureticilog")"
  wait "$akis"
  not "akış işi durdu; 'falling behind' uyarısı: $(grep -c 'falling behind' "$akislog") kez"
  if [ "$t" != 0 ]; then
    docker compose exec -T araclar python is/uyari_gecikmesi.py --konu "$konu" --ilerleme "/kit/$ilerleme" \
      --hiz "$hiz" --tekrar "$t" 2>&1 | tee -a "$GUNLUK"
  else
    rm -f "$ilerleme"
  fi
}

not "Gecikme deneyi başladı · hızlar: $HIZLAR · tekrar: $TEKRAR · üretici süresi: $SURE sn"
ilk=1
for hiz in $HIZLAR; do
  if [ "$ilk" = 1 ] && [ "$ISINMA" = 1 ]; then calistir "$hiz" 0; fi
  ilk=0
  for t in $(seq 1 "$TEKRAR"); do calistir "$hiz" "$t"; done
done
not "Özet kanit/olcumler.csv'ye yazılıyor"
docker compose exec -T araclar python is/uyari_gecikmesi.py --ozet 2>&1 | tee -a "$GUNLUK"
not "Deney bitti"
