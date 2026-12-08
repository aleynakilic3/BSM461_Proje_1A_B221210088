#!/usr/bin/env bash
# Z7 atomik yazma deneyi — overwrite kipi, Delta ve çıplak Parquet. Elle Ctrl+C yerine aynı sinyal (SIGINT)
# yazma işi başladıktan KES_SN saniye sonra gönderilir. Sonuç kanit/atomik-deney.txt'ye eklenir.
# Deponun kökünde:  bash is/atomik_deney.sh          (~6 dk)
set -u
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."
KES_SN=${KES_SN:-10}
OUT=kanit/atomik-deney.txt
SS="docker compose exec -T spark spark-submit is/atomik_yazma.py"
filtre() { grep -E "HAZIR|YAZIM|KLASÖR|SONUÇ|^\+|^\||📏|Error|Exception" ; }

{
  echo
  echo "=== OVERWRITE DENEYİ ($(date -u '+%Y-%m-%d %H:%M') UTC) — is/atomik_deney.sh, kesinti: yazma başladıktan $KES_SN sn sonra SIGINT ==="
} >> "$OUT"
for fmt in delta parquet; do
  echo "--- $fmt ---" >> "$OUT"
  $SS hazirla $fmt --kip overwrite 2>&1 | filtre | tee -a "$OUT"
  $SS dogrula $fmt --kip overwrite --kaydet --asama once 2>&1 | filtre | tee -a "$OUT"
  $SS yaz $fmt --kip overwrite > /tmp/atomik_yaz_$fmt.log 2>&1 &
  YAZ=$!
  for _ in $(seq 1 180); do grep -q "YAZIM BAŞLADI" /tmp/atomik_yaz_$fmt.log 2>/dev/null && break; sleep 1; done
  sleep "$KES_SN"
  echo "$(date -u +%H:%M:%S) UTC: yazma işine SIGINT (Ctrl+C) gönderildi" | tee -a "$OUT"
  docker compose exec -T spark pkill -INT -f "atomik_yazma.py yaz $fmt"
  wait "$YAZ"
  filtre < /tmp/atomik_yaz_$fmt.log | tee -a "$OUT"
  grep -q "YAZIM TAMAMLANDI" /tmp/atomik_yaz_$fmt.log && echo "UYARI: yazma kesilmeden bitti, KES_SN'yi küçültün" | tee -a "$OUT"
  $SS dogrula $fmt --kip overwrite --kaydet --asama sonra 2>&1 | filtre | tee -a "$OUT"
done
