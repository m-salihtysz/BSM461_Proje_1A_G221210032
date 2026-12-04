#!/usr/bin/env bash
# K7: yazma ortasında kill -9 — Delta ↔ çıplak Parquet (ayrı kopyalar; a10_delta.py --adim hazirla önceden çalıştı)
cd "$(dirname "$0")/.."; export MSYS_NO_PATHCONV=1; TEMP="${TEMP:-/tmp}"
dc() { docker compose "$@"; }
{
echo "# K7 — yazma ortasında kill -9 · $(date -Iseconds) · 4.990.060 satır, overwrite"
for b in delta parquet; do
  echo "== $b · önce"; dc exec -T spark spark-submit is/a10_delta.py --adim oku --bicim $b --not "önce" 2>&1 | grep -E "okunan satır|son sürüm"
  L="$TEMP/k7-$b.log"; : > "$L"
  dc exec -T spark spark-submit is/a10_delta.py --adim yaz --bicim $b > "$L" 2>&1 &
  until grep -q "YAZMA BAŞLIYOR" "$L"; do sleep 1; done; sleep 8
  echo "$(date +%T) yazma başladıktan 8 s sonra kill -9"; dc exec -T spark pkill -9 -f "a10_delta.py --adim yaz"; wait
  grep -q "YAZMA BİTTİ" "$L" && echo "UYARI: yazma kesilemeden bitti"
  echo "== $b · kesmeden sonra"; dc exec -T spark spark-submit is/a10_delta.py --adim oku --bicim $b --not "yazma+8s kill -9" 2>&1 | grep -E "okunan satır|son sürüm"
done
} 2>&1 | tee kanit/kirilma-K7-delta-ctrlc.log
# Deney Parquet kopyasını sildi; a12_arama.py bu kopyayı okur → yeniden hazırla
dc exec -T spark spark-submit is/a10_delta.py --adim hazirla > "$TEMP/k7-hazirla.log" 2>&1 && echo "deney kopyaları yeniden hazırlandı"
