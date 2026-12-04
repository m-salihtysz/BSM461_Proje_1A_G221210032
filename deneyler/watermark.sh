#!/usr/bin/env bash
# Watermark deneyi: altı aday (60–180 s) aynı uygulamada, aynı mesajlarla. Kart oranı (%1) ve --gec-orani 0.3.
cd "$(dirname "$0")/.."; export MSYS_NO_PATHCONV=1; TEMP="${TEMP:-/tmp}"
dc() { docker compose "$@"; }
for ad in kart gec30; do
  ek=""; [ $ad = gec30 ] && ek="--gec-orani 0.3"
  dc exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic hwm >/dev/null 2>&1; sleep 5
  dc exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic hwm --partitions 4 >/dev/null
  dc exec -T araclar python araclar/uretici.py --grup G221210032 --sablon haber --konu hwm --hiz 100 --sure 330 $ek > "$TEMP/wm-uretici-$ad.log" 2>&1 &
  dc exec -T spark spark-submit is/watermark_deneyi.py --konu hwm --sure 420 --ad $ad > "$TEMP/wm-$ad.log" 2>&1
  wait; echo "== $ad"; grep "watermark" "$TEMP/wm-$ad.log" | cut -c1-200; tail -1 "$TEMP/wm-uretici-$ad.log"
done
