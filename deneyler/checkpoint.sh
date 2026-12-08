#!/usr/bin/env bash
# Akış yapılandırma karşılaştırması: 600 haber/s (kartın ortalaması), her yapılandırma 3 tur × 60 s, iki sorgu birlikte.
cd "$(dirname "$0")/.."; export MSYS_NO_PATHCONV=1; TEMP="${TEMP:-/tmp}"
dc() { docker compose "$@"; }
konu() { dc exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic hcfg >/dev/null 2>&1; sleep 5; dc exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic hcfg --partitions 4; }
for cfg in "file 1" "s3a 1" "s3a 10"; do set -- $cfg; yer=$1; tet=$2
  [ $yer = file ] && cp="file:///akis-durum/cfg" || cp="s3a://islenmis/akis-cfg"
  for t in 1 2 3; do
    ad="cfg-rocksdb-$yer-t${tet}s-tur$t"; rm -f kanit/akis-progress-$ad.jsonl
    dc exec -T spark rm -rf /akis-durum/cfg >/dev/null 2>&1
    konu >/dev/null
    dc exec -T mongo mongosh --quiet --eval "db.getSiblingDB('cfg').dropDatabase()" >/dev/null
    dc exec -T araclar python araclar/uretici.py --grup G221210032 --sablon haber --konu hcfg --hiz 600 --sure 100 >/dev/null 2>&1 &
    dc exec -T spark spark-submit is/akis.py --konu hcfg --vt cfg --checkpoint "$cp/$ad" --tetik2 "$tet seconds" --sure 90 --ilerleme /kit/kanit/akis-progress-$ad.jsonl > "$TEMP/$ad.log" 2>&1
    wait; echo "$ad $(wc -l < kanit/akis-progress-$ad.jsonl) yığın"
  done
done
