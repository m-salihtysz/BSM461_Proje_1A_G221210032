#!/usr/bin/env bash
# Uyarı gecikmesi: 600 haber/s akış + 7 kategori patlaması (her biri 600/s × 20 s), seçilen yapılandırmayla.
cd "$(dirname "$0")/.."; export MSYS_NO_PATHCONV=1; TEMP="${TEMP:-/tmp}"
dc() { docker compose "$@"; }
dc exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic haberler >/dev/null 2>&1; sleep 5
dc exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic haberler --partitions 4 >/dev/null
dc exec -T mongo mongosh --quiet --eval "db.getSiblingDB('bsm461').dropDatabase()" >/dev/null
rm -f kanit/akis-progress-uyari.jsonl "$TEMP/uyari-ilk.txt"; dc exec -T araclar python -c "import sys;sys.path.insert(0,'/kit/araclar');from ortak import *;import boto3;s=boto3.resource('s3',endpoint_url='http://s3:8333',aws_access_key_id=S3_ANAHTAR,aws_secret_access_key=S3_GIZLI);s.Bucket('islenmis').objects.filter(Prefix='akis-durum/').delete()"
dc exec -T araclar python araclar/uretici.py --grup G221210032 --sablon haber --konu haberler --hiz 600 --sure 480 > "$TEMP/uyari-uretici.log" 2>&1 &
dc exec -T spark spark-submit is/akis.py --konu haberler --vt bsm461 --sure 540 --ilerleme /kit/kanit/akis-progress-uyari.jsonl > "$TEMP/uyari-akis.log" 2>&1 &
sleep 120
for k in spor kültür ekonomi sağlık dünya teknoloji eğitim; do
  dc exec -T araclar python araclar/patlama.py --konu haberler --kategori $k --hiz 600 --sure 20 2>&1 | grep ilk_olay >> "$TEMP/uyari-ilk.txt"; sleep 25
done
wait
dc exec -T mongo mongosh --quiet bsm461 --eval 'db.uyarilar.find().sort({tespit:1}).forEach(d=>print(d._id, d.tespit.toISOString(), d.tespit_kafka.toISOString(), d.sayi, d.oran.toFixed(2))); const g=db.tazelik.find().toArray().map(d=>d.gecikme_s).sort((a,b)=>a-b); print("tazelik n",g.length,"p50",g[Math.floor(g.length*.5)],"p99",g[Math.floor(g.length*.99)],"max",g[g.length-1])' > kanit/uyari-gecikmesi.txt
cat "$TEMP/uyari-ilk.txt" >> kanit/uyari-gecikmesi.txt; cat kanit/uyari-gecikmesi.txt
