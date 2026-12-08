#!/usr/bin/env bash
# Kırılma deneyleri K1 (Kafka durur), K2 (S3 durur), K5 (akış kill -9), K3 (8× tepe yük). Kullanım: bash deneyler/kirilma.sh K5
cd "$(dirname "$0")/.."; export MSYS_NO_PATHCONV=1; TEMP="${TEMP:-/tmp}"
dc() { docker compose "$@"; }
K=$1; konu=h$(echo $K | tr A-Z a-z); vt=$konu; cp="s3a://islenmis/akis-$konu-$(date +%s)"; LOG=kanit/kirilma-$K.log
t() { date +%T; }
hazirla() {
  dc exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic $konu >/dev/null 2>&1; sleep 5
  dc exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic $konu --partitions 4 >/dev/null
  dc exec -T mongo mongosh --quiet --eval "db.getSiblingDB('$vt').dropDatabase()" >/dev/null; }
akis() { dc exec -T spark spark-submit is/akis.py --konu $konu --vt $vt --checkpoint $cp --sure $1 --ilerleme /kit/kanit/akis-progress-$(echo $K | tr A-Z a-z)$2.jsonl >> "$TEMP/$K-akis.log" 2>&1; }
toplam() { echo "$(t) Mongo toplam $(dc exec -T mongo mongosh --quiet $vt --eval 'db.kategori_hizi.aggregate([{$group:{_id:null,n:{$sum:"$sayi"}}}]).toArray()[0]?.n ?? 0')"; }
rm -f kanit/akis-progress-$(echo $K | tr A-Z a-z)*.jsonl "$TEMP/$K-akis.log"; hazirla
{
echo "# $K · $(date -Iseconds) · 600 haber/s (kartın ortalaması) · checkpoint $cp"
case $K in
K5) echo "# akış işi kill -9, 60 s kapalı, aynı checkpoint ile yeniden"
    dc exec -T araclar python araclar/uretici.py --grup G221210032 --sablon haber --konu $konu --hiz 600 --sure 240 > "$TEMP/$K-uretici.log" 2>&1 &
    akis 600 & sleep 100; echo "$(t) akış işi kill -9"; dc exec -T spark pkill -9 -f "is/akis.py"; sleep 2; toplam; sleep 60
    echo "$(t) 60 s sonra yeniden başlatma"; toplam; akis 240 b; wait;;
K1) echo "# Kafka 60 s durur"
    dc exec -T araclar python araclar/uretici.py --grup G221210032 --sablon haber --konu $konu --hiz 600 --sure 300 > "$TEMP/$K-uretici.log" 2>&1 &
    akis 420 & sleep 100; echo "$(t) Kafka durduruldu"; dc stop kafka >/dev/null 2>&1; sleep 60; echo "$(t) Kafka başlatıldı"; dc start kafka >/dev/null 2>&1; wait;;
K2) echo "# S3 60 s durur (checkpoint S3'te)"
    dc exec -T araclar python araclar/uretici.py --grup G221210032 --sablon haber --konu $konu --hiz 600 --sure 300 > "$TEMP/$K-uretici.log" 2>&1 &
    akis 420 & sleep 100; echo "$(t) S3 durduruldu"; dc stop s3 >/dev/null 2>&1; sleep 60; echo "$(t) S3 başlatıldı"; dc start s3 >/dev/null 2>&1; wait;;
K3) echo "# 8× tepe yük: 600/s taban + 120 s boyunca +4.200/s (toplam 4.800/s)"
    dc exec -T araclar python araclar/uretici.py --grup G221210032 --sablon haber --konu $konu --hiz 600 --sure 360 > "$TEMP/$K-uretici.log" 2>&1 &
    akis 480 & sleep 120; echo "$(t) tepe başladı (iki ek üretici × 2.100/s: tek süreç 4.200/s'ye çıkamıyor)"
    dc exec -T araclar python araclar/uretici.py --grup G221210032 --sablon haber --konu $konu --hiz 2100 --sure 120 --tohum 7 > "$TEMP/$K-tepe1.log" 2>&1 &
    dc exec -T araclar python araclar/uretici.py --grup G221210032 --sablon haber --konu $konu --hiz 2100 --sure 120 --tohum 8 > "$TEMP/$K-tepe2.log" 2>&1
    sleep 5; echo "$(t) tepe bitti"; tail -1 "$TEMP/$K-tepe1.log"; tail -1 "$TEMP/$K-tepe2.log"; wait;;
esac
echo "$(t) bitti"; echo "--- üretici"; tail -3 "$TEMP/$K-uretici.log"
echo "--- akış (yeniden başlatma, hata ve uyarı özeti)"; grep -E "DURDU|ERROR|Exception:|falling behind" "$TEMP/$K-akis.log" | cut -c1-220 | sort | uniq -c | head -25
toplam; dc exec -T araclar python araclar/akis_dogrula.py --konu $konu --vt $vt --ad "$K"
} 2>&1 | tee $LOG
