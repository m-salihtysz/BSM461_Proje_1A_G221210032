#!/usr/bin/env bash
# A12 arama ölçümü + K6: Elasticsearch durur → doğrudan istemci ve portal (2 s sınır).
cd "$(dirname "$0")/.."; export MSYS_NO_PATHCONV=1; TEMP="${TEMP:-/tmp}"
dc() { docker compose "$@"; }
dc --profile arama --profile servis --profile portal up -d --build elasticsearch portal >/dev/null 2>&1
until curl -s localhost:9200/_cluster/health | grep -q '"status":"\(green\|yellow\)"'; do sleep 3; done
dc exec -T araclar python araclar/a12_arama.py > "$TEMP/a12.log" 2>&1; tail -25 "$TEMP/a12.log"
sure() { local t=$(date +%s%N); "$@" >/dev/null 2>&1; awk -v d=$(( $(date +%s%N) - t )) 'BEGIN{printf "%.1f", d/1e9}'; }
{
echo "# K6 — Elasticsearch durur · $(date -Iseconds)"
echo "ES açıkken: istemci araması $(sure dc exec -T araclar python araclar/a12_arama.py --sorgu ihracatımızdan) s (Python açılışı dahil)"
for i in 1 2 3; do echo "ES açıkken portal /api/news: $(curl -s -o /dev/null -w '%{http_code} %{time_total}' 'localhost:8000/api/news?q=ihracat%C4%B1m%C4%B1zdan')"; done
dc stop elasticsearch >/dev/null 2>&1; echo "$(date +%T) Elasticsearch durduruldu"
for i in 1 2 3; do echo "ES kapalıyken istemci araması hata verene kadar: $(sure dc exec -T araclar python araclar/a12_arama.py --sorgu ihracatımızdan) s"; done
for i in 1 2 3; do echo "ES kapalıyken portal /api/news: $(curl -s -o /dev/null -w '%{http_code} %{time_total}' 'localhost:8000/api/news?q=ihracat%C4%B1m%C4%B1zdan') · ileti: $(curl -s 'localhost:8000/api/news?q=x')"; done
echo "Aynı anda portal /api/gundem: $(curl -s -o /dev/null -w '%{http_code} %{time_total}' localhost:8000/api/gundem)"
dc start elasticsearch >/dev/null 2>&1; t0=$(date +%s); echo "$(date +%T) Elasticsearch başlatıldı"
until curl -s -o /dev/null -w '%{http_code}' 'localhost:8000/api/news?q=ihracat' | grep -q 200; do sleep 1; done
echo "ES yeniden başlatıldıktan sonra portalda ilk başarılı arama: $(( $(date +%s) - t0 )) s"
} 2>&1 | tee kanit/kirilma-K6-es.log
