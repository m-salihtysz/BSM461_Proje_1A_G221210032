# -*- coding: utf-8 -*-
"""TEST ARACI — tek kategoride yapay haber patlaması (Akış 2'nin uyarı gecikmesini ölçmek için).

  docker compose exec araclar python araclar/patlama.py --kategori spor --hiz 300 --sure 10

Neden: kitin üreticisi kategori patlaması üretmiyor (payları sabit); uyarı yolunu denemek için bir tetik gerekir.
Olaylar kitin kendi üretecinden gelir, yalnızca kategorisi istenen olanlar gönderilir. İlk olayın Kafka damgası yazılır:
uyarı gecikmesi = Mongo'daki tespit − patlamanın ilk olayı (eşiğin dolma süresini de içeren, en katı ölçü).
"""
import argparse, json, random, sys, time
sys.path.insert(0, "/kit/araclar")
from datetime import datetime, timezone
from confluent_kafka import Producer
from ortak import KAFKA
from uretici import uretec, zaman_damgasi

ap = argparse.ArgumentParser()
ap.add_argument("--kategori", default="spor")
ap.add_argument("--hiz", type=int, default=300)
ap.add_argument("--sure", type=int, default=10)
ap.add_argument("--konu", default="haberler")
a = ap.parse_args()
olay = uretec("haber", random.Random(time.time_ns()), "G231210017")
p = Producer({"bootstrap.servers": KAFKA, "acks": "all", "enable.idempotence": True, "linger.ms": 20})
print("ilk_olay", datetime.now(timezone.utc).replace(tzinfo=None).isoformat(), a.kategori, flush=True)
for _ in range(a.sure * 10):
    n = 0
    while n < a.hiz // 10:
        an = datetime.now(timezone.utc)
        o = olay(an)
        if o["kategori"] != a.kategori:
            continue
        p.produce(a.konu, key=o["kaynak"].encode(), value=json.dumps({"olay_zamani": zaman_damgasi(an), **o}, ensure_ascii=False).encode())
        n += 1
    p.poll(0)
    time.sleep(0.1)
p.flush(10)
