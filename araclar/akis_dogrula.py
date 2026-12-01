# -*- coding: utf-8 -*-
"""Kafka'daki gerçek ↔ Mongo'daki sayımlar: kayıp ya da çift sayım var mı? (pencere × kategori birebir karşılaştırma)

  docker compose exec araclar python araclar/akis_dogrula.py --konu haberler --vt bsm461 --ad "yeniden başlatma"
Neden: üreticinin yazdığı "gönderilen" sayısı tekrarları saymaz; doğru referans konunun kendisidir (benzersiz mesaj gövdesi).
"""
import argparse, collections, csv, datetime, json, sys
sys.path.insert(0, "/kit/araclar")
from confluent_kafka import Consumer, TopicPartition
from pymongo import MongoClient
from ortak import KAFKA, MONGO_ADRES

ap = argparse.ArgumentParser()
ap.add_argument("--konu", default="haberler")
ap.add_argument("--vt", default="bsm461")
ap.add_argument("--ad", default="")
a = ap.parse_args()
KAT = {"ekonomi", "spor", "teknoloji", "sağlık", "eğitim", "kültür", "dünya", "gündem"}

c = Consumer({"bootstrap.servers": KAFKA, "group.id": "dogrula", "enable.auto.commit": False})
bolumler = [TopicPartition(a.konu, p) for p in c.list_topics(a.konu).topics[a.konu].partitions]
hedef = 0
for tp in bolumler:
    dusuk, yuksek = c.get_watermark_offsets(tp)
    tp.offset = dusuk
    hedef += yuksek - dusuk
c.assign(bolumler)
mesaj, benzersiz = 0, set()
gercek = collections.Counter()
while mesaj < hedef:
    for m in c.consume(5000, 5):
        mesaj += 1
        if m.value() in benzersiz:
            continue
        benzersiz.add(m.value())
        o = json.loads(m.value())
        k = o.get("kategori")
        gercek[(o["olay_zamani"][:16], k if k in KAT else "bilinmiyor")] += 1
mongo = {(d["pencere"].isoformat()[:16], d["kategori"]): d["sayi"]
         for d in MongoClient(MONGO_ADRES)[a.vt].kategori_hizi.find() if d["sayi"]}
eksik = sum(max(0, n - mongo.get(k, 0)) for k, n in gercek.items())
fazla = sum(max(0, n - gercek.get(k, 0)) for k, n in mongo.items())
satir = [datetime.date.today().isoformat(), "A11", f"Kafka ↔ Mongo sayım farkı · {a.ad} · eksik / fazla", 1, f"{eksik} / {fazla}", "olay",
         f"{mesaj} mesaj · {len(benzersiz)} benzersiz",
         f"araclar/akis_dogrula.py · Mongo toplamı {sum(mongo.values())} · {len(gercek)} pencere×kategori · tekrar {mesaj-len(benzersiz)}"]
print(satir)
with open("/kit/kanit/olcumler.csv", "a", newline="", encoding="utf-8") as f:
    csv.writer(f, lineterminator="\n").writerow(satir)
