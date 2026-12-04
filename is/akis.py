# -*- coding: utf-8 -*-
"""AKIŞ HATTI — Kafka (haberler) → Spark Structured Streaming → MongoDB. İki akış sorusu tek uygulamada.

  1) docker compose exec araclar python araclar/uretici.py --grup G221210032 --sablon haber --hiz 100
  2) docker compose exec spark spark-submit is/akis.py                # Ctrl+C ile dur; aynı checkpoint'ten devam eder

  Akış 1 · son 1 saatte en çok geçen 10 konu  → Mongo bsm461.gundem        (1 sa kayan pencere, 1 dk adım, 1 dk tetik)
  Akış 2 · kategori hızı normalin X katı → uyarı → bsm461.kategori_hizi, bsm461.uyarilar  (1 dk sabit pencere, 10 s tetik)

Neden böyle (gerekçe ve ölçümler: docs/rapor-taslak.md §8):
  * Tek uygulama: iki ayrı spark-submit iki ayrı JVM demek (bellek). İki sorgunun tetiği ve checkpoint'i ayrıdır.
  * outputMode=update: sonuç HEMEN yazılır (5 s uyarı), geç olay aynı pencereyi sonradan düzeltir. append olsaydı
    pencere ancak watermark geçince yazılırdı (Akış 1'de 1 sa pencere + 3 dk → 63 dk > kartın 600 s'si).
  * Watermark 3 dk: kart "hiçbir olay kaybolmamalı", en geç olay 2 dk. Sıfır kaybın ölçülen alt sınırı 120 s; 1 dk pay
    bırakıldı (bedeli ~8.000 anahtar daha, <1 MB). Ölçüm: is/watermark_deneyi.py, rapor §8.4.
  * Tekrar: dropDuplicatesWithinWatermark — anahtar mesajın TAMAMININ 64 bit özeti (haber_id boş olabiliyor, A6).
    Özet, 325 baytlık gövdeyi durumda saklamamak için.
  * Yazma: update kipi MUTLAK sayıyı verir, _id belirlenimci (pencere|anahtar) → aynı yığın iki kez işlense de
    aynı belge aynı değerle ezilir (idempotent, H3 §2). checkpoint + idempotent yazma = sonuçta tam bir kez.
  * Akış 2'de kategoriler SÜTUN: pencere başına tek satır → oran için gereken dakika toplamı aynı satırda gelir.
  * Durum deposu RocksDB: anahtarlar JVM yığını dışında (sürücü belleği 1 GB; A6'daki bellek taşması dersi).
  * startingOffsets=earliest: yalnızca İLK başlatmada geçerli; iş üreticiden sonra açılsa da olay kaçmaz.
"""
import argparse, json, time
from datetime import datetime, timezone
from pymongo import MongoClient, UpdateOne
from pyspark.sql import SparkSession, functions as F
from haber_ortak import SEMA, konu

ap = argparse.ArgumentParser()
ap.add_argument("--sablon", default="haber", choices=["haber"])
ap.add_argument("--konu", default="haberler")
ap.add_argument("--soru", default="1,2", help="çalışacak akış soruları")
ap.add_argument("--watermark", default="3 minutes")
ap.add_argument("--tetik1", default="60 seconds")
ap.add_argument("--tetik2", default="10 seconds", help="kart: uyarı ≤ 600 s; 10 s yığına boşluk bırakır (rapor §8)")
ap.add_argument("--x", type=float, default=2.0, help="A8: normalin kaç katı")
ap.add_argument("--taban", type=float, default=20, help="A8: en az beklenen haber")
ap.add_argument("--checkpoint", default="s3a://islenmis/akis-durum", help="S3: kapsayıcı/disk kaybından etkilenmez; yığın ~5 s, kart 600 s (rapor §8)")
ap.add_argument("--vt", default="bsm461", help="MongoDB veritabanı")
ap.add_argument("--bolum", type=int, default=4, help="durum bölümü (shuffle.partitions); checkpoint'e yazılır, sonra değişmez")
ap.add_argument("--durum", default="rocksdb", choices=["rocksdb", "bellek"], help="durum deposu")
ap.add_argument("--sure", type=int, default=0, help="N saniye sonra dur (0 = sürekli)")
ap.add_argument("--ilerleme", default="", help="lastProgress JSON satırları bu dosyaya")
a = ap.parse_args()

DEPO = {"rocksdb": "RocksDBStateStoreProvider", "bellek": "HDFSBackedStateStoreProvider"}[a.durum]
spark = (SparkSession.builder.appName("akis-haber")
         .config("spark.sql.shuffle.partitions", a.bolum)
         .config("spark.sql.streaming.stateStore.providerClass", f"org.apache.spark.sql.execution.streaming.state.{DEPO}")
         .config("spark.sql.streaming.stateStore.rocksdb.changelogCheckpointing.enabled", "true")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")
vt = MongoClient("mongodb://mongo:27017", serverSelectionTimeoutMS=10000)[a.vt]
vt.gundem.create_index([("pencere_son", -1), ("sayi", -1)])         # A9: erişim desenlerinin indeksleri
vt.uyarilar.create_index([("tespit", -1)])
vt.kategori_hizi.create_index([("kategori", 1), ("pencere", -1)])
PAY = {r["kategori"]: r["pay"] for r in spark.read.parquet("s3a://islenmis/haber_esik/").collect()}   # A8
KATEGORI = sorted(PAY)

olaylar = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", "kafka:29092").option("subscribe", a.konu)
           .option("startingOffsets", "earliest").option("failOnDataLoss", "true").load()
           .select(F.from_json(F.col("value").cast("string"), SEMA).alias("o"),
                   F.col("timestamp").alias("islem_zamani"), F.xxhash64("value").alias("ozet"))
           .select("o.*", "islem_zamani", "ozet")
           .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
           .withWatermark("olay_zamani", a.watermark)
           .dropDuplicatesWithinWatermark(["ozet"]))


def simdi():
    return datetime.now(timezone.utc).replace(tzinfo=None)


def yaz_gundem(df, yigin):
    """Akış 1: ilk 10 sıralaması akışta yapılamaz → sayımlar yazılır, ilk 10'u sorgu anında Mongo hesaplar."""
    t = simdi()
    isler = [UpdateOne({"_id": f"{r['bas'].isoformat()}|{r['konu']}"},
                       {"$set": {"pencere": r["bas"], "pencere_son": r["son"], "konu": r["konu"], "sayi": r["sayi"],
                                 "guncelleme": t}}, upsert=True) for r in df.collect()]
    if isler:
        vt.gundem.bulk_write(isler, ordered=False)


def yaz_hiz(df, yigin):
    """Akış 2: sayımlar + eşik denetimi. Uyarının İLK tespit anı $setOnInsert ile korunur."""
    hiz, uyari = [], []
    for r in df.collect():
        bilinen = sum(r[k] for k in KATEGORI)
        for k in KATEGORI + ["bilinmiyor"]:
            n = r[k] if k in PAY else r["toplam"] - bilinen
            hiz.append(UpdateOne({"_id": f"{r['bas'].isoformat()}|{k}"},
                                 {"$set": {"pencere": r["bas"], "kategori": k, "sayi": n, "son_kafka": r["son_kafka"],
                                           "guncelleme": simdi()}}, upsert=True))
            beklenen = PAY.get(k, 0) * bilinen
            if beklenen >= a.taban and n > a.x * beklenen:
                uyari.append(UpdateOne({"_id": f"{r['bas'].isoformat()}|{k}"},
                                       {"$set": {"pencere": r["bas"], "kategori": k, "sayi": n, "beklenen": beklenen,
                                                 "oran": n / beklenen},
                                        "$setOnInsert": {"tespit": simdi(), "tespit_kafka": r["son_kafka"], "yigin": yigin}},
                                       upsert=True))
    if uyari:                                            # önce uyarı: gecikmesi sınırlı olan o
        vt.uyarilar.bulk_write(uyari, ordered=False)
    if hiz:
        vt.kategori_hizi.bulk_write(hiz, ordered=False)
        # tazelik: en yeni olayın Kafka'ya varışı → Mongo'da görünmesi (yalnızca ölçüm; küçük, sınırlı koleksiyon)
        son = max(r.son_kafka for r in df.select("son_kafka").collect())
        vt.tazelik.insert_one({"yigin": yigin, "yazma": simdi(), "son_kafka": son,
                               "gecikme_s": (simdi() - son).total_seconds()})


def baslat1():
    gundem = (olaylar.withColumn("konu", konu()).filter("konu IS NOT NULL")
              .groupBy(F.window("olay_zamani", "1 hour", "1 minute").alias("w"), "konu").agg(F.count("*").alias("sayi"))
              .select(F.col("w.start").alias("bas"), F.col("w.end").alias("son"), "konu", "sayi"))
    return (gundem.writeStream.queryName("akis1").outputMode("update").foreachBatch(yaz_gundem)
            .option("checkpointLocation", f"{a.checkpoint}/akis1/").trigger(processingTime=a.tetik1).start())


def baslat2():
    hiz = (olaylar.groupBy(F.window("olay_zamani", "1 minute").alias("w"))
           .agg(F.count("*").alias("toplam"), F.max("islem_zamani").alias("son_kafka"),
                *[F.sum((F.col("kategori") == k).cast("int")).alias(k) for k in KATEGORI])
           .na.fill(0)
           .select(F.col("w.start").alias("bas"), "toplam", "son_kafka", *KATEGORI))
    return (hiz.writeStream.queryName("akis2").outputMode("update").foreachBatch(yaz_hiz)
            .option("checkpointLocation", f"{a.checkpoint}/akis2/").trigger(processingTime=a.tetik2).start())


# Sorgu dış bir servis (Kafka, Mongo) yüzünden düşerse iş ölmez: 10 s arayla aynı checkpoint'ten yeniden başlatılır.
# Neden: K1 deneyinde Kafka 60 s kapanınca sorgu kalıcı olarak durdu (kanit/kirilma-K1-kafka.log).
baslat = {ad: f for ad, f in (("akis1", baslat1), ("akis2", baslat2)) if ad[-1] in a.soru}
sorgular = {ad: f() for ad, f in baslat.items()}
print("AKIŞ BAŞLADI", flush=True)
gorulen, t0 = set(), time.time()
while not a.sure or time.time() - t0 < a.sure:
    time.sleep(2)
    for ad, q in list(sorgular.items()):
        if not q.isActive:
            print(f"{simdi():%H:%M:%S} {ad} DURDU: {str(q.exception()).splitlines()[0][:160]} → 10 s sonra yeniden", flush=True)
            time.sleep(10)
            sorgular[ad] = baslat[ad]()
            continue
        for p in q.recentProgress:
            if (p["runId"], p["batchId"]) not in gorulen and p["numInputRows"]:
                gorulen.add((p["runId"], p["batchId"]))
                if a.ilerleme:
                    with open(a.ilerleme, "a", encoding="utf-8") as f:
                        f.write(json.dumps(p, ensure_ascii=False) + "\n")
for q in sorgular.values():
    q.stop()
print("AKIŞ BİTTİ", flush=True)
