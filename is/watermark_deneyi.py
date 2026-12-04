# -*- coding: utf-8 -*-
"""A11 · Z8 — watermark deneyi: aynı olaylar, aynı anda, altı aday watermark.

  docker compose exec spark spark-submit is/watermark_deneyi.py --konu hwm --sure 400 --ad kart
  (aynı anda: uretici.py … --konu hwm --hiz 100 --sure 330 [--gec-orani 0.3])

Neden böyle:
  * Adaylar ayrı koşularda değil AYNI uygulamada yan yana: hepsi birebir aynı mesajları aynı sırayla görür.
  * Kayıp = numRowsDroppedByWatermark ÷ numInputRows (lastProgress). Sağlama: girdi = düşen + tekrar + sayılan.
  * Asıl hatla aynı zincir (özet üzerinden tekrar ayıklama + 1 dk pencere, update kipi).
"""
import argparse, json, time
from pyspark.sql import SparkSession, functions as F
from haber_ortak import SEMA, olcum_ekle, olcum_satiri

ap = argparse.ArgumentParser()
ap.add_argument("--konu", required=True)
ap.add_argument("--sure", type=int, default=600)
ap.add_argument("--ad", required=True)
ap.add_argument("--adaylar", default="60,90,110,120,130,180", help="saniye")
a = ap.parse_args()
spark = (SparkSession.builder.appName("watermark").config("spark.sql.shuffle.partitions", 1)
         .config("spark.sql.streaming.stateStore.providerClass",
                 "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
pencere, ilerleme, sorgular = {}, {}, {}

for dk in [int(x) for x in a.adaylar.split(",")]:          # dk = aday, SANİYE
    pencere[dk], ilerleme[dk] = {}, {}

    def topla(df, _, dk=dk):
        pencere[dk].update({r["s"]: r["n"] for r in df.collect()})     # update kipi mutlak sayı verir

    d = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", "kafka:29092").option("subscribe", a.konu)
         .option("startingOffsets", "earliest").load()
         .select(F.from_json(F.col("value").cast("string"), SEMA).alias("o"), F.xxhash64("value").alias("ozet"))
         .select(F.to_timestamp("o.olay_zamani").alias("olay_zamani"), "ozet")
         .withWatermark("olay_zamani", f"{dk} seconds").dropDuplicatesWithinWatermark(["ozet"])
         .groupBy(F.window("olay_zamani", "1 minute").alias("w")).agg(F.count("*").alias("n"))
         .select(F.col("w.start").alias("s"), "n"))
    sorgular[dk] = (d.writeStream.queryName(f"wm{dk}").outputMode("update").foreachBatch(topla)
                    .option("checkpointLocation", f"file:///akis-durum/wm-{a.ad}-{int(time.time())}-{dk}")
                    .trigger(processingTime="10 seconds").start())
print("DENEY BAŞLADI", flush=True)
t0 = time.time()
while time.time() - t0 < a.sure:
    time.sleep(10)
    for dk, q in sorgular.items():
        if q.exception():
            raise SystemExit(str(q.exception()))
        ilerleme[dk].update({p["batchId"]: p for p in q.recentProgress})
satirlar = []
with open(f"/kit/kanit/akis-progress-wm-{a.ad}.jsonl", "w", encoding="utf-8") as f:
    for dk in ilerleme:
        for p in ilerleme[dk].values():
            f.write(json.dumps(p, ensure_ascii=False) + "\n")
for dk, q in sorgular.items():
    q.stop()
    ps = [p for _, p in sorted(ilerleme[dk].items())]
    girdi = sum(p["numInputRows"] for p in ps)
    ded = [s for p in ps for s in p["stateOperators"] if s["operatorName"].startswith("dedupe")]
    dusen = sum(s["numRowsDroppedByWatermark"] for p in ps for s in p["stateOperators"])
    tekrar = sum(s["customMetrics"].get("numDroppedDuplicateRows", 0) for s in ded)
    sayilan = sum(pencere[dk].values())
    en_cok = max(s["numRowsTotal"] for s in ded)
    bellek = max(s["customMetrics"].get("rocksdbSstFileSize", 0) for s in ded)
    satirlar.append(olcum_satiri("A11", f"watermark {dk} s · {a.ad} · kayıp", f"{100*dusen/girdi:.3f}", "%",
                    f"is/watermark_deneyi.py · düşen {dusen} / girdi {girdi} · tekrar {tekrar} · sayılan {sayilan}"
                    f" · sağlama farkı {girdi-dusen-tekrar-sayilan} · durumda en çok {en_cok} anahtar (SST {bellek/1e6:.1f} MB)"
                    f" · yığın {len(ps)}", 1, f"{girdi} mesaj · {a.sure} s"))
olcum_ekle(satirlar)
spark.stop()
