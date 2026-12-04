# -*- coding: utf-8 -*-
"""A10 · Z7 — Delta: ikinci yazma, geçmiş, zaman yolculuğu, yarıda kesme deneyi (Delta ↔ çıplak Parquet).

  docker compose exec spark spark-submit is/a10_delta.py --adim duzelt      # ikinci yazma + HISTORY + versionAsOf
  docker compose exec spark spark-submit is/a10_delta.py --adim hazirla     # deney kopyaları (Delta + Parquet, v0)
  docker compose exec spark spark-submit is/a10_delta.py --adim yaz --bicim delta|parquet   # YARIDA ÖLDÜRÜLECEK iş
  docker compose exec spark spark-submit is/a10_delta.py --adim oku --bicim delta|parquet   # ne kaldı?

Neden böyle:
  * İkinci yazma gerçek bir düzeltme: kategorisi boş satırlar "bilinmiyor" olur (kusur işareti durur, bilgi kaybolmaz).
  * Yarıda kesme ayrı kopyalarda yapılır; asıl tablo (s3a://tablolar/haber) riske atılmaz.
  * kill -9 kullanılır (Ctrl+C'den sert): düzgün kapanış yolu çalışmaz, elektrik kesintisine en yakın durum.
  * Parquet overwrite önce eski dosyaları siler, sonra yeni dosyaları _temporary'den taşır (H4 §6.4); Delta yeni
    dosyaları yazar, en son tek bir _delta_log girdisiyle görünür kılar (H9).
"""
import argparse, contextlib, io, time
from pyspark.sql import SparkSession, functions as F
from haber_ortak import TABLO, olcum_ekle, olcum_satiri

ap = argparse.ArgumentParser()
ap.add_argument("--adim", required=True, choices=["duzelt", "hazirla", "yaz", "oku"])
ap.add_argument("--bicim", choices=["delta", "parquet"])
ap.add_argument("--not", dest="aciklama", default="")
a = ap.parse_args()
DENEY = {"delta": "s3a://tablolar/a10_deney_delta", "parquet": "s3a://islenmis/a10_deney_parquet"}

spark = SparkSession.builder.appName(f"a10-{a.adim}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.parquet.compression.codec", "gzip")
satirlar = []


def kaydet(ne, sonuc, birim, nasil, veri="temiz Delta tablosu"):
    satirlar.append(olcum_satiri("A10", ne, sonuc, birim, f"is/a10_delta.py · {nasil}", 1, veri))


if a.adim == "duzelt":
    from delta.tables import DeltaTable
    t0 = time.time()
    DeltaTable.forPath(spark, TABLO).update("kategori IS NULL", {"kategori": F.lit("bilinmiyor")})
    kaydet("Delta ikinci yazma (UPDATE kategori boş → bilinmiyor) süresi", f"{time.time()-t0:.1f}", "s", "tek ölçüm")
    gecmis = spark.sql(f"DESCRIBE HISTORY delta.`{TABLO}`")
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        gecmis.select("version", "timestamp", "operation", "operationParameters", "operationMetrics").show(20, False, True)
    with open("/kit/kanit/delta-history.txt", "w", encoding="utf-8") as f:
        f.write(f"# DESCRIBE HISTORY delta.`{TABLO}`\n" + buf.getvalue())
    son = gecmis.agg(F.max("version")).first()[0]
    for v in (0, son):
        d = spark.read.format("delta").option("versionAsOf", v).load(TABLO)
        r = d.agg(F.count("*").alias("n"), F.sum(F.col("kategori").isNull().cast("int")).alias("bos"),
                  F.sum((F.col("kategori") == "bilinmiyor").cast("int")).alias("bil")).first()
        kaydet(f"versionAsOf={v} · satır / kategori boş / bilinmiyor", f"{r['n']} / {r['bos']} / {r['bil'] or 0}", "satır", "zaman yolculuğu")
    m = gecmis.filter(F.col("version") == son).first()["operationMetrics"]
    kaydet("UPDATE'in yeniden yazdığı dosya / kopyalanan satır / değişen satır",
           f"{m.get('numRemovedFiles')} / {m.get('numCopiedRows')} / {m.get('numUpdatedRows')}", "adet", "operationMetrics (copy-on-write)")

if a.adim == "hazirla":
    d = spark.read.format("delta").option("versionAsOf", 0).load(TABLO)
    d.write.format("delta").mode("overwrite").save(DENEY["delta"])
    d.write.mode("overwrite").parquet(DENEY["parquet"])

if a.adim == "yaz":
    d = spark.read.format("delta").option("versionAsOf", 0).load(TABLO)
    print("YAZMA BAŞLIYOR", flush=True)
    d.write.format(a.bicim).mode("overwrite").save(DENEY[a.bicim])
    print("YAZMA BİTTİ (kesilemedi!)", flush=True)

if a.adim == "oku":
    yol = DENEY[a.bicim]
    if a.bicim == "delta":
        s = spark.sql(f"DESCRIBE HISTORY delta.`{yol}`").agg(F.max("version")).first()[0]
        print("  son sürüm:", s)
    try:
        n = spark.read.format(a.bicim).load(yol).count()
    except Exception as e:                              # beklenen olası sonuç: Parquet klasörü okunamaz — kanıta yazılır
        n = "OKUNAMADI: " + str(e).splitlines()[0][:160]
    hp = spark._jvm.org.apache.hadoop.fs.Path(yol)
    fs = hp.getFileSystem(spark._jsc.hadoopConfiguration())
    it, dosya, gecici, basari = fs.listFiles(hp, True), 0, 0, False
    while it.hasNext():
        p = it.next().getPath().toString()
        basari |= p.endswith("_SUCCESS")
        if p.endswith(".parquet"):
            gecici += "_temporary" in p
            dosya += "_temporary" not in p
    kaydet(f"yarıda kesme · {a.bicim} · {a.aciklama} · okunan satır", n, "satır",
           f"veri dosyası {dosya} · _temporary {gecici} · _SUCCESS {'var' if basari else 'yok'}"
           + (f" · son sürüm {s}" if a.bicim == "delta" else ""))
olcum_ekle(satirlar) if satirlar else None
spark.stop()
