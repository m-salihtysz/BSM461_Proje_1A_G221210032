# -*- coding: utf-8 -*-
"""TOPLU HAT — ham JSON (S3) → temizleme → Delta → kaynaklar.csv join → iki toplu soru + explain + ölçüm.

  docker compose exec spark spark-submit is/toplu_is.py --sablon haber
  docker compose exec spark spark-submit is/toplu_is.py --sablon haber --bekle 600   # Spark UI: localhost:4040

Kitin iskeletinden (kit/is/toplu_is.py) şablon 4 için uyarlandı. Kararların gerekçesi docs/rapor-taslak.md §7, §10.
  Toplu 1: kaynak türüne göre hacim ve kategori dağılımı (kaynaklar.csv ile join)
  Toplu 2: gündem konularının günler ve saatler boyunca seyri
Çıktılar: s3a://tablolar/haber (Delta, temiz) · s3a://tablolar/haber_karantina (kusurlu satırlar, denetim için)
          analiz/cikti/*.csv (küçük sonuç tabloları, grafikler için) · kanit/explain-1.txt · kanit/olcumler.csv
"""
import argparse, contextlib, csv, io, os, time
from pyspark.sql import SparkSession, functions as F
from haber_ortak import (ALANLAR, BOYUT, HAM, KARANTINA, SEMA, TABLO, konu, konu_baslik, konu_metin, olcum_ekle,
                         olcum_satiri)

ap = argparse.ArgumentParser()
ap.add_argument("--sablon", required=True, choices=["haber"])
ap.add_argument("--tekrar", type=int, default=3, help="performans ölçümü tur sayısı (yönerge: en az 3)")
ap.add_argument("--bekle", type=int, default=0, help="bitince N saniye bekle (Spark UI ekran görüntüsü için)")
ap.add_argument("--atla-yazma", action="store_true",
                help="Delta tablosu zaten varsa yeniden yazma (her yazma Delta geçmişine yeni sürüm ekler — A10)")
a = ap.parse_args()

spark = SparkSession.builder.appName("toplu-haber").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.parquet.compression.codec", "gzip")       # A6 kararı: Parquet + gzip (Delta da uyar)

CIKTI = "/kit/analiz/cikti"
os.makedirs(CIKTI, exist_ok=True)
olcumler = []


def kaydet(ne, sonuc, birim, nasil, kac=1, veri="5.000.000 ham satır"):
    olcumler.append(olcum_satiri("A8", ne, sonuc, birim, f"is/toplu_is.py · {nasil}", kac, veri))


def csv_yaz(df, ad):
    """Küçük sonuç tablosunu tek CSV olarak yaz (grafik betiği okur). Yalnızca küçük sonuçlar: collect sürücüye çeker.
    Kitin Spark imajında pandas yok; imaja kütüphane eklemek yerine standart csv modülü (sıfırdan kurulum değişmesin)."""
    satirlar = df.collect()
    with open(f"{CIKTI}/{ad}.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(df.columns)
        w.writerows([list(r) for r in satirlar])


# ── 1. Ham veriyi oku: şema elle (çıkarım veriyi bir kez fazladan okurdu — H2) ──
t0 = time.time()
ham = (spark.read.schema(SEMA).json(HAM)
       .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
       .withColumn("tarih", F.to_date("olay_zamani")))
n_ham = ham.count()
kaydet("ham satır", n_ham, "satır", f"okuma {time.time()-t0:.1f} s")

# ── 2. Temizle ─────────────────────────────────────────────────────────────
# (a) Tekrar: birebir aynı satır atılır. haber_id'ye göre değil: A6'da 3 tekrar kaçıyordu ve 1.888 kimliksiz satır
#     tek kayda çökerdi. Tekrar bırakılırsa kategori sayımı %0,207 şişiyor (A7) — kartın %0,1 payının 2 katı.
tekil = ham.dropDuplicates()

# (b) Kirli kayıt: satır ATILMAZ, işaretlenir. Bütün kirli satırları atmak verinin %0,199'unu (9.951) kaybettirir;
#     oysa metni boş bir haber kaynak sayımı için hâlâ geçerlidir. Her soru kendi ihtiyaç duyduğu alanı süzer.
kusur = F.filter(F.array(*[F.when(F.col(c).isNull(), F.lit(c)) for c in ALANLAR]), lambda x: x.isNotNull())

# (c) Düzeltme: konu başlıktan, başlık yoksa metnin ilk cümlesinden çıkarılır (haber_ortak.py — akışla ortak kural).
temiz = (tekil
         .withColumn("kusur", kusur)
         .withColumn("konu", konu())
         .withColumn("konu_kaynagi", F.when(konu_baslik() != "", "baslik").when(konu_metin() != "", "metin"))
         .withColumn("saat_tr", F.hour(F.from_utc_timestamp("olay_zamani", "Europe/Istanbul"))))

# ── 3. Delta'ya yaz (temiz tablo + karantina) ─────────────────────────────
# Bölüm: tarih (A6 kararı — sorgular tarih aralıklı; kaynak çok çarpık). Kodek: gzip (A6).
if not a.atla_yazma:
    t0 = time.time()
    # repartition("tarih"): tekrar ayıklama satırları karıştırır; her görev 30 günün hepsini yazmasın (a6 bellek taşması).
    temiz.repartition("tarih").write.format("delta").mode("overwrite").partitionBy("tarih").save(TABLO)
    kaydet("Delta yazma süresi (temiz tablo)", f"{time.time()-t0:.1f}", "s", "tek ölçüm")
tablo = spark.read.format("delta").load(TABLO)
if not a.atla_yazma:
    tablo.filter(F.size("kusur") > 0).write.format("delta").mode("overwrite").save(KARANTINA)

ozet = tablo.agg(F.count("*").alias("n"), F.sum((F.size("kusur") > 0).cast("int")).alias("kirli"),
                 F.sum(F.col("konu").isNull().cast("int")).alias("konusuz"),
                 F.sum((F.col("konu_kaynagi") == "metin").cast("int")).alias("duzeltilen")).first()
kaydet("temiz tablo satır (tekrarlar atıldıktan sonra)", ozet["n"], "satır", f"atılan tekrar {n_ham - ozet['n']}")
kaydet("kusurlu satır (işaretlendi, karantinaya kopyalandı)", ozet["kirli"], "satır", "size(kusur) > 0")
kaydet("konu metinden düzeltilen satır (başlık eksik/boş)", ozet["duzeltilen"], "satır", "konu_kaynagi = metin")
kaydet("konusu çıkarılamayan satır (başlık ve metin eksik/boş)", ozet["konusuz"], "satır", "konu IS NULL")

# ── 4. Toplu 1: kaynak türüne göre hacim ve kategori dağılımı ─────────────
kaynaklar = spark.read.option("header", True).csv(BOYUT).withColumn("kurulus_yili", F.col("kurulus_yili").cast("int"))


def toplu1():
    return (tablo.filter(F.col("kaynak").isNotNull() & F.col("kategori").isNotNull())
                 .join(kaynaklar, "kaynak")
                 .groupBy("tur", "kaynak", "kategori").count()
                 .orderBy("tur", "kaynak", F.desc("count")))


buf = io.StringIO()
with contextlib.redirect_stdout(buf):
    toplu1().explain(mode="formatted")
with open("/kit/kanit/explain-1.txt", "w", encoding="utf-8") as f:
    f.write("# Toplu 1 — kaynak türüne göre hacim ve kategori dağılımı (is/toplu_is.py)\n")
    f.write("# Varsayılan ayarlar: spark.sql.autoBroadcastJoinThreshold = 10 MB, AQE açık\n\n")
    f.write(buf.getvalue())
print("  explain → kanit/explain-1.txt")
csv_yaz(toplu1(), "toplu1_kaynak_kategori")

# ── 5. Performans kararı: broadcast join ↔ sort-merge join (H5 §5, aynı sorgu, 3 tur) ──
# SMJ'yi zorlamak için iki eşik de kapatılır: AQE aksi hâlde çalışırken küçük tarafı görüp broadcast'e geçerdi.
def olc(ad, ayarlar):
    for k, v in ayarlar.items():
        spark.conf.set(k, v)
    sureler, sonuc, plan = [], None, ""
    for _ in range(a.tekrar):
        t0 = time.time()
        s = sorted((r["tur"], r["kaynak"], r["kategori"], r["count"]) for r in toplu1().collect())
        sureler.append(time.time() - t0)
        assert sonuc is None or s == sonuc, "join stratejisi sonucu değiştirmemeli"
        sonuc = s
    df = toplu1()
    df.collect()
    plan = df._jdf.queryExecution().executedPlan().toString()
    tur = "BroadcastHashJoin" if "BroadcastHashJoin" in plan else ("SortMergeJoin" if "SortMergeJoin" in plan else "?")
    kaydet(f"Toplu 1 süresi · {ad} (planda: {tur})", f"{sum(sureler)/len(sureler):.3f}", "s",
           "turlar: " + " / ".join(f"{x:.2f}" for x in sureler), a.tekrar, f"{ozet['n']:,} satır (Delta)".replace(",", "."))
    return sonuc


print(f"Performans: join stratejisi · {a.tekrar} tur")
VARSAYILAN = {"spark.sql.autoBroadcastJoinThreshold": "10485760", "spark.sql.adaptive.autoBroadcastJoinThreshold": "10485760"}
s1 = olc("broadcast açık (varsayılan)", VARSAYILAN)
s2 = olc("broadcast kapalı (sort-merge)", {"spark.sql.autoBroadcastJoinThreshold": "-1",
                                            "spark.sql.adaptive.autoBroadcastJoinThreshold": "-1"})
assert s1 == s2
for k, v in VARSAYILAN.items():
    spark.conf.set(k, v)

# ── 6. Toplu 2: gündem konularının gün ve saat boyunca seyri ──────────────
toplu2 = (tablo.filter(F.col("konu").isNotNull())
               .groupBy("tarih", "saat_tr", "konu").count()
               .orderBy("tarih", "saat_tr", F.desc("count")))
csv_yaz(toplu2, "toplu2_konu_tarih_saat")
print(f"  toplu 2 → analiz/cikti/toplu2_konu_tarih_saat.csv")

# ── 7. Akış 2'nin eşiği için "normal": kategori başına dakikalık haber sayısı dağılımı ──
dakika = (tablo.filter(F.col("kategori").isNotNull())
               .groupBy("kategori", F.date_trunc("minute", "olay_zamani").alias("dk")).count())
dagilim = dakika.groupBy("kategori").agg(
    F.expr("percentile_approx(count, 0.5)").alias("p50"), F.expr("percentile_approx(count, 0.99)").alias("p99"),
    F.max("count").alias("en_cok"), F.count("*").alias("dakika_sayisi"))
csv_yaz(dagilim, "kategori_dakika_dagilimi")
print("  kategori dakika dağılımı → analiz/cikti/kategori_dakika_dagilimi.csv")

olcum_ekle(olcumler)

if a.bekle:
    print(f"Spark UI açık: http://localhost:4040 — {a.bekle} s bekleniyor (ekran görüntüsü: Jobs, Stages, SQL)")
    time.sleep(a.bekle)
spark.stop()
