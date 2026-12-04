# -*- coding: utf-8 -*-
"""A8 ölçümleri · Z5 performans kararları, Z10 kusur sayımı, Akış 2'nin X eşiği.

  docker compose exec spark spark-submit is/a8_olcum.py          # önce is/toplu_is.py çalışmış olmalı (Delta tablosu)

Neden böyle:
  * Süreler 3 tur; shuffle/okunan bayt Spark UI REST API'sinden (a7_bolum.py ile aynı desen, H6 §4.5).
  * X eşiği mutlak hız üzerinden değil PAY üzerinden ölçülür: toplu veri ≈ 4,1 haber/s, akış başka hızda. Oran =
    gözlenen ÷ (kategorinin payı × o dakikanın toplamı). Gece/gündüz farkı ve --hiz bu oranda sadeleşir.
  * "En az beklenen" tabanı: 3 haber beklenen dakikada 9 haber gelmesi gürültüdür (sayım gürültüsü ~ √n).
    X ve taban birlikte, 30 günde kaç yanlış uyarı verdiğine bakılarak seçilir.
"""
import contextlib, io, json, time, urllib.request
from pyspark.sql import SparkSession, functions as F
from haber_ortak import ALANLAR, BOYUT, HAM, SEMA, TABLO, olcum_ekle, olcum_satiri

TUR = 3
spark = SparkSession.builder.appName("a8-olcum").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
sc = spark.sparkContext
satirlar = []


def kaydet(ne, sonuc, birim, nasil, kac=1, veri=None):
    veri = veri or f"{N_TABLO:,} satır (Delta)".replace(",", ".")
    satirlar.append(olcum_satiri("A8", ne, sonuc, birim, f"is/a8_olcum.py · {nasil}", kac, veri))


def asamalar():
    u = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/stages?status=complete"
    return {(s["stageId"], s["attemptId"]): s for s in json.load(urllib.request.urlopen(u))}


def olc(is_):
    """3 tur: (süreler, shuffle yazılan MB, okunan MB, sonuç) — baytlar son turun aşamalarından."""
    sureler = []
    for _ in range(TUR):
        once = set(asamalar())
        t0 = time.time()
        sonuc = is_()
        sureler.append(time.time() - t0)
        time.sleep(1)                                  # UI son aşamayı kaydetsin
        yeni = [s for k, s in asamalar().items() if k not in once]
    return sureler, sum(s["shuffleWriteBytes"] for s in yeni) / 1e6, sum(s["inputBytes"] for s in yeni) / 1e6, sonuc


def ort(x):
    return f"{sum(x)/len(x):.3f}"


def turlar(x):
    return "turlar: " + " / ".join(f"{v:.2f}" for v in x)


tablo = spark.read.format("delta").load(TABLO)
N_TABLO = tablo.count()
kaynaklar = spark.read.option("header", True).csv(BOYUT)

# ── 1. Kusur nedenleri ve join'de düşen satırlar ───────────────────────────
print("1) Kusurlar")
for r in tablo.select(F.explode("kusur").alias("alan")).groupBy("alan").count().orderBy(F.desc("count")).collect():
    kaydet(f"kusur nedeni · {r['alan']} eksik/boş", r["count"], "satır", "explode(kusur) · tekrarlar ayıklandıktan sonra")
kaydet("Toplu 1'den düşen: kaynak boş (inner join sessizce düşürür)", tablo.filter("kaynak IS NULL").count(), "satır", "kaynak IS NULL")
kaydet("Toplu 1'den düşen: kaynak dolu, kategori boş", tablo.filter("kaynak IS NOT NULL AND kategori IS NULL").count(), "satır", "filtre")
kaydet("Toplu 1'den düşen: kaynak kaynaklar.csv'de yok",
       tablo.filter("kaynak IS NOT NULL").join(F.broadcast(kaynaklar), "kaynak", "left_anti").count(), "satır", "left_anti join")

# ── 2. Performans (a): JSON şema çıkarımı ↔ elle şema ─────────────────────
print("2) Şema")
for ad, oku in [("şema çıkarımı", lambda: spark.read.json(HAM)), ("elle şema", lambda: spark.read.schema(SEMA).json(HAM))]:
    s, _, okunan, n = olc(lambda: oku().groupBy("kategori").count().count())
    kaydet(f"JSON okuma + groupBy süresi · {ad}", ort(s), "s", turlar(s) + f" · okunan {okunan:.0f} MB", TUR, "5.000.000 satır (ham JSON)")


# ── 3. Performans (b): join stratejisinin shuffle baytı ────────────────────
def toplu1():
    return (tablo.filter(F.col("kaynak").isNotNull() & F.col("kategori").isNotNull()).join(kaynaklar, "kaynak")
                 .groupBy("tur", "kaynak", "kategori").count().orderBy("tur", "kaynak", F.desc("count")).collect())


print("3) Join")
for ad, esik in [("broadcast", "10485760"), ("sort-merge", "-1")]:
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", esik)
    spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", esik)
    s, sh, _, _ = olc(toplu1)
    kaydet(f"Toplu 1 shuffle yazılan · {ad}", f"{sh:.3f}", "MB", f"Spark UI REST · {turlar(s)} · ort {ort(s)} s", TUR)
for k in ("spark.sql.autoBroadcastJoinThreshold", "spark.sql.adaptive.autoBroadcastJoinThreshold"):
    spark.conf.set(k, "10485760")


# ── 4. Performans (c): bölüm budaması (Toplu 2, 30 gün ↔ 1 gün) + explain-2 ─
GUN = sorted(r["tarih"] for r in tablo.select("tarih").distinct().collect())[6]      # 30 günün ilk haftasından bir gün


def toplu2(gunluk):
    d = tablo.filter(F.col("konu").isNotNull())
    if gunluk:
        d = d.filter(F.col("tarih") == F.lit(GUN))
    return d.groupBy("tarih", "saat_tr", "konu").count().orderBy("tarih", "saat_tr", F.desc("count"))


print("4) Bölüm budaması")
for ad, g in [("30 gün (filtresiz)", False), ("1 gün (tarih filtresi)", True)]:
    s, _, okunan, _ = olc(lambda: toplu2(g).collect())
    kaydet(f"Toplu 2 süresi · {ad}", ort(s), "s", turlar(s) + f" · okunan {okunan:.2f} MB", TUR)
buf = io.StringIO()
with contextlib.redirect_stdout(buf):
    for ad, g in [("A) bütün günler", False), ("B) tek gün — PartitionFilters (bölüm budaması)", True)]:
        print(f"\n######## Toplu 2 · {ad}\n")
        toplu2(g).explain(mode="formatted")
with open("/kit/kanit/explain-2.txt", "w", encoding="utf-8") as f:
    f.write("# Toplu 2 — gündem konularının gün/saat seyri (is/a8_olcum.py)\n" + buf.getvalue())

# ── 5. Akış 2 eşiği ───────────────────────────────────────────────────────
print("5) X eşiği")
kat = tablo.filter("kategori IS NOT NULL")
n = kat.count()
pay = kat.groupBy("kategori").agg((F.count("*") / n).alias("pay"))
dk = kat.groupBy("kategori", F.date_trunc("minute", "olay_zamani").alias("dk")).agg(F.count("*").alias("c"))
top = dk.groupBy("dk").agg(F.sum("c").alias("t"))
oran = (dk.join(top, "dk").join(F.broadcast(pay), "kategori")
          .withColumn("beklenen", F.col("pay") * F.col("t")).withColumn("oran", F.col("c") / F.col("beklenen"))).cache()   # ~161 bin satır: belleğe sığar
toplam_dk = oran.count()
o = oran.agg(*[F.expr(f"percentile_approx(oran, {p}, 100000)").alias(a) for a, p in
               [("p50", .5), ("p95", .95), ("p99", .99), ("p999", .999)]], F.max("oran").alias("mx")).first()
kaydet("oran = gözlenen ÷ (pay × toplam) · p50/p95/p99/p99.9/en çok",
       " / ".join(f"{o[k]:.2f}" for k in ("p50", "p95", "p99", "p999", "mx")), "oran", f"{toplam_dk} kategori-dakika", 1)
for taban in (0, 10, 20, 30):
    d = oran.filter(F.col("beklenen") >= taban)
    r = d.agg(F.count("*").alias("n"), F.max("oran").alias("mx"),
              *[F.sum((F.col("oran") > x).cast("int")).alias(f"x{int(x*100)}") for x in (1.5, 1.75, 2.0, 2.5)]).first()
    kaydet(f"30 günde yanlış uyarı · taban beklenen ≥ {taban} · X=1,5/1,75/2,0/2,5",
           f"{r['x150']} / {r['x175']} / {r['x200']} / {r['x250']}", "kategori-dakika", f"{r['n']} aday · en çok oran {r['mx']:.2f}", 1)
pay.orderBy(F.desc("pay")).show(20, False)
pay.coalesce(1).write.mode("overwrite").parquet("s3a://islenmis/haber_esik/")
with open("/kit/analiz/cikti/kategori_pay.csv", "w", encoding="utf-8") as f:
    f.write("kategori,pay\n" + "".join(f"{r['kategori']},{r['pay']:.6f}\n" for r in pay.orderBy(F.desc("pay")).collect()))
kaydet("kategori payı satırı (s3a://islenmis/haber_esik/)", pay.count(), "satır", "Akış 2 okur", 1)
olcum_ekle(satirlar)
spark.stop()
