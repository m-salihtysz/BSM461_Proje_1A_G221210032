# -*- coding: utf-8 -*-
"""A12 · Z9 — Türkçe analizör ↔ standard: aynı belgeler, iki indeks, aynı sorgular.

  docker compose --profile arama up -d
  docker compose exec araclar python araclar/a12_arama.py                 # indeksle + karşılaştır + ölç
  docker compose exec araclar python araclar/a12_arama.py --sorgu "ihracatımızdan"      # yalnızca ara

Neden böyle:
  * dynamic=strict: şemada olmayan alan gelirse hata (yazım hatası sessizce yeni alan açmasın, H8).
  * keyword alanlar (kaynak, kategori, konu) parçalanmaz → toplama ve süzme için; metin/baslik text → arama için.
  * _id = haber_id + olay_zamani özeti: haber_id 1.885 satırda boş; özet belirlenimci → yeniden yükleme üzerine yazar.
  * Türkçe zincir: apostrophe → turkish lowercase (İ→i, I→ı) → stop → stemmer.
"""
import argparse, csv, datetime, hashlib, sys, time
sys.path.insert(0, "/kit/araclar")
import duckdb
from elasticsearch import Elasticsearch, helpers
from ortak import ES_ADRES, S3_ANAHTAR, S3_GIZLI

ap = argparse.ArgumentParser()
ap.add_argument("--adet", type=int, default=100000)
ap.add_argument("--sorgu")
a = ap.parse_args()
es = Elasticsearch(ES_ADRES, request_timeout=60)
TR, STD = "haberler", "haberler_std"


def ara(indeks, q, boy=3):
    return es.search(index=indeks, query={"multi_match": {"query": q, "fields": ["baslik", "metin"]}}, size=boy, track_total_hits=True)


if a.sorgu:
    for ix in (TR, STD):
        r = ara(ix, a.sorgu)
        print(ix, r["hits"]["total"]["value"], "sonuç", [h["_source"]["baslik"] for h in r["hits"]["hits"]])
    sys.exit()

FILTRE = {"turkish_lowercase": {"type": "lowercase", "language": "turkish"},
          "turkish_stop": {"type": "stop", "stopwords": "_turkish_"},
          "turkish_stemmer": {"type": "stemmer", "language": "turkish"}}
for ix, an in ((TR, "turkce"), (STD, "standard")):
    es.indices.delete(index=ix, ignore_unavailable=True)
    ayar = {"number_of_shards": 1, "number_of_replicas": 0}
    if an == "turkce":
        ayar["analysis"] = {"filter": FILTRE, "analyzer": {"turkce": {"type": "custom", "tokenizer": "standard",
                            "filter": ["apostrophe", "turkish_lowercase", "turkish_stop", "turkish_stemmer"]}}}
    es.indices.create(index=ix, settings=ayar, mappings={"dynamic": "strict", "properties": {
        "olay_zamani": {"type": "date"}, "haber_id": {"type": "keyword"}, "kaynak": {"type": "keyword"},
        "kategori": {"type": "keyword"}, "konu": {"type": "keyword"},
        "baslik": {"type": "text", "analyzer": an}, "metin": {"type": "text", "analyzer": an}}})

con = duckdb.connect()
con.sql("LOAD httpfs")
con.sql(f"CREATE SECRET (TYPE S3, KEY_ID '{S3_ANAHTAR}', SECRET '{S3_GIZLI}', ENDPOINT 's3:8333', URL_STYLE 'path', USE_SSL false, REGION 'us-east-1')")
# Delta klasörü doğrudan glob'lanırsa eski sürümün dosyaları da okunur (A10: iki sürüm). Bu yüzden A10'un tek sürümlük
# temiz Parquet kopyası okunur.
satirlar = con.sql(f"""SELECT olay_zamani, haber_id, kaynak, kategori, konu, baslik, metin
                       FROM read_parquet('s3://islenmis/a10_deney_parquet/*.parquet')
                       ORDER BY olay_zamani DESC LIMIT {a.adet}""").fetchall()
ALAN = ["olay_zamani", "haber_id", "kaynak", "kategori", "konu", "baslik", "metin"]
olcum = []


def kaydet(ne, sonuc, birim, nasil, kac=1):
    olcum.append([datetime.date.today().isoformat(), "A12", ne, kac, sonuc, birim, f"{len(satirlar)} haber (en yeni)", f"araclar/a12_arama.py · {nasil}"])
    print(f"  {ne:70s} {sonuc} {birim}")


def belge(ix):
    for s in satirlar:
        d = {k: v for k, v in zip(ALAN, s) if v is not None}
        kimlik = hashlib.sha1("|".join(map(str, s)).encode()).hexdigest()[:20]
        d["olay_zamani"] = d["olay_zamani"].isoformat() if d["olay_zamani"].tzinfo else d["olay_zamani"].isoformat() + "Z"
        yield {"_index": ix, "_id": kimlik, "_source": d}


for ix in (TR, STD):
    t0 = time.time()
    helpers.bulk(es, belge(ix), chunk_size=2000)
    es.indices.refresh(index=ix)
    kaydet(f"indeksleme süresi · {ix}", f"{time.time()-t0:.1f}", "s", "bulk")
    es.indices.forcemerge(index=ix, max_num_segments=1)
    kaydet(f"indeks boyutu · {ix}", f"{es.indices.stats(index=ix)['_all']['total']['store']['size_in_bytes']/1e6:.1f}", "MB",
           f"{es.count(index=ix)['count']} belge")
t0 = es.count(index=TR)["count"]
helpers.bulk(es, belge(TR), chunk_size=2000)
es.indices.refresh(index=TR)
kaydet("aynı haberler ikinci kez yüklenince belge artışı", es.count(index=TR)["count"] - t0, "belge", "belirlenimci _id → üzerine yazma")

print("sorgu · Türkçe ↔ standard")
for q in ["ihracat", "ihracatımızdan", "seçimlerden", "depremlerin", "İklim", "iklimdeki", "faizlerimizden", "hastaneler", "sınavımızdan", "maçlar"]:
    n = {ix: ara(ix, q)["hits"]["total"]["value"] for ix in (TR, STD)}
    tok = {ix: [t["token"] for t in es.indices.analyze(index=ix, field="metin", text=q)["tokens"]] for ix in (TR, STD)}
    kaydet(f"sonuç sayısı · {q} · Türkçe / standard", f"{n[TR]} / {n[STD]}", "haber", f"belirteç {tok[TR]} / {tok[STD]}")
# Gerçek: konusu ihracat olan ya da metninde ihracat kökü geçen haberler
gercek = sum(1 for s in satirlar if "ihracat" in ((s[5] or "") + (s[6] or "")).replace("İ", "i").lower())
kaydet("referans · başlık/metninde 'ihracat' kökü geçen haber", gercek, "haber", "Python alt dizgi sayımı")

t = es.search(index=TR, size=0, track_total_hits=True, query={"match": {"metin": "ihracatımızdan"}}, aggs={
    "kaynak": {"terms": {"field": "kaynak"}}, "kategori": {"terms": {"field": "kategori"}},
    "saat": {"date_histogram": {"field": "olay_zamani", "fixed_interval": "1h"}}})
print("toplama:", {k: {b.get("key_as_string", b["key"]): b["doc_count"] for b in v["buckets"]} for k, v in t["aggregations"].items()})
kaydet("toplama sorgusu · ihracatımızdan → kaynak dağılımı", " / ".join(f"{b['key']} {b['doc_count']}" for b in t["aggregations"]["kaynak"]["buckets"]), "haber", "terms + date_histogram")

for ad, f in [("arama", lambda: ara(TR, "ihracatımızdan", 10)),
              ("toplama", lambda: es.search(index=TR, size=0, request_cache=False, query={"match": {"metin": "ihracatımızdan"}}, aggs={"k": {"terms": {"field": "kategori"}}}))]:
    s = []
    for _ in range(100):
        x = time.perf_counter(); f(); s.append((time.perf_counter() - x) * 1000)
    s.sort()
    kaydet(f"{ad} süresi p50 / p99", f"{s[50]:.1f} / {s[98]:.1f}", "ms", "100 sorgu", 100)
with open("/kit/kanit/olcumler.csv", "a", newline="", encoding="utf-8") as f:
    csv.writer(f, lineterminator="\n").writerows(olcum)
