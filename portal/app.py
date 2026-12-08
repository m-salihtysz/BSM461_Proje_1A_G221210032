# -*- coding: utf-8 -*-
"""Haber portalı — Elasticsearch araması + MongoDB akış sonuçları.   docker compose --profile portal up -d --build → http://localhost:8000

Neden böyle:
  * K6: ES durunca istemci 25–35 s askıda kalıyordu (ad çözümleme zaman aşımına dahil değil). Her depo çağrısı bu yüzden
    ayrı iş parçacığında ve 2 s sınırla yapılır; aşılırsa 503 + açık ileti döner, portalın kalanı çalışır.
  * Tek HTML dosyası: derleme adımı yok, README'den tek komutla kalkar.
"""
import os
from concurrent.futures import ThreadPoolExecutor, TimeoutError as Asim
from datetime import datetime, timedelta, timezone
from elasticsearch import Elasticsearch
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from pymongo import MongoClient

SINIR_S = 2.0
es = Elasticsearch(os.environ.get("ES_ADRES", "http://elasticsearch:9200"), request_timeout=SINIR_S, max_retries=0)
vt = MongoClient(os.environ.get("MONGO_ADRES", "mongodb://mongo:27017"), serverSelectionTimeoutMS=int(SINIR_S * 1000)).bsm461
havuz = ThreadPoolExecutor(16)      # ponytail: askıdaki çağrı iş parçacığını DNS bitene dek tutar; çok kullanıcıda devre kesici gerekir
app = FastAPI(title="BSM 461 Haber Portalı")


def sinirli(is_, depo):
    try:
        return havuz.submit(is_).result(timeout=SINIR_S)
    except Asim:
        raise HTTPException(503, f"{depo} şu an yanıt vermiyor")
    except Exception as e:                       # bağlantı hatası vb.: ayrıntı günlüğe, kullanıcıya genel ileti
        print(f"{depo} hatası: {e!r}", flush=True)
        raise HTTPException(503, f"{depo} şu an kullanılamıyor")


@app.get("/")
def ana():
    return FileResponse("index.html")


@app.get("/api/news")
def news(q: str = Query("", max_length=200), kategori: str = Query("", max_length=40), offset: int = Query(0, ge=0, le=5000)):
    sorgu = {"multi_match": {"query": q, "fields": ["baslik", "metin"]}} if q else {"match_all": {}}
    filtre = {"term": {"kategori": kategori}} if kategori else None
    siralama = ["_score", {"olay_zamani": "desc"}] if q else [{"olay_zamani": "desc"}]
    r = sinirli(lambda: es.search(
        index="haberler", query=sorgu, post_filter=filtre, from_=offset, size=20, sort=siralama, track_total_hits=True,
        aggs={"kategori": {"terms": {"field": "kategori", "size": 20}}, "tum": {"filter": {"match_all": {}}}}), "Arama")
    kat = {b["key"]: b["doc_count"] for b in r["aggregations"]["kategori"]["buckets"]}
    return {
        "toplam": r["hits"]["total"]["value"],
        "tum_toplam": r["aggregations"]["tum"]["doc_count"],
        "sure_ms": r["took"],
        "haberler": [h["_source"] for h in r["hits"]["hits"]],
        "kategoriler": kat,
        "tum_kategoriler": kat,
    }


@app.get("/api/gundem")
def gundem():
    def oku():
        son = vt.gundem.find_one({"pencere_son": {"$lte": datetime.now(timezone.utc) + timedelta(minutes=1)}}, sort=[("pencere_son", -1)])
        if not son:
            return {"pencere_son": None, "konular": []}
        k = vt.gundem.find({"pencere_son": son["pencere_son"]}, {"_id": 0, "konu": 1, "sayi": 1}).sort("sayi", -1).limit(10)
        return {"pencere_son": son["pencere_son"].isoformat() + "Z", "konular": list(k)}
    return sinirli(oku, "Gündem")


@app.get("/api/uyarilar")
def uyarilar():
    return sinirli(lambda: [{"kategori": u["kategori"], "oran": round(u["oran"], 2), "sayi": u["sayi"], "tespit": u["tespit"].isoformat() + "Z"}
                            for u in vt.uyarilar.find().sort("tespit", -1).limit(10)], "Uyarılar")
