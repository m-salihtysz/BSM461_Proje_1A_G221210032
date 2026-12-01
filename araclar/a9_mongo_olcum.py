# -*- coding: utf-8 -*-
"""A9 · Z6 — üç erişim deseninin indeksi, planı ve p50/p99 süresi (kart: p99 ≤ 200 ms).

  docker compose exec araclar python araclar/a9_mongo_olcum.py
Neden: indeksler SORGUYA göre (H8): eşitlik alanı önce, sıralama alanı sonra. Aynı sorgu indekssiz de ölçülür.
"""
import csv, datetime, sys, time
sys.path.insert(0, "/kit/araclar")
from pymongo import MongoClient
from ortak import MONGO_ADRES

N = 200
ist = MongoClient(MONGO_ADRES)
vt, EK = ist.bsm461, ""
if "--buyut" in sys.argv:            # servis deposu büyüyünce p99 tutar mı? AYRI veritabanında 30 günlük sentetik gündem/hız belgesi
    vt, EK = ist.olcek, " · 30 günlük sentetik kopya"
    ist.drop_database("olcek")
    t = datetime.datetime.now(datetime.timezone.utc).replace(second=0, microsecond=0, tzinfo=None)
    konular, kategoriler = ist.bsm461.gundem.distinct("konu"), ist.bsm461.kategori_hizi.distinct("kategori")
    for g in range(30):
        dk = [t - datetime.timedelta(days=g, minutes=i) for i in range(1440)]
        vt.gundem.insert_many([{"_id": f"{d.isoformat()}|{k}", "pencere": d - datetime.timedelta(hours=1), "pencere_son": d, "konu": k,
                                "sayi": hash((d, k)) % 5000} for d in dk for k in konular], ordered=False)
        vt.kategori_hizi.insert_many([{"_id": f"{d.isoformat()}|{k}", "pencere": d, "kategori": k, "sayi": hash((d, k)) % 900}
                                      for d in dk for k in kategoriler], ordered=False)
    vt.uyarilar.insert_many([{"_id": str(i), "kategori": "spor", "tespit": t - datetime.timedelta(minutes=i)} for i in range(43200)])
son = vt.gundem.find_one({"pencere_son": {"$lte": datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(minutes=1)}}, sort=[("pencere_son", -1)])["pencere_son"]
SORGU = {
    "gündem: son pencerenin ilk 10 konusu": (vt.gundem, {"pencere_son": son}, [("sayi", -1)], 10, [("pencere_son", -1), ("sayi", -1)]),
    "son 20 uyarı": (vt.uyarilar, {}, [("tespit", -1)], 20, [("tespit", -1)]),
    "bir kategorinin son 60 dakikası": (vt.kategori_hizi, {"kategori": "spor"}, [("pencere", -1)], 60, [("kategori", 1), ("pencere", -1)]),
}
satir = []
for ad, (k, filtre, sira, sinir, indeks) in SORGU.items():
    for durum in ("indekssiz", "indeksli"):
        k.drop_indexes() if durum == "indekssiz" else k.create_index(indeks)
        sure = []
        for _ in range(N):
            t0 = time.perf_counter()
            list(k.find(filtre).sort(sira).limit(sinir))
            sure.append((time.perf_counter() - t0) * 1000)
        sure.sort()
        e = k.find(filtre).sort(sira).limit(sinir).explain()["executionStats"]
        plan = str(e["executionStages"])
        tur = "IXSCAN" if "IXSCAN" in plan else "COLLSCAN"
        satir.append([datetime.date.today().isoformat(), "A9", f"{ad} · {durum}{EK} · p50 / p99", N, f"{sure[N//2]:.2f} / {sure[int(N*.99)]:.2f}", "ms",
                      f"{k.estimated_document_count()} belge", f"araclar/a9_mongo_olcum.py · {tur} · incelenen belge {e['totalDocsExamined']} · dönen {e['nReturned']}"])
        print(satir[-1])
with open("/kit/kanit/olcumler.csv", "a", newline="", encoding="utf-8") as f:
    csv.writer(f, lineterminator="\n").writerows(satir)
