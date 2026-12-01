# BSM 461 Dönem Projesi — Türkçe haber akışı (Şablon 4)

Grup kodu **G231210017** · şube 2A · Kafka → Spark (toplu + akış) → Delta / MongoDB / Elasticsearch.
Rapor metni: [docs/rapor-taslak.md](docs/rapor-taslak.md) · ölçümler: [kanit/olcumler.csv](kanit/olcumler.csv) · kitin özgün README'si: [docs/kit-README.md](docs/kit-README.md)

## 0. Gereksinimler
- Docker Desktop, Docker'a en az 5 GB bellek (bkz. docs/kit-README.md), ~5 GB boş disk. Python kurmak gerekmez; komutlar kapsayıcılarda çalışır
  (yalnızca grafik çizmek için yerelde `pandas` + `matplotlib`).
- **Aynı anda tek `spark-submit`** çalıştırın (her biri ~1 GB). Elasticsearch'ü yalnızca adım 6'da açın.
- Windows: komutları PowerShell'de çalıştırın; Git Bash'te önce `export MSYS_NO_PATHCONV=1`. Kitin `.gitattributes`'u `bin/spark-submit`'i LF tutar.

**Kitte değiştirdiklerimiz** (`docker-compose.yml`): S3 sağlık denetimi `localhost` → `127.0.0.1` (Windows IPv6) · Kafka dış portu `9094:9092` ·
Spark imajı `spark.Dockerfile` ile (kitinki + pymongo) · `akis-durum` birimi (akış checkpoint'i). `araclar/`'a eklenenler: `patlama.py`,
`akis_dogrula.py`, `a9_mongo_olcum.py`, `a12_arama.py`. Üretici değiştirilmedi.

## 1. Ortam
```
git clone https://github.com/yonzbro/BSM461_Proje_2A_G231210017
cd BSM461_Proje_2A_G231210017
docker compose --profile servis up -d --build
docker compose exec araclar python araclar/dogrula.py
docker compose exec spark spark-submit is/dogrula_spark.py
```
İlk seferde imajlar ve Spark kütüphaneleri iner.

## 2. Veri (depoda yok, aynı kod aynı veriyi üretir — tarihler çalıştırılan güne göre kayar)
```
docker compose exec araclar python araclar/uretici.py --grup G231210017 --sablon haber --toplu 5000000 --gun 14
```

## 3. Toplu hat
```
docker compose exec spark spark-submit is/toplu_is.py --sablon haber     # temizleme, Delta, Toplu 1-2, explain-1
docker compose exec spark spark-submit is/a8_olcum.py                    # explain-2, performans, X eşiği (akış bunu OKUR: zorunlu)
docker compose exec spark spark-submit is/a10_delta.py --adim duzelt     # Delta ikinci yazma, DESCRIBE HISTORY, versionAsOf
docker compose exec spark spark-submit is/a10_delta.py --adim hazirla    # tek sürümlük Parquet kopyası (adım 6 bunu okur)
python analiz/grafikler.py                                               # yerelde: analiz/grafikler/*.png
```
Spark UI: `... is/toplu_is.py --sablon haber --atla-yazma --bekle 600` → http://localhost:4040.
Diğer ölçümler: `is/a6_bicim.py`, `is/a6_kirli.py`, `is/a7_bolum.py`, `analiz/olcek.py`.

## 4. Akış hattı
```
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic haberler --partitions 4
# 1. terminal
docker compose exec araclar python araclar/uretici.py --grup G231210017 --sablon haber --hiz 100
# 2. terminal (Ctrl+C ile durur; yeniden çalıştırınca kaldığı yerden sürer)
docker compose exec spark spark-submit is/akis.py
# 3. terminal: yapay kategori patlaması → uyarı
docker compose exec araclar python araclar/patlama.py --kategori spor
```
Konu zaten varsa: önce `--delete --topic haberler`, birkaç saniye bekleyip `--create`; akışı baştan almak için
`docker compose exec spark rm -rf /akis-durum/akis1 /akis-durum/akis2`.

Sonuçlar:
```
docker compose exec mongo mongosh --quiet bsm461 --eval "const s=db.gundem.find({pencere_son:{\$lte:new Date(Date.now()+60000)}}).sort({pencere_son:-1}).limit(1).toArray()[0].pencere_son; db.gundem.find({pencere_son:s}).sort({sayi:-1}).limit(10).forEach(d=>print(d.konu,d.sayi))"
docker compose exec mongo mongosh --quiet bsm461 --eval "db.uyarilar.find().sort({tespit:-1}).limit(5).forEach(d=>print(d.kategori,d.oran,d.tespit))"
docker compose exec araclar python araclar/akis_dogrula.py      # üretici durduktan sonra: Kafka ↔ Mongo farkı 0 / 0 olmalı
```
(PowerShell'de `\$lte` yerine `` `$lte `` yazın.)

## 5. Deneyler
```
docker compose exec spark spark-submit is/watermark_deneyi.py --konu hwm --sure 620 --ad kart   # aynı anda: uretici … --konu hwm --sure 540 [--gec-orani 0.3]
docker compose exec araclar python araclar/a9_mongo_olcum.py            # --buyut: 30 günlük sentetik kopya
python analiz/akis_ozet.py kanit/akis-progress-uyari.jsonl
```
Kırılma deneylerinin komutları ve çıktıları: `kanit/kirilma-K*.log`.

## 6. Arama
```
docker compose --profile arama up -d elasticsearch
docker compose exec araclar python araclar/a12_arama.py                          # indeksle, Türkçe ↔ standard karşılaştır
docker compose exec araclar python araclar/a12_arama.py --sorgu "ihracatımızdan"
```

## 7. Portal (isteğe bağlı; adım 4 ve 6'dan sonra)
```
docker compose --profile arama --profile servis --profile portal up -d --build
```
http://localhost:8000 — arama (Elasticsearch), gündem ve uyarılar (MongoDB). Bellek darsa akış ile ES'i aynı anda açmadan önce başka kapsayıcıları durdurun.

## Rapor ve sunum PDF'i
`bash docs/pdf_uret.sh` (pandoc + Edge) → `docs/BSM461_Proje_2A_G231210017.pdf` ve `…_sunum.pdf`.

## Kanıt haritası (`kanit/`)
`ortam.png` · `senaryo.txt` · `olcumler.csv` (bütün ölçümler) · `explain-1/2.txt` · `delta-history.txt` · `akis-progress-*.jsonl`
(Spark akış ilerleme kayıtları) · `uyari-gecikmesi.txt` · `kirilma-K1…K7-*.log`, `kirilma-a6-cache-oom.log`, `kirilma-a10-update-bellek.md`
