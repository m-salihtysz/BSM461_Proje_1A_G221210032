# Türkçe Haber Akışı Analitiği

**BSM 461 Büyük Veriye Giriş · Dönem Projesi · Şablon 4 (Metin / haber akışı)**
Grup kodu **G221210032** · Şube **1A** · Sakarya Üniversitesi, 2026–2027 Güz
Üyeler: Talha Göneç (G221210032) · Mehmet Salih Tüysüz (G231210017) · Yunus Suntay (G231210039)

Saniyede yüzlerce Türkçe haberin aktığı bir haber toplayıcı için uçtan uca büyük veri hattı: haberler Kafka'ya girer, Spark
canlı akışta gündemi ve kategori patlamalarını, geçmiş veride kaynak ve konu eğilimlerini hesaplar; sonuçlar MongoDB'de,
haberler Türkçe analizörlü Elasticsearch'te aranır. Her karar ölçümle verildi, sistem bilerek kırılarak sınandı.

| | |
|---|---|
| Rapor | [docs/rapor-taslak.md](docs/rapor-taslak.md) (PDF: `bash docs/pdf_uret.sh`) |
| Ölçümler | [kanit/olcumler.csv](kanit/olcumler.csv): rapordaki her sayının kaynağı |
| Senaryo kartı | [kanit/senaryo.txt](kanit/senaryo.txt) |
| Ekip için özet | [EKIP-REHBERI.md](EKIP-REHBERI.md) |
| Kitin özgün README'si | [docs/kit-README.md](docs/kit-README.md) |

---

## 1. Ne soruyoruz?

| | Soru | Nerede yanıtlanıyor |
|---|---|---|
| Akış 1 | Son 1 saatte başlıklarda en çok geçen 10 konu (dakikada bir güncellenir) | `is/akis.py` → MongoDB `gundem` |
| Akış 2 | Bir kategorinin dakikalık haber hızı normalin X katını aşınca uyarı | `is/akis.py` → MongoDB `uyarilar` |
| Toplu 1 | Kaynak türüne göre haber hacmi ve kategori dağılımı | `is/toplu_is.py` → `analiz/cikti/` |
| Toplu 2 | Gündem konularının günler ve saatler boyunca seyri | `is/toplu_is.py` → `analiz/cikti/` |

**Senaryo kartımız** (`araclar/senaryo.py --grup G221210032`): ortalama 600 haber/s, en yoğun saatte 8 katı · uyarı en geç
600 s · haberlerin %1'i en fazla 2 dakika geç gelir · **hiçbir olay kaybolmamalı** · ham veri 30 gün · servis p99 ≤ 2.000 ms.

## 2. Mimari

```mermaid
flowchart LR
    U["① Olay kaynağı<br/>uretici.py<br/>--grup G221210032"]
    K[("②③ Kafka 4.0<br/>konu: haberler<br/>4 bölüm · anahtar: kaynak")]
    A["④ Spark Structured Streaming<br/>is/akis.py<br/>pencere + watermark + tekrar ayıklama"]
    M[("⑦ MongoDB 7<br/>gundem · kategori_hizi · uyarilar")]
    S[("⑤ S3 (SeaweedFS)<br/>s3://ham/haber/tarih=…/<br/>ham JSON")]
    T["⑥ Spark toplu<br/>is/toplu_is.py<br/>temizle · join · topla"]
    D[("Delta Lake<br/>s3a://tablolar/haber<br/>tarih bölümlü · gzip")]
    E[("⑦ Elasticsearch 8<br/>Türkçe analizör")]
    P["⑧ Portal<br/>FastAPI · localhost:8000"]
    C[/"kaynaklar.csv<br/>(boyut tablosu)"/]

    U -- "acks=all · idempotent" --> K --> A -- "idempotent upsert" --> M --> P
    U -- "--toplu (geçmiş)" --> S --> T --> D --> E --> P
    C --> T
    D -. "kategori payları (X eşiği)" .-> A
```

Üst yol **canlı** ("şu an ne oluyor?"), alt yol **geçmiş** ("30 günde ne oldu?"). İki yol iki yerde birleşir: konu çıkarma
kuralı ikisinde de aynıdır (`is/haber_ortak.py`) ve akışın "normal hız" ölçüsünü toplu yol hesaplar.

| # | Bileşen | Sürüm | Görevi | Neden bu |
|---|---|---|---|---|
| ①② | Kitin üreticisi + Kafka istemcisi | – | Haberleri üretir, `acks=all` ile gönderir | Kartta kayıp sınırı sıfır |
| ③ | Apache Kafka (KRaft) | 4.0.0 | Tampon ve tekrar okunabilir günlük | Spark dursa bile haber kaybolmaz |
| ④⑥ | Apache Spark | 3.5.3 | Akış ve toplu hesaplama, aynı DataFrame API'si | Tek motor, olay zamanı + watermark desteği |
| ⑤ | SeaweedFS (S3 uyumlu) | 4.48 | Ham ve işlenmiş dosyalar | Ucuz, büyüyen nesne deposu |
| ⑥ | Delta Lake | 3.2.1 | Temiz tablo, sürüm geçmişi | Yarıda kesilen yazma tabloyu bozmaz |
| ⑦ | MongoDB | 7.0 | Akış sonuçları | Anahtar + sıralı ilk-N erişimi, koşullu upsert |
| ⑦ | Elasticsearch | 8.15.3 | Türkçe arama | "ihracatımızdan" araması "ihracat"ı bulmalı |
| ⑧ | FastAPI + tek HTML | – | Arama, gündem, uyarı panelleri | Derleme adımı yok, tek komutla kalkar |

Tek makine sadeleştirmeleri (tek Kafka düğümü, tek kopya, güvenlik kapalı) ve üretimde olması gerekenler: rapor §3.

## 3. Sıfırdan çalıştırma

### 3.0 Gereksinimler
- Docker Desktop ve Docker'a **en az 5 GB bellek** (Elasticsearch ile 7 GB), ~5 GB boş disk. Python kurmak gerekmez;
  komutlar kapsayıcılarda çalışır (grafikler için yerelde `pandas` + `matplotlib`).
- **Aynı anda tek `spark-submit`** çalıştırın (her biri ~1 GB). Elasticsearch'ü yalnızca adım 3.5'te açın.
- Windows: komutlar PowerShell içindir. Git Bash kullanıyorsanız önce `export MSYS_NO_PATHCONV=1`.

### 3.1 Ortam
```
git clone https://github.com/m-salihtysz/BSM461_Proje_1A_G221210032
cd BSM461_Proje_1A_G221210032
docker compose --profile servis up -d --build
docker compose exec araclar python araclar/dogrula.py
docker compose exec spark spark-submit is/dogrula_spark.py
```
İlk seferde imajlar ve Spark kütüphaneleri iner (~5 dk). İki doğrulama da ✅ vermeli.

### 3.2 Veri
Ham veri depoda yoktur; aynı grup kodu aynı veriyi üretir (tarihler çalıştırılan güne göre kayar).
```
docker compose exec araclar python araclar/uretici.py --grup G221210032 --sablon haber --toplu 5000000 --gun 30
```

### 3.3 Toplu hat
```
docker compose exec spark spark-submit is/toplu_is.py --sablon haber     # temizle → Delta → Toplu 1-2 → explain-1
docker compose exec spark spark-submit is/a8_olcum.py                    # explain-2, performans, X eşiği (akış bunu OKUR)
docker compose exec spark spark-submit is/a10_delta.py --adim duzelt     # Delta ikinci yazma, DESCRIBE HISTORY, versionAsOf
docker compose exec spark spark-submit is/a10_delta.py --adim hazirla    # tek sürümlük Parquet kopyası (3.5 bunu okur)
python analiz/grafikler.py                                               # yerelde: analiz/grafikler/*.png
```
Spark UI için: `docker compose exec spark spark-submit is/toplu_is.py --sablon haber --atla-yazma --bekle 600` → http://localhost:4040

### 3.4 Akış hattı
```
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic haberler --partitions 4
```
Üç ayrı terminalde:
```
docker compose exec araclar python araclar/uretici.py --grup G221210032 --sablon haber --hiz 100
docker compose exec spark spark-submit is/akis.py
docker compose exec araclar python araclar/patlama.py --kategori spor          # yapay kategori patlaması → uyarı
```
`akis.py` `Ctrl+C` ile durur, yeniden çalıştırılınca kaldığı yerden sürer. Sonuçlar:
```
docker compose exec mongo mongosh --quiet bsm461 --eval "db.uyarilar.find().sort({tespit:-1}).limit(5).forEach(d=>print(d.kategori,d.oran,d.tespit))"
docker compose exec araclar python araclar/akis_dogrula.py     # üretici durunca: Kafka ↔ Mongo farkı 0 / 0 olmalı
```
Akışın durumu (checkpoint) S3'te, `s3a://islenmis/akis-durum/` altında durur; kapsayıcı yeniden başlasa da kaybolmaz.
Baştan saymak için konuyu silip yeniden oluşturun (`--delete --topic haberler`, ardından `--create`) ve akışı yeni bir checkpoint
yoluyla başlatın: `docker compose exec spark spark-submit is/akis.py --checkpoint s3a://islenmis/akis-durum-2`.

### 3.5 Arama
```
docker compose --profile arama up -d elasticsearch
docker compose exec araclar python araclar/a12_arama.py                            # iki indeks: Türkçe ↔ standard
docker compose exec araclar python araclar/a12_arama.py --sorgu "ihracatımızdan"
```

### 3.6 Portal
```
docker compose --profile arama --profile servis --profile portal up -d --build
```
http://localhost:8000: arama (Elasticsearch), gündem ve uyarılar (MongoDB). Bellek darsa önce akışı durdurun.

### 3.7 Ölçüm ve deney betikleri
| Betik | Ölçtüğü |
|---|---|
| `analiz/veri_tani.py`, `analiz/olcek.py` | Veri tanıma, ölçek hesabı (Z1) |
| `is/a6_bicim.py`, `is/a6_kirli.py` | Biçim/kodek (Z2), kirli veri (Z10) |
| `is/a7_bolum.py` | Bölüm anahtarı ve sıcak nokta (Z3) |
| `is/watermark_deneyi.py` | Watermark adayları yan yana (Z8) |
| `araclar/a9_mongo_olcum.py` | Servis sorgusu p50/p99 (Z6) |
| `analiz/akis_ozet.py` | Akış ilerleme kayıtlarının özeti |

Akış deneyleri ve kırılmalar `deneyler/` altında, Git Bash ile çalıştırılır (her biri kendi Kafka konusunu ve Mongo
veritabanını kullanır; aynı anda tek deney):

| Komut | Ne yapar | Çıktı |
|---|---|---|
| `bash deneyler/checkpoint.sh` | Yerel ↔ S3 checkpoint, 1 s ↔ 10 s tetik, 3'er tur (600 haber/s) | `kanit/akis-progress-cfg-*.jsonl` |
| `bash deneyler/watermark.sh` | Altı watermark adayı yan yana, kart oranı ve %30 geç | `kanit/olcumler.csv` |
| `bash deneyler/uyari.sh` | 600 haber/s + 7 kategori patlaması → uyarı gecikmesi | `kanit/uyari-gecikmesi.txt` |
| `bash deneyler/kirilma.sh K1` · `K2` · `K3` · `K5` | Kafka durur · S3 durur · 8× tepe · akışa `kill -9`; sonunda Kafka ↔ Mongo karşılaştırması | `kanit/kirilma-K*.log` |
| `bash deneyler/kirilma_k7.sh` | Yazma ortasında `kill -9`: Delta ↔ Parquet | `kanit/kirilma-K7-delta-ctrlc.log` |
| `bash deneyler/arama_k6.sh` | Arama ölçümü + Elasticsearch durur → portal | `kanit/kirilma-K6-es.log` |

## 4. Kitte değiştirdiklerimiz
| Dosya | Değişiklik | Neden |
|---|---|---|
| `docker-compose.yml` | S3 sağlık denetimi `localhost` → `127.0.0.1` | Windows'ta kapsayıcı içi `localhost` IPv6'ya çözülüyor, SeaweedFS yalnızca IPv4 dinliyor |
| `docker-compose.yml` | Kafka dış portu `9094:9092` | Aynı makinedeki başka bir Kafka 9092'yi tutuyordu; kapsayıcı içi adresler aynı |
| `docker-compose.yml`, `spark.Dockerfile` | Spark imajına `pymongo` | Uyarının ilk tespit anı için `$setOnInsert` gerekiyor |
| `docker-compose.yml` | `akis-durum` birimi, `portal` servisi | Watermark deneyinin yerel checkpoint'i (asıl akış S3'te); portal yalnızca `127.0.0.1`'de |
| `araclar/` | `patlama.py`, `akis_dogrula.py`, `a9_mongo_olcum.py`, `a12_arama.py` | Deney ve ölçüm araçları. Üretici değiştirilmedi |

## 5. Depo düzeni
```
is/        Spark işleri: toplu_is.py, akis.py, haber_ortak.py (ortak tanımlar), a6–a10 ölçümleri
araclar/   Kitin üreticisi ve doğrulayıcıları + bizim deney araçlarımız
analiz/    Ölçek hesabı, grafikler, küçük sonuç tabloları (cikti/)
portal/    FastAPI + index.html
docs/      Rapor, sunum, omurga şeması, PDF betiği, yönerge
deneyler/  Akış deneyleri ve kırılma betikleri (checkpoint, watermark, uyarı, K1–K7)
kanit/     olcumler.csv, senaryo.txt, explain-*.txt, delta-history.txt, akış ilerleme kayıtları, kırılma günlükleri
```
