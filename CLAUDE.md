# BSM 461 Büyük Veriye Giriş — Dönem Projesi (Şablon 4: Haber)

Bu dosya Claude Code için proje bağlamıdır. Her oturumun başında oku, "Durum" bölümünü güncel tut.

## Proje özeti
- Ders: BSM 461 Büyük Veriye Giriş, Sakarya Üniversitesi, 2026-2027 Güz. Öğretim üyesi: Dr. Öğr. Üyesi Sümeyye Kaynak.
- Ödev yönergesi: `docs/Proje-Odevi.pdf`. Kararlarda her zaman yönergeye bak.
- Görev: başlangıç kiti (Docker: Kafka 4.0 KRaft, S3/SeaweedFS, Spark 3.5 + Delta, Elasticsearch, Kibana, MongoDB) üzerinde uçtan uca büyük veri hattı kurmak. Her kararı **ölçümle** gerekçelendirmek.
- Şablon: **4 — Metin / haber akışı analitiği**. Konu: `haberler`. Alanlar: olay_zamani, haber_id, kaynak, kategori, baslik, metin. Boyut tablosu: kaynaklar.csv (tür, şehir, kuruluş yılı).
- Öne çıkan katman: ters indeks ve Türkçe analiz (Elasticsearch zorunlu). "ihracatımızdan" araması "ihracat" geçen haberi bulmalı.
- Grup kodu: `G221210032` (üç öğrenci numarasının en küçüğü; 2026-12-04'e kadar yanlışlıkla G231210017 kullanıldı → bütün veri ve ölçümler yeni kodla yenilendi). Şube: `1A` (kullanıcı 2026-12-04'te bildirdi).
- Depo: https://github.com/m-salihtysz/BSM461_Proje_1A_G221210032 · rapor: `BSM461_Proje_1A_G221210032.pdf` · sunum: `…_sunum.pdf`.
- Senaryo kartı (`kanit/senaryo.txt`): 600 haber/s · tepe ×8 · uyarı 600 s · geç veri %1, en fazla 2 dk · **hiçbir olay kaybolmamalı** · saklama 30 gün · servis p99 2.000 ms. Toplu veri: 5.000.000 haber / 30 gün.
- Depo adı: `BSM461_Proje_<şube>_<grupkodu>` (açık/public).
- **Teslim: 11 Aralık 2026 Cuma 23.59.** Geç teslim kabul edilmez. `git tag teslim` + push, commit kimliği rapor kapağına yazılır.

## Mimari
```
uretici.py ──▶ Kafka (haberler) ──▶ Spark Structured Streaming ──▶ MongoDB (gündem, kategori hızı)
   │                                          │
   └──▶ S3 ham JSON ──▶ Spark toplu ──▶ Delta tablolar
                                    └──▶ Elasticsearch (Türkçe analizör)
                                                   ▼
                            Portal (FastAPI + React) — portal/
```

## Sorular (2026-11-23 kabul edildi — ayrıntı `docs/rapor-taslak.md` §2)
- Akış 1: Son 1 saatte başlıklarda en çok geçen 10 konu (1 sa kayan pencere, dakikada bir güncelleme).
- Akış 2: Kategori başına dakikalık haber hızı normalin X katını aşınca uyarı (≤ 5 s). X toplu veriden ölçülecek, uydurulmayacak.
- Toplu 1: Kaynak türüne göre (kaynaklar.csv join) hacim ve kategori dağılımı.
- Toplu 2: Gündem konularının günler/saatler boyunca seyri.

Ders notları: `docs/ders-notlari/H01–H06.pdf` (H07 BSM 461 notu yok; Downloads'taki H07 başka derse ait) (yerel, gitignore) · kararlara giren ölçütlerin özeti `docs/ders-notlari-ozet.md` — her kararda önce buna bak, atıfı "H3 §11" biçiminde ver.
Rapor taslağı: `docs/rapor-taslak.md` (Bölüm 6 başlıklarıyla; her adımda ilgili bölüm doldurulur).

## Portal
- Mehmet Salih'in önceki projesi "AI-Destekli-Haber-Portali" uyarlanıyor (FastAPI + React/Vite/Tailwind). Rapordaki YZ ve katkı beyanında bu kökeni belirt.
- CollectAPI **kaldırılacak**. Veri yalnızca kitin üreticisinden gelir.
- Endpoint'ler: `/api/news?q=&kategori=` (Elasticsearch araması), `/api/gundem` (MongoDB akış sonuçları), `/api/analiz` (toplu sonuçlar, isteğe bağlı).
- Gemini özeti varsayılan olarak **kapalı**; anahtar yoksa sistem sorunsuz çalışmalı.
- Portal `docker-compose.yml`'ye `--profile portal` ile eklenir. Sabit `localhost:8000` yerine ortam değişkeni kullanılır.
- Portal yalnızca Z9 (3 puan) ve sunumdaki canlı gösterime katkı verir. Puanın çoğu hat ve ölçümlerde. Portala fazla zaman harcama.

## Puanlama (öncelik sırası)
Z11 kırılma 20 · Z5 toplu 10 · Z8 akış 10 · Sunum 10 · Z0 mimari 8 · Z3 bölümleme 7 · Z10 veri kalitesi 7 · Z2 biçim 5 · Z7 Delta 5 · Z12+düzen 5 · Z6 servis 4 · Z1 ölçek 3 · Z4 S3 3 · Z9 arama 3

## Kurallar (yönergeden — ihlal etme)
- **Ölçüm kuralı:** "daha hızlı/iyi" diyen her iddianın yanında ölçülmüş bir sayı olmalı. Bütün ölçümler `kanit/olcumler.csv`'ye yazılır (ne, kaç kez, sonuç, birim, veri boyutu). **Ölçülmemiş sayıyı asla yazma veya uydurma** (o bileşen sıfır olur). Bir sayı gerekiyorsa komutu çalıştır ya da kullanıcıdan çalıştırmasını iste.
- Performans karşılaştırmaları en az 3 kez çalıştırılır, ortalaması alınır.
- Ham veri depoya konmaz; üretici komutu `--grup <kod>` ile yazılır.
- README'deki adımlar sıfırdan çalıştırıldığında hat ayağa kalkmalı.
- Var olmayan kaynak veya uydurma alıntı kullanma.
- Kullanıcının grup arkadaşları da her kararı savunabilmeli. Kod yazarken **neden** öyle yapıldığını kısaca açıkla.

## Depo düzeni
```
README.md  docker-compose.yml
is/        Spark işleri (toplu_is.py, akis_iskelet.py …)
analiz/    Python grafik/analiz betikleri
portal/    backend/ (FastAPI) + frontend/ (React)
docs/      yönerge PDF, rapor taslakları
kanit/     ortam.png, senaryo.txt, spark-ui-*.png, explain-*.txt, olcumler.csv, kirilma-deneyi.*
```
Komutlar kit klasöründe çalışır: `docker compose exec araclar python araclar/...`, `docker compose exec spark spark-submit is/...`.

## Adım planı ve durum
Ayrıntılı bitiriş planı: `docs/BITIRIS-PLANI.md`. **2026-12-04:** bütün A3–A14 adımları G221210032 verisiyle yeniden koşuldu (aşağıdaki eski tarihli notların sayıları geçersiz).
Bitenleri [x] yap, tarih ve kısa not ekle.

### Aşama 1 — Başlangıç (22–24 Kas)
- [x] A1 Grup, grup kodu, açık GitHub deposu — 2026-12-04: üyeler Talha Göneç (G221210032), Mehmet Salih Tüysüz (G231210017), Yunus Suntay (G231210039); şube 1A; depo BSM461_Proje_1A_G221210032.
- [x] A2 `docker compose up -d` + `./dogrula.sh --tam` → `kanit/ortam.png` — 2026-11-23: hepsi ✅, `kanit/ortam.png` kaydedildi (PowerShell çıktısı).
- [x] A3 Senaryo kartı → `kanit/senaryo.txt`; veri sözlüğü; 4 kusura birer örnek; 4 soru; KVKK notu — 2026-11-23: `analiz/veri_tani.py` ile 1.502 akış mesajı incelendi, sayılar `kanit/olcumler.csv`'de, metin `docs/rapor-taslak.md`'de. KVKK: kişi adı YOK (118 kalıp kelime) — toplu veride tekrar kontrol edilecek. Önemli bulgular: anahtar=kaynak çarpık (%49,9, bölüm dengesi 1,64); boş haber_id tekrar ayıklamayı bozar; Python `lower()` "İ" sorunu.
- [x] A4 Z1 ölçek hesabı — 2026-11-23: `analiz/olcek.py`; 70,63 GB/gün, 25,78 TB/yıl; ilk tıkanan aktarım + depolama (tam tarama 57,3 sa, disk 5,1 günde dolar); 100×'te tepe 163,5 MB/s > 1 Gb/s. Taslak §4. Eksik: Parquet oranı (A6'dan sonra `--parquet-orani`). Bellek çarpanı 3–5× (H1 §3). H1 §7 eşik tablosu (kullanıcı H01 ders notunu paylaştı) → taslak Tablo 4.2: 1 sa pencere 1–10 GB bandı, 1 gün 10–100 GB, 365 gün > birkaç TB → dağıtık. Ders notları kullanıcıda (H01-ders-notu.pdf); ileride H2–H11 notlarını da kararlara referans için iste.
- [x] A5 Z0 mimari taslağı + garanti tablosu iskeleti — 2026-11-23: taslak §3 (Şekil 3.1, Tablo 3.1 garanti iskeleti H3 §10 biçiminde, Tablo 3.2 sadeleştirmeler). "?" hücreleri ilgili adımlarda dolacak. **Grubun üç üyesinin onayı bekleniyor** (yönerge: üç üye anlaşmış olmalı).

### Aşama 2 — Depolama ve toplu (25–29 Kas)
- [x] A6 (2026-11-23: 5M satır/14 gün; `is/a6_bicim.py` biçim+kodek 3 tur; `is/a6_kirli.py` kirli/tekrar/KVKK; taslak §4, §5.1, §5.2, §10.2. Kararlar: Parquet+gzip, `tarih=` düzeni) `--toplu` üretim; JSON/Parquet boyut ve sorgu süresi; snappy/zstd/gzip; S3 dizin düzeni ve dosya sayısı; kirli veri sayımı
- [x] A7 (2026-11-23: `is/a7_bolum.py`; taslak §6. Kaynak 4,43 sıcak; kaynak+tarih ile ardışık-süre işi 8,68→3,74 s, görev oranı 12,8→1,49; tekrar fazla sayma %0,207 > kart %0,1; CAP yol başına: alım PC/EC, sunum PA/EC) Bölüm anahtarı adayları (kaynak, kategori, tarih); en dolu ÷ ortalama; tuzlama önce/sonra; tekrar eden olay sayısı; CAP/PACELC
- [x] A8 (2026-12-01: `is/a8_olcum.py` + explain-2, şema/budama ölçümü, X=2 & taban≥20; Spark UI Jobs/Stages/Summary görüntüleri `kanit/spark-ui-a8-*.png`, taslak §7. 2026-11-23: `is/toplu_is.py` yeniden yazıldı; explain-1.txt + yorum taslak §7; BHJ 2,211 s ↔ SMJ 5,605 s; kirli veri kararı: işaretle, atma; 3 grafik `analiz/grafikler/`, bulgular §10.3; gündem 3 saatlik bloklar.) Toplu iş: temizleme + kaynaklar.csv join + toplulaştırma; `explain` → `kanit/explain-1.txt` + yorum; Spark UI ekran görüntüsü; performans kararı (3 tekrar); kirli veri kararı; 2 grafik
- [x] A10 (2026-12-01: `is/a10_delta.py`, taslak §5.3; UPDATE v1; kill -9: Delta 4.990.083 satır ↔ Parquet okunamadı) Delta: ikinci yazma, DESCRIBE HISTORY, versionAsOf, Ctrl+C atomiklik deneyi (Delta ile çıplak Parquet karşılaştırması)

### Aşama 3 — Akış, servis, arama (30 Kas–4 Ara)
- [x] A11 (2026-12-01: `is/akis.py`, N=4, watermark 30 dk, yerel checkpoint + RocksDB, K5 0/0; taslak §8) Kafka bölüm sayısı hesabı ve konu yeniden oluşturma; akış işi (pencere, watermark); watermark deneyi (kart oranı ve `--gec-orani 0.3`); yeniden başlatma deneyi; teslim garantisi
- [x] A9 (2026-12-01: taslak §9.1) MongoDB: erişim deseni tablosu, veri modeli, shard anahtarı tartışması
- [x] A12 (2026-12-01: `araclar/a12_arama.py`, "ihracatımızdan" 10.340 ↔ 3.296; taslak §9.2) Elasticsearch: mapping, Türkçe ve standard analizör karşılaştırması (aynı sorgu, sonuç sayısı), arama + toplama sorgusu

### Aşama 4 — Portal ve kırılma (5–7 Ara)
- [x] P1 (2026-12-01: `portal/` sıfırdan FastAPI + tek HTML; eski proje kodu kullanılmadı) Portal backend'i ES/Mongo'ya bağla, CollectAPI'yi kaldır, Gemini isteğe bağlı
- [x] P2 (2026-12-01: compose `portal` profili, 127.0.0.1:8000) Frontend: arama kutusu, gündem paneli; docker-compose `portal` profili
- [x] A14 (2026-12-01: K1–K7, taslak §11) Z11: en az 3 kırılma noktası; deneyler (Kafka stop, S3 stop, tepe yük, geç veri, ES stop → portal) → `kanit/kirilma-deneyi.*`

### Aşama 5 — Bitiriş (8–11 Ara)
- [x] A13 (2026-12-01) Z10 toparlama · A15 Z0 son hâli (sürümler, tek makine sadeleştirmeleri)
- [x] A16 (2026-12-08: rapor başlık sırası §10→§11, tüm tablo/şekil başlıkları, Spark UI ekran görüntüleri, YZ beyanı, katkı beyanı ve kaynakça tamamlandı; `docs/pdf_uret.sh` macOS + Windows uyumlu) Rapor (≤25 sayfa, Bölüm 6 başlıkları), YZ beyanı, katkı beyanı
- [ ] A17 (2026-12-08: Mehmet Salih macOS üzerinde README adımlarıyla sıfırdan kurulumu doğruladı; `chmod +x` düzeltildi; `teslim` etiketi konuldu. EKSİK: SABIS yüklemesi) Sıfırdan çalıştırma denemesi (kodu en az yazan üye yapar); `git tag teslim`; SABIS
- [x] A18 (2026-12-08: `docs/sunum.html` 8 slayt → PDF üretildi) Sunum PDF'i (ilk slayt omurga şeması, 10 dk) + yedek ekran kaydı

## Kararlar günlüğü
(Her önemli kararı tarih, karar, gerekçe ve ölçüm referansıyla buraya ekle.)

**2026-12-04 · Grup kodu düzeltmesi (G231210017 → G221210032, şube 2A → 1A).** Aşağıdaki 2026-11-23 ve 2026-12-01 kayıtlarındaki
SAYILAR eski koda aittir ve geçersizdir; yöntemler aynı kaldı. Yeni kodla kararlar:
- **Kodek Parquet + gzip** (108,0 MB, sorgu 0,742 s — bu veride hem en küçük hem en hızlı).
- **Yazmadan önce `repartition("tarih")`** — 30 günlük veride `partitionBy` yazması OOM verdi (kanit/kirilma-a6-yazma-oom.log).
- **Checkpoint S3'te, Akış 2 tetiği 10 s** (eskisi yerel disk + 1 s). S3 yığın p50 4,93 s ↔ yerel 1,57 s, ama kart 600 s; S3 dayanıklı. Bedel K2: S3 60 s durunca akış 89 s bekledi, 0/0.
- **Watermark 3 dk** (eskisi 30 dk). Sıfır kayıp alt sınırı 120 s (110 s %30 geçte 4 olay kaçırdı) + 1 dk pay.
- **X = 2, taban ≥ 20** (değişmedi; 30 günde 0 yanlış uyarı). **Kafka N = 4** (en dolu %45,0; bir bölüm boş).
- **Z1 dürüst sonuç:** 30 gün Parquet 33 GB → kartın 1× ölçeği tek makineye sığar; dağıtık gerekçesi büyüme + sıfır kayıp.
- Deney betikleri depoda: `deneyler/` (checkpoint, watermark, uyarı, kırılma K1–K7).

- **2026-11-23 · S3 sağlık denetimi `localhost` → `127.0.0.1`** (docker-compose.yml). Windows'ta kapsayıcı içinde `localhost` önce `::1`'e çözülüyor; SeaweedFS yalnızca IPv4 dinliyor → denetim hep başarısız, spark/araclar hiç başlamıyordu. Kanıt: `wget localhost:9333` reddedildi, `127.0.0.1:9333` exit 0. Z11 adayı (ortam farkı bağımlı servisleri durdurdu). README'de belirtilecek.
- **2026-11-23 · Kafka dış portu `9094:9092`** (docker-compose.yml). Kullanıcının başka projesi (`kayma-izleme`) 9092'yi kullanıyor. Kapsayıcı içi aynı: araçlar `kafka:29092`, yönergedeki `exec kafka … localhost:9092` komutları değişmeden çalışır. Bedel: Windows'tan doğrudan bağlanan istemci, duyurulan `localhost:9092`'ye yönlenir (bizde yok). README'de belirtilecek.
- **2026-11-23 · Git Bash'te `dogrula.sh` → `MSYS_NO_PATHCONV=1` gerekli.** Yoksa `name=^/bsm461-kafka$` filtresi yol dönüşümüyle bozulur, yanlış ❌ verir. PowerShell'de `dogrula.py` + `dogrula_spark.py` kullanılabilir.
- **2026-11-23 · Kodek: Parquet + gzip.** Ölçüm (5M satır, 3 tur): gzip 106,5 MB · zstd 121,1 · snappy 196,9 · JSON 1.635,5; sorgu zstd 0,547 s ≈ gzip 0,570 s (tur farkı içinde). H2'nin zstd önerisinden ölçüme dayanarak ayrıldık (bizim veride gzip %12 küçük). Parquet/JSON = 0,0651 → Z1: 365 gün 1,68 TB.
- **2026-11-23 · S3 düzeni: `tarih=YYYY-MM-DD/`.** Sorgular tarih aralıklı; kaynak çok çarpık (%49,9); kategori dosya sayısını 8× artırır. 14 dosya, compaction gerekmedi.
- **2026-11-23 · Tekrar ayıklama birebir satıra göre yapılacak (A8).** haber_id'ye göre: 9.914 (3 kaçar) + 1.888 kimliksiz kayıt tek kayda çöker. Birebir satır: 9.917 = üreticinin sayısı.
- **2026-11-23 · cache() dersi:** 1,6 GB'ı 1 GB sürücüde cache'lemek işi çökertti (kanit/kirilma-a6-cache-oom.log). Kitte büyük ara sonucu cache'leme.
- **2026-11-23 · Spark'ta kaynak başına sıralı işler için bileşik anahtar (kaynak, tarih).** Ölçüm: 8,68→3,74 s, en uzun/ortanca görev 12,80→1,49; bedel 91 gün-aşırı aralık. Tuzlama sıralı işte anlamı bozar. Sayım/toplamda çözüm gerekmez (combiner).
- **2026-11-23 · CAP yol başına:** alım (Kafka) C / PC-EC; sunum (Mongo/ES) A / PA-EC.
- **2026-11-23 · Kirli veri: atma, işaretle** (`kusur` dizisi + karantina tablosu); her soru kendi alanını süzer; başlıksızın konusu metinden. Hepsini atmak %0,199 kayıp > kart %0,1.
- **2026-11-23 · Join: broadcast (varsayılan) korunur.** 2,211 s ↔ SMJ 5,605 s (3 tur). SMJ ölçümünde AQE eşiği de kapatıldı.
- **2026-12-01 · Akış 2 eşiği: X = 2, beklenen ≥ 20; oran = gözlenen ÷ (pay × toplam).** 14 günde 0 yanlış uyarı (X=1,75: 4).
- **2026-12-01 · Boş kategori → "bilinmiyor" (Delta v1 UPDATE);** `kusur` işareti durur. Bedel: 112 dosya yeniden yazıldı.
- **2026-12-01 · Konu kuralı `is/haber_ortak.py`'de ortak** (Toplu 2 = Akış 1 tanımı).
- **2026-12-01 · Watermark 30 dk** (hipotez doğrulandı): kayıp 29 dk %0,129 · 30 dk %0,000; `update` kipi sayesinde tazelik p99 3,19 s. Bedel: durum boyutu.
- **2026-12-01 · Akış checkpoint'i yerel diskte (`akis-durum` birimi), RocksDB.** S3'te yığın p50 5,00 s ↔ yerel 1,08 s (3 tur).
- **2026-12-01 · Kafka N = 4.** Anahtar=kaynak %50,9; N artınca denge düzelmiyor (2,04 → 8,14).
- **2026-12-01 · Spark imajı `spark.Dockerfile` (pymongo).** Mongo bağlayıcısı `$setOnInsert` vermiyor; uyarının ilk tespit anı gerekli.
- **2026-12-01 · Akış işi düşen sorguyu kendisi yeniden başlatır** (K1: Kafka 60 s durunca sorgu ölüyordu, 15.100 olay sayılmadı → 0/0).
