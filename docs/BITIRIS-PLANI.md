# BSM 461 Dönem Projesi — Bitiriş Planı (Claude Code için görev dosyası)

> Hazırlanış: 1 Aralık 2026, GitHub'daki depo durumuna göre (son push: 23 Kasım, "A7" commit'i).
> Teslim: **11 Aralık 2026 Cuma 23.59.** Geç teslim kabul edilmez.
> Bu dosyayı `docs/BITIRIS-PLANI.md` olarak koy. Claude Code'a şunu söyle:
> **"docs/BITIRIS-PLANI.md'yi oku ve Adım 0'dan başlayarak uygula."**

---

## 0. Claude Code için çalışma kuralları (önce bunu oku)

1. **Önce oku:** `CLAUDE.md` (proje bağlamı, kurallar, kararlar günlüğü), `docs/rapor-taslak.md`,
   `docs/ders-notlari-ozet.md`, `docs/Proje-Odevi.pdf` (yönerge). **Yönerge bu dosyayla çelişirse yönerge geçerlidir.**
   Her adıma başlamadan önce yönergedeki ilgili maddeyi (Z#) yeniden oku.
2. **Ölçüm kuralı (en önemlisi):** Rapora, README'ye ya da sunuma giren her sayı `kanit/olcumler.csv`'de bir satıra
   karşılık gelir: `tarih,adim,ne,kac_kez,sonuc,birim,veri_boyutu,nasil`. **Ölçülmemiş sayı yazma, tahmin yazma.**
   Performans karşılaştırmaları **en az 3 tur**; her tur ve ortalama yazılır. Mevcut betiklerdeki
   `kaydet(...)` → CSV deseni (`is/a6_bicim.py`, `is/a7_bolum.py`) aynen kullanılır.
3. **Komutları kendin çalıştır** ve çıktıyı bekle. Kullanıcı gerektiren yerlerde (tarayıcıdan ekran görüntüsü,
   grup onayı) dur, tek cümleyle ne gerektiğini söyle; beklerken bağımsız bir sonraki işe geç.
4. **Her adım bitince:** `CLAUDE.md` → "Adım planı ve durum" satırını [x] yap (tarih + kısa not), önemli kararları
   "Kararlar günlüğü"ne ekle, `docs/rapor-taslak.md`'nin ilgili bölümünü doldur, sonra
   `git add -A && git commit -m "feat: A# …" && git push`. Depodaki commit mesajı biçimini koru.
5. **Kaynak sınırı:** aynı anda **tek** `spark-submit` (her biri ~1–1,3 GB). Kibana'yı açma. Bellek darsa
   `docker compose stop kibana elasticsearch` → işi bitir → yeniden aç.
6. **Kodda neden'i yaz:** her betiğin başındaki docstring'e "Neden böyle:" maddeleri (mevcut betiklerdeki gibi) ve
   ders atıfı ("H5 §5.2"). Grup arkadaşları her kararı savunabilmeli.
7. **Windows notları (kararlar günlüğünde var):** Kafka dış portu 9094; Git Bash'te `MSYS_NO_PATHCONV=1`;
   S3 sağlık denetimi `127.0.0.1`. Bunları bozma.

---

## 1. Durum (1 Aralık)

| Bitti | Yarım | Hiç başlanmadı |
|---|---|---|
| A2 ortam · A3 veri tanıma · A4 Z1 · A6 Z2/Z4/kirli sayım · A7 Z3 | A1 (şube yazımı + üye isimleri) · A5 Z0 taslağı (grup onayı yok, "?" hücreler) · Z10 (karar + grafik eksik) | A8 Z5 · A10 Z7 · A11 Z8 · A9 Z6 · A12 Z9 · A14 Z11 · README · rapor · sunum · portal |

- `is/toplu_is.py` ve `is/akis_iskelet.py` **kitteki hâliyle birebir aynı.** Kullanıcı 23 Kasım'da yerelde bir
  Toplu 1 sorgusu (kaynaklar.csv join → groupBy(tur, kaynak, kategori).count() → orderBy) çalıştırdı ama depoya
  girmedi. **Adım 0'da yerelde commit edilmemiş değişiklik var mı bak, varsa onu temel al.**
- `kanit/` altında yok: `explain-*.txt`, `spark-ui-*.png`, `kirilma-deneyi.*`. Kök dizinde `README.md` yok
  (kitinki `docs/kit-README.md`'de). `portal/` yok.

## 2. Öncelik sırası ve zaman kutuları

Puan tablosu `CLAUDE.md`'de. Sıra **puan ÷ emek** ve bağımlılığa göre. Zaman kutusu dolarsa o adımın
"en az" maddelerini bitir, kalanını not edip sonrakine geç.

| Sıra | Adım | Puan | Zaman kutusu | En az (zaman biterse) |
|---|---|---|---|---|
| 1 | Adım 0 hazırlık | — | 15 dk | — |
| 2 | A8 toplu hat + Z10 kararı + X ölçümü | Z5 10 · Z10 7 | 2 sa | Toplu 1 + explain yorumu + 1 performans kararı (3 tur) |
| 3 | A10 Delta | Z7 5 | 45 dk | ikinci yazma + HISTORY + versionAsOf + Ctrl+C deneyi |
| 4 | A11 akış + A9 MongoDB | Z8 10 · Z6 4 | 2,5 sa | Akış 2 (uyarı) + watermark deneyi + yeniden başlatma deneyi |
| 5 | A14 kırılma deneyleri | **Z11 20** | 1,5 sa | 3 bilinçli deney + yaşanmış kırılmaların tablosu |
| 6 | A12 Elasticsearch | Z9 3 | 45 dk | iki analizör karşılaştırması + "ihracatımızdan" |
| 7 | Kök README.md | Z12+düzen 5 | 30 dk | sıfırdan kurulum adımları |
| 8 | Rapor (A13, A15, A16) | Z0 8 · Z12 | 2 sa | tüm bölümler dolu, ≤ 25 sayfa, PDF |
| 9 | Sunum (A18) | Sunum 10 | 1 sa | PDF, ilk slayt omurga şeması |
| 10 | Portal (P1–P2) | Z9'a katkı | **en fazla 90 dk, en son** | atlanabilir; demo terminal/Kibana ile |

Toplam ~11–12 saat. Bir günde sığmazsa sıra değişmez; yarım kalan iş ertesi güne devreder.

---

## 3. Adım 0 — Hazırlık (15 dk)

```bash
git status && git log --oneline -3 && git pull
docker compose --profile arama --profile servis up -d   # Kafka, S3, Spark, araçlar, ES, Mongo
docker compose ps                                       # kafka ve s3 healthy olmalı
docker compose stop kibana 2>/dev/null || true
```
- S3'te veri duruyor mu kontrol et (A6'da üretilen 5.000.000 satır / 14 gün): `s3://ham/haber/`,
  `s3://ham/boyut/haber/kaynaklar.csv`, `s3://islenmis/haber_olcum/`, `s3://tablolar/haber`.
  Yoksa (ör. `down -v` yapılmışsa) **aynı komutla** yeniden üret — grup kodu aynı veriyi verir:
  `docker compose exec araclar python araclar/uretici.py --grup G231210017 --sablon haber --toplu 5000000 --gun 14`
- Yerelde commit edilmemiş değişiklik varsa (`git status`) önce onu incele ve commit et.
- `kaynaklar.csv`'yi oku (6 satır: kaynak, tur, sehir, kurulus_yili) → Ek B'deki "A6'da incelenecek" notunu kapat.

---

## 4. A8 — Toplu hat (Z5 10 puan) + Z10 kararı + Akış 2 eşiği

**Dosyalar:** `is/toplu_is.py`'yi projenin asıl toplu işine çevir (kit TODO'larını doldurarak). Ölçümleri ayrı bir
`is/a8_olcum.py`'ye koy (3 tur, `olcumler.csv`). Grafikler `analiz/a8_grafik.py` → `kanit/grafik-*.png`.

### 4.1 Okuma ve temizleme (Z10 kararları buradan çıkar)
- JSON'u **elle verilmiş şemayla** oku (kit TODO H2). Şema: `olay_zamani STRING, haber_id STRING, kaynak STRING,
  kategori STRING, baslik STRING, metin STRING` (+ yoldan gelen `tarih`).
- Kararlar zaten verilmiş, uygula (CLAUDE.md kararlar günlüğü):
  - Tekrar ayıklama **birebir satıra göre** (`dropDuplicates()`), `haber_id`'ye göre DEĞİL.
- Henüz karar verilmemişler — her birini ölç, karar ver, gerekçesiyle günlüğe yaz:
  - `haber_id`'si boş/eksik 1.888 satır: sayımlarda kalsın mı? (Öneri: kalsın; geçerli haber. ES'e yazarken
    belge kimliği ne olacak → A12.)
  - `kaynak` boş/eksik satırlar: inner join'de **sessizce düşer**. Öneri: ayrı bir **karantina** tablosuna al
    (`s3a://islenmis/haber_karantina/`, `neden` sütunuyla); Toplu 1'den kaç satırın düştüğünü ölç.
  - `kategori` boş: "bilinmiyor" etiketi mi, karantina mı?
  - `baslik` boş: Toplu 2 / Akış 1 kelime çıkarımında atlanır.
  - Karantinaya giden satır sayısı neden başına `olcumler.csv`'ye.
- Temiz veriyi `s3a://islenmis/haber/` (Parquet **gzip**, `partitionBy("tarih")`, A6 kararı) ve Delta'ya yaz.

### 4.2 Toplu 1 — kaynak türüne göre hacim ve kategori dağılımı
```python
kaynaklar = spark.read.csv("s3a://ham/boyut/haber/kaynaklar.csv", header=True)   # 6 satır
toplu1 = (temiz.join(F.broadcast(kaynaklar), "kaynak")      # broadcast: kaynaklar < 10 MB eşiği (H5 §5.2)
               .groupBy("tur", "kaynak", "kategori").count()
               .orderBy("tur", "kaynak", F.desc("count")))
```
- `explain(mode="formatted")` çıktısını **dosyaya yaz** (`contextlib.redirect_stdout`): `kanit/explain-1.txt`.
  İsteğe bağlı: eylemden sonra bir kez daha (`explain-1-sonra.txt`) → AQE'nin son planı (`isFinalPlan=true`
  beklenir; kontrol et) ile farkı yorumla.
- **Yorum (rapor §7, H6 §5.5'in beş sorusu)** — kullanıcının 23 Kasım'daki çıktısında görülenler, kendi
  çıktınla doğrula:
  1. Kaç Exchange? `hashpartitioning(tur, kaynak, kategori, 8)` (groupBy) + `rangepartitioning(...)` (orderBy)
     = 2 shuffle → 3 aşama. `BroadcastExchange` shuffle **sayılmaz**.
  2. `BroadcastHashJoin … BuildRight`: hash tablosu küçük taraftan (kaynaklar) kurulur, büyük tablo yerinde
     kalır, join için shuffle yok.
  3. `partial_count` = combiner → shuffle'a yalnızca ara sayımlar gider. Bu yüzden `kaynak` sıcak noktası
     (A7: 4,43) **bu işte** sorun değil.
  4. `PushedFilters` yalnızca `IsNotNull` → blok atlanmaz; kazanç sütun budamasından (`ReadSchema` 2 sütun).
     `IsNotNull(kaynak)`'ı inner join yüzünden Catalyst ekler.
  5. `tarih` Output'ta var ama ReadSchema'da yok → bölüm sütunu, klasör adından gelir. Tarih filtresi yoksa
     `PartitionFilters` satırı görünmez → bütün günler taranır.
  6. Inner join, `kaynaklar.csv`'de olmayan ya da boş `kaynak`'lı haberleri düşürür → 4.1'deki karantina sayısıyla bağla.

### 4.3 Toplu 2 — gündem konularının günler/saatler boyunca seyri
- Başlıktan kelime çıkar. **Türkçe büyük/küçük harf tuzağı (A3 bulgusu):** Spark `lower()` da "İ" → "i̇" yapar.
  Önce `F.translate("baslik", "İI", "iı")`, sonra `F.lower`, sonra `F.split(…, r"[^\p{L}]+")` + `explode`.
- Konu olmayan kelimeleri (fiiller, bağlaçlar) ele: veride yalnızca ~117 kalıp kelime var (A6), listeyi
  veriye bakarak çıkar ve gerekçesiyle yaz.
- `groupBy("tarih", saat, "kelime").count()` → en çok geçen 10 konunun saatlik seyri. "Ne zaman başlıyor,
  ne kadar sürüyor": eşik ölçülerek tanımlanır, uydurulmaz.
- `explain` → `kanit/explain-2.txt`. Tarih aralıklı bir varyantta `PartitionFilters`'ı göster (bölüm budaması).

### 4.4 Akış 2'nin X eşiği (A11 buna bağlı)
- Toplu veriden **kategori başına dakikalık haber sayısı** dağılımı: ortanca, p95, p99, en büyük.
  `normal` = kategori başına ortanca dakika hızı; X = ölçülen dağılımdan seçilir (ör. p99 ÷ ortanca),
  gerekçesi yazılır.
- **Ölçek farkı:** toplu veri 5.000.000 / 14 gün ≈ 4,1 olay/s; akış `--hiz` ile başka hızda akar. `normal`'i
  kategori **payı** (toplam içindeki oran) olarak sakla, akışta `pay × anlık toplam hız` ile kullan.
  Bu dönüşümü raporda açıkla.
- Sonuç `s3a://islenmis/haber_esik/` (küçük tablo) → A11 bunu okur.

### 4.5 Performans kararı (en az 1, tercihen 2; her biri 3 tur)
- (a) JSON şema çıkarımı ↔ elle şema (okuma süresi).
- (b) Toplu 1 join: broadcast ↔ `spark.sql.autoBroadcastJoinThreshold=-1` (SortMergeJoin). Süre + shuffle baytı
  (Spark UI REST API, `a7_bolum.py`'deki `uiWebUrl/api/v1/...` deseni; `shuffleWriteBytes`).
- (c) İsteğe bağlı: Toplu 2'de tarih filtresi (bölüm budaması) ↔ filtresiz; okunan bayt.

### 4.6 Kanıt ve grafik
- **Spark UI ekran görüntüsü:** betiğe `--bekle` bayrağı ekle (iş bitince `input("Spark UI açık: localhost:4040 — Enter")`).
  **Kullanıcıya söyle:** Jobs + Stages (+ SQL) sekmelerinin görüntüsünü `kanit/spark-ui-a8-*.png` olarak kaydetsin.
- Grafikler: araclar kapsayıcısında matplotlib yok → `araclar/Dockerfile`'a `matplotlib` ekle,
  `docker compose build araclar && docker compose up -d araclar` (README'ye de yazılır).
  - Grafik 1: kaynak türü × kategori dağılımı (Toplu 1).
  - Grafik 2: ilk 10 konunun saatlik seyri (Toplu 2).
  - İsteğe bağlı Grafik 3: dakikalık kategori hızı dağılımı + X çizgisi.
  - Sonuçlar küçük CSV olarak `kanit/` altına, grafik onlardan çizilir.

**Kabul:** `toplu_is.py` sıfırdan tek komutla çalışır; `explain-1.txt`, `explain-2.txt` ve 2 grafik var;
en az 1 performans kararı 3 turla `olcumler.csv`'de; karantina sayıları ve X eşiği ölçülmüş; rapor §7, §10.2,
§10.3 dolu.

---

## 5. A10 — Delta (Z7 5 puan) — aynı zamanda Z11 kanıtı

`is/a10_delta.py`:
1. **İkinci yazma:** ör. yeni bir gün (`uretici.py … --toplu N --gun 1 --ekle` → append) ya da bir düzeltme
   (`MERGE`/`UPDATE`, ör. `kategori` boş → "bilinmiyor").
2. `DESCRIBE HISTORY` çıktısı → `kanit/delta-history.txt`.
3. **Zaman yolculuğu:** `versionAsOf=0` ile satır sayısı ↔ son sürüm satır sayısı (ölç).
4. **Atomiklik deneyi (Ctrl+C):** büyük bir `overwrite` yazmasını ortasında öldür
   (`docker compose exec spark pkill -f a10_delta` ya da Ctrl+C).
   - Delta tablosu: son sürüm aynı mı, satır sayısı değişmedi mi?
   - Aynısını **çıplak Parquet** dizinine yap: yarım klasör / eksik ya da fazla satır var mı, okuyan iş hata
     veriyor mu? (H4 §6.4: S3'te rename = kopyala + sil, atomik değil.)
   - Sayılar `olcumler.csv`'ye, çıktı `kanit/kirilma-K7-delta-ctrlc.log`'a.

**Kabul:** rapor §5.3 dolu (sürüm tablosu + deney sonucu + "atomik commit bizi hangi hatadan korudu"),
garanti tablosundaki "Delta commit … (? A10)" hücresi ölçümle dolu.

---

## 6. A11 — Akış (Z8 10 puan) + A9 MongoDB (Z6 4 puan)

**Bellek:** iki akış sorusunu **tek uygulamada** (`is/akis.py`, tek SparkSession, iki `writeStream`) çalıştır.
İki ayrı `spark-submit` ~2,5 GB yer.

### 6.1 Kafka konusu ve bölüm sayısı
- Hesap: kart tepe hızı 2 × 2.500 = 5.000 olay/s × 327 B. Bölüm başına üretici/tüketici hızını kitte **ölç**
  (`/opt/kafka/bin/kafka-producer-perf-test.sh`, `kafka-consumer-perf-test.sh`, ya da akış işinin
  `processedRowsPerSecond` değeri). Bölüm = tepe ÷ bölüm başına hız, pay bırakarak.
- **Anahtar sorunu (A3/A7):** üretici anahtarı `kaynak`, 6 değer ve biri ~%50. Bölüm sayısı ne olursa olsun en
  fazla 6 bölüm dolar, en büyük kaynak tek bölümde kalır. Konuyu seçilen N ile yeniden oluşturup bölüm
  dağılımını ölç:
  ```bash
  docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic haberler
  docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic haberler --partitions N
  docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic haberler
  ```
  Üretici kitin, anahtarı değiştiremiyoruz: raporda "üretimde anahtar ne olmalı" tartışılır (akış sorularımız
  kaynak içi sıra istemiyor).

### 6.2 Ortak giriş
- `startingOffsets` kararı ve gerekçesi (yalnızca ilk başlatmada geçerli, sonra checkpoint belirler).
- Tekrar: `withWatermark(...)` + `dropDuplicatesWithinWatermark([...bütün yük alanları...])` (Spark 3.5).
  `haber_id`'ye göre değil (boş kimlik sorunu, A6).
- Checkpoint: `s3a://islenmis/_checkpoint/akis1/` ve `/akis2/`.

### 6.3 Akış 1 — son 1 saatte başlıklarda en çok geçen 10 konu
- 4.3'teki kelime çıkarımının aynısı (Türkçe harf düzeltmesi + konu listesi).
- `window("olay_zamani", "1 hour", "1 minute")`, `groupBy(window, kelime).count()`, `outputMode("update")`.
- Akış toplulaştırmasında pencere başına "ilk 10" sıralaması yapılamaz. Sayımları MongoDB'ye **upsert** et
  (`_id = "<pencere_baslangic>|<kelime>"`); ilk 10'u sorgu anında Mongo hesaplar
  (`find({pencere: son}).sort({sayi:-1}).limit(10)`).
- Bedel: kayan pencere her olayı 60 pencereye yazar → durum (state) büyüklüğünü `lastProgress.stateOperators`
  üzerinden ölç.

### 6.4 Akış 2 — kategori dakikalık hızı normalin X katını aşınca uyarı (≤ 5 s)
- `window("olay_zamani", "1 minute")` × kategori sayımı, `outputMode("update")`, kısa tetikleyici (1–2 s).
- `foreachBatch` içinde A8'deki eşik tablosuyla birleştir (`pay × toplam hız × X`); aşanları `uyarilar`
  koleksiyonuna upsert (`_id = "<pencere>|<kategori>"`, ilk tespit anı).
- **Uyarı gecikmesi ölçümü:** yazma anı − tetikleyen olayların Kafka zaman damgası (`islem_zamani`).
  p50 ve p99 → kartın 5 s sınırı tutuyor mu?

### 6.5 Watermark kararı (kartın çelişkisi: 5 s uyarı ↔ 30 dk geç veri ↔ ≤ %0,1 kayıp)
- `CLAUDE.md`'deki hipotez: update kipi + kısa tetikleyici (gecikme için) + uzun watermark (kayıp için) +
  idempotent upsert. **Ölçerek doğrula:**
  - Aday watermark'lar (ör. 2 dk, 10 dk, 31 dk), kartın geç veri ayarıyla her biri 5–8 dk koşu.
    Kayıp oranı = `numRowsDroppedByWatermark ÷ numInputRows` (`lastProgress`'ten JSON satırları
    `kanit/akis-progress-*.jsonl` dosyasına).
  - Aynı deney `--gec-orani 0.3` ile (kit TODO'su).
  - Her aday için durum büyüklüğü ve batch süresi → seçilen watermark'ın bedeli.
- En küçük ve ≤ %0,1 sağlayan watermark seçilir; gerekçe rapora.

### 6.6 Yeniden başlatma deneyi ve teslim garantisi
- Üretici çalışırken akış işini öldür, 60 s bekle, **aynı checkpoint ile** yeniden başlat.
- Ölç: Kafka'ya giren olay sayısı (offsetler) ↔ Mongo'daki sayımların toplamı. Kayıp var mı, çift sayım var mı?
- Gerekçe: Kafka kaynağı + checkpoint en az bir kez yeniden oynatır. Update kipi **mutlak** sayıyı yazar ve
  `_id` belirlenimci olduğu için tekrar aynı değeri üzerine yazar → sonuç olarak tam bir kez.
  Bunu deneyle göster. Garanti tablosunun ③→④ ve ④→⑦ hücrelerini doldur.

### 6.7 MongoDB'ye yazma yolu
- Spark kapsayıcısında `pymongo` yok. Seçenek 1 (önerilen): **MongoDB Spark Connector 10.x**'u
  `spark-defaults.conf`'taki `spark.jars.packages`'a ekle (Spark 3.5 / Scala 2.12 uyumlu sürümü Maven
  Central'dan doğrula). `foreachBatch` içinde `batch_df.write.format("mongodb")` ile
  `operationType=replace` → upsert.
  Seçenek 2: Spark imajına `pymongo` kuran küçük bir Dockerfile. Hangisi seçilirse README'ye yazılır.
- Adres: `mongodb://mongo:27017` (profil `servis`).

### 6.8 A9 — MongoDB tasarımı (Z6)
- **Erişim deseni tablosu:** (1) gündem paneli: son pencerenin ilk 10 konusu; (2) son uyarılar; (3) bir
  kategorinin son 1 saatlik hızı. Her biri için sorgu, indeks, belge şekli.
- İndeksler: `{pencere: -1, sayi: -1}`, `{tespit: -1}` vb. `explain("executionStats")` ile indeks kullanımını göster.
- **Servis p99 ≤ 200 ms (kart):** her sorguyu 200 kez çalıştır (`araclar/a9_mongo_olcum.py`, pymongo araclar'da
  var) → p50/p99 `olcumler.csv`'ye.
- **Shard anahtarı tartışması:** `pencere` artan değer → aralık bölümlemede tüm yazma son shard'a (H3 sıcak
  nokta) ↔ hashed `kelime` ↔ bileşik. Kitte shard yok → tartışma + gerekçe.
- Yazma onayı: kitte tek `mongod` (`w:1`), üretimde replica set + `majority` → garanti tablosu ④→⑦.

**Kabul:** iki akış sorusu çalışıyor ve Mongo'ya yazıyor; watermark deneyi (≥ 3 aday + %30 geç veri),
yeniden başlatma deneyi ve uyarı gecikmesi p99 ölçülmüş; erişim deseni tablosu ve p99 ölçümü var;
rapor §8 ve §9 (Z6) dolu.

---

## 7. A14 — "Bu sistem nerede kırılır?" (Z11 **20 puan** — en büyük kalem)

Yönergede en az **3** kırılma noktası isteniyor (sayıyı yönergeden doğrula). Hedef: **5–6 bilinçli deney** +
yaşanmış kırılmalar. Her deney: komut, süre, **ölçülen** etki, log → `kanit/kirilma-K#-*.log`, sayılar
`olcumler.csv`'ye.

| # | Deney | Nasıl | Ölç |
|---|---|---|---|
| K1 | Kafka durur | üretici + akış çalışırken `docker compose stop kafka`, 60 s, `start` | üreticinin davranışı (hata / yeniden deneme / kayıp), offset farkı, akışın toparlanma süresi, Mongo toplamı |
| K2 | S3 durur | toplu yazma ya da akış çalışırken `docker compose stop s3` | iş hatası mı, bekleme mi? Delta geçmişi sağlam mı? Akış checkpoint'i (S3'te) ne oldu? |
| K3 | Tepe yük | `--hiz`'i artır; `processedRowsPerSecond < inputRowsPerSecond` ve batch süresi > tetikleyici olduğu noktayı bul | kitte sürdürülebilir en yüksek hız; o hızın 2 katında uyarı gecikmesi p99 (5 s ne zaman bozuluyor) → Z1'e bağla: kartın 2.500/s'i için kaç kat kaynak |
| K4 | Geç veri patlaması | `--gec-orani 0.3` (6.5'ten) | seçilen watermark'la kayıp oranı ↔ %0,1 sınırı |
| K5 | Akış işi çöker | 6.6'daki yeniden başlatma | kayıp / çift sayım |
| K6 | ES durur | `docker compose stop elasticsearch` → arama betiği / portal | hata mesajı mı, zaman aşımı mı, ne kadar sürede? |
| K7 | Yazma yarıda kesilir | A10'daki Ctrl+C (Delta ↔ Parquet) | satır sayıları |

**Yaşanmış olanlar (rapor §11'deki ham liste):** IPv6 sağlık denetimi, port çakışması, `kaynak` sıcak bölümü,
`cache()` OOM (`kanit/kirilma-a6-cache-oom.log`), `partitionBy` yazma bellek baskısı, kirli anahtar → `None`
grubu, CRLF. Bunları da aynı tabloya ekle.

**Rapor §11 tablosu sütunları:** Kırılma · Tetikleyen · Belirti · Ölçülen etki · Kök neden (ders atfı) ·
Kitte ne yaptık · Üretimde ne yapılmalı. En kritik 3'ünü ayrıca birer paragrafla anlat (sunumda da bunlar).

**Kabul:** ≥ 3 bilinçli deney log + ölçümle `kanit/` altında; §11 tablosu dolu; garanti tablosundaki
"? (A14 …)" hücreleri deney sonucuyla dolu.

---

## 8. A12 — Elasticsearch (Z9 3 puan)

`araclar/a12_arama.py` (araclar kapsayıcısı; `araclar/arama_ornek.py`'yi temel al):
- A8'in temiz Parquet'inden (DuckDB `httpfs` zaten imajda) N haber oku (N'i yaz; bütün 5 M gerekmez, bellek).
- **İki indeks, aynı belgeler:** `haberler` (Türkçe analizör: `turkish_lowercase` + stop + stemmer, kitteki
  `AYAR`) ve `haberler_std` (standard analizör).
- Belge kimliği `_id = haber_id` → tekrar = üzerine yazma (idempotent). Boş `haber_id` için karar ver
  (A8 4.1 ile tutarlı).
- **Karşılaştırma:** "ihracatımızdan" (yönerge şartı: "ihracat" geçen haberi bulmalı) + veride geçen 4–5 çekimli
  kelime + "İ" ile başlayan bir kelime (A3 bulgusu). Her sorgu için iki indeksin sonuç sayısı ve
  `_analyze` belirteçleri → tablo.
- Bir **arama + toplama** sorgusu (ör. eşleşen haberlerin kaynak/kategori dağılımı + `date_histogram`).
- Gecikme: sorguyu 100 kez çalıştır → p50/p99 (kart: p99 ≤ 200 ms).

**Kabul:** rapor §9 (Z9) tablosu dolu, sayılar `olcumler.csv`'de.

---

## 9. Kök README.md (Z12 + düzen)

Kural (CLAUDE.md): README'deki adımlar sıfırdan çalıştırıldığında hat ayağa kalkmalı. İçerik:
1. Gereksinimler (kitin bellek tablosuna atıf) + Windows notları (9094, `MSYS_NO_PATHCONV=1`, CRLF).
2. `git clone` → `docker compose --profile arama --profile servis up -d` (+ varsa `build araclar`) → `./dogrula.sh --tam`.
3. Veri: `uretici.py --grup G231210017 --sablon haber --toplu 5000000 --gun 14` (ham veri depoda değil).
4. Toplu: `spark-submit is/toplu_is.py --sablon haber` (+ ölçüm betikleri a6/a7/a8/a10 ne üretir).
5. Akış: iki terminal (üretici `--hiz …` + `spark-submit is/akis.py …`), Mongo'da sonucu görme komutu.
6. Arama: `a12_arama.py`.
7. Kanıt dosyalarının haritası (`kanit/`), rapor ve sunumun yeri.

`docs/kit-README.md` kitin orijinali olarak kalsın; kök README bizim hattımızı anlatır.

---

## 10. Rapor (A13, A15, A16)

- `docs/rapor-taslak.md`'deki tüm "*(A#)*" yer tutucularını doldur: §5.3, §7, §8, §9, §10.2–10.3, §11.
- **§3 Z0 son hâli (A15):** garanti tablosundaki her "?" deney sonucuyla dolu. Sürümler (Kafka 4.0.0,
  SeaweedFS 4.48, Spark 3.5.3, Delta 3.2.1, ES 8.15.3, Mongo 7.0) ve Tablo 3.2 son hâliyle. Şekil 3.1'de bölüm
  sayısı, pencere ve watermark değerleri gerçek kararlarla.
- **§2 Özet:** "ne kurduk" + **en önemli üç bulgu** (ölçülmüş sayılarla).
- **§12 YZ beyanı:** Claude Code (VS Code) ve claude.ai sohbeti (bu bitiriş planının çıkarılması dahil):
  ne için kullanıldı, kararları kim verdi. Portal kökeni (CLAUDE.md "Portal" notu) varsa burada.
- **§13 katkı beyanı ve kapaktaki üye isimleri:** **insan işi**, yer tutucu bırak ve kullanıcıya hatırlat.
- **≤ 25 sayfa** (yönergeden biçim şartlarını doğrula). PDF adı `BSM461_Proje_2A_G231210017.pdf`.
  Dönüşüm: `pandoc` (+ Türkçe karakter için uygun PDF motoru) varsa onunla; yoksa md → HTML → tarayıcıdan PDF.
  Kodları ve uzun tabloları ek'e taşıyarak sayfa sınırını tut.
- Her sayıyı `olcumler.csv` ile son kez karşılaştır (ölçülmemiş sayı kalmasın).

## 11. Sunum (A18 — 10 puan)

`docs/sunum.md` → PDF (`BSM461_Proje_2A_G231210017_sunum.pdf`). Marp CLI varsa (`npx @marp-team/marp-cli`)
onunla; yoksa slayt metnini çıkar, kullanıcı PowerPoint/Slides'ta yapsın. 10 dakika ≈ 10–12 slayt:
1. **Omurga şeması** (ilk slayt şartı) · 2. senaryo kartı + 4 soru · 3. Z1 ölçek (neden dağıtık) ·
4. biçim/kodek kararı · 5. bölümleme ve sıcak nokta (önce/sonra) · 6. toplu hat + explain okuma ·
7. akış: watermark ödünleşimi (ölçümle) · 8. servis + arama ("ihracatımızdan" canlı) · 9. Delta atomiklik deneyi ·
10. **nerede kırılır** (en kritik 3) · 11. kit sadeleştirmeleri → üretimde · 12. özet.
**Yedek ekran kaydı:** insan işi (demo akışının kaydı).

## 12. Portal (P1–P2) — EN SON, en fazla 90 dk

`CLAUDE.md` "Portal" bölümüne uy (FastAPI + React uyarlaması, CollectAPI yok, Gemini kapalı, `--profile portal`).
Zaman kutusu dolarsa bırak. Demo `curl` / Mongo sorgusu / `a12_arama.py` ile yapılır, raporda
"portal kapsam dışı bırakıldı, neden" yazılır. Puanın çoğu hatta ve ölçümlerde.

## 13. Teslim (A17) — insan işleri (Claude yapamaz, kullanıcıya hatırlat)

- [ ] Kapak: **üye isimleri**; **şube yazımı ("2A") hocayla teyit**.
- [ ] **A5/Z0: grubun üç üyesinin onayı** (yönerge şartı).
- [ ] **Sıfırdan çalıştırma denemesi:** kodu en az yazan üye, temiz bir klonla README'yi baştan uygular;
      takıldığı her yer düzeltilir.
- [ ] Son commit → `git tag teslim && git push && git push --tags` → `git rev-parse teslim` →
      commit kimliği rapor kapağına → PDF'i yeniden üret (PDF'in depoya girip girmeyeceğini yönergeden doğrula).
- [ ] SABIS'e yükleme (rapor + sunum PDF). Son geceye bırakma.
- [ ] Spark UI ekran görüntüleri, yedek ekran kaydı, sunum provası (10 dk).

## 14. Bilinen tuzaklar (kısa)

- Spark UI iş bitince kapanır → `--bekle`.
- Akış toplulaştırmasında pencere başına sıralama/ilk-N yok → Mongo'da sorgu anında.
- `append` kipinde pencere ancak watermark geçince yazılır → 5 s uyarıyı bozar → Akış 2'de `update`.
- `startingOffsets` yalnızca ilk başlatmada geçerli; sonra checkpoint.
- Büyük ara sonucu `cache()`'leme (A6 OOM).
- Spark `lower()` "İ" sorununu çözmez → `translate("İI","iı")`.
- `haber_id`'ye göre tekrar ayıklama boş kimlikli kayıtları tek kayda çöker → birebir satır / tüm alanlar.
- Kayan pencere (1 sa / 1 dk) her olayı 60 pencereye çoğaltır → durum büyüklüğünü ölç.

## 15. Bitti tanımı

- [ ] `olcumler.csv`'de A8, A10, A11, A9, A12, A14 satırları; raporda karşılığı olmayan sayı yok
- [ ] `kanit/`: explain-1/2, spark-ui-a8, grafik ×2+, delta-history, akis-progress, kirilma-K# logları
- [ ] Rapor §1–§13 dolu, ≤ 25 sayfa, PDF
- [ ] Sunum PDF (ilk slayt omurga şeması)
- [ ] Kök README sıfırdan çalışır
- [ ] CLAUDE.md durum + kararlar günlüğü güncel
- [ ] Her adım commit + push edildi; teslimde `git tag teslim`
