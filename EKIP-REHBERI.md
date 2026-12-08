# Ekip rehberi: ne yaptık, neden yaptık, nasıl yaptık

Bu dosya projeye dışarıdan bakan grup üyesi içindir. Baştan sona okumak yaklaşık 20 dakika sürer. Amaç: sunumda hocanın sorusunu
üçümüzün de yanıtlayabilmesi. Ayrıntı ve bütün tablolar [docs/rapor-taslak.md](docs/rapor-taslak.md)'de, çalıştırma adımları
[README.md](README.md)'de. Buradaki "§" numaraları rapor bölümleridir.

> **Önemli:** Grup kodumuz **G221210032** (üç numaranın en küçüğü), şubemiz **1A**. İlk çalışmalar yanlışlıkla G231210017 ile
> yapılmıştı; 4 Aralık'ta veri doğru kodla yeniden üretildi ve bütün ölçümler tekrarlandı. Eski sayılar geçersizdir.

---

## 1. Amacımız

BSM 461 dönem projesi, Şablon 4: Türkçe haber akışı. Hocanın verdiği Docker kiti üzerinde, haberin üretildiği andan ekranda
görüldüğü ana kadar çalışan bir büyük veri hattı kurmak ve **her kararı ölçümle gerekçelendirmek**. Ölçülmeden yazılan bir sayı
ilgili bileşeni sıfırlar; bu yüzden rapordaki her ölçüm `kanit/olcumler.csv`'de durur.

**Senaryo kartımız** (`kanit/senaryo.txt`). Kararların çoğu buradaki sayılardan çıkıyor:

| Koşul | Değer |
|---|---|
| Hız | saniyede 600 haber, en yoğun saatte **8 katı** (4.800/s) |
| Uyarı | en geç 600 saniye |
| Geç gelen veri | haberlerin %1'i, en fazla 2 dakika geç |
| Kayıp | **hiçbir olay kaybolmamalı** |
| Ham veri saklama | 30 gün |
| Servis sorgusu | p99 en fazla 2.000 ms |

Kartımızın zorluğu hız değil, **"sıfır kayıp"** ve **8 katlık tepe**. Uyarı sınırı (600 s) cömert; bu yüzden kararlarımızda hızdan
çok dayanıklılığı seçtik.

**Yanıtladığımız dört soru:**

| | Soru |
|---|---|
| Akış 1 | Son 1 saatte başlıklarda en çok geçen 10 konu (dakikada bir güncellenir) |
| Akış 2 | Bir kategorinin dakikalık haber hızı normalin 2 katını aşarsa uyar |
| Toplu 1 | Kaynak türüne göre haber hacmi ve kategori dağılımı |
| Toplu 2 | Gündem konularının günler ve saatler boyunca seyri |

## 2. Büyük resim

```
                 ┌─▶ Kafka ──▶ Spark (akış) ──────▶ MongoDB ────────┐
  üretici.py ────┤   4 bölüm   is/akis.py           gündem, uyarı   ├─▶ Portal
  (kitin)        │             checkpoint: S3                       │   localhost:8000
                 └─▶ S3 ─────▶ Spark (toplu) ─▶ Delta ─▶ Elasticsearch
                     ham JSON  is/toplu_is.py   temiz    Türkçe arama
                     5 milyon / 30 gün          tablo
```

İki yol var, çünkü iki farklı ihtiyaç var:
- **Akış yolu (üst):** "Şu an ne oluyor?"
- **Toplu yol (alt):** "30 günde ne oldu?"

Toplu yol akışı da besler: "normal hız" ölçüsünü (kategori payları) geçmiş 30 günden hesaplar, akış işi bunu okuyup uyarı verir.

| Bileşen | Bizdeki görevi |
|---|---|
| Kafka | Haberleri sıraya alan tampon. Spark dursa ya da tepede geride kalsa bile haber kaybolmaz |
| Spark | Hem akış hem toplu hesaplamayı yapan motor |
| S3 (SeaweedFS) | Ham ve işlenmiş dosyalar + akışın checkpoint'i |
| Delta | S3'teki Parquet dosyalarını yarıda kesilmeye dayanıklı bir tabloya çevirir |
| MongoDB | Akış sonuçları (gündem, uyarılar) |
| Elasticsearch | Türkçe haber araması |
| Portal | Sonuçları gösteren küçük web sayfası (FastAPI + tek HTML) |

## 3. Önce bilmeniz gereken kavramlar

| Kavram | Bir cümlede |
|---|---|
| **Olay zamanı** | Haberin yayımlandığı an; bize ulaştığı an değil. Geç gelen haberi doğru dakikaya yazmak için gerekir |
| **Pencere** | Zamanı dilimlere bölmek. Sabit pencere: her dakika ayrı. Kayan pencere: "son 1 saat", her dakika kayar |
| **Watermark** | "Şu kadar geç kalanı da bekle" sınırı. Geçen haber atılır; büyütmek daha çok bellek ister |
| **Checkpoint** | Akış işinin "nerede kalmıştım" kaydı. Çökünce buradan sürer |
| **Idempotent yazma** | Aynı yazmayı iki kez yapmak sonucu değiştirmez |
| **Sıcak nokta** | Verinin tek bir bölüme yığılması. Ders ölçütü: en dolu ÷ ortalama > 1,5 |
| **Shuffle** | Spark'ın veriyi görevler arasında taşıması; genellikle en pahalı adım |
| **Broadcast join** | Küçük tabloyu her göreve kopyalayıp shuffle'dan kaçınmak |
| **p99** | 100 sorgudan 99'unun altında kaldığı süre |
| **Analizör** | Arama motorunun kelimeyi köküne indiren kısmı |

## 4. Adım adım ne yaptık

### 4.1 Ölçek: dürüst sonuç (Z1, §4)
Bir haber ortalama 325 bayt. 600 × 325 B × 86.400 s = **günde 16,85 GB**, 30 günde **505 GB**.
- Parquet + gzip ile 30 gün **33 GB**. Bu tek makineye sığar ve saklama 30 günde sabit, veri büyümüyor.
- Ders notunun eşik tablosu (H1 §7) bu ölçekte tek makine diyor. Bunu raporda açıkça yazdık.
- Kafka + Spark'ı gerekçelendiren üç şey var: **büyüme** (10× = 5 TB, 100×'te tepe 156 MB/s ağ kartını aşar), **sıfır kayıp** (Kafka tampon) ve dersin kapsamı.

### 4.2 Depolama: hangi biçim, hangi dizin? (Z2, Z4, §5)
5 milyon haberi (30 gün) dört biçimde yazdık, aynı sorguyu üçer kez çalıştırdık:

| Biçim | Boyut | Sorgu |
|---|---|---|
| JSON | 1.637,0 MB | 3,991 s |
| Parquet snappy | 200,7 MB | 1,057 s |
| Parquet zstd | 122,4 MB | 0,873 s |
| **Parquet gzip** ✓ | **108,0 MB** | **0,742 s** |

Bizim verimizde gzip hem en küçük hem en hızlı. Ders notu zstd öneriyor; kendi ölçümümüze dayanarak ayrıldık.
Dizinler **`tarih=YYYY-MM-DD/`** düzeninde: tek gün sorulunca yalnızca o gün okunuyor (2,1 kat hızlı, 25 kat az bayt).

**Yaşadığımız kırılma:** 30 günlük veride Parquet yazması **bellek taşmasıyla çöktü**. Çözüm `repartition("tarih")` oldu; her görev kendi günlerini yazıyor.

### 4.3 Bölümleme: veri dengesiz (Z3, §6)
Tek bir kaynak (**ajans-kuzey**) haberlerin **%45,6'sını** üretiyor. Kaynağa göre bölersek en dolu bölüm ortalamanın **4,10 katı**
oluyor. Bölüm sayısını artırmak çözmez, çünkü hash tek bir anahtarı parçalayamaz.

Kaynak başına sıralı bir işte anahtarı **(kaynak, tarih)** yaptık: 6,35 s → **3,64 s**, görev dengesi 6,45 → 1,20. Bedeli, gece yarısını
aşan 203 aralığın kaybolması. Tuzlama yapmadık, çünkü tuz sırayı bozar.

**CAP:** Alımda (Kafka) tutarlılığı seçtik, kayıp yerine durmak daha iyi. Sunumda (Mongo, ES) erişilebilirliği seçtik, birkaç saniye eski gündem zararsız.

### 4.4 Toplu hat ve Delta (Z5, Z7, Z10, §5.3, §7, §10)
`is/toplu_is.py` sırayla: ham JSON'u oku → tekrarları ayıkla → kusurluları işaretle → konuyu çıkar → Delta'ya yaz → `kaynaklar.csv` ile birleştir → iki soruyu yanıtla.

**Kirli veri.** 9.940 tekrar ve 9.998 kusurlu satır (%0,200) vardı.
- Tekrarı `haber_id`'ye göre değil **birebir satıra göre** ayıkladık. 2.013 haberin kimliği yok; kimliğe göre ayıklasak 2.012 haber sessizce silinirdi.
- Kusurluyu **atmadık, işaretledik**, çünkü kart "hiçbir olay kaybolmamalı" diyor.

**Performans ölçümleri** (3'er tur):

| Karar | Yavaş | Hızlı |
|---|---|---|
| Join | sort-merge 5,053 s | **broadcast 1,421 s** (üç koşuda 3,5–3,7 kat) |
| JSON şeması | otomatik çıkarım 18,852 s | **elle 3,768 s** |
| Tarih filtresi | 30 gün 1,144 s | **1 gün 0,533 s** |

**Delta deneyi.** Yazma sürerken işi `kill -9` ile öldürdük. Delta tablosu 4.990.060 satırla **aynen kaldı**; çıplak Parquet'te
**bütün veri gitti**. Sebep: Parquet `overwrite` önce eskiyi siler. Delta yeni dosyaları yanına yazar, en son tek bir günlük kaydıyla görünür kılar.

**Bulgular** (`analiz/grafikler/`):
- İki ajans haberlerin %65,9'unu üretiyor.
- Üç kaynak tek kategoriye yoğunlaşıyor (%65); ajans-kuzey gündeme. Bu yüzden gündem bütün verinin %35'i.
- Her saat bir konu öne çıkıyor (%24) ve liderlik 1–6 saatte el değiştiriyor.

### 4.5 Akış hattı (Z8, §8)
`is/akis.py` tek uygulama, iki sorgu. Önemli beş karar:

1. **Checkpoint S3'te, tetik 10 s** (kart değişince karar değişti):

   | Checkpoint · tetik | Yığın p50 |
   |---|---|
   | yerel disk · 1 s | 1,57 s |
   | S3 · 1 s | 5,02 s (hep geride) |
   | **S3 · 10 s** ✓ | 4,93 s |

   S3 üç kat yavaş ama sınır 600 s; hız gereksiz, dayanıklılık gerekli. 10 s tetik, 8× tepe için boşluk bırakıyor.
2. **Watermark 3 dakika.** Altı adayı aynı anda, aynı mesajlarla denedik:

   | Watermark | %1 geç (kart) | %30 geç |
   |---|---|---|
   | 60 s | %0,478 | %13,646 |
   | 110 s | %0,000 | **%0,012 (4 olay)** |
   | 120 s | %0,000 | %0,000 |
   | **180 s** ✓ | %0,000 | %0,000 |

   Sıfır kaybın alt sınırı 120 s, yani kartın tam "2 dk"sı. "Hiç kayıp" için 1 dakika pay bıraktık. Bedeli 8.000 anahtar daha, 1 MB'ın altında.
3. **`update` çıktı kipi.** Sonuç hemen yazılır, geç haber gelince düzeltilir. `append` Akış 1'de 63 dakika beklerdi.
4. **Kafka 4 bölüm.** Hız için 1 bölüm yeter (68.936 kayıt/s); Spark 4 çekirdekle okusun diye 4. Dürüst not: anahtar `kaynak` olduğu için 4 bölümden biri boş kalıyor.
5. **Uyarı eşiği X = 2, beklenen haber ≥ 20.** 30 günlük normal veride **0 yanlış uyarı** (X = 1,75'te 8).

**Sonuç:** 7 patlamanın 7'si de uyarı verdi. Tetikleyen olaydan 1,0–5,3 s sonra, patlamanın ilk haberinden en geç 21 s sonra; sınır 600 s.

**Neden tam bir kez sayıyor?** Üç parça birlikte:
- checkpoint nerede kalındığını bilir,
- Mongo'ya artış değil mutlak sayı yazılır, iki kez yazmak zarar vermez,
- üreticinin çift gönderdiği mesaj özetinden tanınır.

### 4.6 Servis ve arama (Z6, Z9, §9)
**MongoDB.** Üç erişim deseni, üçüne de indeks. Kartın 30 günlük saklaması kadar sentetik veride indekssiz p99 593 ms, indeksle **2,22 ms**.

**Elasticsearch.** Aynı 100.000 haber, iki indeks:

| Arama | Türkçe analizör | standard |
|---|---|---|
| ihracatımızdan | **18.103** | 2.923 |
| faizlerimizden | 10.302 | **0** |

18.103, "ihracat" kökünü ayrı bir yolla sayınca da birebir aynı çıkıyor. Bedel: "maçlar" arayan "maç" haberlerini de görür.

### 4.7 Sistemi bilerek kırdık (Z11, §11, en yüksek puan: 20)
Hepsi kartın hızında (600 haber/s). "0 / 0", Kafka'daki her pencere × kategori hücresinin MongoDB ile birebir karşılaştırılması demek.

| # | Ne yaptık | Ne oldu |
|---|---|---|
| K1 | Kafka 60 s durdu | Üretici kaybetmedi, akış 77 s bekledi · **0 / 0** |
| K2 | S3 60 s durdu (checkpoint orada) | Akış 89 s bekledi · en kötü tazelik 90 s < 600 s · **0 / 0** |
| K3 | 8× tepe yük | 4.390/s'ye çıkabildik (tepenin %91'i) · işleme ≥ 8.734/s · **0 / 0** |
| K4 | Geç veri %30'a çıktı | 3 dk watermark ile kayıp %0; 60 s olsaydı %13,6 |
| K5 | Akış işi `kill -9`, 60 s | **0 / 0** |
| K6 | Elasticsearch durdu | Doğrudan istemci 34 s askıda; portalda 2 s sınır → 2,23 s'de ileti |
| K7 | Yazma `kill -9` | Delta sağlam, Parquet'te **veri gitti** |

Anlatmaya en değer olan **K2**: Checkpoint'i dayanıklılık için S3'e koyduk, S3 düşünce akış da durdu. Ama 600 s'lik sınır kesintiyi tolere etti ve tek olay kaybolmadı. Karar ile bedeli aynı deneyde görünüyor.

## 5. Kararlar tek tabloda

Bunların arkasında **üçümüz de durabilmeliyiz**. "Onay" sütunundaki kararlar sizin incelemenizi bekliyor.

| Karar | Gerekçe (ölçüm) | Rapor | Onay |
|---|---|---|---|
| Dört soru | Kart + ilk veri incelemesi | §2 | kabul edildi |
| Parquet + gzip | En küçük ve en hızlı: 108,0 MB, 0,742 s | §5.1 | ☑ onaylandı |
| `tarih=` dizinleri | Sorgular tarih aralıklı; saklama günle silinir | §5.2 | ☑ onaylandı |
| Mimari şema ve garanti tablosu | – | §3 | ☑ onaylandı |
| (kaynak, tarih) bileşik anahtar | 6,35 → 3,64 s | §6 | ☑ onaylandı |
| Kusurluyu at değil işaretle | Kart: sıfır kayıp | §7 | ☑ onaylandı |
| Broadcast join | 3,5–3,7 kat hızlı | §7 | ☑ onaylandı |
| X = 2, taban ≥ 20 | 0 yanlış uyarı | §7 | ☑ onaylandı |
| Boş kategori → "bilinmiyor" | 2.054 satır, Delta sürüm 1 | §5.3 | ☑ onaylandı |
| 4 Kafka bölümü | En dolu bölüm %45,0'a iner (alt sınır) | §8.1 | ☑ onaylandı |
| S3 checkpoint + 10 s tetik | Dayanıklılık; yığın 4,93 s ≪ 600 s | §8.3 | ☑ onaylandı |
| 3 dk watermark | Sıfır kayıp + 1 dk pay | §8.4 | ☑ onaylandı |
| MongoDB modeli ve indeksler | p99 < 5 ms | §9.1 | ☑ onaylandı |

## 6. Bilinen zayıflıklar

Bunları rapor da açıkça yazıyor. Sorulursa saklamayın; ölçüp bildiğimizi gösterir.

- **Tepe yük:** 8× tepeye (4.800/s) tam ulaşamadık, 4.390/s'de kaldık. Kitin Python üreticisi bu makinede daha fazla üretemiyor. İşleme hızı 1,8 kat pay bırakıyor ama 4.800/s ölçülmedi.
- **Gündem kategorisi:** Payı %35 olduğu için 2 katı aşmak neredeyse imkânsız; gündemde patlama uyarısı pratikte çıkmaz.
- **Bütün kategoriler birlikte artarsa** uyarı çıkmaz. Bu bilerek: soru tek bir kategorinin patlaması.
- **Geç veri:** 3 dakikadan geç gelen haber kaybolur; 3 dakikadan uzun aralıkla gelen kopya yakalanmaz.
- **S3 bağımlılığı:** S3 durursa akış da durur (K2'de ölçüldü, kayıp yok).
- **Denemediklerimiz:** MongoDB'nin durması, S3 diskinin kaybı.
- **Kafka dengesi:** 4 bölümden biri boş kalıyor; üretimde anahtar `haber_id` olmalı.
- **Kit sınırı:** Her bileşen tek kopya. Üretimde ne olacağı §3 Tablo 3.3'te.

## 7. Hocanın sorabileceği sorular

| Soru | Kısa yanıt |
|---|---|
| Neden Kafka var, doğrudan Spark'a yazılsa? | Spark durunca haber kaybolurdu. K5'te iş 60 s kapalıydı, Kafka'da bekleyenler sonra işlendi; kart sıfır kayıp istiyor |
| Bu ölçekte dağıtık sistem gerekli mi? | Kartın kendisi için hayır; Parquet ile 33 GB tek makineye sığar. Gerekçe büyüme (10×) ve sıfır kayıp |
| Checkpoint neden S3'te, yerel disk daha hızlı değil mi? | 3 kat hızlı ama sınır 600 s; S3 kapsayıcı kaybından etkilenmez. Bedeli K2'de ölçüldü |
| Neden 2 dk değil de 3 dk watermark? | 120 s sınırın tam üstü; 110 s, %30 geç veride 4 olay kaçırdı. "Hiç kayıp" için pay bıraktık |
| 3 dk bekleyip nasıl hemen uyarıyorsunuz? | Beklemiyoruz: `update` kipi hemen yazar, geç gelen sonra düzeltir |
| "Tam bir kez" mi? | Sonuçta evet: checkpoint + mutlak sayıyla upsert + tekrar ayıklama. Altı deneyde 0 / 0 |
| Bölüm sayısını artırsanız denge düzelmez mi? | Hayır. Tek anahtar %45; N=16'da dengesizlik 7,20 |
| Delta neden gerekli? | K7: aynı kesintide Parquet'in bütün verisi gitti |
| Neden gzip, ders notu zstd demiyor mu? | Kendi verimizde gzip %11,8 küçük ve daha hızlı çıktı |
| Standart analizör neden yetmiyor? | Türkçe ekleri ayırmıyor: "faizlerimizden" 0 sonuç |
| Grup kodunu neden değiştirdiniz? | Yanlıştı (en küçük numara değildi). Yönerge gereği doğru kodla her şeyi yeniden ölçtük |
| KVKK? | Metinler kalıp, 117 farklı kelime, kişi adı yok (5 milyon satırda denetlendi) |
| Yapay zekâyı nerede kullandınız? | Kodun ve ilk metnin büyük bölümünde Claude Code; beyan §12'de. Sayılar çalıştırılan komutların çıktısı |

## 8. Hangi dosya ne işe yarar

| Yer | İçerik |
|---|---|
| `is/toplu_is.py` | Toplu hat |
| `is/akis.py` | Akış hattı |
| `is/haber_ortak.py` | İkisinin ortak şeması ve konu çıkarma kuralı |
| `is/a6_*`, `a7_*`, `a8_*`, `a10_*`, `watermark_deneyi.py` | Ölçüm ve deneyler |
| `araclar/` | Kitin üreticisi + bizim `patlama.py`, `akis_dogrula.py`, `a9_mongo_olcum.py`, `a12_arama.py` |
| `analiz/` | Ölçek hesabı, grafikler |
| `portal/` | Web sayfası |
| `kanit/` | Bütün kanıtlar; `olcumler.csv` her ölçümü, `kirilma-*.log` deney günlüklerini tutar |
| `docs/` | Rapor metni, sunum, PDF üretme betiği |

**Önerilen okuma sırası:** bu dosya → `docs/sunum.html` → rapor §8 ve §11 → `is/akis.py`.

## 9. Sizden beklenenler

1. **Bölüm 5'teki kararları inceleyin.** Katılmadığınız varsa söyleyin. Hepsi onaylanınca rapor §12'deki "grup incelemesi bekliyor" cümlesini güncelleyeceğiz.
2. **Ad, soyad, numara ve katkı beyanı** (rapor §1 ve §13, sunumun ilk slaydı).
3. **Spark UI ekran görüntüleri** (komut README adım 3.3'te; görev dağılımı sayıları zaten raporda).
4. **Sıfırdan kurulum denemesi.** Kodu en az yazan üye temiz bir klonda [README.md](README.md)'yi uygulasın.
5. **Sunum provası** (10 dk) ve yedek ekran kaydı.
6. **Teslim:** 11 Aralık 2026 Cuma 23.59. `git tag teslim`, push, commit kimliğini kapağa yazmak, PDF'i yeniden üretmek, SABIS. Geç teslim kabul edilmiyor.
