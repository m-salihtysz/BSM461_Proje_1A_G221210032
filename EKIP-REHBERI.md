# Ekip rehberi: ne yaptık, neden yaptık, nasıl yaptık

Bu dosya projeye dışarıdan bakan grup üyesi içindir. Baştan sona okumak yaklaşık 20 dakika sürer. Amaç: sunumda
hocanın sorusunu üçümüzün de yanıtlayabilmesi. Ayrıntı ve bütün tablolar [docs/rapor-taslak.md](docs/rapor-taslak.md)'de,
çalıştırma adımları [README.md](README.md)'de. Buradaki "§" numaraları rapor bölümleridir.

**İçindekiler:** [1 Amaç](#1-amacımız) · [2 Büyük resim](#2-büyük-resim) · [3 Kavramlar](#3-önce-bilmeniz-gereken-kavramlar) ·
[4 Adım adım](#4-adım-adım-ne-yaptık) · [5 Kararlar](#5-kararlar-tek-tabloda) · [6 Bilinen zayıflıklar](#6-bilinen-zayıflıklar) ·
[7 Olası sorular](#7-hocanın-sorabileceği-sorular) · [8 Dosyalar](#8-hangi-dosya-ne-işe-yarar) · [9 Sizden beklenen](#9-sizden-beklenenler)

---

## 1. Amacımız

BSM 461 dönem projesi, Şablon 4: Türkçe haber akışı. Hocanın verdiği Docker kiti üzerinde, haberin üretildiği andan
ekranda görüldüğü ana kadar çalışan bir büyük veri hattı kurmak ve **her kararı ölçümle gerekçelendirmek**.
Ölçülmeden yazılan bir sayı ilgili bileşeni sıfırlar; bu yüzden rapordaki her ölçüm `kanit/olcumler.csv`'de durur.

**Grubumuzun senaryo kartı** (`kanit/senaryo.txt`). Kararların çoğu buradaki sayılardan çıkıyor:

| Koşul | Değer |
|---|---|
| Hız | saniyede 2.500 haber, en yoğun saatte 2 katı |
| Uyarı | en geç 5 saniyede |
| Geç gelen veri | haberlerin %5'i, en fazla 30 dakika geç |
| Geç kalıp atılan | en fazla %0,1 |
| Ham veri saklama | 365 gün |
| Servis sorgusu | p99 en fazla 200 ms |

Asıl zorluk ilk bakışta çelişen üç koşul: **5 saniyede uyar, 30 dakika geç gelen veriyi kaçırma, en fazla %0,1 kaybet.**
Nasıl çözdüğümüzü aşağıda, bölüm 4.5 anlatıyor.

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
  (kitin)        │                                                  │   localhost:8000
                 └─▶ S3 ─────▶ Spark (toplu) ─▶ Delta ─▶ Elasticsearch
                     ham JSON  is/toplu_is.py   temiz    Türkçe arama
                     5 milyon                   tablo
```

İki yol var, çünkü iki farklı ihtiyaç var:

- **Akış yolu (üst):** "Şu an ne oluyor?" Saniyeler içinde yanıt ister.
- **Toplu yol (alt):** "14 günde ne oldu?" Bütün geçmişe bakar, dakikalar sürebilir.

Toplu yol akışı da besler: "normal hız" ölçüsü geçmiş 14 günden hesaplanır, akış işi bunu okuyup uyarı verir.

| Bileşen | Bizdeki görevi |
|---|---|
| Kafka | Haberleri sıraya alan tampon. Spark dursa bile haber kaybolmaz |
| Spark | Hem akış hem toplu hesaplamayı yapan motor |
| S3 (SeaweedFS) | Ham ve işlenmiş dosyaların deposu |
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

### 4.1 Ölçek hesabı: neden dağıtık sistem? (Z1, §4)
Bir haber ortalama 327 bayt. 2.500 × 327 B × 86.400 s = **günde 70,63 GB**, 365 günde **25,78 TB**.
- Haberin gelişi sorun değil: tepede 1,64 MB/s, ağ kartı 125 MB/s.
- Geçmişi taramak sorun: 25,78 TB tek makinede **57,3 saat**, bilgisayarın diski de 5,1 günde dolar.
- Sonuç: ilk tıkanan **aktarım ve depolama**, işlemci değil. Dağıtık sistemi gerekli kılan büyüyen geçmiştir.

### 4.2 Depolama: hangi biçim, hangi dizin? (Z2, Z4, §5)
5 milyon haber (14 gün) ürettik, aynı sorguyu dört biçimde üçer kez çalıştırdık:

| Biçim | Boyut | Sorgu |
|---|---|---|
| JSON | 1.635,5 MB | 4,460 s |
| Parquet snappy | 196,9 MB | 0,869 s |
| Parquet zstd | 121,1 MB | 0,547 s |
| **Parquet gzip** ✓ | **106,5 MB** | 0,570 s |

zstd ile gzip'in hız farkı ölçüm oynamasının içinde, ama gzip %12 küçük. Darboğaz depolama olduğu için **gzip** seçtik.
Ders notu zstd öneriyor; kendi verimizde ölçtüğümüz için bilerek ayrıldık.
Dizinler **`tarih=YYYY-MM-DD/`** düzeninde, çünkü sorgularımız tarih aralıklı: tek gün sorulduğunda yalnızca o gün okunuyor (§7: 2,7 kat hızlı).

### 4.3 Bölümleme: veri dengesiz (Z3, §6)
Tek bir kaynak (**ajans-kuzey**) haberlerin **%50,9'unu** üretiyor. Kaynağa göre bölersek en dolu bölüm ortalamanın
**4,43 katı** oluyor. Bölüm sayısını artırmak çözmez, çünkü hash bir anahtarı parçalayamaz.

Kaynak başına sıralı bir işte anahtarı **(kaynak, tarih)** yaptık: 8,68 s → **3,74 s**. Bedeli, gece yarısını aşan 91 aralığın kaybolması.
Tuzlama yapmadık, çünkü tuz sırayı bozar. Sayım ve toplam işlerinde çözüm gerekmiyor; Spark zaten önce yerelde topluyor (combiner).

**CAP:** Alımda (Kafka) tutarlılığı seçtik, kayıp yerine durmak daha iyi. Sunumda (Mongo, ES) erişilebilirliği seçtik, birkaç saniye eski gündem zararsız.

### 4.4 Toplu hat ve Delta (Z5, Z7, Z10, §5.3, §7, §10)
`is/toplu_is.py` sırayla: ham JSON'u oku → tekrarları ayıkla → kusurluları işaretle → konuyu çıkar → Delta'ya yaz → `kaynaklar.csv` ile birleştir → iki soruyu yanıtla.

**Kirli veri.** 9.917 tekrar ve 9.951 kusurlu satır (%0,199) vardı.
- Tekrarı `haber_id`'ye göre değil **birebir satıra göre** ayıkladık. 1.888 haberin kimliği yok; kimliğe göre ayıklasak 1.887 haber sessizce silinirdi.
- Kusurluyu **atmadık, işaretledik**. Hepsini atmak %0,199 kayıp olurdu, kartın sınırı %0,1. Metni boş bir haber kaynak sayımında hâlâ geçerli.

**Performans ölçümleri** (3'er tur):

| Karar | Yavaş | Hızlı |
|---|---|---|
| Join | sort-merge 5,605 s | **broadcast 2,211 s** |
| JSON şeması | otomatik çıkarım 12,771 s | **elle 3,774 s** |
| Tarih filtresi | 14 gün 1,416 s | **1 gün 0,525 s** |

(Join ölçümünü dört ayrı çalıştırmada yineledik; broadcast hep 2,3–3,1 kat hızlı. Tablodaki ilk çalıştırma.)

**Delta deneyi.** Yazma sürerken işi `kill -9` ile öldürdük. Delta tablosu 4.990.083 satırla **aynen kaldı**; çıplak
Parquet'te **bütün veri gitti**. Parquet `overwrite` önce eskiyi siler; Delta yeniyi yanına yazar, en son tek bir günlük kaydıyla görünür kılar.

**Bulgular** (`analiz/grafikler/`): iki ajans haberlerin %70,7'sini üretiyor; üç kaynak tek kategoriye yoğunlaşıyor (%65);
gündem 3 saatlik bloklar hâlinde değişiyor.

### 4.5 Akış hattı (Z8, §8)
`is/akis.py` tek uygulama, iki sorgu. Önemli beş karar:

1. **Watermark 30 dakika.** Altı değeri aynı anda, aynı mesajlarla denedik:

   | Watermark | Kayıp |
   |---|---|
   | 2 dk (kitin varsayılanı) | %4,661 |
   | 29 dk | %0,129 (sınırı geçiyor) |
   | **30 dk** | **%0,000** |

2. **`update` çıktı kipi.** Çelişkiyi çözen bu: sonuç hemen yazılır, geç haber gelince düzeltilir. `append` olsaydı uyarı 30 dakika beklerdi. Ödediğimiz bedel gecikme değil bellek.
3. **Checkpoint yerel diskte.** S3'te her yığın 5,00 s sürüyordu, yerelde **1,08 s**. Bedel: disk ölürse checkpoint gider, iş Kafka'da duran veriyi baştan sayar.
4. **Kafka 4 bölüm.** Hız için 1 bölüm yeter (ölçülen 73.334 kayıt/s); Spark 4 çekirdekle paralel okusun diye 4. Daha fazlası dengesizliği artırıyor (16 bölümde 8,14).
5. **Uyarı eşiği X = 2, beklenen haber ≥ 20.** 14 günlük normal veride **0 yanlış uyarı** (X = 1,75'te 4). Taban şart, çünkü gece az haberli dakikalarda oran kendiliğinden oynuyor.

**Sonuç:** en yeni haberin Mongo'ya yansıması p99 **3,19 s** (sınır 5 s). Akış işini öldürüp 60 s sonra açınca **0 eksik, 0 fazla**.

**Neden tam bir kez sayıyor?** Üç parça birlikte: checkpoint nerede kalındığını bilir; Mongo'ya artış değil mutlak sayı
yazılır, bu yüzden iki kez yazmak zarar vermez; üreticinin çift gönderdiği mesaj özetinden tanınır.

### 4.6 Servis ve arama (Z6, Z9, §9)
**MongoDB.** Üç erişim deseni, üçüne de indeks. 30 günlük sentetik veride indekssiz p99 707 ms, indeksle **1,67 ms** (sınır 200 ms).
Canlı veri küçük olduğu için orada indekssiz de yetiyor; farkı görmek için veriyi büyüttük.

**Elasticsearch.** Aynı 100.000 haber, iki indeks:

| Arama | Türkçe analizör | standard |
|---|---|---|
| ihracatımızdan | **10.340** | 3.296 |
| faizlerimizden | 10.235 | **0** |

10.340'ı, "ihracat" kökünü ayrı bir yolla sayarak da doğruladık. Bedel: "maçlar" arayan "maç" haberlerini de görür.

### 4.7 Sistemi bilerek kırdık (Z11, §11, en yüksek puan: 20)

| # | Ne yaptık | Ne oldu |
|---|---|---|
| K1 | Kafka 60 s durdu | Üretici kaybetmedi ama **akış işi öldü, 15.100 haber sayılmadı**. Kendini yeniden başlatır yaptık, tekrar denedik: 0 / 0 |
| K2 | S3 durdu | Delta bozulmadı; akış etkilenmedi (checkpoint yerelde) |
| K3 | Tepe yük | 6.849 haber/s'ye kadar p99 ≤ 3,0 s; ~35 bin/s'ye ani sıçramada 6,56 s, **sınır aşıldı** |
| K4 | Geç veri %30'a çıktı | 30 dk watermark ile kayıp %0; 2 dk olsaydı %27,404 |
| K5 | Akış işi `kill -9` | 0 eksik, 0 fazla |
| K6 | Elasticsearch durdu | Arama 25–35 s askıda kalıyordu; portala 2 s sınır koyduk, artık 2,2 s'de ileti veriyor |
| K7 | Yazma `kill -9` | Delta sağlam, Parquet'te bütün veri gitti |

Anlatmaya en değer olan **K1**: üreticinin sayacı hiç durmadı, sorun iki adım ötedeydi. Biz kendi sistemimizde bir hata bulduk, düzelttik ve aynı deneyle doğruladık.

## 5. Kararlar tek tabloda

Bunların arkasında **üçümüz de durabilmeliyiz**. "Onay" sütunundaki kararlar sizin incelemenizi bekliyor.

| Karar | Gerekçe (ölçüm) | Rapor | Onay |
|---|---|---|---|
| Dört soru | Kart + ilk veri incelemesi | §2 | 23 Kas'ta kabul edildi |
| Parquet + gzip | En küçük: 106,5 MB | §5.1 | 23 Kas'ta kabul edildi |
| `tarih=` dizinleri | Sorgular tarih aralıklı | §5.2 | 23 Kas'ta kabul edildi |
| Mimari şema ve garanti tablosu | – | §3 | ☐ bekliyor |
| (kaynak, tarih) bileşik anahtar | 8,68 → 3,74 s | §6 | ☐ bekliyor |
| Kusurluyu at değil işaretle | Atmak %0,199 > %0,1 | §7 | ☐ bekliyor |
| Broadcast join | 2,3–3,1 kat hızlı | §7 | ☐ bekliyor |
| X = 2, taban ≥ 20 | 0 yanlış uyarı | §7 | ☐ bekliyor |
| Boş kategori → "bilinmiyor" | 1.978 satır, Delta sürüm 1 | §5.3 | ☐ bekliyor |
| 4 Kafka bölümü | Dengesizlik 2,04 | §8.1 | ☐ bekliyor |
| Yerel checkpoint + RocksDB | 5,00 → 1,08 s | §8.3 | ☐ bekliyor |
| 30 dk watermark | Kayıp %0,000 | §8.4 | ☐ bekliyor |
| MongoDB modeli ve indeksler | p99 < 5 ms | §9.1 | ☐ bekliyor |

## 6. Bilinen zayıflıklar

Bunları rapor da açıkça yazıyor. Sorulursa saklamayın; ölçüp bildiğimizi gösterir.

- Patlamanın **ilk** haberinden uyarıya kadar geçen süre 7 denemenin 2'sinde 5 s'yi aştı (en çok 6,18 s). Hat gecikmesi değil: "2 kat" eşiğinin dolması zaman alıyor.
- Gündem kategorisindeki deneme patlaması uyarı vermedi. Payı %22 olan bir kategoride 2 kata çıkmak daha zor.
- Bütün kategoriler birlikte artarsa uyarı çıkmaz. Bu bilerek: soru tek bir kategorinin patlaması.
- 30 dakikadan geç gelen haber kaybolur; 30 dakikadan uzun aralıkla gelen kopya yakalanmaz.
- MongoDB'nin durmasını ve akışın yerel diskinin kaybını **denemedik**.
- Her bileşen tek kopya (kit sınırı). Üretimde ne olacağı §3 Tablo 3.2'de.
- Portal arayüzü tarayıcıda denenmedi, yalnızca API'si sınandı.
- README temiz bir klonda baştan sona henüz denenmedi.

## 7. Hocanın sorabileceği sorular

| Soru | Kısa yanıt |
|---|---|
| Neden Kafka var, doğrudan Spark'a yazılsa? | Spark durunca haber kaybolurdu. K5'te iş 60 s kapalıydı, Kafka'da bekleyenler sonra işlendi |
| Bölüm sayısını artırsanız denge düzelmez mi? | Hayır. Tek anahtar %50,9; N 4'ten 16'ya çıkınca en dolu bölüm hep %50,9 |
| O zaman anahtarı değiştirin? | Üretimde `haber_id` olurdu (denge 1,00). Üretici hocanın kiti, değiştirmedik |
| 30 dakika bekleyip 5 saniyede nasıl uyarıyorsunuz? | Beklemiyoruz: `update` kipi hemen yazar, geç gelen sonra düzeltir |
| Neden 29 dakika değil? | Ölçtük: %0,129 kayıp, sınır %0,1 |
| "Tam bir kez" mi? | Sonuçta evet: checkpoint + mutlak sayıyla upsert + tekrar ayıklama. K5'te 0 / 0 |
| Üretici neden `acks=all`? | Kayıp sınırı %0,1. Yaklaşık %29 yavaş ama ihtiyacın 14 katından hızlı |
| Delta neden gerekli? | K7: aynı kesintide Parquet'in bütün verisi gitti |
| Delta'nın bedeli? | 1.978 satırı düzeltmek için 112 dosyanın tamamı yeniden yazıldı |
| Neden cache kullanmadınız? | Denedik: 1,6 GB'ı 1 GB sürücüde cache'leyince iş çöktü (`kanit/kirilma-a6-cache-oom.log`) |
| Neden checkpoint S3'te değil? | Yığın 5,00 s sürüyordu, 5 s sınırını yiyordu. Üretimde HDFS gibi hızlı ve çoğaltılmış disk olur |
| Standart analizör neden yetmiyor? | Türkçe ekleri ayırmıyor: "faizlerimizden" 0 sonuç |
| KVKK? | Metinler kalıp, 117 farklı kelime, kişi adı yok (5 milyon satırda denetlendi). Gerçek haberde maskeleme gerekirdi |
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
| `kanit/` | Bütün kanıtlar; `olcumler.csv` her ölçümü, `kirilma-K*.log` deney günlüklerini tutar |
| `docs/` | Rapor metni, sunum, PDF üretme betiği |

**Önerilen okuma sırası:** bu dosya → `docs/sunum.html` → rapor §8 ve §11 → `is/akis.py`.

## 9. Sizden beklenenler

1. **Bölüm 5'teki kararları inceleyin.** Katılmadığınız varsa söyleyin. Hepsi onaylanınca rapor §12'deki "grup incelemesi bekliyor" cümlesini güncelleyeceğiz.
2. **Sıfırdan kurulum denemesi.** Kodu en az yazan üye, temiz bir klonda [README.md](README.md)'yi baştan sona uygulasın ve takıldığı her yeri yazsın.
3. **Ad, soyad, numara ve katkı beyanı** (rapor §1 ve §13, sunumun ilk slaydı).
4. **Spark UI:** Jobs ve Stages görüntüleri kondu (rapor §7); yalnızca sort-merge join aşamasının Summary Metrics görüntüsü eksik (komut README adım 3'te).
5. **Şube yazımını ("2A") hocayla teyit edin.**
6. **Sunum provası** (10 dk) ve yedek ekran kaydı.
7. **Teslim:** 11 Aralık 2026 Cuma 23.59. `git tag teslim`, push, commit kimliğini kapağa yazıp PDF'i yeniden üretmek, SABIS. Geç teslim kabul edilmiyor.
