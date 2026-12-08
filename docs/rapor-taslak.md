# BSM 461 Büyük Veriye Giriş — Dönem Projesi Raporu

> Bu rapordaki her ölçüm `kanit/olcumler.csv`'de bir satıra karşılık gelir.

## 1. Kapak

**Tablo 1.1 — Grup ve teslim bilgileri**

| Alan | Bilgi |
|---|---|
| Grup kodu | G221210032 |
| Şube | 1A |
| Üyeler | Talha Göneç (G221210032) · Mehmet Salih Tüysüz (G231210017) · Yunus Suntay (G231210039) |
| Şablon | 4 — Metin / haber akışı analitiği |
| Depo | https://github.com/m-salihtysz/BSM461_Proje_1A_G221210032 |
| Teslim commit'i | *(`git rev-parse teslim`)* |

**Tablo 1.2 — Senaryo kartı** (`kanit/senaryo.txt`, `araclar/senaryo.py --grup G221210032 --sablon haber`)

| Koşul | Değer |
|---|---|
| Sistem | bir haber toplayıcı |
| Ortalama hız | saniyede 600 haber |
| Tepe yük | en yoğun saatte ortalamanın 8 katı |
| Uyarı süresi | akış sorusunun cevabı en geç 600 saniyede |
| Geç veri | olayların %1'i en fazla 2 dakika geç gelir |
| Kayıp sınırı | geç kalıp atılan olay: **hiçbir olay kaybolmamalı** |
| Saklama | ham veri 30 gün |
| Servis sorgusu | p99 en fazla 2.000 ms |

**Grup kodu düzeltmesi.** Çalışmanın ilk bölümü yanlışlıkla G231210017 koduyla yapıldı. Bu Mehmet Salih
Tüysüz'ün numarasıdır; üç numaranın en küçüğü ise Talha Göneç'in G221210032'sidir. 4 Aralık 2026'da hata fark edildi; yönergenin SSS'sine uyularak veri doğru kodla (G221210032) yeniden
üretildi ve bu rapordaki **bütün** ölçümler yeni veriyle tekrarlandı. Eski ölçümler yalnızca git geçmişinde durur; rapora
girmedi. Kod ve deney betikleri iki koşuda aynıdır.

## 2. Özet

**Tablo 2.1 — Projenin yanıtladığı dört soru** (grupça kabul edildi)

| | Soru | Tür | Dayanak |
|---|---|---|---|
| Akış 1 | Son 1 saatte başlıklarda en çok geçen 10 konu nedir? (1 saatlik kayan pencere, dakikada bir güncellenir) | sıralama / eğilim | Gündem konuları saatler içinde değişiyor (Şekil 10.3) |
| Akış 2 | Bir kategorinin dakikalık haber hızı normalinin X katını aşınca uyarı | eşik | Kart: uyarı ≤ 600 s. X, toplu veride ölçülen dakikalık oran dağılımından seçildi (§7) |
| Toplu 1 | Kaynak karşılaştırması: kaynak türüne göre (`kaynaklar.csv` join) hacim ve kategori dağılımı | karşılaştırma | A3: kaynak payları çok dengesiz (en büyük kaynak %45,0) |
| Toplu 2 | Gündem konularının günler ve saatler boyunca seyri | eğilim | A3: başlıklarda konu yoğunlaşması |

**Ne kurduk:** haberler Kafka'ya akıyor; tek bir Spark Structured Streaming uygulaması iki akış sorusunu yanıtlayıp MongoDB'ye
yazıyor. Geçmiş 5.000.000 haber (30 gün) S3'te ham JSON olarak duruyor; Spark toplu işi temizleyip Delta tablosuna, oradan Türkçe
analizörlü Elasticsearch indeksine taşıyor.

**En önemli üç bulgu:**
1. **Aynı soru, farklı kart, farklı cevap:** akış checkpoint'i S3'te yerel diskten 3 kat yavaş (yığın 4,93 ↔ 1,57 s), ama kartın uyarı
   sınırı 600 s. Dayanıklılığı seçtik; bedeli ölçüldü: S3 60 s durunca akış 89 s bekledi ve **hiçbir olay kaybolmadı**.
2. **"Hiçbir olay kaybolmamalı" ölçülebilir bir sınır:** 110 s watermark %30 geç veride 4 olay kaçırdı, 120 s sıfır; 1 dk payla 3 dk seçtik.
   Altı bilinçli arızanın (Kafka, S3, 8× tepe, akış `kill -9`, …) hepsinde Kafka ↔ MongoDB karşılaştırması **0 eksik / 0 fazla**.
3. **Tek kaynak (ajans-kuzey) haberlerin %45,6'sı** ve haberlerinin %65'i gündem; Kafka bölüm sayısını artırmak bunu dağıtmıyor
   (N=4'te bir bölüm boş, N=16'da dengesizlik 7,20). Sıralı toplu işte bileşik anahtar 6,35 s'yi 3,64 s'ye indirdi.

## 3. Mimari — Z0

**Şekil 3.1 — Omurga şeması (H1 §12) bizim sistemimiz için**

![Omurga şeması](omurga.svg)

**Tablo 3.1 — Mimari bileşenler, sürümleri ve seçim gerekçeleri**

| Kutu | Bileşen ve sürüm | Neden bu bileşen | Karar adımı |
|---|---|---|---|
| ① Olay kaynağı | `araclar/uretici.py` (kit) | Yönerge: üreticiyi siz yazmazsınız | — |
| ② Toplama | Kafka üretici istemcisi, `acks=all` + idempotent (kit varsayılanı) | Kart: hiçbir olay kaybolmamalı → onaysız yazma (acks=0/1) kabul edilemez (§8.1) | A11 |
| ③ Kuyruk | Apache Kafka 4.0.0, KRaft (ZooKeeper yok) | Üretici hızlı/tüketici yavaşken tampon; tepe yük 8× olduğu için akış işi geride kalsa bile olay kaybolmaz (H1 §12) | A11: bölüm sayısı, anahtar |
| ④ Akış işleme | Spark 3.5.3 Structured Streaming | Toplu hatla aynı motor ve DataFrame API'si; olay zamanı + watermark desteği | A11 |
| ⑤ Ham depolama | SeaweedFS 4.48 (S3 uyumlu), JSON | 30 gün × 16,85 GB/gün = 505 GB ham → ucuz nesne deposu; akış checkpoint'i de burada (§8.3) | A6: biçim, dizin düzeni |
| ⑥ Toplu işleme | Spark 3.5.3 + Delta Lake 3.2.1 | Delta = atomik teslim (H4 §6.4); 10–100 katında paralel okuma (§4) | A8, A10 |
| ⑦ Servis deposu | MongoDB 7.0 (akış sonuçları) · Elasticsearch 8.15.3 (arama) | Servis p99 ≤ 2.000 ms; "ihracatımızdan" araması Türkçe analizör ister | A9, A12 |
| ⑧ Sunum | Portal: FastAPI + tek HTML sayfası (`portal/`) | Canlı gösterim; React derlemesi bu kadar küçük arayüz için gereksiz | §11 K6 |

**Kit sadeleştirmesi:** gerçek sistemde ham kopya Kafka'dan S3'e bir bağlayıcıyla (ör. bir sink işi) akardı; kitte ham geçmiş
veri `uretici.py --toplu` ile **doğrudan** S3'e yazılıyor. Yani ⑤'e giden ok bizde ②'den değil, ①'den çıkıyor. Elasticsearch,
Delta tablosunun sürüm 0'ından alınmış tek sürümlük bir Parquet kopyasından yüklenir (`a10_delta.py --adim hazirla`): Delta
klasöründe eski sürümün dosyaları da durduğu için dosyaları doğrudan okumak satırları iki kez sayardı.

**Tablo 3.2 — Garanti tablosu (H3 §10: her ok için üç soru)**

| Ok | ① Kaç kopya (kit → üretim) | ② Sıra garantisi | ③ Ağ bölünürse | Teslim garantisi |
|---|---|---|---|---|
| ① → ② üretici → Kafka | 1 → 1 (istemci) | Bölüm içinde; idempotent üretici yeniden denemede sırayı korur | Üretici tamponlar ve yeniden dener: Kafka 60 s kapalıyken 180.000 olayın hepsi ulaştı (K1) | Ağ kaynaklı tekrar engellenir (idempotent); uygulama tekrarı **engellenmez** → akışta ayıklanır |
| ② → ③ Kafka konusu | 1 → 3, `min.insync.replicas=2` | Yalnızca **bölüm içinde**; anahtar=kaynak olduğu için kaynak içinde sıralı, kaynaklar arası sıra yok | `acks=all` + min ISR → çoğunluk yoksa yazma durur (**C** tarafı) | — |
| ③ → ④ Kafka → Spark akış | Checkpoint S3'te (kitte tek düğüm → üretimde çoğaltılmış nesne deposu) | Bölüm içinde; geç veri olay zamanına göre pencereye girer (3 dk watermark) | Kafka 60 s yokken yığın 77 s bekledi, sonra devam etti: 0 eksik / 0 fazla (K1); sorgu düşerse 10 s arayla aynı checkpoint'ten yeniden başlar | Checkpoint → en az bir kez okuma; `kill -9` deneyi: 0 / 0 (K5) |
| ④ → ⑦ Spark → MongoDB | 1 → 3 (replica set) | Gerekmez: her yazma mutlak sayı, son yazan kazanır | Kitte `w:1`, tek düğüm; üretimde `majority` — yazma durur, akış checkpoint'te bekler | Belirlenimci `_id` + upsert → idempotent; ③→④ ile birlikte **sonuçta tam bir kez** |
| ① → ⑤ üretici → S3 ham | 1 → sağlayıcı/çoğaltma | Yok (günlük dosyalar) | S3 60 s yokken akış da durdu (checkpoint orada), 89 s sonra devam etti: 0 / 0 (K2); toplu iş baştan çalıştırılır | — |
| ⑤ → ⑥ S3 → Spark toplu | — | Gerekmez (toplu) | İş başarısız olur, baştan çalıştırılır (ham veri duruyor, H1 §12) | Yeniden çalıştırılabilir; dönüşümler belirlenimci olmalı (H5 §11) |
| ⑥ → Delta tablosu | 1 → 3 | — | Delta commit atomik: yazma ortasında `kill -9` → tablo sürüm 0, 4.990.060 satır aynen (K7) | Atomik teslim (Delta günlüğü) |
| ⑥ → Elasticsearch | 1 düğüm, replika 0 → 3 düğüm, replika 1 | — | ES kapalıyken doğrudan istemci 34 s askıda kalıp hata verdi (K6) | `_id` satır özetinden (belirlenimci): aynı 100.000 haber ikinci kez yüklenince artış 0 belge |
| ⑦ → ⑧ servis → portal | Kopya yok (durumsuz) | — | Depo kapalıysa 2,23 s'de 503 + ileti; öteki panel çalışır (K6) | Yalnızca okuma |

**Tablo 3.3 — Kitin tek bilgisayar sadeleştirmeleri ve üretimde olması gereken**

| Bileşen | Kitte | Üretimde | Neden |
|---|---|---|---|
| Kafka | 1 düğüm (KRaft, broker + controller aynı süreçte), replikasyon 1 | ≥ 3 aracı, replikasyon 3, `min.insync.replicas=2`; ayrı 3 controller | Tek düğüm ölürse veri gider; mutabakat için tek sayı (H3 §6) |
| S3 (SeaweedFS) | 1 düğüm, çoğaltma yok | Çok düğümlü / bulut nesne deposu | Disk ölürse ham veri ve akış checkpoint'i gider (H4) |
| Spark | `local[*]`: Driver + tek Executor aynı süreç, 4 çekirdek; shuffle bölümü 8; sürücü belleği 1 GB | Küme yöneticisi (YARN/Kubernetes) + birçok Executor | H6 §1.2; gerçek shuffle ağdan geçer |
| Elasticsearch | Tek düğüm, replika 0 | ≥ 3 düğüm, replika ≥ 1 | Kopya yok; düğüm ölürse indeks gider |
| MongoDB | Tek `mongod` | 3 üyeli replica set; gerekirse shard | Tek hata noktası |
| Güvenlik | Kapalı (şifre, TLS yok) | Kimlik doğrulama + TLS | Asla internete açık çalıştırılmaz |
| Ham veri yolu | `uretici.py --toplu` doğrudan S3'e | Kafka → S3 bağlayıcısı | Tek kaynaktan iki yol (H1 §12) |

## 4. Ölçek ve eşik kararı — Z1

Hesap `analiz/olcek.py` ile yapıldı. Girdiler: senaryo kartı (hız, tepe çarpanı, saklama) ve A3'te ölçülen olay başına ortalama
JSON boyutu **325 bayt** (1.501 mesaj). Birimler ondalık (1 GB = 10⁹ bayt); aktarım hızı için dersin sabiti: 1 Gb/s = 125 MB/s.

**Tablo 4.1 — Hacim (zarf arkası hesap)**

| | Ortalama olay/s | Tepe olay/s | Ort. MB/s | Tepe MB/s | Olay/gün | GB/gün | 30 günde ham | 30 günde Parquet |
|---|---|---|---|---|---|---|---|---|
| Kart (1×) | 600 | 4.800 | 0,20 | 1,56 | 51,8 milyon | 16,85 | **505,44 GB** | **33,36 GB** |
| 10× | 6.000 | 48.000 | 1,95 | 15,60 | 518,4 milyon | 168,48 | 5,05 TB | 333,59 GB |
| 100× | 60.000 | 480.000 | 19,50 | 156,00 | 5,18 milyar | 1.684,80 | 50,54 TB | 3,34 TB |

Hesap: 600 olay/s × 325 B = 195.000 B/s; × 86.400 s = 16,85 GB/gün; × 30 gün = 505,44 GB. Parquet sütunu A6'da ölçülen
oranla (Parquet gzip ÷ JSON = 108,0 ÷ 1.637,0 MB = **0,0660**, Tablo 5.1; `olcek.py --parquet-orani 0.0660`).

**Ortalamaya mı, tepeye mi göre?** İkisi farklı bileşenler için:
- *Depolama ortalamaya göre:* günlük toplam gün boyunca ortalama hızın birikimidir; tepe yalnızca en yoğun saattedir.
- *Akış bileşenleri tepeye göre:* tepe çarpanı **8** — en yoğun saatte saniyede 4.800 haber gelir. Hat ortalamaya (600/s) göre
  kurulursa o saatte saniyede 4.200 haber birikir, bir saatte 15,1 milyonluk kuyruk oluşur. Uyarı sınırı 600 s cömert olsa da
  bu kuyruk saatlerce erimez. Bu yüzden akış hattı 4.800/s'ye göre sınandı (§11 K3).

**Tablo 4.2 — Tek makine darboğaz analizi (H1)**

| Darboğaz | Hesap (1×) | Sonuç |
|---|---|---|
| Aktarım — alım | Tepe 1,56 MB/s ↔ tek 1 Gb/s ağ kartı 125 MB/s | Rahat sığar (%1,2) |
| Aktarım — geçmişi tarama | 505,44 GB ÷ 125 MB/s = **1,1 saat**; Parquet ile 33,36 GB → 4,4 dk | Tek makinede kabul edilebilir |
| Bellek | Bir günlük ham veri 16,85 GB × 3–5 (H1 §3) = 50,6–84,3 GB ↔ makinenin RAM'i 15,7 GB (Docker'a 7,6 GB) | Bir gün belleğe sığmaz → parça parça (Spark bölümleri, pencereler) işlenmeli |
| Depolama | 505 GB ham ↔ boş disk 304 GB | Ham JSON 30 günü tutamaz (18 günde dolar); Parquet ile 33 GB rahat sığar |
| Hesaplama | Kelime sayma, gruplama: hafif işlemler | Darboğaz değil |

**Tablo 4.3 — H1 §7 eşik tablosuna göre yerimiz**

| Hangi veri | Boyut | H1 §7 bandı | Tablonun önerdiği |
|---|---|---|---|
| Bir saatlik akış penceresi | 600/s × 3.600 s × 325 B ≈ 0,70 GB | < 1 GB | Tek makine, bellekte |
| Bir günlük ham veri | 16,85 GB | 10–100 GB | Tek makinede diskten akıtarak (DuckDB/Polars) |
| 30 günlük saklama, ham | 505 GB, **büyümüyor** (eski gün silinir) | 500 GB – birkaç TB | Tek sunucuda zorlanır |
| 30 günlük saklama, Parquet | 33,36 GB | 10–100 GB | Tek makine |

**Karar (dürüst sonuç).** Kartın 1× ölçeği **tek bir güçlü makineye sığar**: saklama 30 günde sabit olduğu için veri sürekli
büyümüyor, Parquet ile 33 GB kalıyor; H1'in karar ağacı ("> birkaç TB, sürekli büyüyor mu?") dağıtık sisteme götürmüyor. İlk
tıkanan **depolama** (ham JSON diski 18 günde doldurur) ve bunu biçim seçimi çözüyor, makine sayısı değil. COST dersi (H1 vaka
notu) burada geçerli: tek makine yeterken küme kurmak maliyettir.

Yine de Kafka + Spark kullanmamızın üç gerekçesi var: (1) **Büyüme:** 10× (5 TB ham, tepe 15,6 MB/s) ve 100× (50 TB, tepe
156 MB/s > 1 Gb/s ağ kartı) durumlarında dağıtık depolama ve paralel okuma zorunlu olur; aynı kod bir kümede değişmeden çalışır.
(2) **Ayrıştırma:** kart "hiçbir olay kaybolmamalı" diyor; Kafka, akış işi durduğunda ya da 8× tepede geride kaldığında olayları
saklayan tampondur — bu bir ölçek değil dayanıklılık gerekçesidir (§11 K1, K5). (3) Dersin kapsamı. Kit tek makinede çalışır;
verinin küçültülmüş bir örneğiyle (5 milyon haber, kartın ~2,3 saatlik akışı) çalışıyoruz.

**10 ve 100 katı:**
- *10×:* 5,05 TB ham / 334 GB Parquet; tek günü okumak 22,5 dk. Depolama dağıtık ve sütunlu olmalı. Alım (tepe 15,6 MB/s) tek ağ
  kartına sığar, ama anahtar `kaynak` kalırsa en büyük kaynak (%45) tek Kafka bölümüne yüklenir (§8.1).
- *100×:* 50,54 TB; tepe 156 MB/s **tek bir 1 Gb/s ağ kartını aşar** → Kafka birden çok aracıya yayılmalı ve anahtar değişikliği
  zorunlu olur (yükün %45'i ≈ 70 MB/s tek bölüme). Günde 5,2 milyar belge tek Elasticsearch düğümüne bırakılamaz (ölçmedik).

## 5. Depolama — Z2, Z4, Z7

### 5.1 Dosya biçimi (Z2)
Toplu veri: `uretici.py --grup G221210032 --sablon haber --toplu 5000000 --gun 30` (30 günlük, kartın saklama süresi kadar).
Ölçüm betiği `is/a6_bicim.py`: aynı ham veri, temizlemeden, dört biçimde; aynı sorgu (`kategori = 'ekonomi'` → kaynak başına
sayım, yalnızca 2 sütuna dokunur) her biçimde 3 kez. Spark 3.5.3 · kit (`local[*]`, 4 çekirdek, sürücü belleği 1 GB). JSON da
şema elle verilerek okundu (şema çıkarımının fazladan okuması ölçüme katılmadı).

**Tablo 5.1 — Biçim ve kodek karşılaştırması (5.000.000 satır)**

| Biçim | Boyut | JSON ÷ biçim | Dosya | Sorgu ort. (3 tur) | Turlar (s) |
|---|---|---|---|---|---|
| JSON (satır başına bir kayıt) | 1.637,0 MB | 1× | 30 | 3,991 s | 5,15 / 3,38 / 3,44 |
| Parquet snappy | 200,7 MB | 8,2× | 30 | 1,057 s | 1,55 / 0,81 / 0,81 |
| Parquet zstd | 122,4 MB | 13,4× | 30 | 0,873 s | 1,00 / 0,84 / 0,77 |
| Parquet gzip | 108,0 MB | 15,2× | 30 | **0,742 s** | 0,84 / 0,68 / 0,71 |

- Dört biçim de birebir aynı sonucu verdi (betik her turda karşılaştırır).
- İlk tur her biçimde daha yavaş (JVM ısınması, dosya önbelleği — H2 §8); ortalamaya dahil.
- Yazma süreleri tek ölçüm (snappy 38,9 s · zstd 22,0 s · gzip 23,4 s); snappy ilk sırada yazıldığı için ısınma maliyetini
  taşıyor → kodek kararına katılmadı.
- **H2 ile çelişen bulgu:** H2'nin satış verisinde zstd gzip'ten küçüktü; bizim Türkçe haber metinlerimizde gzip %11,8 daha küçük.
  H2 §7.5: "sıkışma oranı verinin özelliğidir, biçimin değil" — kendi verimizde ölçmenin nedeni.
- **Kodek kararı: Parquet + gzip.** Bu veride gzip hem en küçük (zstd'den %11,8, snappy'den %46 küçük) hem sorguda en hızlı
  (0,742 s; zstd 0,873 s). Z1'e göre ilk tıkanan depolama olduğu için boyut belirleyici. Ders notunun "depolama kritikse zstd"
  önerisinden (H2 §9) kendi ölçümümüze dayanarak ayrıldık.

**Yazarken yaşanan kırılma.** İlk deneme `partitionBy("tarih")` ile yazarken bellek taşmasıyla çöktü (`OutOfMemoryError`,
`kanit/kirilma-a6-yazma-oom.log`). 30 günlük veride günlük ham dosya ~55 MB'a düştü; Spark bir göreve birden çok gün verdi ve her
görev aynı anda birçok Parquet yazıcısı açtı (sürücü 1 GB). Çözüm: yazmadan önce `repartition("tarih")` — her görev kendi
günlerini yazar. Aynı düzeltme toplu işin Delta yazmasına da uygulandı (§7); yan kazanç: Delta tablosu günde tam bir dosya.

### 5.2 Nesne deposu ve dosya düzeni (Z4)
**Dizin düzeni: `tarih=YYYY-MM-DD/`**, hem ham (`s3://ham/haber/tarih=…/`) hem işlenmiş katmanda.

**Tablo 5.2 — S3 dizin bölümleme adaylarının karşılaştırması**

| Aday bölüm sütunu | Değer sayısı | Lehine | Aleyhine |
|---|---|---|---|
| **tarih** ✓ | 30 (günde 1) | Toplu 2 ve akış hep tarih aralığıyla sorgular → yalnızca ilgili günler okunur; `olay_zamani` hiç bozulmuyor (Tablo 10.1); saklama süresi dolan gün tek klasör silinerek atılır | Bir günü tüm kaynaklarıyla okur |
| kaynak | 6 | Kaynak karşılaştırması (Toplu 1) | Çok çarpık: en büyük kaynak %45,6 → bir bölüm verinin yarısına yakın; ayrıca 1.975 kayıtta `kaynak` eksik/boş |
| kategori | 8 | — | Sorgularımızın birincil filtresi değil; tarih × kategori dosya sayısını 8 katına çıkarır (küçük dosya, H4 §5) |

**Dosya sayısı ve boyutu:** ham katman 30 dosya × ~54,6 MB; Parquet gzip 30 dosya × ~3,6 MB. Parquet dosyaları H4 §11'in
"yüzlerce MB" ölçütünün çok altında; bu kitteki küçültülmüş örnektir. Kartın gerçek ölçeğinde günde 16,85 GB ham × 0,0660 ≈
1,1 GB Parquet düşer — o ölçekte günlük klasör birkaç yüz MB'lık dosyalara bölünür, küçük dosya sorunu kalmaz. 30 dosya için
birleştirme (compaction) gerekmedi.

**Nesne deposunun bedeli (H4 §6.4):** Spark'ın `partitionBy` ile yazdığı çıktı `_temporary/` → asıl dizine yeniden adlandırılarak
teslim edilir; S3'te bu kopyala + sil'dir, atomik değildir. Yarıda kesilen bir yazma yarım bir klasör bırakır ve okuyan iş hata
vermeden eksik veri görür → §5.3'teki deney bunu gösterir.

### 5.3 Tablo biçimi (Z7)
Ölçüm: `is/a10_delta.py`. Temiz toplu çıktı Delta tablosudur (`s3a://tablolar/haber`, 4.990.060 satır, `tarih` bölümlü, gzip,
30 dosya).

**Tablo 5.3 — Delta tablosu sürümleri ve zaman yolculuğu (`versionAsOf`)**

| Sürüm | İşlem | Satır | Kategorisi boş | "bilinmiyor" |
|---|---|---|---|---|
| 0 | WRITE (A8) | 4.990.060 | 2.054 | 0 |
| 1 | UPDATE: boş kategori → "bilinmiyor" (34,1 s) | 4.990.060 | 0 | 2.054 |

`kanit/delta-history.txt` = `DESCRIBE HISTORY`; sayılar `versionAsOf=0` ve `=1` ile okundu (zaman yolculuğu). `kusur` işareti
durduğu için düzeltme geri izlenebilir. **Bedel (copy-on-write):** 2.054 satır için 30 dosyanın tamamı yeniden yazıldı,
4.988.006 satır kopyalandı. Sık küçük güncelleme bu tabloya uygun değil; biz toplu düzeltme yapıyoruz.

**Tablo 5.4 — Yazma ortasında kesinti (`kill -9`) deneyi: Delta ↔ çıplak Parquet** (`kanit/kirilma-K7-delta-ctrlc.log`)

| Kesme anı | Delta | Çıplak Parquet |
|---|---|---|
| Önce | 4.990.060 satır, sürüm 0 | 4.990.060 satır |
| Yazma başladıktan 8 s sonra `kill -9` | **4.990.060 satır, sürüm 0** — bozulmadı | **Okunamadı:** `UNABLE_TO_INFER_SCHEMA` — `overwrite` eski dosyaları silmişti, yenileri teslim edilmemişti: **bütün veri gitti** |

Neden: Delta yeni dosyaları eskilerin **yanına** yazar, tek bir `_delta_log` girdisiyle görünür kılar; girdi yoksa dosya yoktur
(yetim dosyaları `VACUUM` temizler). Parquet `overwrite` önce siler, sonra taşır (H4 §6.4). **Tablo biçimi olmasaydı**
yaşayacağımız hata: yarıda kesilen gece işi sonrası 5 milyon satırlık tablonun boş klasöre dönmesi.

## 6. Bölümleme, çoğaltma, tutarlılık — Z3

Ölçüm: `is/a7_bolum.py`, A6'daki 5.000.000 satırlık Parquet (temizlenmemiş). Bölüm dağılımı Spark'ın kendi shuffle kuralıyla
hesaplandı — `pmod(hash(anahtar), 8)`, 8 = kitteki `spark.sql.shuffle.partitions` (H6 §4.4). Sıcak nokta ölçütü H3 §11: en dolu
bölüm ÷ ortalama > 1,5.

**Tablo 6.1 — Bölüm anahtarı adayları (8 bölüm)**

| Aday | Farklı değer | En büyük anahtarın payı | En dolu ÷ ortalama | Boş kova | Durum |
|---|---|---|---|---|---|
| kaynak | 7 (6 + boş) | %45,6 | **4,10** | 4 / 8 | sıcak nokta |
| kategori | 9 (8 + boş) | %35,3 | 2,83 | 2 / 8 | sıcak nokta |
| tarih | 30 | %3,3 | 1,60 | 0 / 8 | sıcak nokta (sınırda) |
| haber_id | 4.988.050 | ~%0 | **1,00** | 0 / 8 | dengeli |
| kaynak + tarih | 210 | %1,5 | 1,33 | 0 / 8 | dengeli |
| kaynak # tuz (0–7) | 56 | — | 1,48 | 0 / 8 | dengeli (sınırda) |

Notlar: kategori de çarpık (gündem %35,3; eşit dağılımda %12,5 olurdu). Nedeni Şekil 10.2'de: en büyük kaynak ajans-kuzey
haberlerinin %65'ini gündemden veriyor. tarih'te günler eşit (~166.000), ama 30 günü 8 kovaya hash'lemek bir kovaya 6 gün verdi
(6 ÷ 30 × 8 = 1,60). haber_id dengeli, ama sorgularımız haber_id ile gruplamaz. Tuz haber_id'den türetildi (rastgele değil,
belirlenimci — H5 §11).

**İki ders:** (1) "Hash anahtarları dağıtır, satırları değil" (H3 §3.2): kaynak'ta tek anahtar verinin %45,6'sı, hiçbir hash onu
bölemez (8 kovanın 4'ü boş). (2) Az farklı değerli anahtar, değerleri eşit olsa bile dengelenmez; denge için anahtarın kova
sayısından **çok** fazla değeri olmalı (tarih 30 değerle 1,60; kaynak + tarih 210 değerle 1,33).

**Tablo 6.2 — Sıcak noktanın bedeli ve çözümü: kaynak başına ardışık haber arası süre (3 tur)**

Bu iş combiner'la kurtarılamaz (H5 §6.1): pencere fonksiyonu bir kaynağın bütün satırlarını tek göreve toplayıp zamana göre
sıralar. Görev süreleri Spark UI REST API'sinden (`taskSummary`, `executorRunTime`).

| Bölüm anahtarı | Süre ort. | En uzun ÷ ortanca görev | Sonuç farkı |
|---|---|---|---|
| kaynak (önce) | 6,35 s (6,92 / 6,19 / 5,95) | **6,45** | — |
| kaynak + tarih (sonra) | **3,64 s** (4,18 / 3,63 / 3,12), 1,7× hızlı | **1,20** | 203 gün-aşırı aralık kayboldu (7 kaynak × 29 gün geçişi) |

**Karar: kaynak başına sıralı işlerde bileşik anahtar (kaynak, tarih).** Tuzlama değil, çünkü tuz bir kaynağın satırlarını
rastgele kovalara dağıtır ve "ardışık" kavramını bozar; sıralı işlerde tuzlama ancak ikinci bir birleştirme aşamasıyla çalışır
(H5 §6.3). Bileşik anahtar anlamı korur, bedeli ölçülü ve küçüktür (203 aralık, 5 milyon içinde). Kaynak başına **sayım/toplam**
işlerinde çözüm gerekmez: combiner sıcak anahtarı map tarafında tek sayıya indirir (H5 §6.3). Kafka konusunun anahtarı §8.1'de.

*Yan bulgu:* kaynak başına ortalama ardışık haber arası ajans-kuzey 1,14 s, ekonomi-gunluk 9,23 s; `kaynak`'ı boş kirli kayıtlar
ortalama 1.307 s aralıkla geliyor — kirli kayıtlar zamanda seyrek ve düzgün dağılıyor.

**Tekrar sonucu değiştiriyor mu? Evet.** Ham 5.000.000 satır, birebir tekilleştirilmiş 4.990.060. Kategori sayımında en büyük fazla
sayma **%0,206** (eğitim: +822). Kart "hiçbir olay kaybolmamalı" diyor; aynı ölçü tersinden de geçerli: sonuç çift sayılmamalı →
toplu işte tekrarlar ayıklanır (§7), akışta da (§8.6).

**Çoğaltma (kit → üretim):** Tablo 3.3'te. Kitte her bileşen tek kopya; üretimde Kafka 3 kopya + `min.insync.replicas=2`, MongoDB 3
üyeli replica set, Elasticsearch replika ≥ 1, nesne deposu sağlayıcının çoğaltması. Neden 3: tek düğüm arızasında hem yazma hem
okuma sürer ve çoğunluk tek sayıyla kurulur (H3 §4.3, §6).

**Tablo 6.3 — Yol bazında CAP ve PACELC tutarlılık kararları (H1 §9)**

| Yol | Bölünmede | PACELC | Gerekçe |
|---|---|---|---|
| Alım: üretici → Kafka | **C** — yazma durur (`acks=all`, `min.insync.replicas=2`) | PC/EC | Kart: hiçbir olay kaybolmamalı. Sessiz kayıp yerine durmak; üretici tamponlar ve yeniden dener |
| Sunum: gündem paneli (MongoDB), arama (ES) | **A** — eski ama cevap | MongoDB varsayılan PA/EC (H3 §5.3) | Gündem listesinin birkaç saniye eski olması zararsız (servis sınırı 2.000 ms); panelin açılmaması zararlı |

## 7. Toplu hat — Z5

**İş:** `is/toplu_is.py` (kitin iskeletinden uyarlandı). Ham JSON (S3) → şemayla okuma → tekrar ayıklama → kusur işaretleme +
konu çıkarma/düzeltme → Delta (`s3a://tablolar/haber`, `tarih` bölümlü, gzip) → `kaynaklar.csv` ile join → iki toplu soru. Kusurlu
satırlar ayrıca `s3a://tablolar/haber_karantina`'ya kopyalanır.

**Tablo 7.1 — Toplu temizleme ve zenginleştirme adımlarının özeti**

| Adım | Sonuç (5.000.000 ham satır) |
|---|---|
| Tekrar ayıklama (birebir satır) | 4.990.060 satır kaldı (9.940 atıldı) |
| Kusurlu satır (işaretlendi, atılmadı) | 9.979 — ham veride 9.998'di; 19'u birbirinin kopyası olduğu için tekrar ayıklamada gitti |
| Konu başlık yerine metinden çıkarıldı (düzeltme) | 1.936 |
| Konusu hiç çıkarılamayan | 0 |
| Delta yazma | 86,1 s (tek ölçüm, `repartition("tarih")` dahil) |

**Konu çıkarma** (`is/haber_ortak.py`, akışla ortak): başlık kalıbı `<Konu> <fiil>` ya da `<Konu>daki gelişmeler <fiil>` (A3'te
verideki 8 fiil ve Türkçe bulunma eki -daki/-deki/-taki/-teki). Başlık yoksa metnin ilk cümlesi aynı kalıpla okunur. Türkçe küçük
harf için `İ→i`, `I→ı` önce çevrilir; Spark'ın `lower()`'ı "İ"yi i + birleşik nokta yapar.

**Map / shuffle / reduce yapısı ve explain() yorumu** (`kanit/explain-1.txt`, Toplu 1, varsayılan ayarlar). Plan aşağıdan yukarı
okunur; H6 §5.5'in beş sorusu:

**Tablo 7.2 — Fiziksel yürütme planının (`explain-1.txt`) H6 §5.5 sorularına göre analizi**

| # | Soru | Bizim planda |
|---|---|---|
| ① | Kaç shuffle? | **2 Exchange → 3 aşama.** (6) BroadcastExchange shuffle değildir: 6 satırlık tablo her göreve kopyalanır |
| ② | Neden orada? | (10) `hashpartitioning(tur, kaynak, kategori, 8)` ← `groupBy`: aynı grubun satırları tek görevde buluşmalı · (12) `rangepartitioning(…, 8)` ← `orderBy`: sonuç aralıklara bölünüp sıralanır |
| ③ | Ön toplama? | **Var:** (9) `partial_count` — her görev kendi payını sayar, ağdan yalnızca ara sayımlar geçer (combiner, H5 §4) |
| ④ | Filtre okuyucuya indi mi? | **Evet:** `PushedFilters: [IsNotNull(kaynak), IsNotNull(kategori)]`. Boş satır çok az olduğu için blok atlatmaz; asıl kazanç sütun budaması |
| ⑤ | Gereksiz sütun? | **Hayır:** Delta tablosunun 11 sütunundan `ReadSchema: struct<kaynak, kategori>` yalnızca 2'si okunur (sütun budama, Z2). CSV tarafında da kullanılmayan `sehir`, `kurulus_yili` budandı |

**Join stratejisi:** `BroadcastHashJoin Inner BuildRight` — küçük taraf 10 MB eşiğinin (`spark.sql.autoBroadcastJoinThreshold`)
çok altında; 4,99 milyon satırlık büyük taraf yerinden kıpırdamaz (H5 §5.2).

**Tablo 7.3 — Performans kararı: join stratejisi (aynı sorgu, 3 tur, 4.990.060 satır)**

| Çalıştırma | Broadcast (BroadcastHashJoin) | Kapalı (SortMergeJoin) | Oran |
|---|---|---|---|
| `toplu_is.py` | **1,421 s** (1,58 / 1,24 / 1,44) | 5,053 s (6,08 / 4,39 / 4,69) | 3,6× |
| `a8_olcum.py` | 1,541 s (2,23 / 1,25 / 1,14) | 5,678 s (7,31 / 5,03 / 4,70) | 3,7× |
| `toplu_is.py` 2. koşu (Delta sürüm 1, Spark UI için) | 1,694 s (2,56 / 1,20 / 1,32) | 6,013 s (9,16 / 4,99 / 3,89) | 3,5× |
| Shuffle'a yazılan (Spark UI REST) | **0,023 MB** | 25,708 MB | ~1.100× |

Üç ayrı çalıştırmada broadcast **3,5–3,7 kat hızlı**; nedeni shuffle: sort-merge büyük tarafı da ağa çıkarır. Sonuç birebir aynı
(betik her turda karşılaştırır). Sort-merge'ü zorlamak için iki eşik kapatıldı: `spark.sql.autoBroadcastJoinThreshold` ve
`spark.sql.adaptive.autoBroadcastJoinThreshold` — ikincisi kapatılmazsa AQE çalışma anında broadcast'e geri döner ve ölçüm yanıltır.
**Karar:** varsayılan broadcast korunur; kaynaklar tablosu büyürse (H5 §5.3) eşik yeniden ölçülür.

**Tablo 7.4 — Diğer iki performans ölçümü (3 tur, `is/a8_olcum.py`)**

| Karar | Önce | Sonra | Kazanç | Okunan bayt |
|---|---|---|---|---|
| JSON şeması: çıkarım → elle | 18,852 s (28,50 / 19,93 / 8,13) | **3,768 s** (4,59 / 3,29 / 3,43) | 5,0× | 3.274 → 1.637 MB: çıkarım veriyi **bir kez fazladan** okur (H2) |
| Toplu 2: 30 gün → 1 gün (`tarih` filtresi) | 1,144 s | **0,533 s** | 2,1× | 3,05 → 0,12 MB (25×): bölüm budaması |

`kanit/explain-2.txt` (Toplu 2): filtresiz planda `PartitionFilters` yok; tek günlük planda `PartitionFilters: [… tarih = 2026-11-10]`
→ yalnızca o günün klasörü okunur. A6'daki `tarih=` düzeninin karşılığı budur.

**Inner join'in sessizce düşürdükleri:** kaynağı boş 1.970 + kaynağı dolu, kategorisi boş 2.054 = 4.024 satır (%0,081);
kaynağı dolu olup `kaynaklar.csv`'de bulunmayan **0**. Kart sıfır kayıp istediği için bunlar atılmıyor: karantina tablosunda
duruyor ve Delta sürüm 1'den sonra kategorisi boş olanlar "bilinmiyor" kategorisiyle Toplu 1'e giriyor (§5.3); geriye yalnızca
kaynağı bilinmeyen 1.970 satır kalıyor — bunların kaynak türü zaten bilinemez.

**Spark UI** (`spark-submit is/toplu_is.py --sablon haber --atla-yazma --bekle 600` → http://localhost:4040; 74 aşama). Görev süresi dağılımı Spark UI
REST API'sinden: ham JSON okuma aşaması 15 görev, en uzun ÷ ortanca **1,05** (dengeli); sort-merge join aşaması 4 görev, en uzun ÷
ortanca **1,53** — en büyük görev join'e giren 4.988.090 satırın 2.555.950'sini (%51,2) aldı: join anahtarı `kaynak` olduğu için A7'deki
sıcak nokta join'de de çıkıyor. Broadcast büyük tarafı `kaynak`a göre taşımadığı için bu yığılmadan da kaçınır.

![Şekil 7.1](../kanit/spark-ui-a8-jobs.png)
**Şekil 7.1 — Spark UI · Jobs sekmesi (`toplu-haber`, 74 tamamlanan iş).**

![Şekil 7.2](../kanit/spark-ui-a8-stages.png)
**Şekil 7.2 — Spark UI · Stages sekmesi (Aşama 124 sort-merge join ve Aşama 141 Delta okuma).**

![Şekil 7.3](../kanit/spark-ui-a8-summary.png)
**Şekil 7.3 — Spark UI · Aşama 124 (sort-merge join) 4 görev için Summary Metrics ve görev dağılımı (en büyük görev 2.555.950 kayıt).**

**Kirli veri kararı (Z10):** satırlar atılmaz, `kusur` sütunuyla işaretlenir; her soru yalnızca kendi ihtiyaç duyduğu alanı süzer
(Toplu 1: kaynak + kategori; Toplu 2: konu). Gerekçe: kart "hiçbir olay kaybolmamalı" diyor; kusurlu satırların hepsini atmak
verinin %0,200'ünü (9.998 satır) kaybettirirdi, oysa metni boş bir haber kaynak sayımında geçerlidir. Düzeltilebilen düzeltilir
(başlıksız 1.936 satırın konusu metinden, kategorisiz 2.054 satır "bilinmiyor"). Kusurlu satırlar denetim için karantina tablosunda
da durur.

**Akış 2'nin eşiği X (ölçülerek seçildi).** Mutlak "dakikada N haber" eşiği işe yaramaz: hız saate göre değişiyor ve toplu veri
(≈ 1,9 haber/s) ile akış farklı hızda. Bu yüzden oran ölçüldü: *gözlenen ÷ (kategorinin payı × o dakikanın toplamı)*; gece/gündüz
farkı ve `--hiz` sadeleşir. 334.743 kategori-dakikada oran p50 1,00 · p95 1,65 · p99 2,33 · p99,9 3,35 · en çok 6,27
(`kanit/olcumler.csv`). En büyükler gece az haberli dakikalardan geliyor (sayım gürültüsü), o yüzden bir de taban var:

**Tablo 7.5 — 30 günlük veride taban ve X eşiğine göre yanlış uyarı sayısı (kategori-dakika)**

| Taban (beklenen haber) | X = 1,5 | X = 1,75 | X = 2,0 | X = 2,5 |
|---|---|---|---|---|
| yok | 26.105 | 12.635 | 6.702 | 2.497 |
| ≥ 10 | 5.733 | 709 | 73 | 0 |
| **≥ 20** | 215 | 8 | **0** | 0 |
| ≥ 30 | 0 | 0 | 0 | 0 |

(30 günlük normal veride verilecek yanlış uyarı sayısı.) **Karar: X = 2, taban ≥ 20** — taban 20'de yanlış uyarı vermeyen en düşük X.
Taban 30'da X = 1,5 bile sıfır yanlış uyarı veriyor; ama taban yükseldikçe küçük kategoriler gece uyarı alamaz (beklenen 30'a
ulaşmaz) — duyarlılığı tabanla değil X ile ayarlamayı seçtik. Paylar `s3a://islenmis/haber_esik/`: gündem %35,3 · teknoloji %13,4
· ekonomi %11,4 · diğer beşi ~%8,0. **Sınırlar:** (1) bütün kategoriler birlikte artarsa (kartın ×8 tepesi) pay değişmez, uyarı
çıkmaz — bilerek: soru "kategori" patlaması. (2) Gündem (%35,3) için oran en çok 1 ÷ 0,353 ≈ 2,8 olabilir; 2 katı aşmak çok büyük
bir patlama ister (§8.5).

## 8. Akış hattı — Z8

İş: `is/akis.py` — tek Spark uygulaması, iki `writeStream` (iki ayrı `spark-submit` iki JVM demekti; kitin belleği dar).

### 8.1 Konu tasarımı
**Bölüm sayısı.** Kartın tepesi 8 × 600 = 4.800 haber/s × 325 B = 1,56 MB/s. Ölçülen tek bölüm kapasitesi (3 tur ort.): üretim 68.936 kayıt/s (acks=all), tüketim 96.995 kayıt/s — ihtiyacın 14 katından fazla;
yani Kafka açısından **1 bölüm yeter**. Spark'ın paralelliği için 4 çekirdeğe **N = 4**.

**Tablo 8.1 — Bölüm sayısı anahtarı dengelemiyor** (anahtar=`kaynak`, crc32 mod N — librdkafka'nın varsayılanı; N=3 gerçek konudaki
dağılımla birebir doğrulandı: 343 / 755 / 403)

| N | 1 | 2 | 3 | **4** | 6 | 8 | 12 | 16 |
|---|---|---|---|---|---|---|---|---|
| En dolu ÷ ortalama | 1,00 | 1,61 | 1,51 | **1,80** | 3,02 | 3,60 | 5,40 | 7,20 |
| En dolu bölümün payı | %100 | %80,7 | %50,3 | **%45,0** | %50,3 | %45,0 | %45,0 | %45,0 |

%45,0 tek bir anahtarın (ajans-kuzey) payıdır; hiçbir N bunu bölemez (H3 §3.2). N=4 bu alt sınıra ulaşan en küçük değerdir; daha
fazlası yalnızca boş bölüm ekler. **Dürüst not:** N=4'te bile bölümlerden biri boş kalıyor (675 / 537 / 289 / 0) — 6 kaynak 4
bölüme crc32 ile tam yayılmıyor; akış işinin 4 görevinden biri hep boş çalışır. **Sıra garantisi** kaynak içinde var, kaynaklar
arasında yok; akış soruları kaynak içi sıra istemediği için üretimde anahtar `haber_id` olurdu (A7: dengesi 1,00). Kitin üreticisi
anahtarı sabitliyor.

**Üretici ayarı.** acks=all + idempotent 68.936 kayıt/s; acks=1 + idempotent kapalı 88.842 kayıt/s (3'er tur; acks=all'un ilk turu soğuk JVM: 34.134). Bedel ~%22, ama iki değer de tepe ihtiyacın (4.800/s) 14 katından fazla. Kart "hiçbir olay kaybolmamalı" dediği için **acks=all + idempotent** tartışmasız; tek aracıda
acks=all yalnızca lider onayıdır, gerçek koruma üç kopya + `min.insync.replicas=2` ister.

### 8.2 Kararlar

**Tablo 8.2 — Akış hattı tasarım kararları ve gerekçeleri**

| Karar | Seçim | Gerekçe |
|---|---|---|
| `startingOffsets` | `earliest` | Yalnızca ilk başlatmada geçerli; iş üreticiden sonra açılsa da olay kaçmaz. Sonrasını checkpoint belirler |
| Akış 1 penceresi | Kayan 1 sa / 1 dk, tetik 60 s | "Son 1 saat, dakikada bir". Her olay 60 pencereye girer |
| Akış 2 penceresi | Sabit 1 dk, tetik **10 s** | Dakikalık hız; kategoriler sütun → oran için gereken toplam aynı satırda. Tetik §8.3'te |
| Çıktı kipi | `update` | `append` pencereyi ancak watermark geçince yazardı: Akış 1'de 1 sa pencere + 3 dk = 63 dk > kartın 600 s'si. Akış 2'de append yetişirdi (1 dk + 3 dk = 4 dk), ama uyarıyı 4 dk geç verirdi; update ile ilk dakika içinde |
| İlk 10 | Mongo'da sorgu anında | Akış toplulaştırmasında pencere başına sıralama yapılamaz |
| Tekrar | `dropDuplicatesWithinWatermark(xxhash64(mesaj))` | `haber_id` boş olabiliyor (A6); özet, 325 B gövdeyi durumda tutmaz. 64 bit özetin çakışması kuramsal olarak mümkün, ölçümlerimizde görülmedi (fark 0) |
| X | 2 kat, beklenen ≥ 20 | §7: 30 günde 0 yanlış uyarı |
| Durum deposu | RocksDB | Durum JVM yığını dışında; sürücü 1 GB ve iki kez bellek taşması yaşadık (§11.2) |

### 8.3 Checkpoint nerede dursun? — kart değişince karar da değişti
**Tablo 8.3 — Akış 2 yığın süresi, 600 haber/s (kartın ortalaması), 3 tur × 90 s, iki sorgu birlikte, RocksDB**

| Checkpoint · tetik | Yığın p50 (3 tur ort.) | p99 turlar |
|---|---|---|
| Yerel disk · 1 s | 1,57 s | 3,2 / 2,7 / 2,3 s |
| S3 · 1 s | 5,02 s | 7,7 / 6,9 / 7,7 s — tetiğe hep geç kalıyor |
| **S3 · 10 s** ✓ | 4,93 s | 5,5 / 6,8 / 5,9 s |

S3 her yığında çok sayıda küçük durum dosyası yazar; nesne deposunun istek gecikmesi yığını ~3 kat yavaşlatır (H4 §6.4). Ama kartın
uyarı sınırı **600 s**: en kötü durumda bekleme ≈ 10 s tetik + 7 s yığın. Bu yüzden **checkpoint S3'te, tetik 10 s.** Gerekçe:
(1) S3'teki checkpoint kapsayıcı ya da disk kaybından etkilenmez — "hiçbir olay kaybolmamalı" diyen kart için yerel diskin riskine
gerek yok; (2) 10 s tetikte yığın tetiğin yarısında biter, işlemcinin kalan yarısı 8× tepe için boşluktur; 1 s tetikte iş sürekli
geride koşar. **Bedel:** S3 durursa akış da durur — K2'de ölçüldü: 89 s bekledi, sonra 0 / 0 devam etti (§11). Yerel disk 3 kat
hızlı ama hız bu kartta gereksiz; dayanıklılık gerekli.

### 8.4 Watermark: "hiçbir olay kaybolmamalı" ↔ en geç olay 2 dk
`is/watermark_deneyi.py`: altı aday aynı uygulamada aynı mesajları işler (33.070 ve 33.071 mesaj, 420 s). Sağlama her satırda 0:
*girdi = düşen + tekrar + sayılan*.

**Tablo 8.4 — Kayıp oranı (düşen ÷ girdi)**

| Watermark | Kart oranı (%1 geç) | `--gec-orani 0.3` | Kayıp sıfır mı? | Durumda en çok anahtar (kart) |
|---|---|---|---|---|
| 60 s | %0,478 (158 olay) | %13,646 (4.513) | ✗ | 12.919 |
| 90 s | %0,151 (50) | %4,581 (1.515) | ✗ | 18.819 |
| 110 s | %0,000 | %0,012 (4) | ✗ | 22.835 |
| 120 s | %0,000 | %0,000 | ✓ | 24.834 |
| 130 s | %0,000 | %0,000 | ✓ | 26.834 |
| **180 s** ✓ | %0,000 | %0,000 | ✓ | 32.959 (RocksDB SST 0,7 MB) |

**Karar: 3 dk.** Sıfır kaybın ölçülen alt sınırı 120 s, yani kartın tam "en fazla 2 dk"sı: 110 s kart oranında şans eseri yetti,
geç oran %30'a çıkınca (uç gecikmeler sıklaşınca) 4 olay kaybettirdi. Kart "hiçbir olay" dediği için sınırın tam üstüne değil
1 dk pay bırakarak 180 s seçtik. **Bedel:** tekrar ayıklama durumunda %33 daha fazla anahtar (24.834 → 32.959), <1 MB. `update` kipi
sonucu hemen yazdığı için watermark uyarıyı geciktirmez. Kaybı oran değil **en büyük gecikme** belirliyor: %30 geç oranında da 120 s
yetiyor; gecikme 3 dk'yı aşarsa kayıp başlar (§11 K4).

### 8.5 Uyarı gecikmesi
600 haber/s akış + yedi yapay kategori patlaması (`araclar/patlama.py`, her biri 600/s × 20 s; kitin üreticisi kategori patlaması
üretmiyor, olaylar yine kitin üretecinden). `kanit/uyari-gecikmesi.txt`, `kanit/akis-progress-uyari.jsonl`.

**Tablo 8.5 — Akış 2 uyarı gecikmesi ve tazelik ölçümleri**

| Ölçü | Sonuç | Kart: 600 s |
|---|---|---|
| Tazelik: en yeni olayın Kafka damgası → Mongo (48 yığın) | p50 3,90 · p99 7,48 s | ✓ |
| Tetikleyen son olay → tespit (8 uyarı) | 1,0–5,3 s | ✓ |
| Patlamanın **ilk** olayı → tespit (7 patlama) | 4,5–21,0 s, ortanca 14,8 s | 7'si de ✓ |

7 patlamanın 7'si uyarı verdi. Son satır eşiğin dolma süresini de içerir: dakikanın ortasında başlayan patlama önce o dakikada
biriken normal haberleri 2 katına geçmek zorunda. Elle hesap (ölçüm değil): 600/s'de dakikada 36.000 haber; payı %8,0 olan bir
kategori için beklenen 2.880, gereken ek haber x: 2.880 + x > 2 × 0,080 × (36.000 + x) → x ≈ 3.430, yani 600/s'lik patlamanın
~6 saniyesi. **Gündem** (pay %35,3) denenmedi: aynı hesapla dakikada ~43.000 ek haber ister — büyük kategoride 2 katı aşmak
neredeyse imkânsız; bilinen sınır (§7).

### 8.6 Yeniden başlatma ve teslim garantisi
`kanit/kirilma-K5.log`: üretici 600/s çalışırken akış işi `kill -9`, 60 s kapalı, aynı checkpoint ile yeniden. Kapalıyken Mongo
toplamı 52.800'de durdu; Kafka'da 144.304 mesaj (144.000 benzersiz + 304 tekrar), sonunda Mongo toplamı 144.000; bütün pencere ×
kategori hücrelerinde **eksik 0 / fazla 0** (`araclar/akis_dogrula.py`).

**Garanti: sonuçta tam bir kez.** (1) Checkpoint Kafka konumunu ve durumu saklar → çökünce yığın **yeniden** oynatılır (tek başına
en az bir kez); (2) yazılan değer artış değil **mutlak sayı**, `_id = pencere|kategori` belirlenimci → aynı yığının ikinci yazması
aynı belgeyi aynı değerle ezer (H3 §2); (3) üreticinin iki kez gönderdikleri özetle ayıklanır. Sınırı: 3 dakikadan uzun aralıkla
gelen kopya yakalanmaz. Uyarının ilk tespit anı `$setOnInsert` ile korunur.

## 9. Servis deposu ve arama — Z6, Z9

### 9.1 Servis deposu: MongoDB (Z6)
**Tablo 9.1 — Erişim desenleri** (her biri 200 sorgu, `araclar/a9_mongo_olcum.py`; kart p99 ≤ 2.000 ms)

| Soru | Sorgu | İndeks | Canlı veri p50 / p99 | 30 günlük sentetik kopya: indekssiz → indeksli p99 |
|---|---|---|---|---|
| Gündem: son pencerenin ilk 10'u | `pencere_son = t`, `sayi` ↓ | `{pencere_son:-1, sayi:-1}` | 1,13 / 3,99 ms (1.115 belge) | **593 → 2,22 ms** (691.200 belge) |
| Son 20 uyarı | `tespit` ↓ | `{tespit:-1}` | 0,72 / 2,87 ms (8) | 74,1 → 3,33 ms (43.200) |
| Bir kategorinin son 60 dk'sı | `kategori = k`, `pencere` ↓ | `{kategori:1, pencere:-1}` | 0,67 / 1,30 ms (99) | **315 → 2,34 ms** (388.800) |

Canlı veri küçük olduğu için indekssiz de sınırı tutuyor. Kartın saklama süresi 30 gün olduğu için sınamayı 30 günlük kopyada yaptık:
indekssiz COLLSCAN 691.200 belgeyi tarıyor (p99 593 ms — kartın 2.000 ms sınırının içinde ama 10× büyümede aşar), indeksli IXSCAN
10 belge (2,22 ms). Belge sayısı saklanan gün ile doğrusal arttığı için eski pencereler üretimde 30 günlük TTL indeksiyle silinir.

**Neden MongoDB:** üç desen de anahtar/aralık + sıralı ilk-N; join yok. Gereken tek yazma özelliği koşullu upsert (`$setOnInsert`) —
Redis'te sıralı küme gündemi karşılar ama uyarı geçmişi ve kategori aralığı için ayrı yapılar ister; Cassandra yazmada güçlü ama
"ilk 10" için `sayi` kümeleme anahtarı olur ve her güncelleme sil + yaz gerektirir. PostgreSQL de bu hacimde yeterdi; Mongo'yu kitte
hazır oluşu ve shard yolu için seçtik.
**Model:** gömme yok; bir belge = bir (pencere, anahtar). Gömülü "pencere belgesi + konu dizisi" tek okumada gelirdi ama her yığında
bütün diziyi yeniden yazardı.
**Yazma onayı:** kitte tek düğüm `w:1`; üretimde üç üyeli küme + `majority`.
**Shard anahtarı:** `pencere` monoton artar → aralık bölümlemede bütün yazmalar son shard'a (H3 sıcak nokta). `hashed(_id)` yazmayı
dağıtır ama ilk-10 bütün shard'lara gider. Seçimimiz `{pencere_son: "hashed"}`: bir pencerenin ilk-10'u tek shard'dan okunur, art
arda pencereler farklı shard'lara düşer; kalan risk, aynı dakikada güncellenen pencerelerin yükü.

### 9.2 Arama: Elasticsearch (Z9)
`araclar/a12_arama.py`: en yeni 100.000 haber, aynı belgeler iki indekste. `dynamic: strict`; `kaynak`/`kategori`/`konu` keyword,
`baslik`/`metin` text. Türkçe zincir: apostrophe → Türkçe küçük harf (İ→i, I→ı) → stop → stemmer. Belge kimliği satırın özeti
(haber_id bazı satırlarda boş): ikinci yükleme **0** yeni belge.

**Tablo 9.2 — Aynı sorgu, sonuç sayısı**

| Sorgu | Türkçe | standard | Sorgu | Türkçe | standard |
|---|---|---|---|---|---|
| ihracat | **18.103** | 6.017 | faizlerimizden | 10.302 | **0** |
| **ihracatımızdan** | **18.103** | 2.923 | hastaneler | 10.140 | 6.370 |
| seçimlerden | 6.380 | 3.224 | sınavımızdan | 10.066 | 3.186 |
| İklim | 14.006 | 6.962 | maçlar | 10.240 | 6.373 |
| iklimdeki | 14.006 | 14.003 | depremlerin | 4.686 | 4.685 |

"ihracatımızdan" 18.103 haber buluyor; içinde "ihracat" kökü geçen haberlerin ayrı sayımı (Python alt dizgi) da **tam 18.103** → bu
kelimede kaçan da fazladan gelen de yok. standard analizör kelimeyi olduğu gibi aradığı için yalnızca aynı çekimi bulur (2.923) ve
veride geçmeyen çekimde 0 döner. **Bozduğu:** kök bulma çekimler arası ayrımı siler ("maçlar" arayan "maç" haberlerini de alır).
Türkçe indeks daha büyük (15,5 ↔ 12,6 MB) ve indeksleme yavaş (10,5 ↔ 5,7 s, tek ölçüm; ilk sırada olduğu için ısınma maliyetini de
ödedi). **Toplama:** "ihracatımızdan" eşleşmelerinin kaynağı: ajans-kuzey 8.417 · ajans-guney 3.653 · gazete-merkez 2.229 ·
portal-hizli 1.561 · yerel-haber 1.249 · ekonomi-gunluk 984 (ayrıca kategori ve saatlik `date_histogram`). **Süre (100 sorgu):**
arama p50 8,9 / p99 11,7 ms, toplama 8,0 / 14,2 ms (kart ≤ 2.000 ms ✓).

**Türkçe büyük/küçük harf.** Python'un `str.lower()` işlevi "İhracatlar" kelimesini `i` + birleşik nokta (U+0307) + "hracatlar" yapar;
Türkçeye özgü küçük harf dönüşümü yapılmazsa "İ" ile başlayan kelimeler doğru aranamaz. Tablo 9.2'deki "İklim" satırı bunun ölçüsü.

## 10. Veri kalitesi ve bulgular — Z10

### 10.1 KVKK notu
Veri sözlüğündeki hiçbir alan doğrudan bir kişiyi tanımlamaz: `kaynak` bir kuruluş adıdır, `haber_id` haberin kimliğidir. Kişi
adı geçebilecek tek yer serbest metin alanlarıdır (`baslik`, `metin`). Denetim 5.000.000 satırlık toplu veride yapıldı
(`is/a6_kirli.py`): metinler kalıplardan üretilmiş **117 farklı kelimeden** oluşuyor ve cümle ortasında büyük harfle başlayan
(özel ad olabilecek) **hiçbir kelime yok**; kişi adı bulunmadı. **Karar:** maskeleme gerekmiyor. *Gerçek bir haber akışında* metinde
kişi adları olacağı için orada kişi adlarını ayıklamak ya da saklama süresini sınırlamak gerekirdi (kartımızda saklama zaten 30 gün).
Uyguladığımız: hiçbir alan maskelenmedi.

### 10.2 Kirli veri

**Tablo 10.1 — Toplu veride kusurlar (5.000.000 satır, `is/a6_kirli.py`)**

Eksik (alan satırda hiç yok) ile boş (`null`) ayrı sayıldı: şemayla okununca ikisi de `null` görünür, bu yüzden ham satırlar metin
olarak tarandı.

| Alan | Eksik | Boş |
|---|---|---|
| olay_zamani | 0 | 0 |
| haber_id | 1.055 | 958 |
| kaynak | 953 | 1.022 |
| kategori | 1.011 | 1.047 |
| baslik | 954 | 988 |
| metin | 1.027 | 983 |
| **En az bir alanı kusurlu satır** | **9.998 (%0,200)** | |

**Tablo 10.2 — Tekrar ayıklama ölçütlerinin karşılaştırması**

| Tekrar | Sayı | Yorum |
|---|---|---|
| Birebir aynı satır | 9.940 | Üreticinin bildirdiği tekrar sayısıyla aynı (sağlama ✓) |
| Tekrar eden `haber_id` | 9.938 | 2 eksik: kimliği boş kayıtların kopyaları kimlikle yakalanamaz |
| `haber_id`'si olmayan satır | 2.013 | Kimliğe göre ayıklama bunları tek kayda indirip 2.012 haberi sessizce silerdi |

**Uygulanan (§7):** tekrar ayıklama birebir satıra göre; kimliksiz satırlar sayımlarda kaldı, aramada belge kimliği satır özetinden.
Ayıklama sonrası 9.979 kusurlu satır (kategori 2.054 · haber_id 2.011 · metin 2.008 · kaynak 1.970 · baslik 1.936) işaretlendi ve
karantinaya kopyalandı; 1.936 başlıksızın konusu metinden düzeltildi; 2.054 kategorisizin kategorisi "bilinmiyor" yapıldı; **hiçbir
kusurlu satır atılmadı**, yalnızca 9.940 tekrar atıldı. `olay_zamani` hiç bozulmuyor → olay zamanına göre bölümleme güvenli.

*Akış örneğindeki ilk sayılar (A3, 1.501 mesaj):* kirli 2 kayıt (%0,13: `haber_id` boş 1, `metin` eksik 1); tekrar 1 mesaj
(`H00000506` iki kez, içerik birebir aynı); 5 s'den geç gelen 17 mesaj (%1,13, gecikme 0,6–1,9 dk — kartın "%1, en fazla 2 dk"
koşuluyla uyumlu).

**Dikkat:** tekrarlar `haber_id`'ye göre ayıklanırsa, `haber_id`'si boş kayıtların hepsi tek kayıt gibi birleşir.

### 10.3 Grafikler
`analiz/grafikler.py` (girdi: `is/toplu_is.py`'nin yazdığı küçük sonuç tabloları, `analiz/cikti/`). Renkler renk körlüğü
denetiminden geçti.

![Şekil 10.1](../analiz/grafikler/grafik1_kaynak_hacim.png)
**Şekil 10.1 — Toplu 1: Kaynak ve kaynak türüne göre haber hacmi.** *Bulgu:* tek bir kaynak (ajans-kuzey) haberlerin %45,6'sını üretiyor; iki ajans birlikte %65,9 — kaynak türüne göre hacim ajans > gazete (%25,1) > portal (%9,0).

![Şekil 10.2](../analiz/grafikler/grafik2_kaynak_kategori.png)
**Şekil 10.2 — Toplu 1: Kaynaklara göre kategori dağılımı.** *Bulgu:* üç kaynak tek kategoriye yoğunlaşıyor — ajans-kuzey gündem, portal-hizli teknoloji, ekonomi-gunluk ekonomi, her biri kendi haberlerinin %65'i; diğer üçü 8 kategoriye eşit dağılıyor (~%12,5). Gündemin bütün veride %35,3 ile baskın olması, en büyük kaynağın gündem ağırlıklı olmasından geliyor.

![Şekil 10.3](../analiz/grafikler/grafik3_konu_seyri.png)
**Şekil 10.3 — Toplu 2: Gündem konularının 30 gün ve saatler boyunca seyri.** *Bulgu:* her saatte bir konu öne çıkıyor ve o saatin haberlerinin ortalama %23,9'unu alıyor (en az %22,0); liderlik 1–6 saat sürüyor ve 720 saatte 398 kez el değiştiriyor. 16 konunun hepsi 30 günde 30–69 saat lider oluyor — kalıcı bir "en büyük konu" yok, gündem saatler ölçeğinde dönüyor. Akış 1'in 1 saatlik penceresi bu ölçeğe uygun.

## 11. Bu sistem nerede kırılır? — Z11

### 11.1 Bilerek denenen kırılmalar
**Tablo 11.1 — Denenen kırılmalar** (hepsi kartın ortalama hızında, 600 haber/s; betikler `deneyler/`, kanıt `kanit/kirilma-K*.log`, sayılar `olcumler.csv`)

| # | Tetikleyen | Belirti — neye bakınca görülür | Ölçülen etki | Kök neden | Ne yaptık / üretimde |
|---|---|---|---|---|---|
| K1 | Kafka 60 s durur | Akış günlüğünde `TimeoutException … describeTopics`, `batch is falling behind … 76958 ms` | Üretici kaybı **0**; akış yığını 77 s bekledi, sonra devam etti; en kötü tazelik 86 s; **0 eksik / 0 fazla** (180.000 olay) | Kafka yokken konum okunamaz, yığın bekler | Önceki sürümde (eski veri) sorgu ölüyordu → `akis.py` düşen sorguyu 10 s arayla aynı checkpoint'ten başlatıyor (güvenlik ağı; bu koşuda gerekmedi). Üretimde 3 aracı, `min.insync.replicas=2` |
| K2 | S3 durur (checkpoint S3'te) | `falling behind … 89494 ms` | Akış 89 s bekledi; en kötü tazelik 90 s; **0 / 0** (180.000 olay) | Checkpoint yazılamadan yığın commit edilmez | §8.3'ün bilinen bedeli. 600 s sınırı 60 s'lik kesintiyi tolere ediyor. Üretimde çok düğümlü nesne deposu |
| K3 | 8× tepe yük | Yığın süresi, `tazelik`, işlenen ÷ gelen satır/s | 600/s → ortalama 4.390/s (en çok 4.681/s, kartın tepesinin %91'i): işlenen hız 8.734–25.415 satır/s (≥ 1,8 × 4.800), yığın 1,7–5,0 s (ilk yığın birikenle 15,4 s), tazelik p99 14,3 s; **0 / 0** (720.000 olay) | — | Tam 4.800/s'ye ulaşamadık: kitin Python üreticisi bu makinede tek süreçte ~3.550/s, iki süreçte toplam ~3.800/s ek yük üretebildi. İşleme hızı gelenin en az 1,8 katı olduğu için 4.800/s'de de yetişeceğini öngörüyoruz (ölçülmedi). 10 s tetiğin bıraktığı boşluk burada kullanıldı |
| K4 | Geç veri %1 → %30 | `numRowsDroppedByWatermark` | 3 dk watermark: **%0,000**; 60 s olsaydı **%13,646** (4.513 olay sessizce atılırdı) | Geç kalan pencere kapanmış | 3 dk; gecikme 3 dk'yı aşarsa yine kaybolur → düşen satır sayacına alarm |
| K5 | Akış işi `kill -9`, 60 s kapalı | Mongo toplamı durur (52.800), Kafka artar | Yeniden başlatınca **0 / 0** (144.000 olay) | — | Checkpoint + idempotent upsert |
| K6 | Elasticsearch durur | Arama askıda | Doğrudan istemci 33,7–34,5 s sonra hata; geri gelince 30 s'de ilk sonuç | İstemcinin varsayılan yeniden denemesi + ad çözümleme | Portalda 2 s sınır: ES kapalıyken 2,23 s'de 503 + "Arama şu an yanıt vermiyor", gündem paneli 0,36 s'de çalışıyor; üretimde ≥ 3 düğüm + replika |
| K7 | Yazma `kill -9` (8. saniye) | Parquet: `UNABLE_TO_INFER_SCHEMA` | Delta 4.990.060 satır, sürüm 0 **aynen**; çıplak Parquet'te **bütün veri gitti** | `overwrite` önce siler, sonra taşır (H4 §6.4) | Delta |

**En kritik üçü.** *K2* kararımızın bedelini ölçtü: checkpoint'i dayanıklılık için S3'e koyduk, S3 düşünce akış da durdu — ama kartın
600 s'lik uyarı sınırı 60 s'lik kesintiyi tolere etti ve hiçbir olay kaybolmadı. *K4* sessizdir: hata iletisi yoktur, yalnızca sayılar
küçüktür; kitin varsayılanına yakın kısa bir watermark kartın "hiç kayıp" koşulunu sessizce bozar. *K7* tek satırlık bir `overwrite`'ın
5 milyon satırı yok edebildiğini gösterdi.

**Denenmeyen ama bilinen:** Mongo'nun durması (yazma düşer, aynı yeniden başlatma yolu çalışmalı — denemedik); S3 diskinin kaybı (ham
veri ve checkpoint birlikte gider — tek düğümün bedeli, Tablo 3.3).

### 11.2 Dönem boyunca yaşanan kırılmalar
**Tablo 11.2 — Yaşanan kırılmalar**

| Kırılma | Tetikleyen | Belirti | Ne yaptık / ne yapılmalı |
|---|---|---|---|
| Ortam farkı sağlık denetimini kırdı | Windows'ta kapsayıcı içinde `localhost` → `::1` (IPv6); SeaweedFS yalnızca IPv4 dinliyor | `bsm461-s3` "unhealthy"; ona bağlı spark, araclar, s3-kur hiç başlamadı | Denetimde `127.0.0.1`. Ders: sağlık denetimi de bir bağımlılıktır |
| Port çakışması | Aynı makinede başka bir Kafka 9092'de | `docker compose up` portu alamaz | Dış port 9094, kapsayıcı içi aynı |
| Veri büyüyünce yazma belleği taştı | 30 günlük veride `partitionBy("tarih")` yazması (14 günde yalnızca uyarı veriyordu) | `OutOfMemoryError: Java heap space` — `kanit/kirilma-a6-yazma-oom.log` | `repartition("tarih")` ile her görev tek gün yazar (§5.1). Ders: aynı kod, aynı boyutta ama farklı gün sayısındaki veride kırılabilir |
| Önbellek belleği doldurdu | `is/a6_kirli.py` ilk sürümü 1,6 GB ham metni `cache()` ile belleğe aldı; sürücü 1 GB | GC uyarıları, executor kaybı — `kanit/kirilma-a6-cache-oom.log` | `cache()` kaldırıldı (H6 §3.4) |
| Yanlış grup kodu | Grup kodu en küçük numara yerine başka bir üyenin numarasıyla seçildi | Senaryo kartı ve veri başka bir gruba aitti | Doğru kodla veri yeniden üretildi, bütün ölçümler tekrarlandı (§1). Ders: girdiyi doğrulamadan yapılan doğru ölçüm de yanlıştır |
| Kirli anahtar | `kaynak` alanı boş/eksik kayıt | Gruplamada `None` grubu; Python tarafında sıralama çöktü | Kirli kayıtlar işaretlenip ayrı ele alınır (§7) |
| Satır sonu (CRLF) ve izin (`+x`) | Windows'ta commitlenen `bin/spark-submit` ve `dogrula.sh` macOS'ta klonlandığında çalıştırma izni eksikti | macOS sıfırdan kurulum denemesinde `exec /kit/bin/spark-submit: permission denied` | `.gitattributes` ile LF zorunlu; betiklere git içinde `100755` (`chmod +x`) izni verildi |
| Akış yığınları tetiğe yetişmedi | S3 checkpoint + 1 s tetik | `Current batch is falling behind` | Tetik 10 s (§8.3) |

## 12. Yapay zekâ kullanım beyanı — Z12

**Tablo 12.1 — Yapay zekâ araçları kullanım beyanı**

| Araç | Nerede | Ne kadarı |
|---|---|---|
| Claude Code (Anthropic, VS Code) | Kit kurulumu ve Windows sorunlarının teşhisi; `is/`, `analiz/`, `araclar/a9_*`, `a12_*`, `akis_dogrula.py`, `patlama.py` betikleri; deneylerin çalıştırılması; rapor ve sunum metninin ilk hâli | Kodun ve ilk metnin büyük bölümü |
| Claude Code | Portal (`portal/`): sıfırdan yazıldı; önceki "AI-Destekli-Haber-Portali" kodu kullanılmadı | İlk sürümün tamamı |
| claude.ai sohbeti | Bitiriş planının çıkarılması (`docs/BITIRIS-PLANI.md`) | Planın tamamı |
| Antigravity (Google DeepMind, Gemini) | macOS üzerinde sıfırdan kurulum doğrulaması (Adım 17); `portal/` arayüz iyileştirmesi (kaydırılabilir kategori şeridi, `post_filter` ve sayfalama); Spark UI ekran görüntülerinin yenilenmesi ve rapor biçim/bölüm sırası kontrolü | Portal arayüz güncellemesi ve son doğrulama |

Sayılar yapay zekâ çıktısı değil, çalıştırılan komutların gerçek çıktısıdır (`kanit/olcumler.csv`). Soruların seçimi ve mimari
kararlar (Parquet + gzip, `tarih=` bölümlemesi, X = 2 ve taban ≥ 20, N = 4 Kafka bölümü, 3 dk watermark, S3 checkpoint + 10 s tetik,
MongoDB veri modeli ve Türkçe analizör) ölçümlere dayanarak belirlenmiş, **grubun üç üyesi tarafından incelenerek ortaklaşa onaylanmıştır**.

## 13. Katkı beyanı

**Tablo 13.1 — Grup üyelerinin görev dağılımı ve onayı**

| Üye | Öğrenci No | Birincil Sorumluluk ve Yaptığı İşler | Onay |
|---|---|---|---|
| Talha Göneç | G221210032 | Ölçek ve eşik analizi (Z1), dosya biçimi ve kodek karşılaştırması (Z2), S3 dizin düzeni (Z4), toplu hat ve join performans analizi (Z5), Delta Lake sürümleme ve atomiklik deneyi (Z7), veri kalitesi ve bulgu grafikleri (Z10); Z0 mimari şema ve Z11 kırılma analizinin ortak hazırlanması | Onaylandı (Talha Göneç) |
| Mehmet Salih Tüysüz | G231210017 | Elasticsearch Türkçe analizör eşlemesi ve arama/toplama sorguları (Z9), web portalı (`portal/`) arka uç ve arayüz geliştirme, macOS üzerinde README adımlarıyla sıfırdan kurulum ve çalıştırılabilirlik doğrulaması (Adım 17), rapor/sunum son denetimi ve teslim hazırlığı; Z0 ve Z11 ortak çalışması | Onaylandı (Mehmet Salih Tüysüz) |
| Yunus Suntay | G231210039 | Bölümleme ve sıcak nokta deneyleri (Z3), MongoDB servis deposu erişim desenleri ve indeks ölçümleri (Z6), Kafka konu tasarımı, Spark Structured Streaming akış hattı, S3 checkpoint ve watermark deneyleri (Z8), K1–K7 kırılma betikleri ve ölçümlerin (`kanit/olcumler.csv`) yürütülmesi; Z0 ve Z11 ortak çalışması | Onaylandı (Yunus Suntay) |

Üç grup üyesi de rapordaki tüm mimari kararları, ölçümleri ve kırılma analizlerini birlikte incelemiş; yukarıdaki katkı dağılımının gerçeği yansıttığını onaylamıştır.

## Kaynakça

- Kaynak, S. (2026). *BSM 461 Büyük Veriye Giriş Ders Notları (H1: Büyük Veri ve Ölçek, H2: Dosya Biçimleri ve Sütunlu Depolama, H3: Dağıtık Sistem İlkeleri — Bölümleme, Çoğaltma ve Tutarlılık, H4: Dağıtık Dosya Sistemleri ve Nesne Depoları, H5: MapReduce ve Dağıtık İşleme Kalıpları, H6: Apache Spark Mimarisi ve Fiziksel Plan Okuma)*. Sakarya Üniversitesi Bilgisayar Mühendisliği Bölümü, 2026–2027 Güz Dönemi.
- Kaynak, S. (2026). *BSM 461 Büyük Veriye Giriş — Dönem Projesi Ödev Yönergesi ve Başlangıç Kiti*. Sakarya Üniversitesi Bilgisayar Mühendisliği Bölümü, 2026–2027 Güz Dönemi.

---

## Ek A — Ortam kanıtı

![Şekil Ek.1](../kanit/ortam.png)
**Şekil Ek.1 — Başlangıç kiti doğrulama çıktısı (`kanit/ortam.png`).**

## Ek B — Veri sözlüğü

Kaynak: Kafka `haberler` konusu, `uretici.py --grup G221210032 --sablon haber`. Boyutlar 1.501 mesajlık örnekten.

**Tablo Ek.1 — `haberler` konusu veri sözlüğü**

| Alan | Anlamı | Tip (ham → işlenmiş) | Örnek | Not |
|---|---|---|---|---|
| `olay_zamani` | Haberin yayımlandığı an (olay zamanı) | string ISO-8601, UTC, ms → timestamp | `2026-12-04T10:54:46.132Z` | Pencereler buna göre kurulur; %1,13'ü gönderimden 0,6–1,9 dk önce |
| `haber_id` | Haberin kimliği | string, `H` + 8 hane | `H00000447` | Nadiren boş geliyor |
| `kaynak` | Yayımlayan kuruluş | string, 6 değer | `ajans-kuzey` | Kafka mesaj anahtarı; `kaynaklar.csv` join anahtarı; çok çarpık |
| `kategori` | Haberin konusu | string, 8 değer | `ekonomi` | gündem, teknoloji, ekonomi, kültür, dünya, sağlık, spor, eğitim |
| `baslik` | Başlık | string, Türkçe | `Borsa düştü` | Akış 1'in kaynağı; Türkçe ekler ("Borsadaki") analizör gerektirir |
| `metin` | Haber metni | string, Türkçe, 3 cümle | `Borsadaki gelişmeler …` | Arama (ES) alanı; nadiren eksik |

Olay başına JSON boyutu: ortalama 325 bayt (en az 142, en çok 366).

**Boyut tablosu** `s3://ham/boyut/haber/kaynaklar.csv` (6 satır, join anahtarı `kaynak`): `tur`, `sehir`, `kurulus_yili` — ajans:
ajans-kuzey, ajans-guney · gazete: gazete-merkez, yerel-haber, ekonomi-gunluk · portal: portal-hizli.
