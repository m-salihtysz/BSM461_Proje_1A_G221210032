# BSM 461 Büyük Veriye Giriş — Dönem Projesi Raporu

> Bu rapordaki her ölçüm `kanit/olcumler.csv`'de bir satıra karşılık gelir.

## 1. Kapak

| | |
|---|---|
| Grup kodu | G231210017 |
| Şube | 2A *(yazım hocayla teyit edilecek)* |
| Üyeler | *(doldurulacak)* |
| Şablon | 4 — Metin / haber akışı analitiği |
| Depo | https://github.com/yonzbro/BSM461_Proje_2A_G231210017 |
| Teslim commit'i | *(`git rev-parse teslim`)* |

**Senaryo kartı** (`kanit/senaryo.txt`, `araclar/senaryo.py --grup G231210017 --sablon haber`):

| Koşul | Değer |
|---|---|
| Sistem | bir haber toplayıcı |
| Ortalama hız | saniyede 2.500 haber |
| Tepe yük | en yoğun saatte ortalamanın 2 katı |
| Uyarı süresi | akış sorusunun cevabı en geç 5 saniyede |
| Geç veri | olayların %5'i en fazla 30 dakika geç gelir |
| Kayıp sınırı | geç kalıp atılan olay en fazla %0,1 |
| Saklama | ham veri 365 gün |
| Servis sorgusu | p99 en fazla 200 ms |

## 2. Özet

**Sorular** (2026-11-23'te grupça kabul edildi):

| | Soru | Tür | Dayanak |
|---|---|---|---|
| Akış 1 | Son 1 saatte başlıklarda en çok geçen 10 konu nedir? (1 saatlik kayan pencere, dakikada bir güncellenir) | sıralama / eğilim | A3'te gündem sinyali: 1.500 haberin 1.171'inde "yapay" geçiyor |
| Akış 2 | Bir kategorinin dakikalık haber hızı normalinin X katını aşınca uyarı | eşik | Kart: uyarı ≤ 5 s. X, toplu veride ölçülen dakikalık hız dağılımından belirlenecek |
| Toplu 1 | Kaynak karşılaştırması: kaynak türüne göre (`kaynaklar.csv` join) hacim ve kategori dağılımı | karşılaştırma | A3: kaynak payları çok dengesiz (en büyük kaynak %49,9) |
| Toplu 2 | Gündem konularının günler ve saatler boyunca seyri: ne zaman başlıyor, ne kadar sürüyor | eğilim | A3: konu yoğunlaşması |

**Ne kurduk:** haberler Kafka'ya akıyor; tek bir Spark Structured Streaming uygulaması iki akış sorusunu yanıtlayıp MongoDB'ye
yazıyor. Geçmiş 5.000.000 haber S3'te ham JSON olarak duruyor; Spark toplu işi temizleyip Delta tablosuna, oradan Türkçe
analizörlü Elasticsearch indeksine taşıyor.

**En önemli üç bulgu:**
1. **5 s uyarı ↔ 30 dk geç veri ↔ %0,1 kayıp çelişkisi çözülebiliyor:** `update` kipi ile 30 dk watermark kayıp %0,000, tazelik
   p99 3,19 s. 29 dakika bile yetmiyor (kayıp %0,129). Ama bunun için checkpoint'i S3'ten yerel diske almak gerekti: yığın süresi 5,00 s → 1,08 s.
2. **Tek bir kaynak (ajans-kuzey) haberlerin %50,9'u;** Kafka bölüm sayısını artırmak bunu dağıtmıyor (N=4'ten 16'ya en dolu
   bölüm hep %50,9, dengesizlik 2,04 → 8,14). Sıralı toplu işte bileşik anahtar 8,68 s'yi 3,74 s'ye indirdi.
3. **Kafka 60 s durunca üretici hiç olay kaybetmedi ama akış işi öldü** ve 15.100 olay sayılmadı; kendini aynı checkpoint'ten
   yeniden başlatan sürümde aynı deney 0 eksik / 0 fazla verdi.

## 3. Mimari — Z0

**Şekil 3.1 — Omurga şeması (H1 §12) bizim sistemimiz için**

![Omurga şeması](omurga.svg)

| Kutu | Bileşen ve sürüm | Neden bu bileşen | Karar adımı |
|---|---|---|---|
| ① Olay kaynağı | `araclar/uretici.py` (kit) | Yönerge: üreticiyi siz yazmazsınız | — |
| ② Toplama | Kafka üretici istemcisi, `acks=all` + idempotent (kit varsayılanı) | Kayıp sınırı ≤ %0,1 → onaysız yazma (acks=0) riskli; bedeli ölçüldü (§8.1) | A11 |
| ③ Kuyruk | Apache Kafka 4.0.0, KRaft (ZooKeeper yok) | Üretici hızlı/tüketici yavaşken tampon; aynı olayı birden çok tüketici okur (H1 §12) | A11: bölüm sayısı, anahtar |
| ④ Akış işleme | Spark 3.5.3 Structured Streaming | Toplu hatla aynı motor ve DataFrame API'si; olay zamanı + watermark desteği | A11 |
| ⑤ Ham depolama | SeaweedFS 4.48 (S3 uyumlu), JSON | Z1: 365 gün × 70,63 GB/gün = 25,78 TB → ucuz, büyüyen nesne deposu | A6: biçim, dizin düzeni |
| ⑥ Toplu işleme | Spark 3.5.3 + Delta Lake 3.2.1 | Z1: tam tarama tek makinede 57,3 sa → paralel okuma; Delta = atomik teslim (H4 §6.4) | A8, A10 |
| ⑦ Servis deposu | MongoDB 7.0 (akış sonuçları) · Elasticsearch 8.15.3 (arama) | Servis p99 ≤ 200 ms; "ihracatımızdan" araması Türkçe analizör ister | A9, A12 |
| ⑧ Sunum | Portal: FastAPI + tek HTML sayfası (`portal/`) | Canlı gösterim; React derlemesi bu kadar küçük arayüz için gereksiz | §11 K6 |

**Kit sadeleştirmesi:** gerçek sistemde ham kopya Kafka'dan S3'e bir
bağlayıcıyla (ör. bir sink işi) akardı; kitte ham geçmiş veri `uretici.py --toplu` ile **doğrudan** S3'e
yazılıyor. Yani ⑤'e giden ok bizde ②'den değil, ①'den çıkıyor.

**Tablo 3.1 — Garanti tablosu (H3 §10: her ok için üç soru)**

| Ok | ① Kaç kopya (kit → üretim) | ② Sıra garantisi | ③ Ağ bölünürse | Teslim garantisi |
|---|---|---|---|---|
| ① → ② üretici → Kafka | 1 → 1 (istemci) | Bölüm içinde, idempotent üretici yeniden denemede sırayı korur | Üretici tamponlar ve yeniden dener: Kafka 60 s ve 77 s kapalıyken 24.000 ve 20.000 olayın hepsi ulaştı (K1) | Ağ kaynaklı tekrar engellenir (idempotent); uygulama tekrarı **engellenmez** → akışta ayıklanır |
| ② → ③ Kafka konusu | 1 → 3, `min.insync.replicas=2` | Yalnızca **bölüm içinde**; anahtar=kaynak olduğu için kaynak içinde sıralı, kaynaklar arası sıra yok | `acks=all` + min ISR → çoğunluk yoksa yazma durur (**C** tarafı) | — |
| ③ → ④ Kafka → Spark akış | Checkpoint 1 (yerel disk) → çoğaltılmış HDFS/ağ diski | Bölüm içinde; geç veri olay zamanına göre pencereye girer (30 dk watermark) | Sorgu düşer, 10 s arayla aynı checkpoint'ten yeniden başlar: 0 eksik / 0 fazla (K1 2. tur) | Checkpoint → en az bir kez okuma; `kill -9` deneyi: 0 / 0 (K5) |
| ④ → ⑦ Spark → MongoDB | 1 → 3 (replica set) | Gerekmez: her yazma mutlak sayı, son yazan kazanır | Kitte `w:1`, tek düğüm; üretimde `majority` — yazma durur, akış checkpoint'te bekler | Belirlenimci `_id` + upsert → idempotent; ③→④ ile birlikte **sonuçta tam bir kez** |
| ① → ⑤ üretici → S3 ham | 1 → sağlayıcı/çoğaltma | Yok (günlük dosyalar) | S3 yokken okuyan/yazan Spark işi 137 s sonra `UnknownHostException` ile düştü (K2); ham veri durduğu için baştan çalıştırılır | — |
| ⑤ → ⑥ S3 → Spark toplu | — | Gerekmez (toplu) | İş başarısız olur, baştan çalıştırılır (ham veri duruyor, H1 §12) | Yeniden çalıştırılabilir; dönüşümler belirlenimci olmalı (H5 §11) |
| ⑥ → Delta tablosu | 1 → 3 | — | Delta commit atomik: S3 yazma ortasında durdu → sürüm 1 aynen (K2); `kill -9` sonrası eski sürüm aynen okundu (4.990.083 satır, §5.3) | Atomik teslim (Delta günlüğü) |
| ⑥ → Elasticsearch | 1 düğüm, replika 0 → 3 düğüm, replika 1 | — | ES kapalıyken arama 25–35 s askıda kalıp hata verdi (K6) | `_id` satır özetinden (belirlenimci): aynı 100.000 haber ikinci kez yüklenince artış 0 belge |
| ⑦ → ⑧ servis → portal | Kopya yok (durumsuz) | — | Depo kapalıysa 2,2 s'de 503 + ileti; öteki panel çalışır (K6) | Yalnızca okuma |

**Tablo 3.2 — Kitin tek bilgisayar sadeleştirmeleri ve üretimde olması gereken**

| Bileşen | Kitte | Üretimde | Neden |
|---|---|---|---|
| Kafka | 1 düğüm (KRaft, broker + controller aynı süreçte), replikasyon 1 | ≥ 3 aracı, replikasyon 3, `min.insync.replicas=2`; ayrı 3 controller | Tek düğüm ölürse veri gider; mutabakat için tek sayı (H3 §6) |
| S3 (SeaweedFS) | 1 düğüm, çoğaltma yok | Çok düğümlü / bulut nesne deposu | Disk ölürse ham veri gider (H4) |
| Spark | `local[*]`: Driver + tek Executor aynı süreç, 4 çekirdek; shuffle bölümü 8 | Küme yöneticisi (YARN/Kubernetes) + birçok Executor | H6 §1.2; gerçek shuffle ağdan geçer |
| Elasticsearch | Tek düğüm, replika 0 | ≥ 3 düğüm, replika ≥ 1 | Kopya yok; düğüm ölürse indeks gider |
| MongoDB | Tek `mongod` | 3 üyeli replica set; gerekirse shard | Tek hata noktası |
| Güvenlik | Kapalı (şifre, TLS yok) | Kimlik doğrulama + TLS | Asla internete açık çalıştırılmaz |
| Ham veri yolu | `uretici.py --toplu` doğrudan S3'e | Kafka → S3 bağlayıcısı | Tek kaynaktan iki yol (H1 §12) |

## 4. Ölçek ve eşik kararı — Z1

Hesap `analiz/olcek.py` ile yapıldı. Girdiler: senaryo kartı (hız, tepe çarpanı, saklama) ve A3'te ölçülen
olay başına ortalama JSON boyutu **327 bayt** (1.502 mesaj). Birimler ondalık (1 GB = 10⁹ bayt); aktarım hızı
için dersin sabiti kullanıldı: 1 Gb/s = 125 MB/s.

**Tablo 4.1 — Hacim (zarf arkası hesap)**

| | Ortalama olay/s | Tepe olay/s | Ort. MB/s | Tepe MB/s | Olay/gün | GB/gün | 365 günde ham veri |
|---|---|---|---|---|---|---|---|
| Kart (1×) | 2.500 | 5.000 | 0,82 | 1,64 | 216 milyon | 70,63 | **25,78 TB** |
| 10× | 25.000 | 50.000 | 8,18 | 16,35 | 2,16 milyar | 706,32 | 257,81 TB |
| 100× | 250.000 | 500.000 | 81,75 | 163,50 | 21,6 milyar | 7.063,20 | 2,58 PB |

Hesap: 2.500 olay/s × 327 B = 817.500 B/s; × 86.400 s = 70,63 GB/gün; × 365 gün = 25,78 TB.
*Parquet'e geçince* (A6'da ölçülen oran: Parquet gzip ÷ JSON = 106,5 ÷ 1.635,5 MB = **0,0651**, Tablo 5.1;
`olcek.py --parquet-orani 0.0651`): 365 günlük veri **1,68 TB** (10×: 16,78 TB · 100×: 167,83 TB). Tam tarama
125 MB/s ile 57,3 saatten **3,7 saate** iner — üstelik sütunlu biçimde bir sorgu yalnızca kullandığı sütunları okur
(H2 §8). H1 §7'ye göre 1,68 TB hâlâ "500 GB – birkaç TB, tek sunucuda zorlanır" bandındadır ve sürekli büyür;
dağıtık depolama kararı değişmez, ama biçim seçimi okunacak baytı ~15 kat küçültür.

**Ortalamaya mı, tepeye mi göre?** İkisi farklı bileşenler için:
- *Depolama ortalamaya göre:* günlük ve yıllık toplam, gün boyunca ortalama hızın birikimidir; tepe yalnızca
  en yoğun saattedir.
- *Akış bileşenleri (Kafka, akış işi, ES'e yazma) tepeye göre:* kart, uyarının en geç 5 s'de çıkmasını istiyor.
  Hat ortalamaya (2.500/s) göre kurulursa en yoğun saatte saniyede 2.500 olay işlenemeden birikir; bir saatte
  (5.000 − 2.500) × 3.600 = 9.000.000 olaylık kuyruk oluşur ve uyarılar dakikalarca gecikir. 5 s sınırı tam
  olarak en yoğun saatte bozulurdu. Tepe çarpanı yalnızca 2 olduğundan tepeye göre planlamanın bedeli de düşüktür.

**Tek makine mi? (H1: üç darboğaz)**

| Darboğaz | Hesap (1×) | Sonuç |
|---|---|---|
| Aktarım — alım | Tepe 1,64 MB/s ↔ tek 1 Gb/s ağ kartı 125 MB/s | Rahat sığar (%1,3) |
| Aktarım — geçmişi tarama | 25,78 TB ÷ 125 MB/s = **57,3 saat**; tek gün 9,4 dk | Toplu 2 ("konuların günler boyunca seyri") bütün yılı tararsa tek makinede 2,4 gün sürer → makul değil |
| Bellek | Bir günlük ham veri 70,63 GB × 3–5 (H1: diskteki metin belleğe alınınca 3–5 kat şişer) = **212–353 GB** ↔ makinenin RAM'i 15,7 GB (Docker'a 8,17 GB) | Bir gün bile belleğe sığmaz (RAM'in 13,5–22,5 katı). Veri parça parça (Spark bölümleri, akış pencereleri) işlenmeli |
| Depolama | 25,78 TB/yıl ↔ bu makinenin boş diski 360,8 GB | Disk **5,1 günde** dolar |
| Hesaplama | Kelime sayma, gruplama: hafif işlemler | Darboğaz değil |

*Neden 125 MB/s?* Ham veri S3'te, yani bir nesne deposunda durur ve ağ üzerinden okunur; bu yüzden payda
yerel diskin hızı değil, ağın hızıdır (H1 §5: 1 Gb/s ağ ≈ 125 MB/s, sabit diskten bile yavaş).

**Tablo 4.2 — H1 §7 "Tek makine 2026'da nereye kadar gider?" eşik tablosuna göre yerimiz**

| Hangi veri | Boyut | H1 §7 bandı | Tablonun önerdiği |
|---|---|---|---|
| Bir dakikalık / bir saatlik akış penceresi | 2.500/s × 3.600 s × 327 B ≈ 2,94 GB (1 saat) | 1–10 GB | Tek makine; dağıtık gerekmez |
| Bir günlük ham veri | 70,63 GB | 10–100 GB | Dizüstüne sığmaz; tek makinede diskten akıtarak (DuckDB/Polars) |
| 365 günlük saklama | 25,78 TB, **sürekli büyüyor** | > birkaç TB, sürekli büyüyor | **Dağıtık sistem (Spark, dağıtık depolama)** |

H1'in karar ağacı da aynı yere varır: "> birkaç TB → sürekli büyüyor mu? → evet → dağıtık sistem (şimdi gerekli)".
Bellek satırı tablo için çarpanla birlikte okunmuştur (H1 §3: tablodaki "sığar" ifadeleri 3–5× çarpanı içerir).

**Karar.** Alım tek makineye rahat sığar; **ilk tıkanan aktarım ve depolamadır**, işlemci değil.
Tablo 4.2'nin ilk iki satırı COST dersini hatırlatır (H1 vaka notu): tek bir günün ya da pencerenin işi küme
gerektirmez; dağıtık sistemi gerekli kılan **365 günlük, sürekli büyüyen geçmiştir**. Paralel okumanın kazancı
da bu satırdadır (H1 §5, 3. ders): 25,78 TB 10 düğüme dağıtılıp her düğüm kendi payını paralel okursa tam
tarama yaklaşık 57,3 / 10 ≈ 5,7 saate iner (Amdahl'ın saymadığı koordinasyon ve shuffle maliyeti hariç,
yani iyimser alt sınır). 365 günlük
saklama dağıtık, ucuz bir depo (nesne deposu, S3) ve geçmiş üzerindeki toplu işler için paralel okuma (Spark)
gerektirir. H1'in "aktarım" satırındaki doğru çözüm de budur: aktarım hızı sabit, okunan baytı küçült —
sütunlu biçim (Parquet), sıkıştırma, yalnızca gereken sütunu okumak (`baslik`, `olay_zamani`) ve tarih
bölümlemesiyle yalnızca ilgili günleri okumak. Kit tek makinede çalışır; bu nedenle verinin küçültülmüş bir
örneğiyle çalışıyoruz (kartın notu).

**10 ve 100 katı:**
- *10×:* 257,81 TB/yıl, tam tarama 23,9 gün; tek günü okumak bile 94,2 dk. Depolama ve toplu işleme kesin
  dağıtık olmalı. Alım (tepe 16,35 MB/s) hâlâ tek ağ kartına sığar, ama A3'teki çarpıklık burada önem kazanır:
  anahtar `kaynak` kalırsa en büyük kaynak (%49,9) tek Kafka bölümüne yüklenir.
- *100×:* 2,58 PB/yıl; tepe 163,5 MB/s **tek bir 1 Gb/s ağ kartını aşar** → Kafka birden çok aracıya
  (broker) yayılmalı; anahtar `kaynak` kalırsa yükün yarısı (~82 MB/s) tek bölüme, yani tek aracıya düşer, bu
  yüzden anahtar değişikliği zorunlu hâle gelir. Günde 21,6 milyar belge tek Elasticsearch düğümüne bırakılamaz (ölçmedik); çok
  düğümlü küme ve muhtemelen 365 gün yerine daha kısa bir "aranabilir" süre (eski veri yalnızca S3'te) gerekir.

## 5. Depolama — Z2, Z4, Z7

### 5.1 Dosya biçimi (Z2)
Toplu veri: `uretici.py --grup G231210017 --sablon haber --toplu 5000000 --gun 14` (üretim 237,6 s).
Ölçüm betiği `is/a6_bicim.py`: aynı ham veri, temizlemeden, dört biçimde; aynı sorgu (`kategori = 'ekonomi'` →
kaynak başına sayım, yalnızca 2 sütuna dokunur) her biçimde 3 kez. Spark 3.5.3 · kit (`local[*]`, 4 çekirdek,
sürücü belleği 1 GB). JSON da şema elle verilerek okundu (şema çıkarımının fazladan okuması ölçüme katılmadı).

**Tablo 5.1 — Biçim ve kodek karşılaştırması (5.000.000 satır)**

| Biçim | Boyut | JSON ÷ biçim | Dosya | Sorgu ort. (3 tur) | Turlar (s) |
|---|---|---|---|---|---|
| JSON (satır başına bir kayıt) | 1.635,5 MB | 1× | 14 | 4,460 s | 6,97 / 3,34 / 3,07 |
| Parquet snappy | 196,9 MB | 8,3× | 14 | 0,869 s | 1,64 / 0,49 / 0,48 |
| Parquet zstd | 121,1 MB | 13,5× | 14 | 0,547 s | 0,66 / 0,50 / 0,48 |
| Parquet gzip | 106,5 MB | 15,4× | 14 | 0,570 s | 0,55 / 0,59 / 0,57 |

- Dört biçim de birebir aynı sonucu verdi (betik her turda karşılaştırır).
- İlk tur her biçimde daha yavaş (JVM ısınması, dosya önbelleği — H2 §8'in ölçüm notu); ortalamaya dahil.
- Yazma süreleri tek ölçüm (snappy 34,9 s · zstd 18,2 s · gzip 17,0 s); snappy ilk sırada yazıldığı için ısınma
  maliyetini taşıyor → kodek kararına katılmadı.
- **H2 ile çelişen bulgu:** H2'nin satış verisinde zstd gzip'ten küçüktü; bizim Türkçe haber metinlerimizde
  gzip %12 daha küçük. H2 §7.5: "sıkışma oranı verinin özelliğidir, biçimin değil" — kendi verimizde ölçmenin nedeni.
- **Kodek kararı: Parquet + gzip** (grupça, 2026-11-23). Gerekçe: ölçülen tek anlamlı fark boyut — gzip zstd'den
  %12, snappy'den %46 küçük; sorgu farkı (zstd 0,547 ↔ gzip 0,570 s) tur dağılımının (0,48–0,66 s) içinde kalıyor.
  Z1'e göre ilk tıkanan aktarım ve depolama olduğu için boyut belirleyici. Ders notunun "depolama kritikse zstd"
  önerisinden (H2 §11) bilerek ayrıldık: o öneri başka bir verinin ölçümüne dayanıyor.
- Sütun budaması ve filtre itmesinin planda görünmesi (`ReadSchema`, `PushedFilters`) A8'deki `explain-1.txt` ile gösterilecek.

### 5.2 Nesne deposu ve dosya düzeni (Z4)
**Dizin düzeni: `tarih=YYYY-MM-DD/`** (grupça, 2026-11-23), hem ham (`s3://ham/haber/tarih=…/`) hem işlenmiş katmanda.

| Aday bölüm sütunu | Değer sayısı | Lehine | Aleyhine |
|---|---|---|---|
| **tarih** ✓ | 14 (günde 1) | Toplu 2 ve akış hep tarih aralığıyla sorgular → yalnızca ilgili günler okunur; `olay_zamani` hiç bozulmuyor (Tablo 10.1) | Bir günü tüm kaynaklarıyla okur |
| kaynak | 6 | Kaynak karşılaştırması (Toplu 1) | Çok çarpık: en büyük kaynak %49,9 (A3) → bir bölüm verinin yarısı; ayrıca 1.993 kayıtta `kaynak` eksik/boş |
| kategori | 8 | — | Sorgularımızın birincil filtresi değil; tarih × kategori dosya sayısını 8 katına çıkarır (küçük dosya, H4 §5) |

**Dosya sayısı ve boyutu:** ham katman 14 dosya × 116,8 MB; Parquet gzip 14 dosya × ~7,6 MB (106,5 ÷ 14).
Parquet dosyaları H4 §11'in "yüzlerce MB" ölçütünün altında, ama bu kitteki küçültülmüş örnektir: kartın
gerçek ölçeğinde günde 70,63 GB ham × 0,0651 ≈ 4,6 GB Parquet düşer — o ölçekte sorun küçük dosya değil, bir
günün birden çok dosyaya bölünmesi olur. 14 dosya için birleştirme (compaction) gerekmedi.

**Nesne deposunun bedeli (H4 §6.4):** Spark'ın `partitionBy` ile yazdığı çıktı `_temporary/` → asıl dizine
yeniden adlandırılarak teslim edilir; S3'te bu kopyala + sil'dir, atomik değildir. Yarıda kesilen bir yazma yarım
bir klasör bırakır ve okuyan iş hata vermeden eksik veri görür → §5.3'teki deney bunu gösterdi.

### 5.3 Tablo biçimi (Z7)
Ölçüm: `is/a10_delta.py`. Temiz toplu çıktı Delta tablosudur (`s3a://tablolar/haber`, 4.990.083 satır, `tarih` bölümlü, gzip).

| Sürüm | İşlem | Satır | Kategorisi boş | "bilinmiyor" |
|---|---|---|---|---|
| 0 | WRITE (A8) | 4.990.083 | 1.978 | 0 |
| 1 | UPDATE: boş kategori → "bilinmiyor" (34,3 s) | 4.990.083 | 0 | 1.978 |

`kanit/delta-history.txt` = `DESCRIBE HISTORY`; sayılar `versionAsOf=0` ve `=1` ile okundu (zaman yolculuğu). `kusur`
işareti durduğu için düzeltme geri izlenebilir. **Bedel (copy-on-write):** 1.978 satır için 112 dosyanın tamamı yeniden
yazıldı, 4.988.105 satır kopyalandı. Sık küçük güncelleme bu tabloya uygun değil; biz toplu düzeltme yapıyoruz.

**Yarıda kesme deneyi** (`kill -9`, ayrı kopyalarda; `kanit/kirilma-K7-delta-ctrlc.log`):

| Kesme anı | Delta | Çıplak Parquet |
|---|---|---|
| Önce | 4.990.083 satır, sürüm 0 | 4.990.083 satır, 12 dosya |
| Yazma + 8 s | **4.990.083 satır, sürüm 0** — bozulmadı | **Okunamadı:** `UNABLE_TO_INFER_SCHEMA` — `overwrite` eski dosyaları silmişti, yenileri teslim edilmemişti: **bütün veri gitti** |
| Yazma + 18 s | **4.990.083 satır, sürüm 1**; klasörde 35 dosya (2 × 12 geçerli + 11 yetim) | Yazma kesilmeden bitti (12 dosya, `_SUCCESS` var); bu tur karşılaştırma vermedi |

Neden: Delta yeni dosyaları eskilerin **yanına** yazar, tek bir `_delta_log` girdisiyle görünür kılar; girdi yoksa dosya
yoktur (yetim 11 dosyayı `VACUUM` temizler). Parquet `overwrite` önce siler, sonra taşır (H4 §6.4). **Tablo biçimi olmasaydı**
yaşayacağımız hata: yarıda kesilen gece işi sonrası 5 milyon satırlık tablonun boş klasöre dönmesi. Plansız bir kanıt da
oldu: ilk UPDATE denemesi yazarken çöktü, tablo sürüm 0'da kaldı (`kanit/kirilma-a10-update-bellek.md`).

## 6. Bölümleme, çoğaltma, tutarlılık — Z3

Ölçüm: `is/a7_bolum.py`, A6'daki 5.000.000 satırlık Parquet (temizlenmemiş). Bölüm dağılımı Spark'ın kendi
shuffle kuralıyla hesaplandı — `pmod(hash(anahtar), 8)`, 8 = kitteki `spark.sql.shuffle.partitions` (H6 §4.4).
Sıcak nokta ölçütü H3 §11: en dolu bölüm ÷ ortalama > 1,5.

**Tablo 6.1 — Bölüm anahtarı adayları (8 bölüm)**

| Aday | Farklı değer | En büyük anahtarın payı | En dolu ÷ ortalama | Boş kova | Durum |
|---|---|---|---|---|---|
| kaynak | 7 (6 + boş) | %50,9 | **4,43** | 4 / 8 | sıcak nokta |
| kategori | 9 (8 + boş) | %22,0 | 1,98 | 2 / 8 | sıcak nokta |
| tarih | 14 | %7,1 | 2,86 | 2 / 8 | sıcak nokta |
| haber_id | 4.988.199 | ~%0 | **1,00** | 0 / 8 | dengeli |
| kaynak + tarih | 98 | %3,6 | 1,77 | 0 / 8 | sıcak nokta (sınırda) |
| kaynak # tuz (0–7) | 56 | — | 1,53 | 0 / 8 | sınırda |

Notlar: kategori de çarpık (en büyük %22,0, eşit dağılımda %12,5 olurdu). Nedeni A8'de ölçüldü (Şekil 10.2):
üç kaynağın tercihli kategorisi var — ajans-guney → gündem, portal-hizli → spor, ekonomi-gunluk → ekonomi; bu
kaynaklarda tercihli kategorinin payı %65. En büyük kategori gündem, çünkü tercihli kaynaklar içinde en büyüğü
ajans-guney (%19,8). En büyük kaynak ajans-kuzey ise 8 kategoriye eşit (~%12,5) dağılıyor. tarih'te günler eşit (357.142), ama bir kovaya 5
gün düştü (5 ÷ 14 × 8 = 2,86). haber_id dengeli, ama sorgularımız haber_id ile gruplamaz. Tuz haber_id'den
türetildi (rastgele değil, belirlenimci — H5 §11).

**İki ders:** (1) "Hash anahtarları dağıtır, satırları değil" (H3 §3.2): kaynak'ta tek anahtar verinin yarısı,
hiçbir hash onu bölemez (yarısı tek kovada, 8 kovanın 4'ü boş). (2) Az farklı değerli anahtar, değerleri eşit olsa bile dengelenmez: 14 günü 8 kovaya
hash'le dağıtmak bir kovaya 5 gün verir. Denge için anahtarın kova sayısından **çok** fazla değeri olmalı.

**Tablo 6.2 — Sıcak noktanın bedeli ve çözümü: kaynak başına ardışık haber arası süre (3 tur)**

Bu iş combiner'la kurtarılamaz (H5 §6.1): pencere fonksiyonu bir kaynağın bütün satırlarını tek göreve toplayıp
zamana göre sıralar. Görev süreleri Spark UI REST API'sinden (`taskSummary`, `executorRunTime`).

| Bölüm anahtarı | Süre ort. | En uzun ÷ ortanca görev | Sonuç farkı |
|---|---|---|---|
| kaynak (önce) | 8,68 s | **12,80** | — |
| kaynak + tarih (sonra) | **3,74 s** (2,3× hızlı) | **1,49** | 91 gün-aşırı aralık kayboldu (7 kaynak × 13 gün geçişi) |

**Karar: kaynak başına sıralı işlerde bileşik anahtar (kaynak, tarih).** Tuzlama değil, çünkü tuz bir kaynağın
satırlarını rastgele kovalara dağıtır ve "ardışık" kavramını bozar; sıralı işlerde tuzlama ancak ikinci bir
birleştirme aşamasıyla çalışır (H5 §6.3). Bileşik anahtar anlamı korur, bedeli ölçülü ve küçüktür (91 aralık,
5 milyon içinde). Kaynak başına **sayım/toplam** işlerinde ise çözüm gerekmez: combiner sıcak anahtarı map
tarafında tek sayıya indirir (H5 §6.3). Kafka konusunun anahtarı §8.1'de (aynı çarpıklık,
A3: bölüm dengesi 1,64).

*Yan bulgu:* kaynak başına ortalama ardışık haber arası ajans-kuzey 0,48 s, ekonomi-gunluk 5,46 s; `kaynak`'ı
boş kirli kayıtlar ortalama 603 s aralıkla geliyor — kirli kayıtların zamanda seyrek ve düzgün dağıldığını gösterir.

**Tekrar sonucu değiştiriyor mu? Evet.** Ham 5.000.000 satır, birebir tekilleştirilmiş 4.990.083. Kategori
sayımında en büyük fazla sayma **%0,207** (teknoloji: +1.048). Bu, kartın kabul ettiği **%0,1**'lik hata payının iki
katı → toplu işte tekrarlar mutlaka ayıklanmalı (§7). Akıştaki karşılığı §8.6.

**Çoğaltma (kit → üretim):** Tablo 3.2'de. Kitte her bileşen tek kopya; üretimde Kafka 3 kopya +
`min.insync.replicas=2`, MongoDB 3 üyeli replica set, Elasticsearch replika ≥ 1, nesne deposu sağlayıcının
çoğaltması. Neden 3: tek düğüm arızasında hem yazma hem okuma sürer ve çoğunluk tek sayıyla kurulur (H3 §4.3, §6).

**Tutarlılık: bölünmede C mi, A mı? Tek cevap yok — yol başına ayrı karar** (H1 §9: "istek başına ayarlanabilen
bir karar"):

| Yol | Bölünmede | PACELC | Gerekçe |
|---|---|---|---|
| Alım: üretici → Kafka | **C** — yazma durur (`acks=all`, `min.insync.replicas=2`) | PC/EC | Kart: kayıp ≤ %0,1. Sessiz kayıp yerine durmak; normal zamanda da tüm kopyaları bekler, gecikmeyi öder |
| Sunum: gündem paneli (MongoDB), arama (ES) | **A** — eski ama cevap | MongoDB varsayılan PA/EC (H3 §5.3) | Gündem listesinin birkaç saniye eski olması zararsız; panelin açılmaması zararlı (H1 §9 "beğeni sayısı" örneği) |

Seçim bedelleri A11 (Kafka durunca ne olur, A14 deneyi) ve A9'da (MongoDB yazma onayı) ölçülecek.

**A3'ten gelen ön bulgu — Kafka anahtarı.** Üretici mesaj anahtarı olarak `kaynak` kullanıyor. Yalnızca 6 kaynak
var ve `ajans-kuzey` mesajların %49,9'unu üretiyor. Varsayılan 3 bölümlü konuda bölüm dağılımı 293 / 819 / 390,
en dolu bölüm ÷ ortalama = **1,64** (1.502 mesaj). H3 §11'in ölçütüne göre (> 1,5) bu bir **sıcak noktadır**. Bu anahtarla bölüm sayısını artırmak dengeyi düzeltmez:
6 farklı anahtar en fazla 6 bölüm doldurur, en büyük kaynak tek bölümde kalır. A7/A11'de anahtar seçimi
bu ölçümle tartışılacak.

## 7. Toplu hat — Z5

**İş:** `is/toplu_is.py` (kitin iskeletinden uyarlandı). Ham JSON (S3) → şemayla okuma → tekrar ayıklama →
kusur işaretleme + konu çıkarma/düzeltme → Delta (`s3a://tablolar/haber`, `tarih` bölümlü, gzip) →
`kaynaklar.csv` ile join → iki toplu soru. Ayrıca kusurlu satırlar `s3a://tablolar/haber_karantina`'ya kopyalanır.

| Adım | Sonuç (5.000.000 ham satır) |
|---|---|
| Tekrar ayıklama (birebir satır) | 4.990.083 satır kaldı (9.917 atıldı) |
| Kusurlu satır (işaretlendi, atılmadı) | 9.925 — ham veride 9.951'di; 26'sı birbirinin kopyası olduğu için tekrar ayıklamada gitti |
| Konu başlık yerine metinden çıkarıldı (düzeltme) | 2.034 |
| Konusu hiç çıkarılamayan | 0 |
| Delta yazma | 54,5 s (tek ölçüm) |

**Konu çıkarma:** başlık kalıbı `<Konu> <fiil>` ya da `<Konu>daki gelişmeler <fiil>` (A3'te verideki 8 fiil ve
Türkçe bulunma eki -daki/-deki/-taki/-teki). Başlık yoksa metnin ilk cümlesi aynı kalıpla okunur. Türkçe küçük harf
için `İ→i`, `I→ı` önce çevrilir; Spark'ın `lower()`'ı "İ"yi i + birleşik nokta yapar (A3'teki Python sorununun aynısı).

**Map / shuffle / reduce yapısı ve explain() yorumu** (`kanit/explain-1.txt`, Toplu 1, varsayılan ayarlar). Plan
aşağıdan yukarı okunur; H6 §5.5'in beş sorusu:

| # | Soru | Bizim planda |
|---|---|---|
| ① | Kaç shuffle? | **2 Exchange → 3 aşama.** (6) BroadcastExchange shuffle değildir: 6 satırlık tablo her göreve kopyalanır |
| ② | Neden orada? | (10) `hashpartitioning(tur, kaynak, kategori, 8)` ← `groupBy`: aynı grubun satırları tek görevde buluşmalı · (12) `rangepartitioning(…, 8)` ← `orderBy`: sonuç aralıklara bölünüp sıralanır |
| ③ | Ön toplama? | **Var:** (9) `partial_count` — her görev kendi payını sayar, ağdan yalnızca ara sayımlar geçer (combiner, H5 §4) |
| ④ | Filtre okuyucuya indi mi? | **Evet:** `PushedFilters: [IsNotNull(kaynak), IsNotNull(kategori)]` (`kaynak`ınkini inner join yüzünden Catalyst de eklerdi). Boş satır çok az olduğu için blok atlatmaz; asıl kazanç sütun budaması |
| ⑤ | Gereksiz sütun? | **Hayır:** Delta tablosunun 11 sütunundan `ReadSchema: struct<kaynak, kategori>` yalnızca 2'si okunur (sütun budama, Z2). CSV tarafında da Catalyst kullanılmayan `sehir`, `kurulus_yili` sütunlarını budadı |

**Join stratejisi:** `BroadcastHashJoin Inner BuildRight` — küçük taraf 10 MB eşiğinin
(`spark.sql.autoBroadcastJoinThreshold`) çok altında; 4,99 milyon satırlık büyük taraf yerinden kıpırdamaz (H5 §5.2).
Filtreler `isnotnull` olduğu için Delta'nın `tarih` bölümleri bu sorguda budanmaz (tüm günler okunur) — tarih
filtreli sorgularda (Toplu 2'nin gün aralığı) bölüm budaması devreye girer.

**Tablo 7.1 — Performans kararı: join stratejisi (aynı sorgu, 3 tur, 4.990.083 satır)**

| Çalıştırma | Broadcast (BroadcastHashJoin) | Kapalı (SortMergeJoin) | Oran |
|---|---|---|---|
| 23 Kas, 1. | **2,211 s** (2,55 / 1,87 / 2,21) | 5,605 s (7,20 / 4,77 / 4,84) | 2,5× |
| 23 Kas, 2. | 1,670 s (1,90 / 1,57 / 1,53) | 5,183 s (6,45 / 4,71 / 4,39) | 3,1× |
| 1 Ara, 1. | 2,597 s (3,65 / 2,05 / 2,09) | 5,971 s (7,37 / 5,34 / 5,20) | 2,3× |
| 1 Ara, 2. (Şekil 7.1'in koşusu, Delta sürüm 1) | 2,653 s (2,25 / 2,75 / 2,96) | 6,161 s (7,66 / 5,33 / 5,49) | 2,3× |
| 1 Ara, 3. (Şekil 7.3'ün koşusu, Delta sürüm 1) | 3,357 s (2,15 / 4,12 / 3,80) | 5,841 s (7,82 / 5,15 / 4,55) | 1,7× |
| Shuffle'a yazılan (Spark UI REST) | **0,028 MB** | 27,147 MB | ~970× |

Beş ayrı çalıştırmada broadcast **1,7–3,1 kat hızlı** (tur ortalamaları makinenin o anki yüküyle oynuyor, yön hiç değişmedi); nedeni shuffle: sort-merge büyük tarafı da ağa çıkarır.
Sonuç birebir aynı (betik her turda karşılaştırır). Sort-merge'ü zorlamak için iki eşik
kapatıldı: `spark.sql.autoBroadcastJoinThreshold` ve `spark.sql.adaptive.autoBroadcastJoinThreshold` — ikincisi
kapatılmazsa AQE çalışma anında küçük tarafı görüp broadcast'e geri döner ve ölçüm yanıltır. **Karar:** varsayılan
broadcast korunur; kaynaklar tablosu büyürse (H5 §5.3: broadcast'in bedeli tablo × makine) eşik yeniden ölçülür.

**Tablo 7.2 — Diğer iki performans ölçümü (3 tur, `is/a8_olcum.py`)**

| Karar | Önce | Sonra | Kazanç | Okunan bayt |
|---|---|---|---|---|
| JSON şeması: çıkarım → elle | 12,771 s (19,76 / 10,16 / 8,39) | **3,774 s** (3,91 / 3,75 / 3,67) | 3,4× | 3.271 → 1.635 MB: çıkarım veriyi **bir kez fazladan** okur (H2) |
| Toplu 2: 14 gün → 1 gün (`tarih` filtresi) | 1,416 s | **0,525 s** | 2,7× | 3,96 → 0,32 MB (12×): bölüm budaması |

`kanit/explain-2.txt` (Toplu 2): filtresiz planda `PartitionFilters` yok; tek günlük planda
`PartitionFilters: [tarih = 2026-11-15]` → yalnızca o günün klasörü okunur. A6'daki `tarih=` düzeninin karşılığı budur.

**Inner join'in sessizce düşürdükleri:** kaynağı boş 1.984 + kategorisi boş 1.978 = 3.962 satır (%0,079 < kart %0,1);
kaynağı dolu olup `kaynaklar.csv`'de bulunmayan **0**. Düşen satırlar karantina tablosunda duruyor.

**Spark UI** (`spark-submit is/toplu_is.py --sablon haber --atla-yazma --bekle 600`; 74 iş, 74 aşama tamamlandı, 73 aşama atlandı —
AQE her shuffle aşamasını ayrı iş olarak başlattığı için önceki işin shuffle çıktısı yeniden kullanılıyor):

![Şekil 7.1](../kanit/spark-ui-a8-jobs.png)
**Şekil 7.1 · Jobs.** Tamamlanan 74 iş.

![Şekil 7.2](../kanit/spark-ui-a8-stages.png)
**Şekil 7.2 · Stages.** Sort-merge join (124): 25,9 MiB shuffle okuyor. Delta okuma (141): 36,7 MiB girdi, 10,2 MiB shuffle yazıyor.

![Şekil 7.3](../kanit/spark-ui-a8-summary.png)
**Şekil 7.3 · Summary Metrics, aşama 124 (sort-merge join).** Dört görev; en büyüğü 15 MiB / 2.758.754 kayıt, ortanca 6,9 MiB / 1.375.074 kayıt.

**Görev süresi dağılımı** (iki koşu, Spark UI REST API'si; Şekil 7.1–7.2 birinci, Şekil 7.3 ikinci koşudan):

| Aşama | Görev | Ortanca (1. / 2. koşu) | En uzun | En uzun ÷ ortanca |
|---|---|---|---|---|
| 141 · Delta okuma + ön toplama | 13 | 1,75 / 1,38 s | 1,83 / 1,52 s | **1,05 / 1,10** — dengeli |
| 124 · sort-merge join | 4 | 0,79 / 0,69 s | 1,71 / 1,46 s | **2,17 / 2,10** — çarpık |

124'te bir görev 4.988.105 satırın 2.758.754'ünü (%55,3) aldı: join anahtarı `kaynak` olduğu için A7'deki sıcak nokta burada da çıkıyor.
Broadcast, büyük tarafı `kaynak`a göre taşımadığı için bu yığılmadan da kaçınır.

**Kirli veri kararı (Z10):** satırlar atılmaz, `kusur` sütunuyla işaretlenir; her soru yalnızca kendi ihtiyaç
duyduğu alanı süzer (Toplu 1: kaynak + kategori; Toplu 2: konu). Gerekçe: kusurlu satırların hepsini atmak verinin
%0,199'unu kaybettirir — kartın %0,1 payının iki katı — oysa metni boş bir haber kaynak sayımında geçerlidir.
Düzeltilebilen düzeltilir (başlıksız 2.034 satırın konusu metinden). Kusurlu satırlar denetim için karantina
tablosunda da durur.

**Akış 2'nin eşiği X (ölçülerek seçildi).** Mutlak "dakikada 66 haber" eşiği işe yaramaz: hız saate göre değişiyor ve
toplu veri ≈ 4,1 haber/s iken akış başka hızda. Bu yüzden oran ölçüldü: *gözlenen ÷ (kategorinin payı × o dakikanın
toplamı)*; gece/gündüz farkı ve `--hiz` sadeleşir. 160.929 kategori-dakikada oran p50 0,99 · p99 1,76 · p99,9 2,31 · en çok 3,75
(`kanit/olcumler.csv`). En büyükler gece az haberli dakikalardan geliyor (sayım gürültüsü), o yüzden bir de taban var:

| Taban (beklenen haber) | X = 1,5 | X = 1,75 | X = 2,0 | X = 2,5 |
|---|---|---|---|---|
| yok | 4.699 | 1.679 | 585 | 60 |
| ≥ 10 | 628 | 60 | 6 | 0 |
| **≥ 20** | 151 | 4 | **0** | 0 |
| ≥ 30 | 78 | 0 | 0 | 0 |

(14 günlük normal veride verilecek yanlış uyarı sayısı.) **Karar: X = 2, taban ≥ 20** — yanlış uyarı vermeyen en düşük
taban/en düşük X ikilisi. Paylar `s3a://islenmis/haber_esik/`: gündem %22,0 · spor %14,7 · ekonomi %12,8 · diğer beşi ~%10,1.
Sınır: bütün kategoriler birlikte artarsa (kartın ×2 tepesi) pay değişmez, uyarı çıkmaz — bilerek: soru "kategori" patlaması.

## 8. Akış hattı — Z8

İş: `is/akis.py` — tek Spark uygulaması, iki `writeStream` (iki ayrı `spark-submit` iki JVM demekti; kitin belleği dar).

### 8.1 Konu tasarımı
**Bölüm sayısı.** Kartın tepesi 2 × 2.500 = 5.000 haber/s × 327 B = 1,64 MB/s. Ölçülen tek bölüm kapasitesi (3 tur ort.): üretim
73.334 kayıt/s (acks=all), tüketim 98.411 kayıt/s; yani Kafka açısından **1 bölüm yeter**. Spark'ın paralelliği için 4 çekirdeğe **N = 4**.

**Tablo 8.1 — Bölüm sayısı anahtarı dengelemiyor** (anahtar=`kaynak`, crc32 mod N; N=6 gerçek konuda doğrulandı)

| N | 1 | 2 | 3 | **4** | 6 | 8 | 12 | 16 |
|---|---|---|---|---|---|---|---|---|
| En dolu ÷ ortalama | 1,00 | 1,60 | 1,66 | **2,04** | 3,32 | 4,07 | 6,11 | 8,14 |
| En dolu bölümün payı | %100 | %80,2 | %55,3 | **%50,9** | %55,3 | %50,9 | %50,9 | %50,9 |

%50,9 tek bir anahtarın payıdır; hiçbir N bunu bölemez (H3 §3.2). N=4 bu alt sınıra ulaşan en küçük değerdir; daha fazlası yalnızca boş bölüm
ekler. **Sıra garantisi** kaynak içinde var, kaynaklar arasında yok; akış soruları kaynak içi sıra istemediği için üretimde anahtar `haber_id`
olurdu (A7: dengesi 1,00). Kitin üreticisi anahtarı sabitliyor.

**Üretici ayarı.** acks=all + idempotent 73.334 kayıt/s; acks=1 + idempotent kapalı 103.655 kayıt/s (3'er tur; acks=all'un ilk turu soğuk JVM:
37.977). Bedel ~%29, ama iki değer de ihtiyacın 14 katından fazla → kayıp sınırı ≤ %0,1 olduğu için **acks=all + idempotent** kaldı. Tek
aracıda acks=all yalnızca lider onayıdır; gerçek koruma üç kopya + `min.insync.replicas=2` ister.

### 8.2 Kararlar
| Karar | Seçim | Gerekçe |
|---|---|---|
| `startingOffsets` | `earliest` | Yalnızca ilk başlatmada geçerli; iş üreticiden sonra açılsa da olay kaçmaz. Sonrasını checkpoint belirler |
| Akış 1 penceresi | Kayan 1 sa / 1 dk, tetik 60 s | "Son 1 saat, dakikada bir". Her olay 60 pencereye girer; konu başına sayım durumu ~1.455 satır |
| Akış 2 penceresi | Sabit 1 dk, tetik 1 s | Dakikalık hız; kategoriler sütun → oran için gereken toplam aynı satırda |
| Çıktı kipi | `update` | `append` pencereyi ancak watermark geçince (30 dk) yazardı → 5 s sınırı imkânsız |
| İlk 10 | Mongo'da sorgu anında | Akış toplulaştırmasında pencere başına sıralama yapılamaz |
| Tekrar | `dropDuplicatesWithinWatermark(xxhash64(mesaj))` | `haber_id` boş olabiliyor (A6); özet, 327 B gövdeyi durumda tutmaz. 64 bit özetin çakışması kuramsal olarak mümkün, ölçümlerimizde görülmedi (fark 0) |
| X | 2 kat, beklenen ≥ 20 | §7: 14 günde 0 yanlış uyarı |

### 8.3 Checkpoint nerede dursun? (5 s sınırını bozan karar)
**Tablo 8.2 — Akış 2 yığın süresi, 100 haber/s, 3 tur × 60 s, iki sorgu birlikte**

| Durum deposu · checkpoint · bölüm | p50 (ort.) | p99 turlar |
|---|---|---|
| RocksDB · **S3** · 4 | 5,00 s | 7,9 / 7,4 / 7,3 s |
| Bellek · **S3** · 4 | 8,05 s | 9,5 / 9,0 / 10,1 s |
| **RocksDB · yerel disk · 4** ✓ | **1,08 s** | 2,2 / 1,9 / 2,1 s |
| Bellek · yerel disk · 4 | 1,00 s | 1,5 / 1,5 / 2,0 s |
| RocksDB · yerel disk · 1 | 1,36 s | 1,9 / 1,8 / 2,6 s |

S3'te her yığın çok sayıda küçük durum dosyası yazar; nesne deposunun istek gecikmesi (H4 §6.4) tetiğe sığmıyor. Yerel diskte bellek deposu biraz
daha hızlı (0,08 s), ama durum JVM yığınında büyür; sürücü 1 GB ve 30 dk'lık tekrar anahtarları birikiyor (A6'da bellek taşması yaşadık) → **RocksDB**.
**Ödün:** yerel disk ölürse checkpoint gider. O zaman iş `earliest`'ten yeniden sayar; yazma idempotent olduğu için Kafka saklama süresi
içindeki sonuç bozulmaz. Üretimde hızlı ve çoğaltılmış bir dosya sistemi (HDFS) kullanılır.

### 8.4 Watermark: 5 s uyarı ↔ 30 dk geç veri ↔ ≤ %0,1 kayıp
`is/watermark_deneyi.py`: altı aday aynı anda aynı mesajları işler (54.108 ve 54.097 mesaj, 620 s). Sağlama her satırda 0:
*girdi = düşen + tekrar + sayılan*.

**Tablo 8.3 — Kayıp oranı (düşen ÷ girdi)**

| Watermark | Kart oranı (%5 geç) | `--gec-orani 0.3` | ≤ %0,1? |
|---|---|---|---|
| 2 dk (kitin varsayılanı) | %4,661 (2.522 olay) | %27,404 (14.825) | ✗ |
| 10 dk | %3,338 | %19,548 | ✗ |
| 20 dk | %1,617 | %9,642 | ✗ |
| 29 dk | %0,129 (70) | %0,749 (405) | ✗ |
| **30 dk** | **%0,000** (0) | **%0,000** (0) | ✓ |
| 31 dk | %0,000 | %0,000 | ✓ |

**Karar: 30 dk** — sınırı sağlayan en küçük aday. Üretici 54.000 "gönderdi" dedi, girdi 54.108: fazlalık 108 tekrar, hepsi ayıklandı. **Ödün verilen
şey gecikme değil bellek:** `update` kipi sonucu hemen yazdığı için uzun watermark uyarıyı geciktirmez; bedel tekrar anahtarlarının
30 dk saklanması. K3'te 936.000 anahtar RocksDB'de 19,6 MB dosya tuttu. (Deney 620 s sürdüğü için 20 dk ve üstü adayların durumu doygunluğa ulaşmadı.)
Geç oranı %30'a çıkınca da 30 dk yetiyor, çünkü kaybı oran değil **en büyük gecikme** belirliyor; gecikme 30 dk'yı aşarsa kayıp başlar (§11).

### 8.5 Uyarı gecikmesi
100 haber/s akış + yedi yapay kategori patlaması (`araclar/patlama.py`; kitin üreticisi kategori patlaması üretmiyor, olaylar yine kitin üretecinden).

| Ölçü | Sonuç | Kart: 5 s |
|---|---|---|
| Tazelik: en yeni olayın Kafka damgası → Mongo (204 yığın) | p50 1,84 · p99 3,19 · en çok 4,06 s | ✓ |
| Tetikleyen son olay → tespit (7 patlama) | 0,86–1,50 s | ✓ |
| Patlamanın **ilk** olayı → tespit (7 patlama) | 1,99–6,18 s, ortanca 4,35 s | 5'i ✓, 2'si ✗ |

Son satır eşiğin dolma süresini de içerir: dakikanın ortasında başlayan patlama önce o dakikada biriken normal haberleri 2 katına geçmek zorunda.
Bu hattın gecikmesi değil "2 kat" tanımının sonucudur; dakika penceresini kısaltmak bunu iyileştirir ama yanlış uyarıyı artırır. Gündem kategorisinde (pay %22)
deneme patlaması eşiği geçmedi: oran en çok 1 ÷ 0,22 ≈ 4,5 olabildiği için büyük kategoride 2 kat daha zor aşılır — bilinen sınır.

### 8.6 Yeniden başlatma ve teslim garantisi
`kanit/kirilma-K5-yeniden-baslatma.log`: üretici çalışırken akış işi `kill -9`, 60 s kapalı, aynı checkpoint ile yeniden. Kafka'da 24.042 mesaj
(24.000 benzersiz + 42 tekrar), Mongo toplamı 24.000; 268 pencere × kategori hücresinin hepsinde **eksik 0 / fazla 0** (`araclar/akis_dogrula.py`).

**Garanti: sonuçta tam bir kez.** (1) Checkpoint Kafka konumunu ve durumu saklar → çökünce yığın **yeniden** oynatılır (tek başına en az bir kez);
(2) yazılan değer artış değil **mutlak sayı**, `_id = pencere|kategori` belirlenimci → aynı yığının ikinci yazması aynı belgeyi aynı değerle ezer (H3 §2);
(3) üreticinin iki kez gönderdikleri özetle ayıklanır. Sınırı: 30 dakikadan uzun aralıkla gelen kopya yakalanmaz. Uyarının ilk tespit anı `$setOnInsert` ile korunur.

## 9. Servis deposu ve arama — Z6, Z9

### 9.1 Servis deposu: MongoDB (Z6)
**Tablo 9.1 — Erişim desenleri** (her biri 200 sorgu, `araclar/a9_mongo_olcum.py`; kart p99 ≤ 200 ms)

| Soru | Sorgu | İndeks | Canlı veri p50 / p99 | 30 günlük sentetik kopya: indekssiz → indeksli p99 |
|---|---|---|---|---|
| Gündem: son pencerenin ilk 10'u | `pencere_son = t`, `sayi` ↓ | `{pencere_son:-1, sayi:-1}` | 0,85 / 4,28 ms (1.507 belge) | **707 → 1,67 ms** (691.200 belge) |
| Son 20 uyarı | `tespit` ↓ | `{tespit:-1}` | 0,84 / 3,01 ms (8) | 73,7 → 4,65 ms (43.200) |
| Bir kategorinin son 60 dk'sı | `kategori = k`, `pencere` ↓ | `{kategori:1, pencere:-1}` | 0,72 / 3,02 ms (342) | **447 → 1,62 ms** (388.800) |

Canlı veri küçük olduğu için indekssiz de sınırı tutuyor; büyüyünce tutmuyor: 30 günlük kopyada iki sorgunun p99'u 200 ms'yi aşıyor, indeksle 5 ms'nin altında
(COLLSCAN 691.200 belge ↔ IXSCAN 10 belge). Belge sayısı saklanan gün ile doğrusal arttığı için eski pencereler üretimde TTL indeksiyle silinir.

**Neden MongoDB:** üç desen de anahtar/aralık + sıralı ilk-N; join yok. Gereken tek yazma özelliği koşullu upsert (`$setOnInsert`) — Redis'te sıralı küme gündemi
karşılar ama uyarı geçmişi ve kategori aralığı için ayrı yapılar ister; Cassandra yazmada güçlü ama "ilk 10" için `sayi` kümeleme anahtarı olur ve her güncelleme
sil + yaz gerektirir. PostgreSQL de bu hacimde yeterdi; Mongo'yu kitte hazır oluşu ve shard yolu için seçtik.
**Model:** gömme yok; bir belge = bir (pencere, anahtar). Gömülü "pencere belgesi + konu dizisi" tek okumada gelirdi ama her yığında bütün diziyi yeniden yazardı.
**Yazma onayı:** kitte tek düğüm `w:1`; üretimde üç üyeli küme + `majority`.
**Shard anahtarı:** `pencere` monoton artar → aralık bölümlemede bütün yazmalar son shard'a (H3 sıcak nokta). `hashed(_id)` yazmayı dağıtır ama ilk-10 bütün
shard'lara gider. Seçimimiz `{pencere_son: "hashed"}`: bir pencerenin ilk-10'u tek shard'dan okunur, art arda pencereler farklı shard'lara düşer; kalan risk, aynı
dakikada güncellenen pencerelerin yükü.

### 9.2 Arama: Elasticsearch (Z9)
`araclar/a12_arama.py`: en yeni 100.000 haber, aynı belgeler iki indekste. `dynamic: strict`; `kaynak`/`kategori`/`konu` keyword, `baslik`/`metin` text.
Türkçe zincir: apostrophe → Türkçe küçük harf (İ→i, I→ı) → stop → stemmer. Belge kimliği satırın özeti (haber_id 1.885 satırda boş): ikinci yükleme 0 yeni belge.

**Tablo 9.2 — Aynı sorgu, sonuç sayısı**

| Sorgu | Türkçe | standard | Sorgu | Türkçe | standard |
|---|---|---|---|---|---|
| ihracat | **10.340** | 1.956 | faizlerimizden | 10.235 | **0** |
| **ihracatımızdan** | **10.340** | 3.296 | hastaneler | 10.284 | 6.423 |
| seçimlerden | 6.287 | 3.132 | sınavımızdan | 11.974 | 3.118 |
| İklim | 3.798 | 1.856 | maçlar | 10.261 | 6.357 |
| iklimdeki | 3.798 | 3.795 | depremlerin | 21.279 | 21.268 |

"ihracatımızdan" 10.340 haber buluyor; içinde "ihracat" kökü geçen haberlerin ayrı sayımı da **tam 10.340** → bu kelimede kaçan da fazladan gelen de sayı olarak yok.
standard analizör kelimeyi olduğu gibi aradığı için yalnızca aynı çekimi bulur (3.296) ve veride geçmeyen çekimde 0 döner. **Bozduğu:** kök bulma çekimler arası
ayrımı siler ("maçlar" arayan "maç" haberlerini de alır). Türkçe indeks daha küçük (10,2 ↔ 15,8 MB, az terim) ama indeksleme yavaş (13,1 ↔ 7,5 s, tek ölçüm; ilk sırada olduğu için ısınma maliyetini de ödedi).
**Toplama:** "ihracatımızdan" eşleşmelerinin kaynağı: ajans-kuzey 5.236 · ajans-guney 2.062 · gazete-merkez 1.194 · portal-hizli 793 · yerel-haber 596 ·
ekonomi-gunluk 453 (ayrıca kategori ve saatlik `date_histogram`). **Süre (100 sorgu):** arama p50 8,4 / p99 16,5 ms, toplama 7,0 / 12,8 ms (kart ≤ 200 ms ✓).

**A3'ten gelen ön bulgu — Türkçe büyük/küçük harf.** Kelime sayımında Python'un `str.lower()` işlevi
"İhracatlar" kelimesini `i` + birleşik nokta (U+0307) + "hracatlar" yaptı; kelime noktada bölündü ve `i`,
`hracatlar` gibi anlamsız parçalar çıktı. Türkçeye özgü küçük harf dönüşümü yapılmazsa "İ" ile başlayan
kelimeler doğru aranamaz. Tablo 9.2'deki "İklim" satırı bunun ölçüsüdür.

## 10. Veri kalitesi ve bulgular — Z10

### 10.1 KVKK notu
Veri sözlüğündeki hiçbir alan doğrudan bir kişiyi tanımlamaz: `kaynak` bir kuruluş adıdır, `haber_id` haberin
kimliğidir. Kişi adı geçebilecek tek yer serbest metin alanlarıdır (`baslik`, `metin`). 1.502 haberlik akış
örneğinde metinler kalıplardan üretilmiş 118 farklı kelimeden oluşuyor ve cümle ortasında büyük harfle başlayan
(özel ad olabilecek) hiçbir kelime yok; kişi adı bulunmadı. Denetim 5.000.000 satırlık toplu veride tekrarlandı
(`is/a6_kirli.py`): **117 farklı kelime, cümle ortasında büyük harfli kelime 0.** (118 ↔ 117 farkı: iki sayım kelimeyi
farklı böler — akışta Python `\w+`, toplu veride Spark boşluğa göre bölme; sonuç aynı: kalıp kelimeler, özel ad yok.)
**Karar:** maskeleme gerekmiyor. *Gerçek bir haber akışında* metinde kişi adları olacağı için orada
kişi adlarını ayıklamak ya da saklama süresini sınırlamak gerekirdi. Uyguladığımız: hiçbir alan maskelenmedi.

### 10.2 Kirli veri

**Tablo 10.1 — Toplu veride kusurlar (5.000.000 satır, `is/a6_kirli.py`)**

Eksik (alan satırda hiç yok) ile boş (`null`) ayrı sayıldı: şemayla okununca ikisi de `null` görünür, bu yüzden
ham satırlar metin olarak tarandı.

| Alan | Eksik | Boş |
|---|---|---|
| olay_zamani | 0 | 0 |
| haber_id | 942 | 946 |
| kaynak | 984 | 1.009 |
| kategori | 1.002 | 979 |
| baslik | 994 | 1.044 |
| metin | 1.025 | 1.026 |
| **En az bir alanı kusurlu satır** | **9.951 (%0,199)** | |

| Tekrar | Sayı | Yorum |
|---|---|---|
| Birebir aynı satır | 9.917 | Üreticinin bildirdiği tekrar sayısıyla aynı (sağlama ✓) |
| Tekrar eden `haber_id` | 9.914 | 3 eksik: kimliği boş kayıtların kopyaları kimlikle yakalanamaz |
| `haber_id`'si olmayan satır | 1.888 | Kimliğe göre ayıklama bunları tek kayda indirip 1.887 haberi sessizce silerdi |

**Uygulanan (§7):** tekrar ayıklama birebir satıra göre; kimliksiz satırlar sayımlarda kaldı, aramada belge kimliği satır özetinden. Ayıklama sonrası 9.925 kusurlu satır (metin 2.044 · baslik 2.034 · kaynak 1.984 · kategori 1.978 · haber_id 1.885) işaretlendi ve karantinaya kopyalandı; 2.034 başlıksızın konusu metinden düzeltildi; 1.978 kategorisizin kategorisi "bilinmiyor" yapıldı; **hiçbir kusurlu satır atılmadı**, yalnızca 9.917 tekrar atıldı.
`olay_zamani` hiç bozulmuyor (üretici bu alanı kirletmiyor) → olay zamanına göre bölümleme güvenli.

*Akış örneğindeki ilk sayılar (A3):*

| Kusur | Akış örneği (1.502 mesaj) | Örnek | Ne yapacağız |
|---|---|---|---|
| Boş değer | 3 kayıt (%0,20): `metin` null = 2, `haber_id` boş = 1 | `H00000127`: `"metin": null` | İşaretle, karantinaya kopyala, düzeltilebileni düzelt |
| Tekrar eden olay | 2 fazladan mesaj | `H00000330`, `H00001118` ikişer kez, içerik birebir aynı | Toplu: birebir satır · akış: mesaj özeti |

**Dikkat:** tekrarlar `haber_id`'ye göre ayıklanırsa, `haber_id`'si boş kayıtların hepsi tek kayıt gibi birleşir.
Önce boş kimlikli kayıtlar ayrılmalı, sonra tekrar ayıklanmalı.

### 10.3 Grafikler
`analiz/grafikler.py` (girdi: `is/toplu_is.py`'nin yazdığı küçük sonuç tabloları, `analiz/cikti/`). Renkler renk
körlüğü denetiminden geçti (`validate_palette.js`, ilk 3 kategorik yuva, bütün ikili çiftler).

![Şekil 10.1](../analiz/grafikler/grafik1_kaynak_hacim.png)
**Şekil 10.1 · Toplu 1.** *Bulgu:* tek bir kaynak (ajans-kuzey) haberlerin yarısını üretiyor (%50,9); iki ajans
birlikte %70,7 — kaynak türüne göre hacim ajans > gazete (%21,6) > portal (%7,7).

![Şekil 10.2](../analiz/grafikler/grafik2_kaynak_kategori.png)
**Şekil 10.2 · Toplu 1.** *Bulgu:* üç kaynak tek kategoriye yoğunlaşıyor (ajans-guney gündem, portal-hizli spor,
ekonomi-gunluk ekonomi — her biri %65); diğer üçü 8 kategoriye eşit dağılıyor (~%12,5).

![Şekil 10.3](../analiz/grafikler/grafik3_konu_seyri.png)
**Şekil 10.3 · Toplu 2.** *Bulgu:* gündem **3 saatlik bloklar** hâlinde değişiyor (110 bloğun 108'i tam 3 saat,
hep TR 00, 03, …, 21'de başlıyor); her saatte 1–2 konu öne çıkıyor ve o saatin haberlerinin ortalama %23,4'ünü
alıyor (diğer konular %3,9).

## 11. Bu sistem nerede kırılır? — Z11

### 11.1 Bilerek denenen kırılmalar
**Tablo 11.1 — Denenen kırılmalar** (kanıt: `kanit/kirilma-K*.log`, sayılar `olcumler.csv`)

| # | Tetikleyen | Belirti — neye bakınca görülür | Ölçülen etki | Kök neden | Ne yaptık / üretimde |
|---|---|---|---|---|---|
| K1 | Kafka 60 s durur | Akış günlüğünde `KafkaAdminClient … No resolvable bootstrap urls`, sorgu "terminated"; üretici günlüğünde `Connection refused` / `Failed to resolve`, ama "gönderildi" sayacı ilerlemeye devam ediyor | Üretici kaybı **0**; akış 65 s sonra öldü, **15.100 olay sayılmadı** | Spark Kafka kaynağı 3 denemeden sonra sorguyu kalıcı durdurur | `akis.py` düşen sorguyu 10 s arayla aynı checkpoint'ten başlatıyor. 2. tur (77 s kapalı): **0 eksik / 0 fazla**, birikenler 24 s'de bitti. Üretimde 3 aracı, `min.insync.replicas=2`, süreç gözetimi |
| K2 | S3 durur | Yazan işte `UnknownHostException: s3` | Delta yazması 137 s sonra düştü, tablo sürüm 1 / 4.990.083 satır **aynen**. Akış: 60 s S3'süz **0 / 0** | Delta commit'i yazmadan görünmez; akışın checkpoint'i yerelde | Checkpoint S3'te olsaydı akış da dururdu. Üretimde çok düğümlü nesne deposu; iş yeniden denenir |
| K3 | Tepe yük | Yığın süresi, `tazelik` p99 | 100 → 6.849 haber/s: p99 2,6–3,0 s (kart tutuyor). ~35 bin/s'ye **ani** sıçramada ilk üç yığın 5,06–6,56 s → **5 s sınırı bozuldu**, sonra ~2 s'ye oturdu | Biriken ilk yığın büyük (213.601 mesaj tek yığında) | `maxOffsetsPerTrigger` ile yığını sınırlamak, önceden ısınmış iş; kartın 5.000/s tepesi bu makinede sığıyor |
| K4 | Geç veri %5 → %30 | `numRowsDroppedByWatermark` | 30 dk watermark: **%0,000**; 2 dk olsaydı **%27,404** (14.825 olay sessizce atılırdı) | Geç kalan pencere kapanmış | 30 dk; gecikme 30 dk'yı aşarsa yine kaybolur → düşen satır sayacına alarm |
| K5 | Akış işi `kill -9`, 60 s kapalı | Mongo toplamı durur, Kafka artar (9.600 ↔ 16.931) | Yeniden başlatınca **0 / 0** | — | Checkpoint + idempotent upsert |
| K6 | Elasticsearch durur | Arama askıda | 25,3–34,7 s sonra hata; geri gelince 30 s'de ilk sonuç | İstemcinin varsayılan yeniden denemesi + ad çözümleme | Portalda 2 s sınır: ES kapalıyken 2,22–2,24 s'de 503 + ileti, gündem paneli 0,21 s'de çalışıyor; üretimde ≥ 3 düğüm + replika |
| K7 | Yazma `kill -9` | Parquet: `UNABLE_TO_INFER_SCHEMA` | Delta 4.990.083 satır **aynen**; çıplak Parquet'te **bütün veri gitti** | `overwrite` önce siler, sonra taşır (H4 §6.4) | Delta |

**En kritik üçü.** *K1* en öğreticisiydi: üretici bağlantı hatalarını günlüğe yazıp kendiliğinden toparlandı ve sayacı hiç durmadı; kırılan parça ise
iki kapı ötedeki akış sorgusuydu, servis deposunda belirti yalnızca sayıların durmasıydı. Ders: tüketici gecikmesi izlenmeli. *K4* sessizdir: hata iletisi yoktur, yalnızca sayılar küçüktür; kitin varsayılanı olan
2 dakika kartın sınırını 46 kat aşıyordu (%4,661 ↔ %0,1). *K7* tek satırlık bir `overwrite`'ın 5 milyon satırı yok edebildiğini gösterdi.

**Denenmeyen ama bilinen:** Mongo'nun durması (sorgu düşer, aynı yeniden başlatma yolu çalışmalı — denemedik); akışın yerel diskinin kaybı (§8.3 ödünü).

### 11.2 Dönem boyunca yaşanan kırılmalar
**Tablo 11.2 — Yaşanan kırılmalar**

| Kırılma | Tetikleyen | Belirti | Ne yaptık / ne yapılmalı |
|---|---|---|---|
| Ortam farkı sağlık denetimini kırdı | Windows'ta kapsayıcı içinde `localhost` → `::1` (IPv6); SeaweedFS yalnızca IPv4 dinliyor | `bsm461-s3` "unhealthy"; ona bağlı spark, araclar, s3-kur hiç başlamadı | Denetimde `127.0.0.1` kullanıldı. Ders: sağlık denetimi de bir bağımlılıktır; denetim yanlışsa sağlam servis "ölü" sayılır |
| Port çakışması | Aynı makinede başka bir Kafka 9092'de | `docker compose up` portu alamaz | Dış port 9094 yapıldı, kapsayıcı içi aynı kaldı |
| Tek bölüme yığılma | Anahtar = `kaynak`, en büyük kaynak %49,9 | En dolu bölüm ortalamanın 1,64 katı | §8.1: N dengeyi düzeltmiyor; üretimde anahtar `haber_id` |
| Önbellek belleği doldurdu | `is/a6_kirli.py` ilk sürümü 1,6 GB ham metni `cache()` ile belleğe aldı; sürücü belleği 1 GB | GC uyarıları ("GCLocker… too often"), ardından executor kaybı, `Block rdd_3_1 does not exist` — kanıt `kanit/kirilma-a6-cache-oom.log` | `cache()` kaldırıldı, iş tamamlandı. H6 §3.4: yalnızca belleğe sığan ara sonuç önbelleğe alınır. Üretimde: executor belleği veriye göre boyutlandırılır, `persist(MEMORY_AND_DISK)` |
| Bellek baskısı (yazma) | `partitionBy(tarih)` ile Parquet yazarken her görev aynı anda 8–12 dosya açık tutuyor | `MemoryManager: Total allocation exceeds 95%… Scaling row group sizes to 63%` | Row group'lar küçülüyor (Parquet verimi düşer); A6'da bilinçli kabul. Üretimde daha çok bellek ya da yazmadan önce `repartition("tarih")` (her görev tek tarih yazar) |
| Kirli anahtar | `kaynak` alanı boş/eksik kayıt | Gruplamada `None` grubu (ekonomi'de 274 haber); Python tarafında sıralama çöktü | Kirli kayıtlar temizlenmeden toplulaştırılmamalı (A8) |
| Satır sonu (CRLF) | Windows'ta klonlanan `bin/spark-submit` CRLF'e dönerse | Bütün `spark-submit` çağrıları başarısız | `.gitattributes` ile LF zorunlu (kitte var) |
| Delta UPDATE ilk denemede çöktü | Yazma sırasında başka bir Spark sürücüsü de açıktı, takas alanı doluydu | `DeltaFileFormatWriter: Job … aborted` | Tablo sürüm 0'da kaldı; ikinci deneme geçti (`kanit/kirilma-a10-update-bellek.md`; bellek nedeni çıkarım). Kural: aynı anda tek `spark-submit` |
| Akış yığınları 1 s tetiğe yetişmedi | Checkpoint S3'te | `Current batch is falling behind`, p50 5,00 s | Yerel disk (§8.3) |

## 12. Yapay zekâ kullanım beyanı — Z12
| Araç | Nerede | Ne kadarı |
|---|---|---|
| Claude Code (Anthropic, VS Code) | Kit kurulumu ve Windows sorunlarının teşhisi; `is/`, `analiz/`, `araclar/a9_*`, `a12_*`, `akis_dogrula.py`, `patlama.py` betikleri; deneylerin çalıştırılması; rapor ve sunum metninin ilk hâli | Kodun ve ilk metnin büyük bölümü |
| Claude Code | Portal (`portal/`): sıfırdan yazıldı; önceki "AI-Destekli-Haber-Portali" kodu kullanılmadı | Tamamı |
| claude.ai sohbeti | Bitiriş planının çıkarılması (`docs/BITIRIS-PLANI.md`) | Planın tamamı |

Sayılar yapay zekâ çıktısı değil, bu makinede çalıştırılan komutların çıktısıdır (`kanit/`). Soruların seçimi, kodek ve dizin düzeni (gzip, `tarih=`) grupça
onaylandı; A8–A14 kararları (X = 2, N = 4, 30 dk watermark, yerel checkpoint, MongoDB modeli) ölçüme dayanarak önerildi ve **grup incelemesi bekliyor** *(teslimden önce üyeler onaylayıp bu cümleyi güncellesin)*.

## 13. Katkı beyanı
*(doldurulacak)*

---

## Ek A — Ortam kanıtı
`kanit/ortam.png`

## Ek B — Veri sözlüğü

Kaynak: Kafka `haberler` konusu, `uretici.py --grup G231210017 --sablon haber`. Boyutlar 1.502 mesajlık örnekten.

| Alan | Anlamı | Tip (ham → işlenmiş) | Örnek | Not |
|---|---|---|---|---|
| `olay_zamani` | Haberin yayımlandığı an (olay zamanı) | string ISO-8601, UTC, ms → timestamp | `2026-11-23T10:34:29.360Z` | Pencereler buna göre kurulur; %4,93'ü gönderimden dakikalarca önce |
| `haber_id` | Haberin kimliği | string, `H` + 8 hane | `H00000001` | Tekrar ayıklama anahtarı; nadiren boş geliyor |
| `kaynak` | Yayımlayan kuruluş | string, 6 değer | `ajans-kuzey` | Kafka mesaj anahtarı; `kaynaklar.csv` join anahtarı; çok çarpık |
| `kategori` | Haberin konusu | string, 8 değer | `ekonomi` | gündem, spor, ekonomi, teknoloji, eğitim, sağlık, dünya, kültür |
| `baslik` | Başlık | string, Türkçe | `Borsadaki gelişmeler sona erdi` | Akış 1'in kaynağı; Türkçe ekler ("Borsadaki") analizör gerektirir |
| `metin` | Haber metni | string, Türkçe, 3 cümle | `Borsadaki gelişmeler rekor kırdı. …` | Arama (ES) alanı; nadiren null |

Olay başına JSON boyutu: ortalama 327 bayt (en az 166, en çok 367).

**Boyut tablosu** `s3://ham/boyut/haber/kaynaklar.csv` (6 satır, join anahtarı `kaynak`): `tur`, `sehir`,
`kurulus_yili` — ajans: ajans-kuzey (İstanbul 1952), ajans-guney (Adana 1987) · gazete: gazete-merkez (Ankara 1964),
yerel-haber (Sakarya 1998), ekonomi-gunluk (İstanbul 1979) · portal: portal-hizli (İstanbul 2011).
