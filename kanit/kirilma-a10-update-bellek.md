# Plansız kırılma — A10 ilk UPDATE denemesi (2026-12-01)
İlk `is/a10_delta.py --adim duzelt` yazma sırasında "DeltaFileFormatWriter: Job … aborted" ile çöktü
(yığın izi: UnsafeExternalRowSorter → DeltaFileFormatWriter.executeTask). O sırada başka bir Spark sürücüsü de
(Spark UI için bekleyen toplu iş, ~989 MB) açıktı ve makinenin takas alanı doluydu (2.026 / 2.048 MB).
Çıktı yalnızca son 20 satırıyla alındığı için hatanın kök iletisi kayda geçmedi; bellek baskısı gerekçesi ÇIKARIMDIR.
Tablo: hemen ardından `s3://tablolar/haber/_delta_log/` altında yalnızca 00000000000000000000.json vardı → sürüm 0,
yarım yazma görünmedi. Aynı komut ikinci kez başarıyla bitti (34,3 s, sürüm 1).
