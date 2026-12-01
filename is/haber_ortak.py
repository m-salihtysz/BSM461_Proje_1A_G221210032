# -*- coding: utf-8 -*-
"""Toplu ve akış işlerinin ORTAK tanımları: şema, konu çıkarma, ölçüm kaydı.

Neden böyle: konu çıkarma kuralı tek yerde durur. Toplu 2 ile Akış 1 aynı "konu"yu saymazsa sonuçları
karşılaştırılamaz (H1 §12: aynı kaynaktan iki yol, aynı tanım).
"""
import csv, datetime
from pyspark.sql import functions as F, types as T

ALANLAR = ["olay_zamani", "haber_id", "kaynak", "kategori", "baslik", "metin"]
SEMA = T.StructType([T.StructField(c, T.StringType()) for c in ALANLAR])
HAM = "s3a://ham/haber/"
BOYUT = "s3a://ham/boyut/haber/kaynaklar.csv"
TABLO = "s3a://tablolar/haber"
KARANTINA = "s3a://tablolar/haber_karantina"
OLCUM = "/kit/kanit/olcumler.csv"

# Konu başlıktan; başlık yoksa metnin ilk cümlesinden (hep "<Konu>daki gelişmeler <fiil>").
FIIL = "başladı|rekor kırdı|sona erdi|artıyor|ertelendi|açıklandı|düştü|tartışılıyor"   # verideki 8 fiil (A3)
KONU_RE = rf"^(.+?)(?:[dt][ae]ki gelişmeler)? (?:{FIIL})\.?$"


def tr_kucuk(c):
    """Spark lower() "İ"yi "i̇" (i + birleşik nokta) yapar → önce İ→i, I→ı çevrilir."""
    return F.lower(F.translate(c, "İI", "iı"))


def konu_baslik():
    return F.regexp_extract("baslik", KONU_RE, 1)


def konu_metin():
    return F.regexp_extract(F.split("metin", r"\. ").getItem(0), KONU_RE, 1)


def konu():
    return tr_kucuk(F.when(konu_baslik() != "", konu_baslik()).when(konu_metin() != "", konu_metin()))


def olcum_satiri(adim, ne, sonuc, birim, nasil, kac, veri):
    print(f"  {ne:60s} {sonuc} {birim}")
    return [datetime.date.today().isoformat(), adim, ne, kac, sonuc, birim, veri, nasil]


def olcum_ekle(satirlar):
    with open(OLCUM, "a", newline="", encoding="utf-8") as f:
        csv.writer(f, lineterminator="\n").writerows(satirlar)
    print(f"{len(satirlar)} satır → kanit/olcumler.csv")
