# -*- coding: utf-8 -*-
"""A8 · Z10 — iki toplu soruyu cevaplayan grafikler (rapor için PNG).

  python analiz/grafikler.py          # girdi: analiz/cikti/*.csv (is/toplu_is.py yazar) · çıktı: analiz/grafikler/

Renk kuralları (dataviz rehberi): kategorik renk kimlik için, sabit sırada (ilk 3 yuva — her ikili çiftte
renk körlüğü denetiminden geçti, validate_palette.js); büyüklük tek tonlu mavi rampayla; metin renkleri seriden
bağımsız. Yeşilin zemine kontrastı 3:1'in altında → çubuklara doğrudan sayı etiketi (yalnız renge yaslanmaz).
"""
from pathlib import Path
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.colors import LinearSegmentedColormap
import pandas as pd

KOK = Path(__file__).resolve().parent
GIRDI, CIKTI = KOK / "cikti", KOK / "grafikler"
CIKTI.mkdir(exist_ok=True)

ZEMIN, METIN1, METIN2, IZGARA = "#fcfcfb", "#0b0b0b", "#52514e", "#e4e3df"
TUR_RENK = {"ajans": "#2a78d6", "gazete": "#eb6834", "portal": "#1baf7a"}          # kategorik yuva 1–3
MAVI = LinearSegmentedColormap.from_list("mavi", ["#cde2fb", "#86b6ef", "#3987e5", "#1c5cab", "#0d366b"])

plt.rcParams.update({"font.size": 11, "axes.edgecolor": IZGARA, "axes.labelcolor": METIN2,
                     "xtick.color": METIN2, "ytick.color": METIN2, "text.color": METIN1,
                     "figure.facecolor": ZEMIN, "axes.facecolor": ZEMIN, "savefig.facecolor": ZEMIN})


def sade(ax):
    for k in ("top", "right"):
        ax.spines[k].set_visible(False)


t1 = pd.read_csv(GIRDI / "toplu1_kaynak_kategori.csv")

# ── Grafik 1 — Toplu 1: kaynak başına haber hacmi, renk = kaynak türü ──────
hacim = (t1.groupby(["kaynak", "tur"], as_index=False)["count"].sum().sort_values("count"))
toplam = hacim["count"].sum()
fig, ax = plt.subplots(figsize=(8, 4))
ax.barh(hacim["kaynak"], hacim["count"], color=[TUR_RENK[t] for t in hacim["tur"]], height=0.6)
for y, (n, tur) in enumerate(zip(hacim["count"], hacim["tur"])):
    ax.text(n + toplam * 0.005, y, f"{n:,}".replace(",", ".") + f"  (%{100*n/toplam:.1f})",
            va="center", fontsize=10, color=METIN2)
ax.set_xlabel("haber sayısı (30 gün, tekrarlar ve kaynağı/kategorisi boş kayıtlar hariç)")
ax.set_xlim(0, hacim["count"].max() * 1.32)
ax.xaxis.grid(True, color=IZGARA, linewidth=0.8)
ax.set_axisbelow(True)
ax.tick_params(axis="x", labelsize=9)
ax.xaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f"{v/1e6:.1f} M" if v else "0"))
sade(ax)
for tur, renk in TUR_RENK.items():
    ax.bar(0, 0, color=renk, label=tur)
ax.legend(title="kaynak türü", frameon=False, loc="lower right")
ax.set_title("Şekil 10.1 — Kaynak başına haber hacmi", loc="left", fontsize=12, color=METIN1)
fig.tight_layout()
fig.savefig(CIKTI / "grafik1_kaynak_hacim.png", dpi=200)

# ── Grafik 2 — Toplu 1: kaynak × kategori payı (satır içinde %) ───────────
pay = t1.pivot_table(index="kaynak", columns="kategori", values="count", aggfunc="sum").fillna(0)
pay = pay.div(pay.sum(axis=1), axis=0) * 100
pay = pay.loc[hacim["kaynak"][::-1]]                                   # grafik 1 ile aynı sıra (büyükten küçüğe)
fig, ax = plt.subplots(figsize=(9, 4.2))
im = ax.imshow(pay.values, cmap=MAVI, aspect="auto", vmin=0, vmax=pay.values.max())
ax.set_xticks(range(pay.shape[1]), pay.columns, rotation=30, ha="right")
ax.set_yticks(range(pay.shape[0]), pay.index)
for i in range(pay.shape[0]):
    for j in range(pay.shape[1]):
        v = pay.values[i, j]
        ax.text(j, i, f"{v:.0f}", ha="center", va="center", fontsize=9,
                color="#ffffff" if v > pay.values.max() * 0.55 else METIN1)
cb = fig.colorbar(im, ax=ax, fraction=0.03, pad=0.02)
cb.set_label("kaynağın haberleri içinde pay (%)")
cb.outline.set_visible(False)
for k in ax.spines.values():
    k.set_visible(False)
ax.set_title("Şekil 10.2 — Kaynakların kategori dağılımı (her satır %100)", loc="left", fontsize=12)
fig.tight_layout()
fig.savefig(CIKTI / "grafik2_kaynak_kategori.png", dpi=200)

# ── Grafik 3 — Toplu 2: konuların saat saat seyri (o saatteki haberler içinde pay) ──
t2 = pd.read_csv(GIRDI / "toplu2_konu_tarih_saat.csv")
t2["zaman"] = pd.to_datetime(t2["tarih"]) + pd.to_timedelta(t2["saat_tr"], unit="h")
seyir = t2.pivot_table(index="konu", columns="zaman", values="count", aggfunc="sum").fillna(0)
seyir = seyir.div(seyir.sum(axis=0), axis=1) * 100
seyir = seyir.loc[seyir.mean(axis=1).sort_values(ascending=False).index]
fig, ax = plt.subplots(figsize=(12, 5.2))
im = ax.imshow(seyir.values, cmap=MAVI, aspect="auto", interpolation="nearest", vmin=0)
gunler = [i for i, z in enumerate(seyir.columns) if z.hour == 0]
etiket = gunler[::max(1, len(gunler) // 15)]                                 # en çok ~15 etiket: üst üste binmesin
ax.set_xticks(etiket, [seyir.columns[i].strftime("%d.%m") for i in etiket], fontsize=9)
ax.set_yticks(range(seyir.shape[0]), seyir.index, fontsize=10)
for g in gunler[1:]:
    ax.axvline(g - 0.5, color=ZEMIN, linewidth=1.2)                     # gün ayracı: zemin renginde ince boşluk
ax.set_xlabel("gün (Türkiye saati; her sütun bir saat)")
cb = fig.colorbar(im, ax=ax, fraction=0.025, pad=0.01)
cb.set_label("o saatteki haberler içinde pay (%)")
cb.outline.set_visible(False)
for k in ax.spines.values():
    k.set_visible(False)
ax.set_title("Şekil 10.3 — Gündem konularının saat saat seyri (30 gün)", loc="left", fontsize=12)
fig.tight_layout()
fig.savefig(CIKTI / "grafik3_konu_seyri.png", dpi=200)

# Bulgu cümleleri için sayılar (rapora elle değil, buradan yazılır)
print("Grafik 1 · kaynak payları:", {k: f"%{100*n/toplam:.1f}" for k, n in zip(hacim["kaynak"], hacim["count"])})
print("Grafik 1 · tür payları:", (hacim.groupby("tur")["count"].sum() / toplam * 100).round(1).to_dict())
print("Grafik 2 · her kaynağın en büyük kategorisi:",
      {k: f"{pay.loc[k].idxmax()} %{pay.loc[k].max():.1f}" for k in pay.index})
lider = seyir.idxmax(axis=0)
bloklar = (lider != lider.shift()).cumsum()
uzunluk = lider.groupby(bloklar).agg(["first", "size"])
print("Grafik 3 · saatlik lider konu değişimi:", len(uzunluk), "blok · blok uzunluğu (saat) dağılımı:",
      uzunluk["size"].value_counts().sort_index().to_dict())
print("Grafik 3 · lider konunun o saatteki payı: ort %{:.1f}, en az %{:.1f}".format(seyir.max(axis=0).mean(),
                                                                                  seyir.max(axis=0).min()))
print("Grafik 3 · liderlik süresi (saat) konu başına:", lider.value_counts().to_dict())
print("→", sorted(p.name for p in CIKTI.glob("*.png")))
