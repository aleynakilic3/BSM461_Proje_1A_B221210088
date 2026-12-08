# -*- coding: utf-8 -*-
"""Z0 — Doldurulmuş omurga şeması (kanit/mimari.png).

Çalıştırma: docker compose exec -w /kit araclar python analiz/mimari_sema.py
"""
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch

plt.rcParams["font.sans-serif"] = "DejaVu Sans"
fig, ax = plt.subplots(figsize=(15, 6.6), dpi=170)
ax.set_xlim(0, 150)
ax.set_ylim(0, 66)
ax.axis("off")

W, H = 21, 15
kutular = {
    "kaynak": (2, 44, "Olay kaynağı", "araclar/uretici.py\nPython 3.12\n--grup B221210088\n--sablon satis", "#eceff1"),
    "toplama": (27, 44, "Toplama", "confluent-kafka 2.6.1\nüretici · acks=all\nidempotent\nanahtar = urun_id", "#e3f2fd"),
    "kuyruk": (52, 44, "Günlük / Kuyruk", "Apache Kafka 4.0.0\n(KRaft, 1 düğüm)\nkonu satislar\n4 bölüm · RF = 1", "#e3f2fd"),
    "akis": (77, 44, "Akış işleme", "Spark 3.5.3 Structured\nStreaming · akis_is.py\n10 dk pencere · 30 dk\nwatermark · dropDuplicates", "#e8f5e9"),
    "servis": (102, 44, "Servis deposu", "MongoDB 7.0\nurun_ozet (500)\nmagaza_ozet (20)\nunique indeks", "#fff3e0"),
    "sunum": (127, 44, "Sunum", "pano: analiz/pano.py\n(kendini 60 sn’de yenileyen\nHTML; S3 + MongoDB)\nDuckDB 1.1.3 + matplotlib\nakış uyarıları: konsol", "#f3e5f5"),
    "ham": (27, 6, "Ham depolama (nesne deposu)", "SeaweedFS 4.48 (S3 API)\ns3://ham/satis/tarih=…/ JSONL\ns3://islenmis · s3://tablolar", "#eceff1"),
    "toplu": (77, 6, "Toplu işleme", "Spark 3.5.3 + Delta Lake 3.2.1\ntoplu_is.py: temizle → Parquet\n→ Delta (2 sürüm) → join + topla", "#e8f5e9"),
}
genis = {"ham": 30, "toplu": 30}
merkez = {}
for k, (x, y, baslik, govde, renk) in kutular.items():
    w = genis.get(k, W)
    ax.add_patch(FancyBboxPatch((x, y), w, H, boxstyle="round,pad=0.4,rounding_size=1.5",
                                fc=renk, ec="#37474f", lw=1.3))
    ax.text(x + w / 2, y + H - 2.2, baslik, ha="center", va="center", fontsize=9.5, fontweight="bold")
    ax.text(x + w / 2, y + (H - 4) / 2, govde, ha="center", va="center", fontsize=7.4, linespacing=1.25)
    merkez[k] = (x, y, w)


def ok(x1, y1, x2, y2, no, etiket="", dx=0, dy=1.6, stil="-|>", renk="#263238", ls="-"):
    ax.annotate("", xy=(x2, y2), xytext=(x1, y1),
                arrowprops=dict(arrowstyle=stil, lw=1.5, color=renk, ls=ls, shrinkA=0, shrinkB=0))
    mx, my = (x1 + x2) / 2 + dx, (y1 + y2) / 2 + dy
    ax.text(mx, my, f"{no}", ha="center", va="center", fontsize=8.5, fontweight="bold", color="white",
            bbox=dict(boxstyle="circle,pad=0.25", fc="#c62828", ec="none"))
    if etiket:
        ax.text(mx, my - 3.0, etiket, ha="center", va="top", fontsize=6.6, color="#37474f")


ym = 44 + H / 2
ok(23.4, ym, 26.6, ym, "1")
ok(48.4, ym, 51.6, ym, "2")
ok(73.4, ym, 76.6, ym, "3")
ok(98.4, ym, 101.6, ym, "4", "", renk="#90a4ae", ls="--")
ax.text(100, 41.2, "uygulanmadı:\nanlık stok →\nMongoDB", ha="center", va="top", fontsize=6.4, color="#78909c")
ok(123.4, ym, 126.6, ym, "5")
ax.text(125, 41.2, "find_one\n(servis\nsorgusu)", ha="center", va="top", fontsize=6.4, color="#37474f")
# toplu üretim: kaynak → ham depolama
ok(12.5, 43.6, 33, 21.6, "6", "uretici --toplu\n(üretimde: Kafka → S3\narşivleme)", dx=-7, dy=2)
# ham → toplu
ok(57.4, 13.5, 76.6, 13.5, "7", "s3a:// okuma")
# toplu → nesne deposu (Parquet / Delta) geri yazma
ok(76.6, 9.5, 57.4, 9.5, "8", "Parquet / Delta yazma", dy=-1.6)
# toplu sonuç → servis deposu
ok(103, 21.6, 110, 43.6, "9", "servis_yukle_ve_olc.py\n(DuckDB → MongoDB)", dx=-10, dy=-1)
# akış → nesne deposu
ok(85, 43.6, 55, 21.6, "10", "--cikti s3: Parquet\n+ checkpoint", dx=-6, dy=3)
# toplu sonuç tabloları → sunum (grafikler)
ok(107, 21.6, 137, 43.6, "11", "sonuç tabloları (S3 Parquet)\n→ DuckDB grafikleri", dx=8, dy=-2)
ax.text(75, 64, "BSM 461 · Grup B221210088 · Şablon 2 (satış ve stok) — doldurulmuş omurga şeması",
        ha="center", fontsize=11, fontweight="bold")
ax.text(75, 1.0, "Kırmızı numaralar Tablo 'Garanti tablosu' satırlarıdır. Kit sadeleştirmeleri: tek Kafka düğümü, RF = 1, "
        "tek S3 sunucusu, Spark local[*], MongoDB replica set yok, güvenlik (TLS/şifre) kapalı.",
        ha="center", fontsize=7.5, style="italic", color="#455a64")
plt.savefig("kanit/mimari.png", bbox_inches="tight")
print("kanit/mimari.png yazıldı")
