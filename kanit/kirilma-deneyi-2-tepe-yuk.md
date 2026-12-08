# Kırılma deneyi 2 — tepe yük

**Soru:** Senaryo kartındaki tepe yükte (ortalama 40 olay/s'nin 2 katı = 80 olay/s) ve onun %30 üstünde (104 olay/s) akış işi geride kalıyor mu, uyarı 600 sn sınırını aşıyor mu?

**Düzen:** `HIZLAR="40 80 104" TEKRAR=3 SURE=150 bash is/gecikme_deneyi.sh` (7 Aralık 2026, 14:46–15:21 UTC). Her çalıştırma kendi Kafka konusunu (4 bölüm) kullanır; `is/akis_is.py --cikti console --gecikme-olc` her yığının ilerleme kaydını (StreamingQueryListener) yazar; `is/uyari_gecikmesi.py` her Kafka mesajını offset'ine göre işlendiği yığına eşler ve gecikmeyi *mesajın Kafka zaman damgası → o yığının bitişi* olarak hesaplar. 40 olay/s'de 1 ısınma çalıştırması yapılıp atılmıştır; her hızda 3 ölçüm tekrarı vardır. Tetik aralığı 15 sn.

**Ölçüm satırları:** `kanit/olcumler.csv`, Z8 bileşeni, `uyari_gecikmesi_p50/p95/maks`, `yigin_suresi_ort/maks`, `tuketici_gecikmesi_maks` (veri sütununda hız ve sorgu yazılı).

## Tekrar bazında sonuçlar (`kanit/gecikme/ozet.jsonl`)

| Hız (olay/s) | Tekrar | Kafka mesajı | Sorgu | Uyarı gecikmesi p50 / p95 / maks (sn) | Yığın süresi ort / maks (ms) | 15 sn'yi aşan yığın | Yığın sonunda bekleyen maks (mesaj) | Spark maxOffsetsBehindLatest |
|---|---|---|---|---|---|---|---|---|
| 40 | 1 | 6011 | magaza_ciro | 9.1 / 15.39 / 17.18 | 1232 / 2283 | 0 | 120 | 0 |
| 40 | 1 | 6011 | kritik_stok | 9.29 / 15.63 / 17.38 | 1471 / 2484 | 0 | 120 | 0 |
| 40 | 2 | 6011 | magaza_ciro | 8.36 / 15.22 / 15.52 | 968 / 1733 | 0 | 80 | 0 |
| 40 | 2 | 6011 | kritik_stok | 8.46 / 15.32 / 15.64 | 1054 / 1808 | 0 | 80 | 0 |
| 40 | 3 | 6011 | magaza_ciro | 8.37 / 15.08 / 15.84 | 919 / 1709 | 0 | 80 | 0 |
| 40 | 3 | 6011 | kritik_stok | 8.43 / 15.19 / 15.99 | 1055 / 1782 | 0 | 80 | 0 |
| 80 | 1 | 12021 | magaza_ciro | 8.27 / 15.17 / 15.84 | 891 / 1591 | 0 | 160 | 0 |
| 80 | 1 | 12021 | kritik_stok | 8.4 / 15.3 / 16.03 | 1038 / 1683 | 0 | 160 | 0 |
| 80 | 2 | 12021 | magaza_ciro | 8.35 / 15.09 / 15.83 | 938 / 1769 | 0 | 160 | 0 |
| 80 | 2 | 12021 | kritik_stok | 8.44 / 15.2 / 15.91 | 1041 / 1872 | 0 | 160 | 0 |
| 80 | 3 | 12021 | magaza_ciro | 8.3 / 15.15 / 15.51 | 875 / 1528 | 0 | 161 | 0 |
| 80 | 3 | 12021 | kritik_stok | 8.35 / 15.24 / 15.61 | 960 / 1593 | 0 | 161 | 0 |
| 104 | 1 | 15629 | magaza_ciro | 8.31 / 15.32 / 16.14 | 969 / 1791 | 0 | 208 | 0 |
| 104 | 1 | 15629 | kritik_stok | 8.4 / 15.38 / 16.29 | 1065 / 1874 | 0 | 210 | 0 |
| 104 | 2 | 15629 | magaza_ciro | 8.26 / 15.06 / 15.82 | 914 / 1568 | 0 | 208 | 0 |
| 104 | 2 | 15629 | kritik_stok | 8.33 / 15.15 / 15.91 | 993 / 1625 | 0 | 208 | 0 |
| 104 | 3 | 15629 | magaza_ciro | 8.3 / 15.27 / 15.92 | 845 / 1483 | 0 | 105 | 0 |
| 104 | 3 | 15629 | kritik_stok | 8.37 / 15.33 / 16.01 | 967 / 1560 | 0 | 208 | 0 |

## Okuma

- 80 ve 104 olay/s'de 6 çalıştırmanın hiçbirinde Spark "falling behind" uyarısı yok (her çalıştırmanın akış günlüğü `kanit/gecikme/*-akis.log`, sayım `kanit/kirilma-deneyi-2-tepe-yuk.log`).
- Hiçbir yığın 15 sn tetik aralığını aşmadı; en uzun yığın 104 olay/s'de bile 2 sn'nin altında.
- Spark'ın kendi `maxOffsetsBehindLatest` metriği her yığında 0: yığın başladığında Kafka'daki son offset'e kadar her şey alınmış.
- "Yığın sonunda bekleyen" mesaj sayısı, yığın çalışırken üreticinin gönderdiği mesajlardır (hız × yığın süresi mertebesinde); bir sonraki yığında işlenir, birikmez.
- Uyarı gecikmesi hızdan neredeyse bağımsız: p50 ≈ tetik aralığının yarısı (~8 sn), p95/maks ≈ tetik aralığı + yığın süresi (~15–17 sn). Gecikmeyi işleme gücü değil tetik aralığı belirliyor. 600 sn sınırının %3'ünün altında.
- **Kırılma noktası bu makinede 104 olay/s'ye kadar görülmedi.** Daha yüksek hız denenmedi (ölçülmedi).
