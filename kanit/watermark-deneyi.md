# Watermark ve geç veri deneyi (Z8, Bölüm 8.3)

**Komut:** `bash is/watermark_deneyi.sh` (7 Aralık 2026, 15:32–15:47 UTC). İki üretici **aynı anda**, **aynı hız
(50 olay/s) ve aynı süre (300 sn)** ile iki ayrı konuya yazdı; tek fark geç veri oranı:

- `wm-senaryo-20261207-153237`: senaryo kartındaki oran, `--gec-orani 0.01`
- `wm-gec30-20261207-153237`: `--gec-orani 0.3`

Üretici geç olayın `olay_zamani`'nı gönderim anından 30 sn – 30 dk (düzgün dağılım) geriye çeker. Her konu
`is/watermark_deneyi.py` ile 2, 10 ve 30 dk watermark'la ayrı ayrı yeniden oynatıldı: asıl akış işiyle aynı
geçerlilik süzgeci, `withWatermark` + `dropDuplicates(olay_zamani, siparis_id)`, yığın başına 750 mesaj
(= 50 olay/s × 15 sn tetik, canlı akıştaki yığın büyüklüğü).

## Gönderilen → Kafka → çıktı

| | Senaryo (%1 geç) | %30 geç |
|---|---|---|
| Üreticinin bildirdiği gönderilen | 15.000 | 15.000 |
| Kafka'daki mesaj | 15.028 | 15.032 |
| &nbsp;&nbsp;fark: üreticinin bilerek ürettiği tekrar | +28 | +32 |
| Geçerlilik süzgecinde elenen (eksik/bozuk alan) | 26 | 27 |
| Geçerli tekil sipariş (watermark'tan önce) | 14.974 | 14.973 |
| Çıktı, watermark 2 dk | 14.847 | 11.107 |
| Çıktı, watermark 10 dk | 14.886 | 12.286 |
| Çıktı, watermark 30 dk | 14.974 | 14.973 |

## Watermark'ın kaçırdığı (geçerli tekil siparişe göre)

| Watermark | Senaryo (%1 geç) | %30 geç |
|---|---|---|
| 2 dk | 127 (%0,8481) | 3.866 (%25,8198) |
| 10 dk | 88 (%0,5877) | 2.687 (%17,9456) |
| 30 dk | 0 (%0) | 0 (%0) |

## Farkların açıklaması

- **Gönderilen ≠ Kafka:** üretici "toplam N olay" derken bilerek gönderdiği tekrarları saymaz; Kafka'daki fazla
  28/32 mesaj bunlardır ve `dropDuplicates` ile çıktıya ikinci kez girmez.
- **Kafka ≠ geçerli tekil:** 26/27 mesajda üretici bir alanı (sipariş no, mağaza, tutar…) bilerek bozmuştur;
  geçerlilik süzgeci bunları eler. Geçerli tekil = gönderilen − elenen (15.000 − 26 = 14.974; 15.000 − 27 = 14.973).
- **Geçerli tekil ≠ çıktı:** yalnızca watermark'tan. Geç olayın gecikmesi 30 sn – 30 dk arasında düzgün dağıldığı
  için watermark'ı aşanların payı yaklaşık geç oranı × (30 − W) / 29,5'tir: %1 için 2 dk'da ~%0,95, 10 dk'da ~%0,68;
  %30 için ~%28,5 ve ~%20,3. Ölçülen değerler bunların biraz altında, çünkü watermark yığın sonunda ilerler
  (en büyük olay zamanı − W): bir yığın içinde gelen geç olay o yığının başındaki watermark'la karşılaştırılır.
- **30 dk watermark** üreticinin en büyük gecikmesine (30 dk) eşit olduğu için iki oranda da hiçbir olay kaçmadı;
  senaryo kartındaki "kayıp ≤ %0,1" sınırını yalnızca 30 dk sağlıyor (2 dk %0,85, 10 dk %0,59 ile sınırı aşıyor).

Ölçüm satırları: `kanit/olcumler.csv`, Z8, `watermark_deneyi_*` ve `watermark_{2,10,30}dk_*` (veri sütununda
"geç oranı senaryo %1" / "geç oranı %30"). Günlük: `kanit/watermark-deneyi.log`, üretici günlükleri
`kanit/watermark-deneyi-*-uretici.log`.
