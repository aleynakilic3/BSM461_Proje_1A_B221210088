# Yeniden başlatma deneyi (Z8, Bölüm 8.4)

**Komut:** `bash is/yeniden_baslatma_deneyi.sh` (7 Aralık 2026, 15:27–15:31 UTC). Konu
`z8-yeniden-baslatma-20261207-152720` (4 bölüm), çıktı `s3://islenmis/z8_yeniden_baslatma/20261207-152720/`.
Üretici 50 olay/s, 180 sn, `--tekrar-orani 0.05` (bilerek tekrar mesaj gönderir). Akış işi `is/akis_is.py --cikti s3`.

| Zaman (UTC) | Olay |
|---|---|
| 15:27:31 | akış işi hazır, üretici başladı |
| 15:28:41 | akış işine SIGINT (Ctrl+C ile aynı sinyal); iş çıkış kodu 130 ile durdu |
| 15:28:42 | checkpoint okundu (aşağıda); Kafka'daki son ofset toplamı 3.721 |
| 15:29:12 | aynı komut, aynı checkpoint ile 2. çalıştırma (üretici bu arada yazmaya devam etti) |
| 15:30:31 | üretici bitti: toplam 9.000 olay |
| 15:31:55 | 2. çalıştırma bitti; checkpoint'te yarım yığın yok, bitiş ofsetleri = Kafka'daki son ofsetler (9.432) |

**Durdurma anındaki checkpoint** (`kanit/yeniden-baslatma-ofset.txt`):

- `commits/` son yığın **3**, bitiş ofsetleri {0: 434, 1: 615, 2: 389, 3: 1137} (toplam 2.575) — bu ofsete kadar olan
  her şey S3'e yazılmış ve commit edilmiş.
- `offsets/4` yazılmış ama `commits/4` yok (bitiş {0: 619, 1: 861, 2: 532, 3: 1606}): SIGINT geldiğinde 4. yığın
  çalışıyordu, işi iptal edildi (`kanit/yeniden-baslatma-akis-1.log`: "Job 6 cancelled because SparkContext was shut down").
  Yeniden başlatmada Spark 4. yığını aynı ofset aralığıyla baştan işledi.

**Mutabakat** (`kanit/restart-mutabakat.txt`, `olcumler.csv` Z8 `yeniden_baslatma_*`):

| | Sayı |
|---|---|
| Üreticinin bildirdiği gönderilen (tekrarlar hariç) | 9.000 |
| Kafka'daki mesaj | 9.432 |
| Geçerlilik süzgecinden geçen | 9.419 |
| Kafka'daki tekrar (geçerli, aynı sipariş) | 432 |
| Kafka tekil geçerli sipariş | 8.987 |
| S3 çıktısı satır | 8.987 |
| Kayıp | 0 |
| İki kez sayılan | 0 |

432 üretici tekrarının hiçbiri çıktıya ikinci kez girmedi (`dropDuplicates`), yarıda kesilen 4. yığın da iki kez
yazılmadı (Parquet dosya sink'i yalnızca `_spark_metadata`'ya commit edilen dosyaları sayar).
