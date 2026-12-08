# Kırılma deneyi 3 — Kafka kesintisi, asıl akış işiyle (`is/akis_is.py --cikti s3`)

**Komut:** `bash is/kirilma_deneyi_3.sh` (7 Aralık 2026, 15:22–15:26 UTC). Deney 1'den farkı: test akışı yerine asıl
akış işi (geçerlilik süzgeci, 30 dk watermark, `dropDuplicates(olay_zamani, siparis_id)`, checkpoint'li Parquet çıktısı)
kullanıldı. Konu `z11-akis-is-kesinti-20261207-152236` (4 bölüm), çıktı `s3://islenmis/z11_akis_is_kesinti/20261207-152236/cikti`.

| Zaman (UTC) | Olay |
|---|---|
| 15:22:47 | akış işi hazır |
| 15:22:57 | üretici başladı (50 olay/s, 120 sn) |
| 15:23:37 | `docker compose stop kafka` |
| 15:23:56 | `docker compose start kafka` (18 sn kesinti) |
| 15:24:20 | Kafka sağlık durumu: healthy |
| 15:24:57 | üretici bitti: toplam 6.000 olay |

**S3'e yazım** (`kirilma-deneyi-3-s3-yazim.log`): son dosya kesintiden önce 15:23:22'de, ilk dosya kesintiden sonra
15:24:12'de yazıldı (50 sn boşluk). Kafka dönünce birikmiş olaylar tek yığında işlendi; bu yığın için Spark bir kez
"falling behind" uyarısı verdi (`The trigger interval is 20000 milliseconds, but spent 34250 milliseconds`,
`kirilma-deneyi-3-akis.log` 15:24:14). Sonraki yığınlar yine 20 sn aralıkla yazıldı. Akış işi kesinti boyunca
çökmedi, yeniden başlatma gerekmedi (günlükte exception/error yok).

**Mutabakat** (`kirilma-deneyi-3-mutabakat.log`, `olcumler.csv` Z11 `kesinti_akis_is_*`):

| | Sayı |
|---|---|
| Üreticinin bildirdiği gönderilen | 6.000 |
| Kafka'daki mesaj (tekrarlar dahil) | 6.011 |
| Geçerlilik süzgecinden geçen | 6.002 |
| Kafka'daki tekil geçerli sipariş | 5.991 |
| S3 akış çıktısı satır | 5.991 |
| Kayıp (Kafka'da var, S3'te yok) | 0 |
| Fazla (S3'te iki kez ya da Kafka'da olmayan) | 0 |

Üretici kesinti süresince mesajları kendi tamponunda tuttu ve Kafka dönünce gönderdi; gönderilen 6.000 olayın
tamamı Kafka'ya ulaştı (6.011 = 6.000 + üreticinin bilerek ürettiği tekrarlar; 9 geçersiz mesaj süzgeçte elendi).
