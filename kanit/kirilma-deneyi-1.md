# Z11 Deney 1 — Kafka kesintisi: süreç çıktılarıyla yeniden çalıştırma

**Ne zaman:** 2026-12-05, 12:46:48–12:51:14 UTC. Bu, 2026-12-04 tarihli Deney 1'in (kirilma_sonuclari.csv: 7.546 = 7.546, fark 0)
aynı düzenekle **tekrarıdır**. O çalıştırmada üreticinin ve akış işinin ekran çıktısı kaydedilmemişti; aşağıdaki günlükler yeni
çalıştırmaya aittir.

**Nasıl:** `bash is/kirilma_deneyi_1_kayitli.sh` (kit klasöründe)

| Ayar | Değer |
|---|---|
| Konu | `z11-satis-kesinti-tekrar-20261205-124648`, 4 bölüm, RF = 1 |
| Üretici | `uretici.py --grup B221210088 --sablon satis --hiz 30 --sure 90` (acks=all, idempotent) |
| Akış işi | `is/h11_hat_kirilma_akis.py`: Kafka → Structured Streaming → S3 Parquet, 5 sn tetik, checkpoint S3'te |
| Kesinti | Üretici başladıktan 30 sn sonra `docker compose stop kafka`, 12 sn bekleme, `docker compose start kafka` |
| Günlük ayarı | Akış işinde Kafka istemcisinin uyarıları açık (`is/log4j2-kafka-warn.properties`). Kitin `log4j2.properties` dosyası `org.apache.kafka` günlüklerini ERROR seviyesinde kestiği için varsayılan ayarla bağlantı denemeleri görünmez. |

## Dosyalar

| Dosya | İçerik |
|---|---|
| `kirilma-deneyi-1-zaman-cizelgesi.log` | Deneyin adımları ve docker komutlarının çıktısı |
| `kirilma-deneyi-1-uretici.log` | Üreticinin bütün çıktısı (librdkafka iletileri dahil) |
| `kirilma-deneyi-1-akis.log` | Akış işinin bütün çıktısı (Spark ve Kafka istemcisi uyarıları) |
| `kirilma-deneyi-1-s3-yazim.log` | S3'e yazılan Parquet dosyalarının yazılma zamanları ve tekrar denetimi |
| `kirilma-deneyi-1-mutabakat.log` | Kafka ofsetleri, S3 satırları ve üreticinin sayısının karşılaştırması |

## Zaman çizelgesi (UTC)

| Zaman | Olay | Kaynak |
|---|---|---|
| 12:47:22 | Üretici başladı | zaman-cizelgesi |
| 12:47:52 | `docker compose stop kafka`. 12:47:55'te kapsayıcı durdu. | zaman-cizelgesi |
| 12:47:53 | **Üretici:** 4 bölüm için `new leader-1 not found in cache`, ardından `Disconnected (after 30133ms in state UP)` ve `Connect to ipv4#172.18.0.2:29092 failed: Connection refused` | uretici.log |
| 12:47:53 | **Akış işi:** `NetworkClient: ... Connection to node 1 (kafka/172.18.0.2:29092) could not be established. Broker may not be available.` | akis.log |
| 12:48:02 | **Üretici:** `Failed to resolve 'kafka:29092': Name or service not known`. Kapsayıcı durunca ad çözümü de kayboldu. | uretici.log |
| 12:48:03–12:48:23 | Üretici "1.200 … 1.800 olay gönderildi" yazmaya devam ediyor. Olaylar Kafka'ya gitmiyor, istemcinin tamponunda bekliyor. | uretici.log |
| 12:48:07 | `docker compose start kafka`. 12:48:08'de kapsayıcı "Started". | zaman-cizelgesi |
| 12:48:08–12:48:25 | Kapsayıcı başladığı hâlde iki taraf da bağlanamıyor (üreticide `25 identical error(s) suppressed`, akışta 12 uyarı daha). Broker dinleyicisi henüz açılmamış. | uretici.log, akis.log |
| 12:48:27 | Yazım yeniden başladı: kesinti öncesinin son 90 olayı S3'e yazıldı | s3-yazim.log |
| 12:48:29 | **Akış işi:** `Current batch is falling behind. The trigger interval is 5000 milliseconds, but spent 34820 milliseconds` | akis.log |
| 12:48:30 | Telafi yığını: tek seferde 1.113 satır (olaylar 12:47:53–12:48:29 arasında oluşturulmuş) | s3-yazim.log |
| 12:48:35 | Kafka sağlık denetimi "healthy" | zaman-cizelgesi |
| 12:48:35 sonrası | Normal akış: 5 sn'de 150 satır (30 olay/s) | s3-yazim.log |

## Sonuç

* **S3'e yazım 37 sn durdu.** 12:47:50 ile 12:48:27 arasında hiç dosya yazılmadı. Kesintinin kendisi 12 sn sürdü, ancak broker'ın
  yeniden kabul etmeye başlaması (yaklaşık 12:48:25) ve bekleyen yığın bu süreyi uzattı.
* **Kayıp yok, fazladan yazım yok:**

  | Sayı | Değer |
  |---|---|
  | Üreticinin gönderdiğini bildirdiği olay | 2.700 |
  | Kafka'daki mesaj (bölüm ofsetlerinin toplamı) | 2.704 |
  | S3'teki satır | 2.704 |
  | Kafka − S3 farkı | 0 |
  | Aynı (bölüm, ofset) çiftinin S3'te ikinci kez yazılması | 0 |

* **Fazla görünen 4 mesajın kaynağı üreticinin bilerek eklediği tekrarlardır.** S3'te 2.700 farklı mesaj içeriği var; bu, üreticinin
  sayısına birebir eşit. 4 içerik ikişer kez geliyor (S000001237, S000001558, S000001781, S000002099). Aynı dört sipariş, 12:40'taki
  ilk yeniden çalıştırmada da ikişer kez gelmişti. Üretici grup koduyla tohumlandığı için bu tekrarlar ağ yeniden denemesinden değil,
  tohumlu %0,2'lik tekrar kusurundan gelir. Idempotent üretici, kesinti sırasında yeniden denemeden kaynaklanan bir kopya üretmedi.
* **Görünmeyen risk:** Üreticinin "olay gönderildi" sayacı kesinti boyunca da artıyor. Üretici teslim geri çağrısı (delivery callback)
  kullanmadığı için Kafka'nın gerçekten onaylayıp onaylamadığını göremiyor. Bu deneyde tampon (35 sn × 30 olay/s) taşmadı ve
  `flush` her şeyi teslim etti. Daha uzun bir kesintide, ya da süreç bu arada ölürse, tampondaki olaylar sessizce kaybolur.
  "Gönderildi" yazısı kanıt değildir; mutabakat Kafka ofsetleriyle yapılmalıdır.

## Gerçek bir sistemde ne yapardık

* Kafka'yı 3 düğüme çıkarmak: RF = 3, `min.insync.replicas = 2`. Bir düğümün ölmesi böylece kesinti olmaktan çıkar.
* Üreticiye teslim geri çağrısı eklemek, başarısız teslimleri saymak ve `delivery.timeout.ms` süresini kayıp sınırına göre ayarlamak.
* Tüketici gecikmesini (consumer lag) ve "batch is falling behind" süresini izleyip uyarı kurmak. Bu deneyde 34,8 sn'lik yığın,
  senaryodaki 600 sn'lik uyarı süresinin içinde kaldı.
* Kitin Kafka günlüklerini ERROR'a kısan ayarını üretimde WARN'a açmak. Bu ayarla bağlantı kopması akış işinin günlüğünde hiç görünmüyor.
