# BSM461 Dönem Projesi — Şablon 2: Gerçek Zamanlı Satış ve Stok Takibi

| | |
|---|---|
| Grup kodu / şube | **B221210088** / 1A |
| Şablon | 2 — satış ve stok (`--sablon satis`) |
| Üyeler | Aleyna KILIÇ (G231210071) · Ebrar Ceren TAŞÇI (G231210085) · Bilgihan Mustafa KILIÇ (B221210088) |
| Senaryo kartı | [`kanit/senaryo.txt`](kanit/senaryo.txt) — 40 olay/s, tepe 2×, uyarı ≤ 600 sn, %1 geç veri (≤ 30 dk), kayıp ≤ %0,1, servis p99 ≤ 50 ms, saklama 1095 gün |

Hat: **üretici → Kafka (`satislar`, 4 bölüm, anahtar `urun_id`) → Spark Structured Streaming (30 dk watermark, tekilleştirme)
→ S3** ve **S3 ham JSONL → Spark toplu iş → Parquet + Delta Lake → MongoDB servis deposu → Python grafikleri**.
Şema: [`kanit/mimari.png`](kanit/mimari.png). Kitin kendi belgesi (kurulum ayrıntıları, sık karşılaşılan sorunlar):
[`KIT_README.md`](KIT_README.md).

> Ham veri depoya konmaz. Aynı grup koduyla üretici aynı veriyi yeniden üretir (Adım 2).
> Komutların hepsi bu klasörde (deponun kökü) çalıştırılır. PowerShell'de ve Git Bash'te aynen çalışırlar;
> yalnızca `.sh` betiği Git Bash (ya da Linux/macOS kabuğu) ister.

---

## Klasör düzeni

```
├── README.md                 bu dosya
├── KIT_README.md             başlangıç kitinin belgesi
├── docker-compose.yml        kitten; değişiklikler aşağıda
├── spark-defaults.conf       spark.sql.shuffle.partitions = 8 (kitin ayarı, Bölüm 7.4'te ölçüldü)
├── araclar/                  kitin üretici, senaryo ve doğrulama araçları
├── is/                       Spark işleri ve ölçüm / deney betikleri
├── analiz/                   grafik ve mimari şema betikleri (Python)
└── kanit/                    ölçümler, explain çıktıları, ekran görüntüleri, kırılma deneyi günlükleri
```

### Kitten ne değişti?

| Dosya | Değişiklik | Neden |
|---|---|---|
| `docker-compose.yml` | S3 sağlık denetimi `localhost` yerine kapsayıcı IP'sine bakar | `localhost` bazı makinelerde 9333'e ulaşamıyor, S3 hiç "healthy" olmuyordu |
| `docker-compose.yml` | SeaweedFS `-volume.max=0` → `-volume.max=100` | 3 milyon satırlık yazmada "No writable volumes" hatası |
| `docker-compose.yml`, `araclar/Dockerfile` | araçlar imajı `bsm461-araclar:2`; DuckDB `httpfs` eklentisi imaja gömülü | Eklenti indirmesi ara sıra düşüyordu |
| `is/log4j2-kafka-warn.properties` (yeni) | Yalnızca Kırılma Deneyi 1'de Kafka istemci günlüklerini WARN'a açar | Kitin `log4j2.properties` dosyası bağlantı hatalarını gizliyor |

---

## 1. Ortamı kurun ve doğrulayın

```
docker compose --profile servis up -d --build
docker compose ps
docker compose exec araclar python araclar/dogrula.py
docker compose exec spark spark-submit is/dogrula_spark.py
```

`kafka` ve `s3` "healthy" olmalı; doğrulama çıktısında ❌ olmamalı (Elasticsearch için ➖ normal). Git Bash'te aynı
denetim `./dogrula.sh --tam` ile de yapılır (kanıt: `kanit/ortam.png`). Bellek: Docker'a en az 5 GB.

Senaryo kartı (kanit/senaryo.txt):

```
docker compose exec araclar python araclar/senaryo.py --grup B221210088 --sablon satis
```

## 2. Toplu veriyi üretin (yaklaşık 35 sn)

```
docker compose exec araclar python araclar/uretici.py --grup B221210088 --sablon satis --toplu
```

14 günlük 3.000.000 olay `s3://ham/satis/tarih=…/` altına, boyut tabloları `s3://ham/boyut/satis/` altına,
başlangıç stoğu `s3://ham/satis_baslangic_stok.csv` olarak yazılır (kanit/veri-uretimi.txt).

## 3. Toplu hat — Z2, Z4, Z5, Z7, Z10 (yaklaşık 2,5 dk)

```
docker compose exec spark spark-submit is/toplu_is.py
```

Yaptığı: ham JSONL → kirli veri sayımı → karantina (`s3://islenmis/satis_karantina`) ve `siparis_id` tekilleştirmesi →
Parquet (`s3://islenmis/satis_parquet`, tarih bölümlü) → Delta tablosu (`s3://tablolar/satis_delta`, sürüm 0 = ilk 13 gün,
sürüm 1 = son gün) → zaman yolculuğu → iki toplu soru (boyut tablolarıyla broadcast join) → `s3://islenmis/sonuclar/`.
Ölçümler `kanit/olcumler.csv` dosyasına eklenir, planlar `kanit/explain-1.txt` ve `explain-2.txt` olarak yazılır.
Spark UI iş çalışırken http://localhost:4040 adresindedir.

Ek ölçümler (her biri sonucunu `kanit/olcumler.csv`'ye ekler; toplu işten sonra çalıştırın):

```
docker compose exec spark spark-submit is/ek_olcumler.py
docker compose exec spark spark-submit is/bolum_olcumu.py
docker compose exec spark spark-submit is/performans_karari.py
docker compose exec spark spark-submit is/gorev_dagilimi.py
```

| Betik | Rapor | Ne ölçer |
|---|---|---|
| `ek_olcumler.py` | 5.1 | snappy / zstd / gzip boyut ve süre; aynı sorgu JSON ↔ Parquet |
| `bolum_olcumu.py` | 6.2, 6.5 | aday anahtarların en dolu bölüm ÷ ortalama oranı, tuzlama; tekrarların net ciroya etkisi |
| `performans_karari.py` | 7.4 | broadcast ↔ sort-merge join, 8 ↔ 200 shuffle bölümü (1 ısınma + 3 ölçüm) |
| `gorev_dagilimi.py` | 7.3 | Spark UI REST arayüzünden görev süresi dağılımı (çıktıyı `kanit/spark-ui-gorev-dagilimi.txt`'ye kaydedin) |

Delta atomik yazma deneyi (Bölüm 5.3.1, kanit/atomik-deney.txt). `yaz` adımını çalışırken **Ctrl+C** ile kesin:

```
docker compose exec spark spark-submit is/atomik_yazma.py hazirla delta
docker compose exec spark spark-submit is/atomik_yazma.py yaz delta
docker compose exec spark spark-submit is/atomik_yazma.py dogrula delta
```

Aynı üç komutu `delta` yerine `parquet` ile tekrarlayın. `DESCRIBE HISTORY` çıktısı: kanit/delta-history.txt.

## 4. Servis deposu (MongoDB) — Z6

```
docker compose exec araclar python is/servis_yukle_ve_olc.py
docker compose exec araclar python is/servis_olc.py
```

İlki temiz Parquet'ten DuckDB ile `urun_ozet` (500 belge) ve `magaza_ozet` (20 belge) koleksiyonlarını hesaplar,
`bsm461_satis` veritabanına yazar ve `urun_id` / `magaza_id` üzerinde tekil indeks kurar. İkincisi 1.000 nokta sorgusu × 3
tekrar ile p50 / p95 / p99 ölçer ve sonucu `kanit/olcumler.csv`'ye ekler (çıktı: kanit/servis-olcum.txt).

## 5. Akış hattı — Z8

Konuyu 4 bölümle açın (gerekçe: rapor Bölüm 8.1). Üretici konuyu ilk çalıştığında 3 bölümle açtığı için önce silin:

```
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic satislar
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic satislar --partitions 4
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic satislar
```

İki ayrı terminalde üreticiyi (senaryo kartındaki ortalama hız) ve akış işini başlatın:

```
docker compose exec araclar python araclar/uretici.py --grup B221210088 --sablon satis --hiz 40
docker compose exec spark spark-submit is/akis_is.py
```

`akis_is.py`: geçerlilik süzgeci → 30 dk watermark → `dropDuplicates(olay_zamani, siparis_id)` →
(A1) mağaza başına 10 dk net ciro (update) ve (A2) ürün bazında kümülatif stok, ≤ 200 adet kritik uyarı (complete).
Sonuçlar 15 sn'de bir konsola basılır. Seçenekler: `--watermark "10 minutes"`, `--esik 200`, `--cikti s3`.

**Yeniden başlatma deneyi** (Bölüm 8.4): işi `--cikti s3` ile başlatın, birkaç yığından sonra Ctrl+C ile durdurun,
aynı komutla yeniden başlatın. Tekilleştirilmiş olaylar `s3://islenmis/akis/satis_olaylar/`, checkpoint
`s3://islenmis/_checkpoint/satis_olaylar/` altına yazılır. Ardından denetleyin:

```
docker compose exec spark spark-submit is/akis_is.py --cikti s3
docker compose exec spark spark-submit is/restart_dogrula.py
docker compose exec araclar python is/restart_mutabakat.py
```

`restart_mutabakat.py` Kafka'daki mesajları S3 çıktısıyla sipariş sipariş karşılaştırır (kanit/restart-mutabakat.txt).
Deneyi temiz tekrarlamak için önce `akis/satis_olaylar` ve `_checkpoint/satis_olaylar` klasörlerini silin.

## 6. Kırılma deneyleri — Z11

**Deney 1 — Kafka kesintisi (süreç günlükleriyle).** Git Bash'te:

```
bash is/kirilma_deneyi_1_kayitli.sh
```

Betik yeni bir konu açar, `is/h11_hat_kirilma_akis.py` akış işini ve üreticiyi (30 olay/s, 90 sn) başlatır, 30 sn sonra
`docker compose stop kafka`, 12 sn sonra `docker compose start kafka` yapar, sonunda Kafka ofsetlerini S3 satırlarıyla
karşılaştırır. Çıktılar: `kanit/kirilma-deneyi-1-*.log`, özet `kanit/kirilma-deneyi-1.md`.

**Deney 1'in mutabakatı, tekrarların ciroya etkisi ve indeks kaybı** — bir konuyu `h11_hat_kirilma_akis.py` ile S3'e
aldıktan ve üretici durduktan sonra (konu ve yol, Deney 1'in kullandığı değerler):

```
docker compose exec araclar python is/kirilma_deneyleri.py --konu <konu> --parquet <S3 yolu, kova hariç>
```

Sonuçlar `kanit/kirilma_sonuclari.csv`'ye eklenir. Bu betik MongoDB'deki `urun_id` indeksini düşürüp ölçer ve geri kurar.

**Deney 2 — watermark ve geç veri** (Bölüm 8.3, 11.2). Aynı Kafka olayları her watermark süresiyle yeniden oynatılır;
`--kaynak` aynı konunun daha önce S3'e alınmış ham kopyasıdır (girdideki tekil sipariş sayısı buradan gelir):

```
docker compose exec spark spark-submit is/h11_watermark_deneyi.py --konu <konu> --dakika 2 --kaynak <kaynak yolu> --cikti <çıktı yolu> --checkpoint <checkpoint yolu>
```

`--dakika` için 2, 10 ve 30 ile ayrı ayrı çalıştırın; her çalıştırma için yeni bir `--cikti` ve `--checkpoint` yolu verin.
%30 geç veri için önce konuyu üretin, sonra kaynak kopyayı alın, sonra 10 ve 30 dk ile çalıştırın:

```
docker compose exec araclar python araclar/uretici.py --grup B221210088 --sablon satis --hiz 40 --sure 150 --gec-orani 0.3 --konu satislar-gec30
docker compose exec spark spark-submit is/gec30_kaynak.py
docker compose exec spark spark-submit is/h11_watermark_deneyi.py --konu satislar-gec30 --dakika 10 --kaynak deney_gec30_kaynak --cikti deney_gec30_w10 --checkpoint _cp_gec30_w10
docker compose exec spark spark-submit is/h11_watermark_deneyi.py --konu satislar-gec30 --dakika 30 --kaynak deney_gec30_kaynak --cikti deney_gec30_w30 --checkpoint _cp_gec30_w30
```

Yollar `s3://islenmis/` kovasına görelidir. Üreticinin rastgele tohumu grup koduna bağlı olduğundan olay içeriği
aynı çıkar; sayılar akışın süresine göre değişebilir (raporda: 5.999 tekil sipariş).

## 7. Grafikler ve mimari şema — Z0, Z9, Z10

```
docker compose exec araclar python analiz/grafik_toplu_sorular.py
docker compose exec araclar python is/grafik_uret.py
docker compose exec araclar python analiz/mimari_sema.py
```

| Betik | Çıktı |
|---|---|
| `analiz/grafik_toplu_sorular.py` | `kanit/grafik_5_urun_kategori_ciro.png` (T1), `grafik_6_magaza_iade_orani.png` (T2), `grafik_7_zaman_deseni.png`, sayıları `kanit/grafik-verileri.txt` |
| `is/grafik_uret.py` | `kanit/grafik_1`–`grafik_4` (depolama boyutu, watermark kaybı, mağaza cirosu, ürün çarpıklığı). Grafik 1 ve 2'deki ölçüm değerleri betiğe elle yazılmıştır; kaynakları `kanit/olcumler.csv` ve `kanit/kirilma_sonuclari.csv` |
| `analiz/mimari_sema.py` | `kanit/mimari.png` |

## 8. Kapatmak

```
docker compose --profile servis stop
docker compose --profile arama --profile pano --profile servis down -v
```

İkinci komut **bütün veriyi siler** (Kafka, S3, MongoDB); yalnızca sıfırdan deneme için kullanın.

---

## Kanıt dosyaları

| Dosya | Rapor bölümü |
|---|---|
| `kanit/senaryo.txt`, `kanit/ortam.png`, `kanit/veri-uretimi.txt` | Kapak, Ek A, 5 |
| `kanit/olcumler.csv` | bütün ölçümler (bileşen, ad, değer, birim, tekrar) |
| `kanit/toplu-is-cikti.txt`, `kanit/explain-1.txt`, `kanit/explain-2.txt` | 5, 7 |
| `kanit/spark-ui-stages.png`, `kanit/spark-ui-gorev-dagilimi.txt` | 7.3 |
| `kanit/delta-history.txt`, `kanit/atomik-deney.txt` | 5.3 |
| `kanit/kafka-topic.txt`, `kanit/restart-deney.txt`, `kanit/restart-mutabakat.txt` | 8 |
| `kanit/servis-yukleme.txt`, `kanit/servis-olcum.txt` | 9 |
| `kanit/kirilma_sonuclari.csv`, `kanit/kirilma-deneyi-1.md`, `kanit/kirilma-deneyi-1-*.log` | 6.5, 8.3, 11 |
| `kanit/mimari.png`, `kanit/grafik_*.png`, `kanit/grafik-verileri.txt` | 3, 10, 11 |
