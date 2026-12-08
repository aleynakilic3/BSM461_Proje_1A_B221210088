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

> Ham veri depoya konmaz. Aynı grup kodu ve aynı `--bitis` tarihiyle üretici aynı veriyi yeniden üretir (Adım 2).
> Komutların hepsi bu klasörde (deponun kökü) çalıştırılır. PowerShell'de, Git Bash'te ve macOS/Linux kabuğunda aynen
> çalışırlar; yalnızca `.sh` betikleri Git Bash (ya da Linux/macOS kabuğu) ister.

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
| `docker-compose.yml`, `araclar/Dockerfile` | araçlar imajı `bsm461-araclar:3`; DuckDB `httpfs` eklentisi ve `matplotlib` imaja gömülü | Eklenti indirmesi ara sıra düşüyordu; grafik betikleri (Bölüm 7) matplotlib ister, kitin imajında yoktu |
| `araclar/uretici.py` | İsteğe bağlı `--bitis YYYY-MM-DD` seçeneği (varsayılan davranış aynı) | Toplu verinin tarihi ve içeriği çalıştırıldığı güne bağlıydı; aynı veriyi başka bir gün yeniden üretmek için |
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

> İlk `spark-submit` Delta, Kafka ve S3A paketlerini Maven'dan indirir; `dogrula_spark.py` sıfırdan kurulumda
> birkaç dakika sürebilir (7 Aralık'taki denemede 3 dk 17 sn). Paketler `spark-ivy` biriminde saklanır, sonraki
> çalıştırmalar beklemez; `down -v` bu birimi de siler (kanit/sifirdan-calistirma.txt).

Senaryo kartı (kanit/senaryo.txt):

```
docker compose exec araclar python araclar/senaryo.py --grup B221210088 --sablon satis
```

## 2. Toplu veriyi üretin (yaklaşık 35 sn)

```
docker compose exec araclar python araclar/uretici.py --grup B221210088 --sablon satis --toplu 3000000 --gun 14 --bitis 2026-12-01
```

`--bitis 2026-12-01` zorunludur: üretici günleri çalıştırıldığı tarihe göre seçer ve olayların içeriği tarihe bağlıdır;
bu seçenek olmadan her gün farklı veri çıkar. Raporun bütün toplu sayıları 17–30 Kasım 2026 verisine aittir
(bu komut o veriyi birebir üretir: 6.047 karantina, 2.987.943 temiz satır, Delta sürüm 0 = 2.814.259 satır).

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
docker compose exec spark spark-submit is/kucuk_dosya_birlestirme.py
```

| Betik | Rapor | Ne ölçer |
|---|---|---|
| `ek_olcumler.py` | 5.1 | snappy / zstd / gzip boyut, yazma ve okuma süresi; temiz verinin JSON kopyasıyla aynı sorgu JSON ↔ Parquet. 1 ısınma + 3 tur, kodek sırası her turda döner (~3 dk) |
| `bolum_olcumu.py` | 6.2, 6.5 | aday anahtarların en dolu bölüm ÷ ortalama oranı, tuzlama; tekrarların net ciroya etkisi |
| `performans_karari.py` | 7.4 | broadcast ↔ sort-merge join, 8 ↔ 200 shuffle bölümü (1 ısınma + 3 ölçüm) |
| `gorev_dagilimi.py` | 7.3 | Spark UI REST arayüzünden görev süresi dağılımı (çıktıyı `kanit/spark-ui-gorev-dagilimi.txt`'ye kaydedin) |
| `kucuk_dosya_birlestirme.py` | 5.3, 7 | Delta tablosunun birebir kopyasında OPTIMIZE: önce/sonra dosya sayısı, ortalama dosya boyutu, OPTIMIZE süresi ve aynı sorgunun süresi (1 ısınma + 3 tur, sıra döner). Asıl tablo ve zaman yolculuğu değişmez; geçmiş `kanit/delta-history-optimize.txt` (~2 dk) |

Delta atomik yazma deneyi (Bölüm 5.3.1, kanit/atomik-deney.txt). `yaz` adımını çalışırken **Ctrl+C** ile kesin:

```
docker compose exec spark spark-submit is/atomik_yazma.py hazirla delta
docker compose exec spark spark-submit is/atomik_yazma.py yaz delta
docker compose exec spark spark-submit is/atomik_yazma.py dogrula delta
```

Aynı üç komutu `delta` yerine `parquet` ile tekrarlayın. `DESCRIBE HISTORY` çıktısı: kanit/delta-history.txt.
Bu ilk deney append kipindedir (1.000 satırlık tabloya ~3 milyon satır eklenir).

**Overwrite kipi** (yaklaşık 3 dk): başlangıç tablosu temiz verinin tamamıdır (2.987.943 satır), üzerine
5.975.886 satır overwrite edilir ve yazma başladıktan 10 sn sonra SIGINT (Ctrl+C ile aynı sinyal) gönderilir.
Delta ve Parquet için önce/sonra satır sayısı, okunabilirlik, klasörde kalan dosyalar ve Delta'nın
`DESCRIBE HISTORY`'si `kanit/atomik-deney.txt`'ye eklenir, sayılar `kanit/olcumler.csv`'ye (Z7) yazılır:

```
bash is/atomik_deney.sh
```

Elle: yukarıdaki üç komuta `--kip overwrite` ekleyin (`dogrula ... --kip overwrite --kaydet --asama sonra`).
Yazma 10 sn'de bitip kesilemezse betik uyarır; o zaman `KES_SN=5 bash is/atomik_deney.sh`.

## 4. Servis deposu (MongoDB) — Z6

```
docker compose exec araclar python is/servis_yukle_ve_olc.py
docker compose exec araclar python is/servis_olc.py
```

İlki temiz Parquet'ten DuckDB ile `urun_ozet` (500 belge) ve `magaza_ozet` (20 belge) koleksiyonlarını hesaplar,
`bsm461_satis` veritabanına yazar ve `urun_id` / `magaza_id` üzerinde tekil indeks kurar. İkincisi 1.000 nokta sorgusu × 3
tekrar ile p50 / p95 / p99 ölçer ve sonucu `kanit/olcumler.csv`'ye ekler (çıktı: kanit/servis-olcum.txt).

## 5. Akış hattı — Z8

Konuyu 4 bölümle açın (gerekçe: rapor Bölüm 8.1). Üretici konuyu ilk çalıştığında 3 bölümle açtığı için varsa önce silin
(`--if-exists`: konu henüz yoksa hata vermez; silme birkaç saniye sürebilir, `--create` "marked for deletion" derse tekrarlayın):

```
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --if-exists --topic satislar
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic satislar --partitions 4
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic satislar
```

İki ayrı terminalde üreticiyi (senaryo kartındaki ortalama hız) ve akış işini başlatın:

```
docker compose exec araclar python araclar/uretici.py --grup B221210088 --sablon satis --hiz 40
docker compose exec spark spark-submit is/akis_is.py
```

> Üreticinin çıktısını terminal yerine bir dosyaya yönlendirirseniz (`> uretici.log`) Python çıktıyı tamponlar ve
> ilerleme satırları geç görünür; üretici yine de gönderir. Canlı izlemek için `python -u araclar/uretici.py …`
> kullanın ya da Kafka'daki mesaj sayısına bakın:
> `docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic satislar`

`akis_is.py`: geçerlilik süzgeci → 30 dk watermark → `dropDuplicates(olay_zamani, siparis_id)` →
(A1) mağaza başına 10 dk net ciro (update) ve (A2) ürün bazında kümülatif stok, ≤ 200 adet kritik uyarı (complete).
Sonuçlar 15 sn'de bir konsola basılır. Seçenekler: `--watermark "10 minutes"`, `--esik 200`, `--cikti s3`,
`--konu`, `--yol`, `--checkpoint` (deney betikleri her çalıştırmaya ayrı konu ve yol verir), `--sure N` (N sn sonra
kendiliğinden durur) ve `--gecikme-olc DOSYA` (her yığının ilerleme kaydını JSON satırı olarak yazar).

**Uyarı gecikmesi** (Bölüm 5, 8; yaklaşık 35 dk):

```
bash is/gecikme_deneyi.sh
```

Betik 40, 80 ve 104 olay/s için 1 ısınma + 3 tekrar çalıştırır; her çalıştırma yeni bir 4 bölümlü konu açar, akış işini
`--gecikme-olc` ile, üreticiyi 150 sn başlatır. `is/uyari_gecikmesi.py` her Kafka mesajını offset'ine göre işlendiği
yığına eşler; gecikme = mesajın Kafka zaman damgası → yığının bitişi. A1 ve A2 için p50/p95/maks, yığın süresi ve
yığın sonunda bekleyen mesaj sayısı `kanit/olcumler.csv`'ye (Z8) yazılır. Ham kayıtlar: `kanit/gecikme/`
(`deney-*.log`, çalıştırma başına `*.jsonl` ve günlükler, `ozet.jsonl`). Hızlar ve tekrar ortam değişkeniyle
değiştirilebilir: `HIZLAR="40" TEKRAR=3 SURE=150 bash is/gecikme_deneyi.sh`.

**Yeniden başlatma deneyi** (Bölüm 8.4; yaklaşık 6 dk):

```
bash is/yeniden_baslatma_deneyi.sh
```

Betik yeni bir konu açar, `akis_is.py --cikti s3`'ü kendi çıktı ve checkpoint yoluyla başlatır, üreticiyi 50 olay/s,
180 sn ve `--tekrar-orani 0.05` ile çalıştırır. 70. saniyede işe Ctrl+C ile aynı sinyali (SIGINT) gönderir,
`is/checkpoint_ofset.py` ile checkpoint'teki son commit edilen yığını ve ofsetleri kaydeder, 30 sn sonra aynı komutla
yeniden başlatır. Sonunda `is/restart_mutabakat.py` Kafka'daki mesajları S3 çıktısıyla sipariş sipariş karşılaştırır
(kayıp ve iki kez sayılan). Çıktılar: `kanit/yeniden-baslatma-{zaman-cizelgesi,akis-1,akis-2,uretici}.log`,
`kanit/yeniden-baslatma-ofset.txt`, `kanit/restart-mutabakat.txt`, özet `kanit/yeniden-baslatma-deneyi.md`.

Elle denemek için: işi `--cikti s3` ile başlatın, birkaç yığından sonra Ctrl+C ile durdurun, aynı komutla yeniden
başlatın. Varsayılan çıktı `s3://islenmis/akis/satis_olaylar/`, checkpoint `s3://islenmis/_checkpoint/satis_olaylar/`:

```
docker compose exec spark spark-submit is/akis_is.py --cikti s3
docker compose exec araclar python is/checkpoint_ofset.py --checkpoint islenmis/_checkpoint/satis_olaylar
docker compose exec spark spark-submit is/restart_dogrula.py
docker compose exec araclar python is/restart_mutabakat.py
```

## 6. Kırılma deneyleri — Z11

**Deney 1 — Kafka kesintisi (süreç günlükleriyle).** Git Bash'te:

```
bash is/kirilma_deneyi_1_kayitli.sh
```

Betik yeni bir konu açar, `is/h11_hat_kirilma_akis.py` akış işini ve üreticiyi (30 olay/s, 90 sn) başlatır, 30 sn sonra
`docker compose stop kafka`, 12 sn sonra `docker compose start kafka` yapar, sonunda Kafka ofsetlerini S3 satırlarıyla
karşılaştırır. Çıktılar: `kanit/kirilma-deneyi-1-*.log`, özet `kanit/kirilma-deneyi-1.md`.

**Kırılma deneyi 3 — Kafka kesintisi, asıl akış işiyle** (Bölüm 11; yaklaşık 5 dk):

```
bash is/kirilma_deneyi_3.sh
```

Deney 1'in aynısı, ama test akışı yerine `is/akis_is.py --cikti s3` çalışır (watermark, tekilleştirme, checkpoint).
Üretici 50 olay/s, 120 sn; 40. saniyede `docker compose stop kafka`, 18 sn sonra `start`. Sonunda
`is/restart_mutabakat.py --kaydet Z11 --on kesinti_akis_is` Kafka'yı S3 çıktısıyla sipariş sipariş karşılaştırır.
Süreler ortam değişkeniyle değiştirilebilir (`HIZ`, `SURE`, `KESINTI_SN`, `KESINTIDEN_ONCE_SN`).
Çıktılar: `kanit/kirilma-deneyi-3-{zaman-cizelgesi,akis,uretici,s3-yazim,mutabakat}.log`, özet `kanit/kirilma-deneyi-3.md`.

**Kırılma deneyi 2 — tepe yük** (Bölüm 8, 11). Ayrı bir çalıştırma gerekmez: 5. bölümdeki `bash is/gecikme_deneyi.sh`
80 olay/s (senaryo kartındaki tepe, 2×) ve 104 olay/s'yi de ölçer. Her çalıştırmanın akış günlüğünde Spark'ın
"falling behind" uyarısı sayılır; yığın süresi, 15 sn tetiği aşan yığın ve Kafka'da bekleyen mesaj `olcumler.csv`'ye
yazılır. Özet `kanit/kirilma-deneyi-2-tepe-yuk.md`, günlük `kanit/kirilma-deneyi-2-tepe-yuk.log`.

**Deney 1'in mutabakatı, tekrarların ciroya etkisi ve indeks kaybı** — bir konuyu `h11_hat_kirilma_akis.py` ile S3'e
aldıktan ve üretici durduktan sonra (konu ve yol, Deney 1'in kullandığı değerler):

```
docker compose exec araclar python is/kirilma_deneyleri.py --konu <konu> --parquet <S3 yolu, kova hariç>
```

`<konu>` ve `<S3 yolu>` değerleri `kanit/kirilma-deneyi-1-zaman-cizelgesi.log` dosyasının ilk satırında (`konu=…`) ve
`kanit/kirilma-deneyi-1-akis.log`'daki `STREAM_BASLADI … cikti=s3a://islenmis/…` satırındadır (`s3a://islenmis/` öneki olmadan verin).
Sonuçlar `kanit/kirilma_sonuclari.csv`'ye eklenir. Bu betik MongoDB'deki `urun_id` indeksini düşürüp ölçer ve geri kurar.

**Deney 2 — watermark ve geç veri** (Bölüm 8.3, 11.2; yaklaşık 15 dk):

```
bash is/watermark_deneyi.sh
```

İki üretici aynı anda, aynı hız ve sürede (50 olay/s, 300 sn) iki ayrı konuya yazar: biri senaryo kartındaki %1 geç
veriyle, diğeri `--gec-orani 0.3` ile. Sonra her konu `is/watermark_deneyi.py` ile 2, 10 ve 30 dk watermark'la
yeniden oynatılır (asıl akış işiyle aynı süzgeç ve `dropDuplicates`, yığın başına 750 mesaj). Her çalıştırma
gönderilen / Kafka'daki mesaj / geçersiz / geçerli tekil / çıktı / kaçırılan sayılarını `kanit/olcumler.csv`'ye (Z8)
yazar. Tek bir konu için: `docker compose exec spark spark-submit is/watermark_deneyi.py --konu <konu> --dakika 10
--gonderilen <üreticinin bildirdiği toplam> --etiket "senaryo %1"`. Hız ve süre: `HIZ=50 SURE=300 bash is/watermark_deneyi.sh`.
Çıktılar: `kanit/watermark-deneyi.log`, `kanit/watermark-deneyi-*-uretici.log`, özet `kanit/watermark-deneyi.md`.
Eski yöntem (iki oran farklı sürelerle, ayrı kaynak kopyasıyla: `is/h11_watermark_deneyi.py`, `is/gec30_kaynak.py`)
depoda duruyor; Tablo 19–20'nin yeni sayıları bu betikten gelir.

## 7. Grafikler ve mimari şema — Z0, Z9, Z10

```
docker compose exec araclar python analiz/grafik_toplu_sorular.py
docker compose exec araclar python is/grafik_uret.py
docker compose exec araclar python analiz/mimari_sema.py
```

| Betik | Çıktı |
|---|---|
| `analiz/grafik_toplu_sorular.py` | `kanit/grafik_5_urun_kategori_ciro.png` (T1), `grafik_6_magaza_iade_orani.png` (T2), `grafik_7_zaman_deseni.png`, sayıları `kanit/grafik-verileri.txt` |
| `is/grafik_uret.py` | `kanit/grafik_1`–`grafik_4` (depolama boyutu, watermark kaybı, mağaza cirosu, ürün çarpıklığı). Grafik 1 ve 2'nin değerleri `kanit/olcumler.csv`'den okunur (Grafik 2: `is/watermark_deneyi.sh` satırları; yoksa `kanit/kirilma_sonuclari.csv`'deki eski Z11 satırları) |
| `analiz/mimari_sema.py` | `kanit/mimari.png` |

**Pano** (Z9, Bölüm 10): akış işi `--cikti s3` ile ve üretici çalışırken, MongoDB yüklendikten sonra (Bölüm 4):

```
docker compose exec araclar python analiz/pano.py
```

`analiz/pano.py` 60 sn'de bir S3'teki akış çıktısını (DuckDB) ve MongoDB'yi okur, beş grafiği yeniden çizer ve
`pano/index.html`'i yazar; sayfa 60 sn'de bir kendini yeniler. Tarayıcıda deponun içindeki `pano/index.html`
dosyasını açın. Görünümler: (A1) son 10 dakikalık pencerede mağaza başına net ciro, (A2) kritik stoktaki ürünler
(başlangıç stoğu + akıştaki net değişim ≤ 200), dakika başına tekil olay, MongoDB'den 14 günlük net ciroda ilk 10
mağaza ve dönem sonu stoğu en düşük 10 ürün. Seçenekler: `--aralik 60`, `--esik 200`, `--tek` (bir kez üret, çık).
Ekran görüntüsü: `kanit/pano.png`. `pano/` klasörü git'e girmez.

**Negatif stok** (Bölüm 10.2): A2'nin anlık stoğu 14 günlük dönemin başındaki stoğa akıştaki değişimi ekler; akışta
stok girişi gelmeyen ürünler negatife düşebilir. Nedenini sayan betik (akış `--cikti s3` ile çalıştıktan sonra;
sonuçlar `kanit/olcumler.csv`'ye, Z10):

```
docker compose exec araclar python is/negatif_stok.py
```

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
| `kanit/delta-history.txt`, `kanit/delta-history-optimize.txt`, `kanit/atomik-deney.txt` | 5.3 |
| `kanit/kafka-topic.txt`, `kanit/restart-deney.txt`, `kanit/restart-mutabakat.txt`, `kanit/yeniden-baslatma-*` | 8 |
| `kanit/gecikme/` (uyarı gecikmesi, 40/80/104 olay/s) | 5, 8 |
| `kanit/servis-yukleme.txt`, `kanit/servis-olcum.txt` | 9 |
| `kanit/kirilma_sonuclari.csv`, `kanit/kirilma-deneyi-1.md`, `kanit/kirilma-deneyi-1-*.log` | 6.5, 8.3, 11 |
| `kanit/kirilma-deneyi-2-tepe-yuk.md`, `kanit/kirilma-deneyi-2-tepe-yuk.log` | 8, 11 |
| `kanit/kirilma-deneyi-3.md`, `kanit/kirilma-deneyi-3-*.log` | 11 |
| `kanit/watermark-deneyi.md`, `kanit/watermark-deneyi*.log` | 8.3, 11 |
| `kanit/mimari.png`, `kanit/grafik_*.png`, `kanit/grafik-verileri.txt` | 3, 10, 11 |
| `kanit/pano.png` | 10 |
| `kanit/sifirdan-calistirma.txt` | README'nin `down -v` sonrası baştan izlenmesi; negatif stok bulgusu (10.2) |
