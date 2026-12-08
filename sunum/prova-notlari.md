# Sunum prova notları: BSM 461, Grup B221210088 (Şube 1A, Şablon 2)

Sunum dosyası: `sunum/BSM461_Proje_1A_B221210088_sunum.pdf` (düzenlemek için `.pptx`; her slaytın konuşma
notu pptx'in not alanındadır). Biçim yönergenin 8.2. bölümündendir: **10 dakika sunum + 2 dakika soru; 10.
dakikada sunum kesilir.** İlk slayt doldurulmuş omurga şemasıdır. Her üye en az bir bölüm anlatır ve sorular
kişiye yöneltilebilir: herkes her kararı cevaplayabilmelidir.

## 12 dakikalık plan

| Süre | Slayt | Konu | Konuşmacı |
|---|---|---|---|
| 0:00–2:00 | 1 | Doldurulmuş omurga şeması: her kutuda ne var | Ebrar Ceren TAŞÇI |
| 2:00–3:30 | 2 | Karar 1: 30 dk watermark ve 600 sn uyarı süresi | Aleyna KILIÇ |
| 3:30–5:00 | 3 | Karar 2: JSON → Parquet (snappy) → Delta Lake | Ebrar Ceren TAŞÇI |
| 5:00–7:00 | 4 | Canlı gösterim (aksarsa ekran kaydı) | Aleyna KILIÇ |
| 7:00–9:00 | 5 | Nerede kırılır? Kafka kesintisi, asıl akış işiyle | Aleyna KILIÇ |
| 9:00–10:00 | 6 | Analizden bir bulgu: akşam tepesi 2,6 kat | Bilgihan Mustafa KILIÇ |
| 10:00–12:00 | 7–8 | Sorular (8. slayt yedek sayılar) | soruyu alan üye |

Konuşmacı dağılımı grubun kararıdır: Ebrar şema ve Parquet/Delta kararını, Aleyna watermark kararını, canlı
gösterimi ve kırılmayı, Bilgihan analizden bulguyu anlatır. Dağılım değişirse slayt altlıklarını ve pptx'teki
konuşma notlarını da güncelleyin.

## Bilgihan için (9:00–10:00, slayt 6)

Söyleyeceği (madde madde, ezberlemeden):

- Toplu işin sonuçlarından olayların gün ve saate göre dağılımını çizdik.
- Senaryo kartı tepe yükü ortalamanın 2 katı kabul ediyor.
- Bizim veride saat 16.00 UTC'deki akşam tepesi 24 saatlik ortalamanın yaklaşık 2,6 katı (hesap: 22.720 ÷ 8.893).
- Bu yüzden en az 2,6 kata göre boyutlandırırdık; 104 olay/s'yi denedik, akış geride kalmadı.

Kendisine sorulabilecek sorular (katkı beyanındaki işlerinden):

| Soru | Sade cevap | Kaynak |
|---|---|---|
| (Z1) 1095 günde ne kadar veri birikir, nasıl hesapladınız? | Olay başına 153,8 bayt ölçtük (3 milyon satırlık JSONL'den). 40 olay/s × 153,8 bayt × 86.400 sn × 1095 gün: yaklaşık 582 GB ham JSON, Parquet'te 70,9 GB (hesap). 10 katında 5,82 TB, 100 katında 58,2 TB ham olur. | Rapor 4.1, 4.4; olcumler.csv Z1 |
| (Z3) Tuzlama nedir, neden Kafka anahtarında kullanmadınız? | urun_id = 1 olayların %25,7'si. 8 bölümde en dolu bölüm ortalamanın 3,24 katı. Anahtara 0–7 arası rastgele ek koyunca 1,45 kata indi. Ama bir ürünün olayları 8 parçaya bölünüyor, sıra bozuluyor. Stok için sıra lazım; tuzlamayı sadece toplu işin toplamasında kullanırız. Sorgu süresine etkisini ölçmedik. | Rapor 6.2; `is/bolum_olcumu.py`, Z3 |
| (Kodek) Snappy daha hızlıyken neden üretimde zstd? | Aynı veride snappy 51,505 MB, zstd 38,549 MB: %25,2 küçük. Okumada zstd biraz yavaş: ciro sorgusu 0,547 sn'ye karşı 0,351 sn. Veriyi 1095 gün saklıyoruz, depolama ağır basıyor: yaklaşık 17,8 GB kazanç (hesap). Kitte snappy bıraktık; son günler snappy kalabilir. | Rapor 5.1; `is/ek_olcumler.py`, Z2 |

## Canlı gösterimden önce (sunum günü, 15 dk önce)

1. `docker compose ps`: bütün kapsayıcılar `running` / `healthy`.
2. MongoDB yüklü olmalı (`is/servis_yukle_ve_olc.py`, README Bölüm 4); yoksa panonun MongoDB grafikleri boş gelir.
3. Üreticiyi `--hiz 40` ile, akış işini `--cikti s3` ile başlatın ve **en az 2 dakika** çalıştırın; sonra
   `analiz/pano.py`'yi başlatıp `pano/index.html`'i tarayıcıda açın.
4. Yedek ekran kaydı masaüstünde açık olsun. Gösterim 20 sn içinde başlamazsa hemen kayda geçin.
5. Terminal yazı boyutunu büyütün; komutları önceden yazılı tutun (4. slayttaki üç komut).

## Prova soruları

Her soruyu, o kısmı yapmayan bir üyeye sorarak prova edin. Cevapta sayıyı ve dayandığı dosyayı söyleyin.

| # | Soru | Kısa cevap | Kaynak |
|---|---|---|---|
| 1 | Watermark süresini neden 30 dk seçtiniz? | Kart: olayların %1'i en fazla 30 dk geç, kayıp sınırı %0,1. Deneyde 2 dk %0,85, 10 dk %0,59 kaçırdı; ikisi de sınırı aşar. 30 dk iki geç veri oranında da 0 kaçırdı. | Rapor 8.3, `kanit/watermark-deneyi.md` |
| 2 | 30 dk beklerseniz 600 sn uyarı süresini nasıl tutuyorsunuz? | update çıktı modu ara sonucu her 15 sn'lik tetikte yazar. Uyarı gecikmesi 40 olay/s'de p95 15,2–15,4 sn, en fazla 17,4 sn. Kesin sonuç 30 dk'ya bağlıdır. | Rapor 8.3, `kanit/gecikme/` |
| 3 | Kafka anahtarı neden urun_id, sıcak ürün sorun değil mi? | Stok sorusu bir ürünün olaylarını sıralı işlemeyi gerektirir. urun_id = 1 olayların %25,7'si. 4 bölümde en dolu bölüm ortalamanın 1,77 katı; 8 bölümde 3,24 katı olurdu. Tuzlama sırayı bozar, bu yüzden yalnızca toplu toplulaştırmada (1,45×). | Rapor 6.2, 8.1 |
| 4 | Neden 4 bölüm? | Hız 1 bölüme bile yeter; gerekçe çarpıklık ve paralellik: sıcak ürün yaklaşık bir bölümlük yük taşır, akış işinin shuffle bölümü de 4. Bölüm sayısı artırılabilir ama azaltılamaz ve artırmak ürün sırasını bozar. | Rapor 8.1 |
| 5 | Teslim garantiniz nedir? | Etkide tam bir kez: checkpoint (ofset) + dosya çıktısının yığın günlüğü + dropDuplicates. Yeniden başlatmada 9.432 Kafka mesajı (432 tekrar) → 8.987 tekil = 8.987 S3 satırı. | Rapor 8.4, `kanit/yeniden-baslatma-deneyi.md` |
| 6 | Kafka kesintisinde ne oldu? | Asıl akış işiyle 18 sn kesinti: S3'e yazım 50 sn durdu, birikmiş yığın 34,25 sn sürdü, iş çökmedi. 6.000 gönderilen → 5.991 tekil = 5.991 S3; kayıp 0, fazla 0. | Rapor 11.1, `kanit/kirilma-deneyi-3.md` |
| 7 | Üretimde neyi değiştirirdiniz? | Kafka 3 düğüm, RF = 3, min.insync.replicas = 2; üreticiye teslim geri çağrısı; tüketici gecikmesi izleme; birden çok S3 sunucusu; MongoDB replica set. | Rapor 3.1 (Tablo 1), 11.1 |
| 8 | Neden Parquet, hangi kodek? | Parquet ham JSON'un %12,19'u; aynı sorgu 2,361 sn → 0,351 sn. Kitte Spark'ın varsayılanı snappy kaldı. Üretimde uzun süreli saklanan kopya için zstd'yi seçtik: snappy'den %25 küçük, 1095 günde ~17,8 GB (hesap) kazandırır; bedeli ciro sorgusunda 0,547 sn'ye karşı 0,351 sn. Sık sorgulanan son günler snappy kalabilir. | Rapor 5.1, olcumler.csv Z2 |
| 9 | Delta Lake ne kazandırdı? | Yarıda kesilen overwrite'ta Delta 2.987.943 satırı korudu, çıplak Parquet okunamaz kaldı. Ayrıca sürüm geçmişi ve zaman yolculuğu. | Rapor 5.3, `kanit/atomik-deney.txt` |
| 10 | Küçük dosya problemi var mı? | Günde yaklaşık 8 dosya; OPTIMIZE kopyada 112 dosyayı 14'e indirdi, sorgu 2,878 sn → 1,136 sn. | Rapor 5.2, `kanit/delta-history-optimize.txt` |
| 11 | Servis deposu neden MongoDB? | Erişim deseni anahtarla nokta okuma (ürün, mağaza özeti); belge modeli tek okumada döner. p99 en fazla 1,231 ms, sınır 50 ms. Eşzamanlı yük ölçülmedi. | Rapor 9, `kanit/servis-olcum.txt` |
| 12 | Neden Kibana yok? | Sonuçlar S3 ve MongoDB'de; Kibana için Elasticsearch'e ayrıca yazmak gerekirdi ve ikisi yaklaşık 2,3 GB ek bellek ister. Yerine analiz/pano.py: 60 sn'de bir yenilenen HTML pano. Bedeli etkileşim yok. | Rapor 9.4, KIT_README.md |
| 13 | Tek makine mi, dağıtık mı? | 1095 günde 582 GB ham, 70,9 GB Parquet (hesap) tek diske sığar; ama tam yeniden işleme tek Spark düğümünde makineye göre 39 saat (Ebrar'ın bilgisayarı), 50 saat (Codespaces) ya da 51–55 saat (Aleyna'nınki) (hesap: 1261 × toplu iş süresi). İlk tıkanan Spark olur. Ölçümlerin hangi makinede alındığı: Rapor 4, `kanit/olcum-ortami.txt`. | Rapor 4 |
| 14 | Kirli veride ne yaptınız? | Kurala uymayanlar karantinaya (`satis_karantina`), tekrarlar siparis_id ile ayıklandı. 3.000.000 → 2.987.943 satır. Tekrarlar net ciroyu %0,21 şişirirdi. | Rapor 6.5, 10.2 |
| 15 | Sistem nerede ilk kırılır? | Ölçekte tek Spark sürücüsünün belleği (1× veride bile bellek baskısı uyarısı); işletmede tek Kafka düğümü. 104 olay/s'ye kadar akış geride kalmadı, daha yüksek hız denenmedi. | Rapor 11 |
| 16 | Yapay zekâyı nerede kullandınız? | Rapor Bölüm 12'deki tablo: araç, adım, ne kadarı, nasıl denetlendi. Kararların gerekçesini grup savunur; sayılar kanit/ dosyalarından. | Rapor 12 |
| 17 | Bulgunuz tasarımı nasıl etkiler? | Akşam tepesi 24 saatlik ortalamanın 2,6 katı (hesap), kart 2× diyor. Boyutlandırmada en az 2,6× alınmalı; 104 olay/s'yi denedik, uyarı en fazla 16,3 sn. | Rapor 10.3, `kanit/grafik-verileri.txt` |
| 18 | Panoda neden negatif stok görünüyor? | A2 akıştaki değişimi 14 günlük dönemin **başındaki** stoğa ekler, ama akış o dönemden sonra başlar. Üretici stoğa bakmadan satış üretir; stok girişi seyrek ve büyük partilerle gelir (olay başına 110,1 adet). Ürün 96: 82 − 253 satış + 17 iade = −154 (akışta stok girişi yok). Toplu veride de 57 ürün bir an negatife düşer, dönem sonunda hiçbiri. Gerçek sistemde negatif stok kaydı olmayan malın satıldığını gösterir: eksik ya da geç stok girişi, sayım farkı, çift sayılan satış. Yapılmalı: sıfıra kırpmadan veri kalitesi uyarısı, akışı toplu hattın dönem sonu stoğundan (guncel_stok) başlatmak, farkı sayımla düzeltmek. | Rapor 10.2, `is/negatif_stok.py`, olcumler.csv Z10, `kanit/sifirdan-calistirma.txt` |
