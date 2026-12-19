# Spark trafik metrikleri — Veri sözleşmesi v2

## 1. Amaç ve kapsam

Bu belge, Apache Spark Structured Streaming tarafından
hesaplanan ve Kafka üzerinden yayımlanan kavşak bazlı
trafik metriklerini tanımlar.

Ham trafik verileri için veri_sozlesmesi_v1.md,
adaptif sinyal kontrolü için kontrol_sozlesmesi_v2.md
referans alınır.

Ham trafik mesajlarının şema sürümü 1 olarak korunur.
Spark çıktı metriklerinin şema sürümü 2'dir.

Mevcut uygulama Kafka replay verileriyle doğrulanmıştır.
Canlı SUMO entegrasyonu henüz doğrulanmamıştır.

## 2. Veri akışı

traffic.raw -> Spark Structured Streaming -> traffic.metrics

- Girdi topic: traffic.raw
- Çıktı topic: traffic.metrics
- Kafka key: run_id|junction_id
- Mesaj biçimi: UTF-8 JSON
- Girdi şema sürümü: 1
- Çıktı şema sürümü: 2
- Örnekleme aralığı: 5 simülasyon saniyesi
- Pencere uzunluğu: 30 simülasyon saniyesi
- Beklenen snapshot sayısı: 6

Kafka ve Spark yapılandırması
config/streaming_config.json dosyasında tutulur.

## 3. Pencere hesaplama politikası

Pencereler simülasyon zamanına göre oluşturulur.

window_id = floor((simulation_time - 1) / 30) + 1

İlk pencere 5, 10, 15, 20, 25 ve 30.
saniyelerdeki snapshot'ları içerir.

Pencere aralığı sol uç hariç, sağ uç dahil
olacak şekilde değerlendirilir.

Pencereler aşağıdaki alanlara göre ayrılır:

- run_id
- scenario_id
- seed
- control_mode
- junction_id
- window_id

Farklı simülasyon koşularının verileri birleştirilmez.

Bir pencerenin tamamlanmış sayılması için:

- 6 snapshot bulunmalıdır.
- 6 farklı simülasyon zamanı bulunmalıdır.
- Tüm snapshot'lar eksiksiz olmalıdır.
- Snapshot zamanları 5 saniyelik örnekleme düzenine uymalıdır.
- İlk ve son snapshot beklenen pencere sınırlarına uymalıdır.

Mevcut yapılandırmada eksik pencereler yayımlanmaz.

## 4. Kimlik ve zaman alanları

| Alan | Tip | Açıklama |
|---|---|---|
| schema_version | integer | Metrik şema sürümü: 2 |
| metric_id | string | Deterministik metrik kimliği |
| run_id | string | Simülasyon koşusu kimliği |
| scenario_id | string | Senaryo kimliği |
| seed | integer | Simülasyon rastgelelik tohumu |
| control_mode | string | fixed veya adaptive |
| junction_id | string | Kavşak kimliği |
| plan_id | string | Penceredeki son snapshot'ın aktif planı |
| window_id | integer | Pencere sıra numarası |
| window_start_s | integer | Pencere başlangıcı |
| window_end_s | integer | Pencere bitişi |
| first_simulation_time | integer | İlk snapshot zamanı |
| last_simulation_time | integer | Son snapshot zamanı |
| event_time | timestamp | Penceredeki en büyük olay zamanı |
| metrics_generated_at_utc | timestamp | Metriğin gerçek UTC üretim zamanı |

Timestamp alanları Kafka JSON mesajında metin olarak taşınır.

metric_id hesaplamasına şema sürümü ve pencere
kimlik alanları dahil edilir.

event_time simülasyon zamanını temsil eder.
Gerçek uçtan uca sistem gecikmesi olarak kullanılmaz.

## 5. Kavşak metrikleri

| Alan | Birim | Açıklama |
|---|---|---|
| avg_vehicle_count | araç | Snapshot araç sayılarının ortalaması |
| max_vehicle_count | araç | En yüksek snapshot araç sayısı |
| avg_halting_count | araç | Ortalama duran araç sayısı |
| max_halting_count | araç | En yüksek duran araç sayısı |
| avg_speed_mps | m/s | Snapshot ortalama hızlarının ortalaması |
| avg_occupancy_pct | % | Ortalama şerit doluluğu |
| max_occupancy_pct | % | En yüksek snapshot ortalama doluluğu |
| avg_waiting_time_s | s | Araç gözlemi ağırlıklı ortalama mevcut bekleme |
| avg_total_waiting_time_s | s | Snapshot toplam bekleme değerlerinin ortalaması |
| avg_queue_extent_m | m | Snapshot maksimum şerit kuyruklarının ortalaması |
| max_queue_extent_m | m | Penceredeki en yüksek şerit kuyruk mesafesi |

Araç bulunmayan snapshot'larda ortalama hız null olabilir.
Spark ortalama hesabında null hız değerleri dışarıda bırakılır.

Kuyruk mesafesi kavşaktaki tüm kuyrukların toplamı değildir.
Araç sayısı throughput veya benzersiz araç sayısı değildir.
Halting count, araçların yolculuk boyunca durma sayısı değildir.

## 6. Bekleme süresi hesaplama politikası

Şema v2 ile ortalama bekleme süresinin anlamı
araç gözlemi ağırlıklı olacak şekilde güncellenmiştir.

avg_waiting_time_s =
    SUM(total_waiting_time_s) / SUM(total_vehicle_count)

Payda sıfır ise sonuç null olur.

Araç bulunduğu halde bekleme süresi sıfır ise
sonuç 0.0 olur.

Önceki metrik hesaplamasındaki snapshot toplam bekleme
ortalaması ayrı bir alan olarak korunur:

avg_total_waiting_time_s =
    AVG(total_waiting_time_s)

Örnek:

- Toplam araç gözlemi: 10
- Snapshot bekleme değerlerinin toplamı: 100 saniye
- Snapshot sayısı: 6

avg_waiting_time_s = 100 / 10 = 10 saniye

avg_total_waiting_time_s = 100 / 6 = 16.6667 saniye

Bu değerler araçların benzersiz yolculukları boyunca
biriktirdiği toplam bekleme süresi değildir.

Aynı araç birden fazla snapshot'ta gözlemlenebilir.
Nihai deneylerin yolculuk bazlı bekleme göstergeleri
ayrıca hesaplanmalıdır.

## 7. Hedef yaklaşım metrikleri

Adaptif kontrol için kavşak genelindeki metriklere
ek olarak hedef yaklaşım göstergeleri hesaplanır.

| Alan | Birim |
|---|---|
| approach_avg_vehicle_count | araç |
| approach_max_vehicle_count | araç |
| approach_avg_halting_count | araç |
| approach_max_halting_count | araç |
| approach_avg_occupancy_pct | % |
| approach_max_occupancy_pct | % |
| approach_avg_queue_m | m |
| approach_max_queue_m | m |

Hedef yaklaşımlar:

- K1: Ana yol yaklaşımı.
- K2: Yan yol yaklaşımı.
- K3: Yan yol yaklaşımı.

Hedef yaklaşım metrikleri ilgili şeritlerden
hesaplanır.

Şerit tanımları ortak ölçüm tanımı ve sinyal planı
kataloğu ile uyumlu olmalıdır.

Yoğunluk eşikleri ve plan seçim kuralları bu
belgenin kapsamı dışındadır.

## 8. Veri bütünlüğü alanları

| Alan | Tip | Açıklama |
|---|---|---|
| snapshot_count | integer | Snapshot sayısı |
| unique_snapshot_count | integer | Farklı snapshot zamanı sayısı |
| complete_snapshot_count | integer | Eksiksiz snapshot sayısı |
| aligned_snapshot_count | integer | Örnekleme düzenine uygun snapshot sayısı |
| expected_snapshot_count | integer | Beklenen snapshot sayısı |
| distinct_plan_count | integer | Penceredeki farklı plan sayısı |
| plan_changed | boolean | Pencerede birden fazla plan gözlenmesi |
| window_complete | boolean | Pencere bütünlük kontrolü |

plan_changed alanı tek başına bir kontrol uygulama
olayı değildir.

Gerçek plan değişim olayları control.events
topic'i üzerinden takip edilmelidir.

## 9. Şema geçişi ve tüketici kuralları

Önceki sürümde üretilmiş traffic.metrics kayıtları
Kafka üzerinde korunmaktadır.

Eski kayıtlarda schema_version alanı bulunmayabilir.

Yeni tüketiciler schema_version = 2 olan
metrikleri kullanmalıdır.

Eski ve yeni sürümlerde avg_waiting_time_s
alanının hesaplama anlamı farklıdır.

Bu nedenle eski ve yeni metrikler aynı
istatistiksel hesaplamada birleştirilmemelidir.

JSON çıktısında null alanlar açıkça korunur.

Karar servisi, veri saklama katmanı ve dashboard
şema v2 ile uyumlu olmalıdır.

Geçmiş replay kayıtları canlı adaptif kontrol
komutlarını tetiklememelidir.

Kafka kayıtlarının simülasyon zamanı bakımından
sıralı ulaşacağı varsayılmamalıdır.

## 10. Checkpoint ve kalıcı durum

Şema v2 için ayrı checkpoint ve durum
dizinleri kullanılmaktadır:

- /checkpoints/traffic_metrics_v2
- /checkpoints/window_state_v2

Tamamlanmamış pencerelerin kayıtları SQLite
durum deposunda tutulur.

Yayımlanmış pencere kimlikleri kaydedilir.

Normal yeniden başlatma testinde mevcut
pencerelerin tekrar yayımlanmadığı doğrulanmıştır.

Kafka yayını ve SQLite durum güncellemesi
arasındaki ani çökme senaryoları henüz
tam olarak doğrulanmamıştır.

Uçtan uca exactly-once garantisi verilmemektedir.
Tüketiciler metric_id üzerinden tekrar kontrolü
yapabilmelidir.

## 11. Doğrulama sonuçları

Referans SUMO verileri:

- Senaryo sayısı: 3
- Kavşak sayısı: 3
- Toplam snapshot: 6480
- Toplam pencere: 1080
- Tamamlanmış pencere: 1080
- Eksik pencere: 0
- Her senaryo/kavşak için pencere: 120
- Boş pencere: 526
- Araç bulunan pencere: 554
- Bekleme süresi uyuşmazlığı: 0
- Hatalı boş pencere: 0
- Hatalı dolu pencere: 0
- Batch/streaming metrik uyuşmazlığı: 0

Bağımsız sentetik hesaplama testleri:

| Test | Beklenen sonuç | Hesaplanan sonuç |
|---|---|---|
| Normal trafik | 10.0 s | 10.0 s |
| Yoğun trafik | 30.0 s | 30.0 s |
| Boş kavşak | null | null |
| Beklemeyen araçlar | 0.0 s | 0.0 s |
| Değişken araç sayısı | 10.0 s | 10.0 s |

Tüm sentetik testler başarıyla tamamlanmıştır.

Sentetik test verileri yalnızca hesaplama
doğrulamasında kullanılmıştır. Kafka'ya
yayımlanmamış ve deney sonuçlarına dahil edilmemiştir.

## 12. Kalan entegrasyon çalışmaları

- K1, K2 ve K3 yoğunluk eşiklerinin belirlenmesi.
- Düşük, orta ve yüksek yoğunluk sınıflandırması.
- Bağımsız adaptif karar servisi.
- ClickHouse veri saklama entegrasyonu.
- Grafana dashboard entegrasyonu.
- Canlı SUMO/TraCI veri akışı.
- Gerçek üretim zamanı alanının taşınması.
- Uçtan uca kontrol gecikmesi ölçümü.
- Sistem performansı ve veri akışı sürekliliği.
- Ani çökme ve tekrar mesaj senaryoları.
- Farklı bilgisayarda yeniden üretilebilir kurulum.
- Nihai sabit/adaptif karşılaştırma deneyleri.