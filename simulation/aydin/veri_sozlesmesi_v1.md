# Aydın trafik kontrolü — Veri sözleşmesi v1

Durum: Üretilen örnek veriler doğrulanmıştır. Bu sözleşme Feride ile Elif'in ortak onayına sunulan v1 önerisidir. Kafka canlı bağlantısı, karar servisi ve adaptif planlar henüz doğrulanmış değildir.

## 1. Kapsam

SUMO 1.28.0 + Python/TraCI, 1 saniyelik simülasyon adımı, her 5 simülasyon saniyesinde bir ölçüm. 3 kavşak, 27 ölçüm şeridi (K1=12, K2=9, K3=6), 10 TLS (4/4/2). Ağdaki diğer TLS'ler bu veri setinde raporlanmaz. Her senaryo 3600 saniye; örnekler yalnızca seed 42 ve sabit zamanlı plan içerir. Araç talebi S1=58, S2=108, S3=108. S2 ve S3 ek talepleri 605–900 saniye aralığında (900 hariç) planlanmıştır.

## 2. Aktarım biçimi

UTF-8 JSONL, her satır tek bir JSON nesnesi. Kafka'da bir nesne bir mesaj olarak gönderilecek (öneri). Önerilen topic adları `traffic.raw` (şerit ölçümü), `signals.raw` (sinyal anlık durumu). Topic adları ve bölümleme ortak onay gerektirir. Önerilen Kafka key `run_id|junction_id`; bu anahtar topic'ler arasında sıra garantisi sağlamaz. JSON nesneleri dizi olarak paketlenmemelidir. ID'ler string olarak tutulmalıdır.

## 3. Ortak alanlar (her iki mesaj türünde zorunlu, null olamaz)

| Alan | JSON/Spark tipi | Tanım |
|---|---|---|
| schema_version | integer | 1 |
| run_id | string | Her çalıştırma için benzersiz UUID; aynı çalıştırmanın trafik ve sinyal kayıtları ortak ID taşır |
| scenario_id | string | S1, S2, S3 |
| seed | integer | Örneklerde 42; nihai deneylerde 42,43,44 |
| control_mode | string | Örneklerde fixed; adaptive ileride desteklenecek |
| plan_id | string | Örneklerde fixed_offset45; mevcut şema tüm ağ için ortak sabit etiketi kullanır. Adaptif kavşak bazlı etiket anlamı ve plan kataloğu ayrıca uzlaşılacak |
| simulation_time | integer | Simülasyon başlangıcından saniye, 5,10,...,3600 |
| event_time | string → timestamp | ISO 8601 UTC, örneklerde 2026-01-01T00:00:00Z + simulation_time; gerçek duvar saati değildir |
| junction_id | string | K1, K2, K3 |

## 4. Trafik mesajı (şerit başına bir ölçüm)

| Alan | JSON/Spark tipi | Tanım |
|---|---|---|
| lane_id | string | SUMO şerit ID |
| vehicle_count | integer | Son simülasyon adımındaki şerit araç sayısı |
| halting_count | integer | Duran araç sayısı, 0.1 m/s altındaki hız; 0 <= halting_count <= vehicle_count |
| mean_speed_mps | double, nullable | Ortalama hız m/s; araç yoksa null. Null sıfır hız değildir |
| waiting_time_s | double | Şeritteki araçların mevcut bekleme sürelerinin toplamı (s); pencere boyunca toplanacak yeni bekleme artışı değildir |
| occupancy_raw_ratio | double | Şerit doluluk oranı, örneklerde 0–1 |
| occupancy_pct | double | Doluluk yüzdesi, raw_ratio × 100 (yuvarlanmış) |
| lane_length_m | double | Şerit uzunluğu (m) |
| queue_extent_m | double | Şerit sonundan en gerideki duran aracın arkasına mesafe, 0–şerit uzunluğu (m). Kesintisiz kuyruk veya kavşak genelindeki kuyruk toplamı değildir |

Tekil kayıt anahtarı: `(run_id, simulation_time, lane_id)`. Zaman adımı başına 27 kayıt. Tüm alanlar zorunlu; yalnızca `mean_speed_mps` null olabilir. Doluluk ve araç sayısı farklı ölçümlerdir: mevcut veride araç sayısı 0 ve pozitif doluluk olan 86 kayıt korunmuştur; kesin mekanizma doğrulanmamıştır.

## 5. Sinyal mesajı (TLS başına bir ölçüm)

| Alan | JSON/Spark tipi | Tanım |
|---|---|---|
| tls_id | string | SUMO trafik ışığı kontrolcüsü ID |
| program_id | string | SUMO program kimliği (örneklerde "0") |
| phase_index | integer | 0 tabanlı faz indeksi |
| signal_state | string | SUMO bağlantı sırasındaki sinyal durumları (örn. GGrr, yyrr); tüm kavşağı tek bir renk olarak temsil etmez |
| remaining_phase_s | double | Bir sonraki planlanan faz geçişine kalan saniye; 0 geçerli bir değerdir |

Tekil kayıt anahtarı: `(run_id, simulation_time, tls_id)`. Zaman adımı başına 10 kayıt. Tüm alanlar zorunlu, null olamaz. Bu mesajlar anlık durum ölçümleridir, ayrı bir plan değişim olayı günlüğü değildir.

## 6. Spark işleme önerileri (nihai eşik ve pencere kararları ortak alınacak)

- `event_time` UTC timestamp olarak ayrıştırılsın; simülasyon zamanı ve gerçek işleme zamanı ayrı tutulsun. Üç senaryonun sentetik zamanları örtüşür. Pencereler en az `run_id`, `scenario_id`, `junction_id` ile ayrılmalı; farklı koşular birleştirilmemeli.
- Önce her 5 saniyelik snapshot'ta şeritlerden kavşak göstergeleri oluşturulsun: araç ve duran araç sayısı toplamı, mevcut bekleme toplamı, maksimum şerit kuyruk mesafesi. Ortalama hız için araç sayısı ile ağırlıklandırma tercih edilebilir (boş kavşakta null); şerit doluluk ortalamasının ağırlıklandırma kuralı belgelenmeli.
- Ardından zaman penceresinde snapshot göstergeleri birleştirilsin. Örneğin 30 simülasyon saniyelik pencerede 6 snapshot beklenir; `[0,30)` standart event-time penceresi ilk örneğin t=5 olması nedeniyle yalnızca 5 snapshot içerir. Sağ uç dahil 5–30, 35–60 şeklinde gruplamak için `simulation_time-1` üzerinden pencere ID hesaplanabilir. Pencere politikası birlikte kesinleştirilsin.
- Araç sayılarının zaman boyunca toplamı benzersiz araç sayısı/throughput değildir. Bekleme anlık toplamlarını zaman boyunca toplamak toplam bekleme süresi değildir. Eksik snapshot ve tekrar mesajları izlenmeli; her kavşaktaki şerit/TLS sayısı `ortak_olcum_tanimi.json` ile doğrulanmalı.
- Sinyal ve trafik birleştirme gerekiyorsa önce kavşak-zaman düzeyine indirgenmeli; doğrudan tüm şerit ve TLS kayıtlarını join etmek çarpanlı çoğalmaya neden olur.
- Örnek replay çalışmasında gerçek zamanlı pacing veya mevcut Kafka event-time watermark'ına uygun izolasyon seçilmeli; örnek epoch gerçek zaman gecikmesi olarak kullanılmamalı. Nihai gecikme ölçümü için üretim, karar ve uygulama gerçek UTC zaman damgaları ile komut korelasyon ID'si ayrıca tanımlanacak.

## 7. Paket içeriği ve doğrulama

- `samples/traffic/`: S1, S2, S3 şerit kayıtları, her biri 19.440.
- `samples/signals/`: S1, S2, S3 sinyal kayıtları, her biri 7.200.
- `ortak_olcum_tanimi.json`: 27 ölçüm şeridi ve 10 TLS eşleşmesi. Önceki ölçüm tanımına K2 için `192776700#8_0` ve `192776700#9_0` eklenerek yeniden oluşturulmuş, örneklerin tüm kimlikleriyle doğrulanmıştır.
- `ortak_olcum_report.json`: SUMO üretim raporu (tamamlanan araç sayıları vb.).
- `veri_dogrulama_raporu.json`: Altı JSONL dosyasının çevrimdışı doğrulama özeti.

Toplam 79.920 orijinal JSONL kaydı: 58.320 trafik + 21.600 sinyal. Kayıtların içeriği değiştirilmemiştir. Bu paket geliştirme/örnek veri içindir; 18 nihai deneyin sonucu değildir. Simülasyon içi ham verilerden gerçek uçtan uca aktarım gecikmesi çıkarılamaz.

## 8. Sonraki ortak sözleşme

Elif bu veriyle Kafka tüketicisi, Spark şeması, pencereler, yoğunluk göstergeleri ve ClickHouse/Grafana prototipini geliştirebilir. Yoğunluk eşikleri, kesin topic adları, adaptif plan ID'leri, karar/uygulama komut şeması, gerçek zaman damgaları ve hata/tekrar politikaları birlikte belirlenmelidir. Adaptif kontrol hazır olmadan gerçek kapalı döngü testi tamamlanamaz.
