# Trafik Yoğunluğu Kalibrasyon ve Bağımsız Doğrulama Raporu

## 1. Amaç

Bu çalışma, SUMO simülasyonundan elde edilen trafik verilerinin düşük (low), orta (medium) ve yüksek (high) yoğunluk seviyelerine sınıflandırılması amacıyla gerçekleştirilmiştir.

Yoğunluk değerlendirmesi iki ayrı kapsamda yapılmaktadır:

- Kavşak geneli yoğunluğu.
- Alternatif sinyal planının önceliklendirdiği hedef yaklaşım yoğunluğu.

Bu iki değerlendirme, adaptif trafik kontrol servisinin karar mekanizmasına temel oluşturmaktadır.

## 2. Veri seti ve deney kapsamı

Trafik verileri 5 saniyelik örnekleme aralığıyla üretilmiş ve Apache Spark kullanılarak 30 saniyelik metrik pencerelerine dönüştürülmüştür.

Her simülasyon koşusu 3600 saniye sürmekte ve her kavşak için 120 metrik penceresi oluşturmaktadır.

| Veri grubu | Seed | Koşu sayısı | Pencere sayısı |
|---|---|---:|---:|
| Referans kalibrasyon | 42 | 3 | 1080 |
| Ek kalibrasyon | 42 | 3 | 1080 |
| Bağımsız doğrulama | 43, 44 | 10 | 3600 |
| Toplam | 42, 43, 44 | 16 | 5760 |

Kalibrasyon aşamasında S1, S2, S3, K3_TEST, MEDIUM_TEST ve MULTI_TEST senaryoları kullanılmıştır.

Bağımsız doğrulamada S1, S2, S3, K3_TEST ve MEDIUM_TEST senaryolarının seed 43 ve 44 koşuları kullanılmıştır.

Bütün kalibrasyon ve doğrulama koşuları sabit sinyal kontrolü altında gerçekleştirilmiştir.

## 3. Yoğunluk sınıflandırma yöntemi

Yoğunluk sınıflandırmasında üç temel gösterge kullanılmaktadır:

- Ortalama kuyruk uzunluğu (m).
- Ortalama doluluk oranı (%).
- Ortalama duran araç sayısı.

Üç göstergeden en az ikisi high eşiğine ulaştığında yoğunluk high olarak sınıflandırılır.

High koşulu sağlanmadığında, en az iki gösterge medium veya üzerindeki seviyedeyse yoğunluk medium olarak sınıflandırılır.

Diğer geçerli durumlar low olarak sınıflandırılır.

Eksik pencereler, desteklenmeyen şema versiyonları ve geçersiz gösterge değerleri sınıflandırmaya alınmaz.

Ortalama bekleme süresi ve ortalama hız metrikleri ayrıca hesaplanmakta olup trafik performansı değerlendirmesinde kullanılmaktadır.

## 4. Kalibre edilen eşik değerleri

### 4.1. Kavşak geneli eşikleri

| Kavşak | Kuyruk Medium (m) | Kuyruk High (m) | Doluluk Medium (%) | Doluluk High (%) | Duran araç Medium | Duran araç High |
|---|---:|---:|---:|---:|---:|---:|
| K1 | 10 | 30 | 3 | 8 | 2 | 6 |
| K2 | 7 | 20 | 3 | 10 | 1.5 | 5 |
| K3 | 8 | 15 | 4 | 8 | 1.5 | 2.5 |

### 4.2. Hedef yaklaşım eşikleri

| Kavşak | Kuyruk Medium (m) | Kuyruk High (m) | Doluluk Medium (%) | Doluluk High (%) | Duran araç Medium | Duran araç High |
|---|---:|---:|---:|---:|---:|---:|
| K1 | 8 | 25 | 6 | 15 | 2 | 5 |
| K2 | 5 | 15 | 6 | 20 | 1 | 4 |
| K3 | 8 | 15 | 12 | 25 | 2 | 4 |

K1 ve K2 eşikleri adaptif kontrol entegrasyonu için aday olarak belirlenmiştir. K3 eşikleri geçici (provisional) statüdedir.

Eşikler aktif çalışma konfigürasyonunda `config/decision_config.json` dosyasında tutulmaktadır.

## 5. Birleşik yoğunluk ve kontrol politikası

Alternatif sinyal planının değerlendirilmesi için kavşak geneli ve hedef yaklaşım yoğunluğunun birlikte high olması gerekmektedir (BOTH_HIGH).

Varsayılan sinyal planına dönüş için her iki yoğunluk seviyesinin birlikte low olması gerekmektedir (BOTH_LOW).

Diğer yoğunluk kombinasyonlarında mevcut planın korunması öngörülmektedir.

| Kontrol parametresi | Değer |
|---|---|
| Pencere süresi | 30 saniye |
| Ardışık high pencere sayısı | 3 |
| Ardışık low pencere sayısı | 3 |
| Minimum plan değişim aralığı | 180 simülasyon saniyesi |
| Komut geçerlilik süresi | 120 simülasyon saniyesi |
| Varsayılan plan | fixed_offset45 |
| K1 alternatif planı | k1_ana_yol_aday10 |
| K2 alternatif planı | k2_yan_yol_aday10 |
| K3 otomatik kontrolü | Kapalı |

Bu parametreler karar servisinde uygulanacak kontrol politikasını tanımlamaktadır. Kalibrasyon aşamasında gerçek kontrol komutu üretilmemiştir.

## 6. Bağımsız doğrulama yöntemi

Kalibrasyon eşikleri seed 42 verileri kullanılarak belirlenmiştir.

Seed 43 ve 44 yoğunluk sınıflandırması gerçekleştirilmeden önce konfigürasyon ve kontrol politikası sabitlenmiştir.

Sabitlenen konfigürasyonun SHA256 değeri:

`33A252CADFDF9959FC3E725A8D7DBC59DF48B0E1F28CF57F6A2A23B7EAB40325`

Doğrulama sırasında eşik değerleri değiştirilmemiştir.

Bağımsız doğrulama kapsamında:

- 3600 metrik penceresi değerlendirilmiştir.
- 10 farklı simülasyon koşusu kullanılmıştır.
- 30 senaryo-seed-kavşak grubu oluşturulmuştur.
- Her grupta 120 pencere bulunmaktadır.
- Tekrarlanan ve eksik pencereler tespit edilmemiştir.
- Geçersiz yoğunluk sınıflandırması tespit edilmemiştir.
- Konfigürasyon bütünlüğü analiz öncesinde ve sonrasında doğrulanmıştır.

## 7. Bağımsız doğrulama sonuçları

### 7.1. Genel yoğunluk dağılımı

| Yoğunluk | Kavşak geneli | Hedef yaklaşım | Birleşik değerlendirme |
|---|---:|---:|---:|
| Low | 3168 | 3313 | 3166 |
| Medium | 167 | 27 | 185 |
| High | 265 | 260 | 249 |
| Toplam | 3600 | 3600 | 3600 |

Kavşak geneli ve hedef yaklaşım sınıflandırmaları arasındaki uyum oranı kalibrasyon verilerinde %95,83, bağımsız doğrulama verilerinde %95,56 olarak hesaplanmıştır.

Bu oranlar sınıflandırma doğruluğunu değil, iki değerlendirme kapsamının birbiriyle uyumunu göstermektedir.

### 7.2. Senaryo ve seed karşılaştırması

| Senaryo | Kavşak | Seed 42 High | Seed 43 High | Seed 44 High |
|---|---|---:|---:|---:|
| S1 | K1 | 0 | 0 | 0 |
| S1 | K2 | 0 | 0 | 0 |
| S1 | K3 | 0 | 0 | 0 |
| S2 | K1 | 49 | 49 | 49 |
| S3 | K2 | 77 | 72 | 73 |
| K3_TEST | K3 | 3 | 3 | 3 |

Tablodaki değerler birleşik değerlendirmede high olarak sınıflandırılan pencere sayılarını göstermektedir.

Normal trafik senaryosunda kalıcı yüksek yoğunluk koşulu oluşmamıştır.

S2 ve S3 senaryolarında hedef kavşaklardaki kalıcı yüksek yoğunluk her üç seed için de tespit edilmiştir.

### 7.3. Potansiyel kontrol tetikleme zamanları

| Senaryo | Kavşak | Seed 42 | Seed 43 | Seed 44 |
|---|---|---:|---:|---:|
| S2 | K1 | 750 s | 750 s | 750 s |
| S3 | K2 | 720 s | 720 s | 720 s |

Bu zamanlar üç ardışık BOTH_HIGH pencere koşulunun ilk kez sağlandığı simülasyon zamanlarıdır.

Gerçek sinyal planı değişim zamanı veya uçtan uca sistem gecikmesi olarak yorumlanmamalıdır.

### 7.4. Davranışsal doğrulama

Bağımsız doğrulama için belirlenen 10 davranışsal kontrolün tamamı başarılı olmuştur.

Bu kontroller normal trafik koşullarında kalıcı high tetiklemesinin oluşmamasını ve yoğunluk senaryolarında hedef kavşakların kalıcı high koşulunu sağlamasını kapsamaktadır.

## 8. Yazılım testleri

| Test kategorisi | Başarılı test |
|---|---:|
| Hedef yaklaşım sınıflandırması | 33 |
| Kavşak geneli ve çift yoğunluk sınıflandırması | 31 |
| Bağımsız doğrulama algoritması | 43 |
| Toplam | 107 |

Testler veri bütünlüğü, eşik sınırları, geçersiz göstergeler, yoğunluk kombinasyonları, ardışık pencere koşulları ve konfigürasyon bütünlüğünü kapsamaktadır.

Sentetik birim testi verileri gerçek simülasyon deneylerinden ayrı tutulmuştur.

## 9. Çalışmanın sınırlamaları

- K3_TEST senaryosunda yüksek yoğunluk pencereleri tespit edilmesine rağmen üç ardışık high pencere koşulu sağlanmamıştır. Bu nedenle K3 otomatik plan değişikliği kapalı tutulmaktadır.
- MEDIUM_TEST ve S1 senaryolarının yoğunluk dağılımları bazı kavşaklarda benzerlik göstermektedir. Orta yoğunluk sınıfının ayrıştırma başarısı kapsamlı şekilde doğrulanmamıştır.
- Birleşik değerlendirmedeki medium etiketi, iki sınıflandırmanın birlikte high veya birlikte low olmadığı durumları da içermektedir.
- Etiketlenmiş gerçek yoğunluk verisi bulunmadığından sınıflandırma doğruluğu, precision, recall ve F1-score hesaplanmamıştır.
- Farklı seed sonuçlarının benzerliği, simülasyon koşullarındaki rastlantısallığın kapsamlı olduğunu tek başına kanıtlamamaktadır.
- Kalibrasyon sonuçları adaptif kontrolün trafik performansını iyileştirdiğini henüz kanıtlamamaktadır.
- BOTH_LOW dönüş mekanizması, minimum plan değişim aralığı, komut geçerliliği ve canlı plan geçişleri karar servisi ve entegrasyon testlerinde ayrıca doğrulanmalıdır.

## 10. Deney kanıtları ve ilgili dosyalar

Kalibrasyon kanıtları:

- `docs/calibration/decision_config_frozen_seed42.json`
- `docs/calibration/validation_policy_seed42.json`
- `docs/calibration/validation_analysis_report.json`

İlgili uygulama dosyaları:

- `config/decision_config.json`
- `services/decision/density.py`
- `services/decision/density_test.py`
- `services/decision/density_backtest.py`
- `services/decision/density_sensitivity_test.py`
- `services/decision/calibration_data_validation.py`
- `services/decision/calibration_analysis.py`
- `services/decision/validation_analysis.py`
- `services/decision/validation_analysis_test.py`
- `services/spark/calibration_batch.py`

Bağımsız doğrulama, önceden üretilmiş SUMO verileri ve Spark metrik çıktıları kullanılarak çevrimdışı gerçekleştirilmiştir.

Ham simülasyon verileri ve büyük metrik çıktıları bu dokümantasyon arşivine dahil edilmemiştir. Bu nedenle arşiv tek başına deneylerin yeniden çalıştırılması için yeterli değildir.

## 11. Sonuç

K1 ve K2 için belirlenen yoğunluk eşikleri, bağımsız doğrulama koşularında beklenen temel davranışları göstermiştir.

Eşik değerlerinin değiştirilmeden korunmasına ve BOTH_HIGH tabanlı adaptif kontrol politikasının karar servisi geliştirme aşamasında kullanılmasına karar verilmiştir.

K3 yoğunluk sınıflandırması sürdürülecek, ancak yeterli kontrol doğrulaması sağlanana kadar otomatik plan değişikliği etkinleştirilmeyecektir.

Bir sonraki aşamada karar motoru, Kafka komut iletimi, güvenli sinyal planı geçişleri ve canlı SUMO entegrasyonu geliştirilecek ve test edilecektir.