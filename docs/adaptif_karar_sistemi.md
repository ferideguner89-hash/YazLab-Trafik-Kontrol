# Adaptif Trafik Karar Sistemi

## 1. Amaç ve mimari

Karar sistemi, Spark Structured Streaming tarafından hesaplanan
trafik metriklerini kullanarak kavşakların yoğunluk seviyelerini
belirler ve gerekli durumlarda alternatif sinyal planı seçer.

Karar mekanizması Spark uygulamasından bağımsız bir Python
servisi olarak çalışır.

Veri akışı:

SUMO/TraCI -> traffic.raw -> Spark -> traffic.metrics
-> Decision Service -> control.commands -> SUMO/TraCI

Kontrol geri bildirimi:

SUMO/TraCI -> control.events -> Decision Service

Karar servisi doğrudan trafik ışıklarını değiştirmez.
Sinyal planının güvenli biçimde uygulanması simülasyon
kontrol bileşeninin sorumluluğundadır.

## 2. İlgili dosyalar

| Dosya | Sorumluluk |
|---|---|
| services/decision/density.py | Yoğunluk sınıflandırması |
| services/decision/decision_engine.py | Adaptif karar algoritması |
| services/decision/decision_service.py | Kafka iletişimi |
| services/decision/run_guard.py | Aynı aktif deneyin yeniden başlatılmasını önleme |
| config/decision_config.json | Yoğunluk eşikleri ve kontrol parametreleri |
| services/decision/Dockerfile | Karar servisi Docker imajı |
| services/decision/requirements.txt | Python bağımlılıkları |

## 3. Yoğunluk sınıflandırması

Yoğunluk sınıflandırması kavşak geneli ve hedef yaklaşım
için ayrı ayrı gerçekleştirilir.

Her sınıflandırmada üç gösterge kullanılır:

- Ortalama kuyruk uzunluğu (m).
- Ortalama doluluk oranı (%).
- Ortalama duran araç sayısı.

Bir gösterge yüksek eşik değerine eşit veya büyükse HIGH,
orta eşik değerine eşit veya büyükse MEDIUM,
diğer durumlarda LOW olarak değerlendirilir.

Üç göstergeden en az ikisi HIGH ise yoğunluk HIGH olur.
En az iki gösterge MEDIUM veya HIGH olup HIGH koşulu
sağlanmıyorsa yoğunluk MEDIUM olur.
Diğer geçerli durumlarda yoğunluk LOW olur.

Eksik veya geçersiz göstergeler kontrol kararı üretmek
için kullanılmaz.

### 3.1. Kavşak geneli eşikleri

Hücreler MEDIUM / HIGH eşiklerini göstermektedir.

| Kavşak | Kuyruk (m) | Doluluk (%) | Duran araç |
|---|---:|---:|---:|
| K1 | 10 / 30 | 3 / 8 | 2 / 6 |
| K2 | 7 / 20 | 3 / 10 | 1.5 / 5 |
| K3 | 8 / 15 | 4 / 8 | 1.5 / 2.5 |

### 3.2. Hedef yaklaşım eşikleri

| Kavşak | Kuyruk (m) | Doluluk (%) | Duran araç |
|---|---:|---:|---:|
| K1 | 8 / 25 | 6 / 15 | 2 / 5 |
| K2 | 5 / 15 | 6 / 20 | 1 / 4 |
| K3 | 8 / 15 | 12 / 25 | 2 / 4 |

Eşikler decision_config.json dosyasından okunur.
Karar motoruna sabit değerler olarak gömülmemiştir.

Kalibrasyon yöntemi ve bağımsız doğrulama sonuçları:

[Yoğunluk kalibrasyon raporu](calibration/yogunluk_kalibrasyon_raporu.md)

## 4. Adaptif kontrol politikası

BOTH_HIGH koşulu, kavşak geneli ve hedef yaklaşım
yoğunluğunun birlikte HIGH olmasıdır.

BOTH_LOW koşulu, her iki yoğunluk seviyesinin
birlikte LOW olmasıdır.

Varsayılan plandan alternatif plana geçiş için üç ardışık
tam BOTH_HIGH penceresi gereklidir.

Alternatif plandan varsayılan plana dönüş için üç ardışık
tam BOTH_LOW penceresi gereklidir.

Her pencere 30 simülasyon saniyesini kapsar.
Üç ardışık pencere toplam 90 simülasyon saniyesine karşılık gelir.

Eksik pencereler, pencere sırasındaki boşluklar,
karışık sinyal planları ve uygun olmayan yoğunluk seviyeleri
ardışıklık koşulunun bozulmasına neden olur.

Tekrarlanan veya eski pencereler yeni karar üretmez.

### 4.1. Kontrol parametreleri

| Parametre | Değer |
|---|---|
| Metrik şema sürümü | 2 |
| Kontrol komutu şema sürümü | 1 |
| Pencere süresi | 30 s |
| Ardışık yüksek pencere | 3 |
| Ardışık düşük pencere | 3 |
| Minimum plan değişim aralığı | 180 simülasyon saniyesi |
| Komut geçerlilik süresi | 120 simülasyon saniyesi |
| İzin verilen kontrol modu | adaptive |
| Varsayılan sinyal planı | fixed_offset45 |

Minimum plan değişim aralığı, başarılı uygulama
geri bildirimiyle doğrulanan plan değişim zamanına göre
takip edilir.

### 4.2. Sinyal planları

| Kavşak | Varsayılan plan | Alternatif plan | Adaptif kontrol izni |
|---|---|---|---|
| K1 | fixed_offset45 | k1_ana_yol_aday10 | Açık |
| K2 | fixed_offset45 | k2_yan_yol_aday10 | Açık |
| K3 | fixed_offset45 | k3_yan_yol_aday10 | Kapalı |

K1 ve K2 eşikleri candidate statüsündedir.

K3 eşikleri provisional statüsündedir. K3 için yoğunluk
sınıflandırması yapılır ancak mevcut konfigürasyonda
otomatik plan değişikliği üretilmez.

Kavşak bazlı izinlerin açık olması tek başına kontrolü
etkinleştirmez. Genel kontrol izninin de açılması gerekir.

## 5. Durum yönetimi

Karar motoru durum bilgilerini run_id ve junction_id
birleşimine göre ayrı ayrı tutar.

Takip edilen temel bilgiler:

- Aktif sinyal planı.
- Son işlenen pencere.
- Ardışık yüksek ve düşük pencere sayıları.
- Son plan değişim zamanı.
- Komut sıra numarası.
- Bekleyen kontrol komutu.

Her kavşak için aynı anda en fazla bir bekleyen
kontrol komutuna izin verilir.

Komutun Kafka'ya gönderilmesi, planın uygulandığı
anlamına gelmez.

Başarılı uygulama, control.events üzerinden gelen
applied geri bildirimiyle doğrulanır.

## 6. Kafka entegrasyonu

| Topic | Yön | İçerik |
|---|---|---|
| traffic.metrics | Tüketim | Spark pencere metrikleri |
| control.commands | Üretim | Sinyal planı değiştirme komutları |
| control.events | Tüketim | Kontrol uygulama geri bildirimleri |

Kontrol mesajlarında Kafka anahtarı:

run_id|junction_id

Kontrol komutunda komut kimliği, deney kimliği,
senaryo, seed, kavşak, hedef plan, komut sıra numarası,
kaynak simülasyon zamanı, UTC zaman bilgileri,
karar gerekçesi ve geçerlilik sınırı bulunur.

Karar servisi Kafka mesajlarının JSON yapısını doğrular.

Komut üretiminde idempotent Kafka producer ve acks=all
kullanılır. Tüketici offset'leri mesaj işlendikten sonra
senkron olarak commit edilir.

Bu mekanizmalar tek başına uçtan uca exactly-once
işleme garantisi sağlamaz.

Mesaj alanlarının ayrıntılı tanımları:

- [Spark metrik sözleşmesi](spark_metrik_sozlesmesi_v2.md)
- [Kontrol sözleşmesi](kontrol_sozlesmesi_v2.md)

## 7. Kontrol geri bildirimleri

| Durum | Açıklama |
|---|---|
| accepted | Komut kabul edildi, uygulama henüz tamamlanmadı |
| applied | Sinyal planı başarıyla uygulandı |
| noop | Hedef plan zaten aktif |
| rejected | Komut reddedildi |
| expired | Komutun geçerlilik süresi doldu |
| failed | Uygulama başarısız oldu |

Accepted geri bildirimi tek başına aktif planı değiştirmez.

Applied geri bildiriminde komut eşleşmesi, zaman bilgileri
ve plan geçişi doğrulanır.

Noop durumunda hedef planın zaten aktif olduğu bilgisi
değerlendirilir.

Kısmi uygulama hatası veya aktif plan uyuşmazlığı
durumunda plan durumu bilinmiyor olarak işaretlenebilir.
Bu durumda güvenli olmayan yeni kararların üretilmesi önlenir.

## 8. UTC zaman bilgileri

Spark, ham telemetrideki produced_at_utc bilgisini
işleyerek pencere metriklerinde source_produced_at_utc
alanını üretir.

Karar komutu ayrıca decision_at_utc alanını içerir.

Simülasyon kontrol bileşeninden gelen başarılı uygulama
olayındaki applied_at_utc bilgisi ile kaynak üretim zamanı
arasındaki fark, uçtan uca kontrol gecikmesinin
hesaplanmasında kullanılır.

Tarihsel telemetride üretim zamanı bulunmadığında
source_produced_at_utc alanı null olur.

Geçerli UTC kaynak zamanı bulunmayan metriklerden
kontrol komutu üretilmez.

Gerçek canlı SUMO telemetrisi üzerinden uçtan uca
UTC aktarımı ve gecikme ölçümü ortak entegrasyonda
ayrıca doğrulanacaktır.

## 9. Docker ile çalıştırma

Proje kök dizininden karar servisi imajı oluşturulur:

    docker build -t traffic-decision:1.0 -f services/decision/Dockerfile .

Karar servisi varsayılan konfigürasyonda kontrol komutu
üretmeyecek şekilde çalışır.

Çalışma zamanı ortam değişkenleri:

| Değişken | Açıklama |
|---|---|
| DECISION_CONFIG_PATH | Alternatif konfigürasyon dosyası |
| KAFKA_BOOTSTRAP_SERVERS | Kafka bağlantı adresi |
| DECISION_CONSUMER_GROUP | Kafka tüketici grubu |
| DECISION_CONTROL_ENABLED | Genel kontrol izni |
| DECISION_ACTIVE_RUN_ID | Kontrol edilecek deneyin UUID değeri |
| DECISION_STATE_DIR | Aktif deney koruma dosyalarının dizini |

Aktif kontrol çalıştırma örneği (PowerShell):

    docker run --rm `
        --name traffic-decision `
        --network yazlab-trafik-kontrol_default `
        -v traffic-decision-state:/decision-state `
        -e DECISION_STATE_DIR=/decision-state `
        -e DECISION_CONTROL_ENABLED=true `
        -e "DECISION_ACTIVE_RUN_ID=$runId" `
        -e "DECISION_CONSUMER_GROUP=traffic-decision-$runId" `
        traffic-decision:1.0

runId değişkeni, SUMO tarafında kullanılan gerçek adaptif
deney UUID değeri ile aynı olmalıdır.

Kafka hazır olmalı ve karar servisi tüketici aboneliğini
tamamlamadan canlı telemetri üretimi başlatılmamalıdır.

Ortak Docker Compose entegrasyonunda karar servisi için
kalıcı durum volume'u tanımlanmalıdır.

## 10. Yeniden başlatma güvenliği

Karar motorunun çalışma durumu bellekte tutulur.

Aktif kontrol sırasında aynı deneyin yeniden başlatılması,
komut sıra numarası ve aktif plan bilgisinin kaybolmasına
neden olabileceğinden run_guard mekanizması kullanılır.

Aktif deney için kalıcı dizinde bir başlangıç işaretçisi
oluşturulur.

Aynı kalıcı dizinde aynı run_id ile ikinci başlangıç
reddedilir.

Yeni deneyler yeni UUID ile başlatılmalıdır.

Bu mekanizma otomatik durum kurtarma sistemi değildir.
Aktif kontrol servisinin aynı deneyde otomatik yeniden
başlatılması desteklenmez.

Başlangıç işaretçisi oluşturulduktan sonra servis
başlatılamazsa yeni deney UUID değeri kullanılmalıdır.

## 11. Test ve doğrulama sonuçları

### 11.1. Karar motoru birim testleri

32 birim testin tamamı başarılıdır.

Test kapsamı:

- Ardışık yüksek ve düşük yoğunluk pencereleri.
- K1 ve K2 alternatif plan seçimi.
- K3 kontrol kısıtlaması.
- Minimum plan değişim aralığı.
- Tekrarlanan, eksik ve eski pencereler.
- Bekleyen komut yönetimi.
- Geçersiz UTC ve deney kimliği kontrolleri.
- Kontrol geri bildirimlerinin doğrulanması.

Çalıştırma:

    python -m unittest services.decision.decision_engine_test -v

### 11.2. Kafka entegrasyon testleri

İzole Kafka test topic'leri kullanılarak karar servisi
gerçek Kafka bağlantısı üzerinden test edilmiştir.

İlk iki yüksek yoğunluk penceresinde komut üretilmemiş,
üçüncü pencerede alternatif plan komutu üretilmiştir.

100. simülasyon saniyesinde uygulama geri bildirimi
gönderilmiştir.

120, 150, 180, 210, 240 ve 270. saniyelerde erken
dönüş komutu üretilmemiştir.

300. saniyede varsayılan plana dönüş komutu üretilmiştir.

| Sayaç | Sonuç |
|---|---:|
| İşlenen metrik | 11 |
| İşlenen kontrol olayı | 3 |
| Üretilen komut | 2 |
| Geçersiz mesaj | 0 |

Her iki Kafka entegrasyon testi başarılıdır.

Bu testlerde metrikler ve kontrol geri bildirimleri
test kodu tarafından üretilmiştir. Sonuçlar gerçek SUMO
sinyal uygulama başarısının kanıtı olarak değerlendirilmez.

### 11.3. Yeniden başlatma koruması

Docker ortamında aşağıdaki davranışlar doğrulanmıştır:

- Kontrol kapalıyken koruma dizini zorunlu değildir.
- Aktif kontrolde koruma dizini zorunludur.
- Yeni deney kimliği kabul edilir.
- Aynı deney kimliğiyle ikinci başlangıç reddedilir.
- Farklı deney kimliğiyle başlangıca izin verilir.

### 11.4. Nihai Spark metrik regresyonu

UTC alanı eklenen güncel Spark koduyla tarihsel
telemetri yeniden işlenmiştir.

| Kontrol | Sonuç |
|---|---:|
| Kalibrasyon penceresi | 1080 |
| Doğrulama penceresi | 3600 |
| Eşleşen toplam pencere | 4680 |
| Karşılaştırılan metrik alanı | 187200 |
| Birebir eşleşen alan | 187199 |
| Tolerans dahilindeki fark | 1 |
| Beklenmeyen farklılık | 0 |
| Eksik pencere | 0 |
| Fazladan pencere | 0 |
| UTC alanı null olan tarihsel kayıt | 4680 |

Tek sayısal fark avg_occupancy_pct alanında oluşan
5.551115123125783e-17 büyüklüğündeki kayan nokta farkıdır.

Mutlak ve bağıl tolerans 1e-12 olarak korunmuştur.

Nihai metrik regresyon testi başarılıdır.

### 11.5. Nihai yoğunluk regresyonu

| Kontrol | Sonuç |
|---|---:|
| Karşılaştırılan pencere | 4680 |
| Yoğunluk seviyesi karşılaştırması | 14040 |
| Sınıflandırma farklılığı | 0 |
| Yoğunluk seviyesi farklılığı | 0 |
| Karşılaştırılan grup | 39 |
| Karşılaştırılan grup özeti | 117 |
| Grup özeti farklılığı | 0 |

Dondurulmuş ve güncel karar konfigürasyonlarının
SHA256 bütünlüğü doğrulanmıştır.

Nihai yoğunluk regresyon testi başarılıdır.

## 12. Sınırlamalar ve ortak entegrasyon

- K3 adaptif kontrolü mevcut kalibrasyon politikası gereği kapalıdır.
- Karar motoru durumu bellekte tutulur.
- Aynı aktif deneyin otomatik yeniden başlatılması desteklenmez.
- Geri bildirim kaybolduğunda bekleyen komut otomatik olarak yeniden gönderilmez.
- Kafka topic'leri arasında küresel mesaj sıralaması garanti edilmez.
- Eski veya sırası geçmiş metrikler yeni karar üretmez.
- Gerçek SUMO uygulama sonuçları ortak entegrasyonda doğrulanmalıdır.
- Nihai Docker Compose, ClickHouse ve Grafana entegrasyonu ortak çalışma kapsamındadır.
- Gerçek uçtan uca gecikme ve sabit/adaptif performans karşılaştırmaları henüz bu testlerle doğrulanmış değildir.

## 13. Sonuç

Bağımsız adaptif karar motoru, yoğunluk sınıflandırması,
Kafka komut ve geri bildirim iletişimi, Docker çalıştırma
altyapısı ve yeniden başlatma koruması geliştirilmiştir.

Birim testleri, izole Kafka entegrasyon testleri ve nihai
Spark/yoğunluk regresyon testleri başarılıdır.

Gerçek simülasyonla uçtan uca doğrulama ortak entegrasyon
aşamasında tamamlanacaktır.
