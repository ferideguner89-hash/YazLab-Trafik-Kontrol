# SUMO, Storage ve Grafana Kurulum Kilavuzu

## Bilesenler

- SUMO ve TraCI trafik simulasyonu
- Kafka 3.9.1
- ClickHouse 26.8.61.11
- Grafana 13.4.0
- Python 3.12 tabanli Storage Consumer
- confluent-kafka 2.12.1

## Docker servislerini baslatma

Proje kok dizininde:

    docker compose -f docker-compose.yml -f docker-compose.storage.yml -f docker-compose.grafana.yml up -d --build

Bu komut Kafka, ClickHouse, Grafana ve dort Storage Consumer
servisini baslatir.

Kafka topic ve ClickHouse tablo kurulumlari otomatik yapilir.
Grafana veri kaynagi ve dashboard provisioning ile yuklenir.

Spark ve Decision servisleri data-pipeline tarafindan saglanir.
Bu komut tek basina ortak projenin tamamini baslatmaz.

## Erisim adresleri

- Kafka: localhost:9092
- Docker ici Kafka: kafka:29092
- ClickHouse: http://localhost:8123
- Grafana: http://localhost:3000/d/traffic-control

## Ortam degiskenleri

- CLICKHOUSE_PASSWORD
- GRAFANA_ADMIN_PASSWORD
- GRAFANA_CLICKHOUSE_PASSWORD
- STORAGE_METRICS_GROUP_ID
- STORAGE_SIGNALS_GROUP_ID
- STORAGE_EVENTS_GROUP_ID
- STORAGE_DENSITY_GROUP_ID

Varsayilan parolalar yalnizca yerel gelistirme icindir.
Mevcut kurulumda consumer grup kimlikleri korunmalidir.

## Veri akislari

| Kafka topic | ClickHouse tablosu |
|---|---|
| traffic.metrics | traffic_metrics |
| traffic.density | traffic_density |
| signals.raw | signal_states |
| control.events | control_events |

Storage Consumer kayitlari dogrular, toplu INSERT yapar
ve basarili kayittan sonra Kafka offset commit eder.

Tekrar teslim edilen kayitlar ReplacingMergeTree ve FINAL
sorgulari ile mantiksal olarak tekillestirilir.

## Nihai deneyler

Birlesik sistem dogrulandiktan sonra:

    python -u simulation/aydin/nihai_deney_calistir.py

Senaryolar: S1, S2, S3
Seed degerleri: 42, 43, 44
Modlar: fixed, adaptive
Simulasyon suresi: 3600 saniye
Toplam: 18 deney

Deney calistiricisi icin ortam degiskenleri:

- EXPERIMENT_DECISION_IMAGE
- EXPERIMENT_DOCKER_NETWORK
- EXPERIMENT_KAFKA_CONTAINER
- EXPERIMENT_CLICKHOUSE_CONTAINER
- EXPERIMENT_INTERNAL_BOOTSTRAP
- EXPERIMENT_DECISION_STATE_VOLUME
- KAFKA_BOOTSTRAP_SERVERS

Nihai Decision imaji ortak sistem kurulumunda belirlenmelidir.
Python tarafinda ortam degiskenleri ayrica tanimlanmalidir.

Deney sonuclari simulation/aydin/results altinda tutulur.
Basarili manifest kayitlari tekrar calistirilmaz.
Kod veya deney kosullari degisirse eski sonuclar yeniden
degerlendirilmelidir.

## Dogrulanan entegrasyon testi

Run ID: 5b8535c8-d394-4cf9-b9f0-b59418be5bbb

- S2, seed 42, adaptive, 900 saniye
- 4860 ham trafik kaydi
- 90 metrik kaydi
- 90 yogunluk kaydi
- 1800 sinyal kaydi
- 1 kontrol olayi
- 30/30 senkronizasyon bariyeri
- K1 alternatif sinyal plani 811. saniyede uygulandi
- ClickHouse toplam 1981 kayit
- Izole Docker otomatik restart testi basarili
- Metrics Consumer yeniden baglanti testi basarili

Bu test nihai performans deneylerine dahil degildir.

## Veri guvenligi

Mevcut Kafka ve ClickHouse volume'leri silinmemelidir.
docker compose down -v komutu kullanilmamalidir.

## Birlesme sonrasi yapilacaklar

- Ortak Docker Compose yapilandirmasinin birlestirilmesi
- Temiz ortamda uctan uca kurulum testi
- Nihai performans gostergelerinin tamamlanmasi
- Fixed ve adaptive deneylerin karsilastirilmasi
- Rapor tablolari ve grafiklerin hazirlanmasi
