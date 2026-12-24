# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

**Kocaeli Üniversitesi | Teknoloji Fakültesi | Bilişim Sistemleri Mühendisliği**

**Yazılım Geliştirme – I | Proje II | 2026–2027 Güz**

18 nihai karşılaştırma deneyi başarıyla tamamlanmıştır.
Adaptif kontrol, yoğunluk senaryolarında sabit zamanlı
kontrole göre bekleme süresi, kuyruk uzunluğu ve seyahat
süresinde iyileşme sağlamıştır. Sistemin veri akışı,
otomatik sinyal planı uygulaması ve ikinci bilgisayarda
temiz kurulum süreci doğrulanmıştır.

## 1. Amaç ve kapsam

Bu proje, Aydın ilinden OpenStreetMap ile elde edilen gerçek bir yol ağı üzerinde, birbirini etkileyen üç bağlantılı kavşağın (K1, K2, K3) sinyal planlarını trafik yoğunluğuna göre uyarlayan gerçek zamanlı büyük veri tabanlı bir kontrol sistemidir. Amaç, sabit zamanlı kontrolün değişen trafik koşullarına uyum sağlama konusundaki sınırlamalarını azaltmak; bekleme süresi, kuyruk uzunluğu ve seyahat süresini iyileştirmektir.

SUMO ve TraCI üzerinden üretilen trafik verileri Apache Kafka aracılığıyla Spark Structured Streaming'e aktarılır. Hesaplanan göstergeler bağımsız karar servisinde değerlendirilir ve seçilen sinyal planı güvenli faz geçişleriyle uygulanır. Sonuçlar ClickHouse'ta saklanır ve Grafana üzerinden görselleştirilir.

Sabit zamanlı ve eşik tabanlı adaptif kontrol; normal trafik, ani yoğunluk artışı ve yan yol yoğunluğu senaryolarında aynı koşullarda karşılaştırılmıştır. Trafik performansı, kontrol gecikmesi, veri işleme hızı ve akış sürekliliği değerlendirilmiştir. Docker Compose tabanlı modüler mimari, yeniden kurulumu ve farklı trafik ağlarına uyarlanmayı destekler.


**İçindekiler:** [Mimari](#sistem-mimarisi) · [Kontrol mantığı](#adaptif-kontrol-mantığı) · [Senaryolar](#trafik-ağı-ve-senaryolar) · [Kurulum](#kurulum-ve-çalıştırma) · [Deneyler](#deneylerin-çalıştırılması) · [Testler](#testler) · [Sonuçlar](#deney-sonuçları) · [Kurulum doğrulaması](#ikinci-bilgisayarda-kurulum-doğrulaması) · [Proje yapısı](#proje-yapısı) · [Sınırlamalar](#bilinen-sınırlamalar) · [Kaynaklar](#kaynaklar)

## 2. Sistem mimarisi
```mermaid
flowchart TD
    OSM[OpenStreetMap] --> NET[Aydın SUMO Yol Ağı]
    SC[S1 Normal / S2 Ani Yoğunluk / S3 Yan Yol Yoğunluğu] --> S
    NET --> S[SUMO / TraCI]

    S --> PR[Python Kafka Producer]
    PR -->|traffic.raw| K[(Apache Kafka)]

    subgraph Docker["Docker Compose Servis Altyapısı"]
        K -->|traffic.raw| P[Spark Structured Streaming]
        P -->|traffic.metrics| K
        K -->|traffic.metrics| D[Eşik Tabanlı Karar Servisi]
        D -->|traffic.density| K
        D -->|control.commands| K

        K -->|Metrik, yoğunluk, sinyal ve kontrol olayları| C[Storage Consumer Servisleri]
        C --> H[(ClickHouse)]
        H --> G[Grafana Dashboard]
    end

    K -->|control.commands| T[TraCI Kontrol Mekanizması]
    T --> U[Güvenli Sinyal Planı Uygulaması]
    U --> S
    S -->|signals.raw / control.events| K

    classDef input fill:#e0f2fe,stroke:#0369a1,color:#0c4a6e
    classDef process fill:#dbeafe,stroke:#2563eb,color:#1e3a8a
    classDef control fill:#fef3c7,stroke:#d97706,color:#78350f
    classDef storage fill:#dcfce7,stroke:#16a34a,color:#14532d

    class OSM,NET,SC input
    class S,PR,K,P process
    class D,T,U control
    class C,H,G storage
```

SUMO/TraCI veri üretir, Spark pencere tabanlı göstergeleri hesaplar, ayrı karar servisi sinyal planını seçer. TraCI komutu güvenli biçimde uygulayıp Kafka'ya geri bildirir; böylece kapalı çevrim kontrol sağlanır. ClickHouse depolama, Grafana görselleştirme katmanıdır. SUMO/TraCI ana bilgisayarda, diğer temel servisler Docker Compose altında çalışır.

| Topic | Üreten | ClickHouse tablosu |
|---|---|---|
| `traffic.raw` | SUMO/TraCI |	— (Spark analiz girdisi) |
| `traffic.metrics` | Spark | `traffic_metrics` |
| `traffic.density` | Karar servisi | `traffic_density` |
| `signals.raw` | SUMO/TraCI | `signal_states` |
| `control.commands` | Karar servisi |— (TraCI kontrol girdisi)|
| `control.events` | SUMO/TraCI | `control_events` |

Her topic üç partition'lıdır. Storage consumer'lar başarılı INSERT sonrasında offset commit eder. Tekrar teslim edilen kayıtlar `ReplacingMergeTree` ve `FINAL` ile tekilleştirilir.

**Teknolojiler:** Python, SUMO/TraCI, Apache Kafka 3.9.1, Spark 3.5.3 (Docker içinde Python 3.11, Java 17), ClickHouse 26.8.61.11, Grafana 13.4.0, Docker Compose, Git.

## 3. Adaptif kontrol mantığı

Eşik tabanlı kontrol, ölçülen trafik durumuna göre önceden tanımlanmış sinyal planları arasında geçiş yapar.

### Yoğunluk sınıflandırması

- Simülasyon adımı: 1 saniye
- Veri toplama aralığı: 5 saniye
- Metrik hesaplama penceresi: 30 saniye
- Pencere başına ölçüm sayısı: 6

Kuyruk uzunluğu, doluluk oranı ve duran araç sayısı, kavşak geneli ve hedef yaklaşım için ayrı ayrı değerlendirilir. En az iki gösterge yüksek eşiği sağlıyorsa HIGH, aksi halde en az iki gösterge orta veya yüksek eşiği sağlıyorsa MEDIUM, diğer durumlarda LOW sınıfı seçilir.

### Karar mekanizması

- Kavşak ve hedef yaklaşım yoğunluğu üç ardışık pencerede
  yüksek olduğunda alternatif sinyal planı seçilir (BOTH_HIGH).
- Her iki yoğunluk üç ardışık pencerede düşük olduğunda
  varsayılan sinyal planına dönülür (BOTH_LOW).
- Diğer yoğunluk durumlarında mevcut sinyal planı korunur.
- Plan değişiklikleri arasında en az 180 simülasyon saniyesi bulunmalıdır.
- Kontrol komutlarının geçerlilik süresi 120 simülasyon saniyesidir.
- Sinyal planı güvenli döngü sınırında değiştirilir.
- Sinyal döngüsü 90 saniye, sarı faz süresi 6 saniyedir.
- Aynı kavşakta aynı anda yalnızca bir bekleyen komut bulunabilir.
- Plan uygulaması `applied` geri bildirimiyle doğrulanır.

Ardışık pencere koşulu, yüksek/düşük eşikler arasındaki hysteresis ve minimum kontrol aralığı, kısa süreli yoğunluk değişimlerinden kaynaklanan gereksiz plan geçişlerini azaltır. Kontrol komutları yalnızca adaptif modda, ilgili deney ve kavşak için kontrol etkin olduğunda üretilir.

```mermaid
flowchart TD
    A[Trafik metrikleri] --> B[Kavşak ve yaklaşım yoğunluğunu hesapla]
    B --> C{Yoğunluk durumu}

    C -->|BOTH_HIGH| D{3 ardışık pencere?}
    C -->|BOTH_LOW| E{3 ardışık pencere?}
    C -->|Diğer durumlar| F[Mevcut planı koru]

    D -->|Evet| G[Alternatif planı seç]
    E -->|Evet| H[Varsayılan planı seç]

    D -->|Hayır| F
    E -->|Hayır| F

    G --> I{Kontrol koşulları uygun mu?}
    H --> I

    I -->|Hayır| F
    I -->|Evet| J[Kontrol komutu üret]
    J --> K[Güvenli sinyal planı geçişi]
    K --> L[Kontrol geri bildirimi]

    classDef process fill:#dbeafe,stroke:#2563eb,color:#1e3a8a
    classDef decision fill:#fef3c7,stroke:#d97706,color:#78350f
    classDef action fill:#dcfce7,stroke:#16a34a,color:#14532d
    classDef neutral fill:#f1f5f9,stroke:#64748b,color:#334155

    class A,B process
    class C,D,E,I decision
    class G,H,J,K,L action
    class F neutral
```

### Kavşaklar ve sinyal planları

| Kavşak | Ölçüm şeridi | TLS sayısı | Varsayılan plan | Alternatif plan | Öncelik |
|---|---:|---:|---|---|---|
| K1 | 12 | 4 | `fixed_offset45` | `k1_ana_yol_aday10` | Ana yol |
| K2 | 9 | 4 | `fixed_offset45` | `k2_yan_yol_aday10` | Yan yol |
| K3 | 6 | 2 | `fixed_offset45` | `k3_yan_yol_aday10` | Yan yol |
| **Toplam** | **27** | **10** | — | — | — |

### Yoğunluk eşik değerleri

**Kavşak geneli yoğunluk eşikleri**

| Kavşak | Kuyruk (m) Orta / Yüksek | Doluluk (%) Orta / Yüksek | Duran araç Orta / Yüksek |
|---|---:|---:|---:|
| K1 | 10 / 30 | 3 / 8 | 2 / 6 |
| K2 | 7 / 20 | 3 / 10 | 1,5 / 5 |
| K3 | 8 / 15 | 4 / 8 | 1,5 / 2,5 |

**Hedef yaklaşım yoğunluk eşikleri**

| Kavşak | Kuyruk (m) Orta / Yüksek | Doluluk (%) Orta / Yüksek | Duran araç Orta / Yüksek |
|---|---:|---:|---:|
| K1 | 8 / 25 | 6 / 15 | 2 / 5 |
| K2 | 5 / 15 | 6 / 20 | 1 / 4 |
| K3 | 8 / 15 | 12 / 25 | 2 / 4 |

K1 ve K2 eşikleri aday (`candidate`), K3 eşikleri geçici (`provisional`) statüdedir. Üç kavşak da adaptif kontrol için yapılandırılmıştır. Eşikler ve kontrol parametreleri yapılandırma dosyalarından yönetilir.

**İlgili dosyalar:**

- [Karar sistemi yapılandırması](config/decision_config.json)
- [Sinyal planı kataloğu](config/sinyal_plan_katalogu_v2.json)
- [Adaptif karar sistemi dokümanı](docs/adaptif_karar_sistemi.md)
- [Yoğunluk kalibrasyon raporu](docs/calibration/yogunluk_kalibrasyon_raporu.md)

## 4. Trafik ağı ve senaryolar

Simülasyon ağı Aydın ilinden OpenStreetMap ile alınan gerçek yol geometrisinden oluşturulmuştur. SUMO ağında birbirini etkileyen K1, K2 ve K3 kavşakları izlenmektedir. Trafik talebi gerçek sayım verisi değil, kontrollü ve tekrarlanabilir sentetik araç akışlarıdır.

| Ağ ve ölçüm özelliği | Değer |
|---|---:|
| Ağ düğümü / yol bağlantısı (edge) | 1.005 / 2.483 |
| Ağdaki toplam şerit | 2.614 |
| Ağdaki trafik ışığı sistemi (TLS) | 33 |
| İzlenen kavşak / TLS | 3 / 10 |
| Kontrol edilen / ölçülen şerit | 29 / 27 |

| Senaryo | Trafik talebi | Araç / deney | Rota dosyası |
|---|---|---:|---|
| S1 – Normal trafik | Temel trafik durumu | 58 | [s1_normal.rou.xml](simulation/aydin/s1_normal.rou.xml) |
| S2 – Ani yoğunluk | Ana yönde talep artışı | 108 | [s2_ani_yogunluk.rou.xml](simulation/aydin/s2_ani_yogunluk.rou.xml) |
| S3 – Yan yol yoğunluğu | Yan yoldan yüksek katılım | 108 | [s3_yan_yol_yogunlugu.rou.xml](simulation/aydin/s3_yan_yol_yogunlugu.rou.xml) |

Harita ve ağ: [OpenStreetMap verisi](simulation/aydin/aydin.osm), [SUMO yol ağı](simulation/aydin/aydin.net.xml). Kavşakların ortak ölçüm tanımları [config/ortak_olcum_tanimi.json](config/ortak_olcum_tanimi.json) dosyasındadır.

Her senaryo, seed 42, 43 ve 44 ile hem sabit zamanlı (`fixed`) hem adaptif (`adaptive`) kontrol altında 3600 simülasyon saniyesi boyunca çalıştırılmıştır. Karşılaştırılan yöntemlerde yol ağı, rota dosyası, seed, simülasyon süresi ve başlangıç koşulları aynıdır. Toplam 18 başarılı karşılaştırma deneyi değerlendirilmiştir.

## 5. Kurulum ve çalıştırma


Komutlar Windows PowerShell içindir. SUMO, TraCI ve deney çalıştırıcısı ana bilgisayarda çalışır. Adımlar ikinci bilgisayarda temiz kurulum ve adaptif pilot ile doğrulanmıştır; bkz. [kurulum doğrulaması](#ikinci-bilgisayarda-kurulum-doğrulaması).

### 1. Ön koşullar

| Bileşen | Test edilen sürüm |
|---|---|
| İşletim sistemi | Windows 11 64-bit |
| Git | 2.45.1 |
| Python | 3.12.0 |
| SUMO | 1.28.0 |
| TraCI | API 22 |
| Docker Engine | 29.10.1 |
| Docker Compose | 5.8.1 |
| Confluent Kafka Python | 2.8.0 |

Kurulum öncesinde aşağıdaki koşullar sağlanmalıdır:

- Docker Desktop çalışır durumda olmalıdır.
- Docker Linux container modunda kullanılmalıdır.
- İlk kurulum için internet bağlantısı bulunmalıdır.
- 9092, 8123 ve 3000 portları kullanılabilir olmalıdır.
- Docker servisleri, SUMO ve deney çıktıları için yeterli
  RAM ve disk alanı bulunmalıdır.

**Başarıyla test edilen donanım ortamı:**

| Kaynak | Değer |
|---|---|
| İşlemci | Intel Core i5-13500H |
| Fiziksel / mantıksal işlemci | 12 / 16 |
| RAM | 15,65 GB |
| Docker bellek kapasitesi | 7,582 GiB |
| Başlangıçtaki boş disk alanı | 65,48 GB |

Bunlar asgari gereksinimler değil, test edilen bilgisayarın özellikleridir.

### 2. Depo ve Python ortamı

Depoyu klonlayın, sanal ortamı oluşturun ve bağımlılığı yükleyin:

```powershell
git clone https://github.com/ferideguner89-hash/YazLab-Trafik-Kontrol.git
cd YazLab-Trafik-Kontrol
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install confluent-kafka==2.8.0
```

SUMO ortam değişkenlerini tanımlayın:

```powershell
$env:SUMO_HOME = 'C:\Program Files (x86)\Eclipse\Sumo'
$env:Path = "$env:SUMO_HOME\bin;$env:Path"
$env:PYTHONPATH = "$env:SUMO_HOME\tools"
```

`SUMO_HOME` değeri, SUMO'nun bilgisayardaki gerçek kurulum
konumuna göre düzenlenmelidir. Bu ortam değişkenleri mevcut
PowerShell oturumu için geçerlidir.

Kurulumun doğruluğunu kontrol edin:

```powershell
sumo --version

.\.venv\Scripts\python.exe -c "import traci, confluent_kafka; print('OK')"
```

### 3. Docker servislerini başlatma

Üç Compose dosyasını ve `spark` profilini birlikte kullanın:

```powershell
$composeArgs = @(
    '-p', 'yazlab-trafik-kontrol',
    '-f', 'docker-compose.yml',
    '-f', 'docker-compose.storage.yml',
    '-f', 'docker-compose.grafana.yml',
    '--profile', 'spark'
)

docker compose @composeArgs config --quiet
if ($LASTEXITCODE -ne 0) { throw "Docker Compose yapilandirmasi gecersiz." }
docker compose @composeArgs up -d --build
```

### 4. Servis durumlarının kontrolü

```powershell
docker compose @composeArgs ps -a

docker compose @composeArgs logs --tail 50 spark

docker compose @composeArgs logs --tail 50 decision
```

Başarılı kurulum sonrasında beklenen servis durumları:

| Servis | Beklenen durum |
|---|---|
| Kafka | Healthy |
| Kafka Init | Exited (0) |
| Spark, Decision | Running |
| ClickHouse | Healthy |
| ClickHouse Init | Exited (0) |
| Storage Metrics, Density, Signals, Events | Running |
| Grafana | Running |

Kafka topic'leri ve ClickHouse tabloları başlangıç
servisleri tarafından otomatik olarak oluşturulur.
Grafana veri kaynağı ve dashboard yapılandırması otomatik yüklenir.

### Kurulum notları

- Nihai deney çalıştırıcısının varsayılan Docker ağı
  `yazlab-trafik-kontrol_default` değeridir.
- Farklı bir Compose proje adı kullanıldığında
  `EXPERIMENT_DOCKER_NETWORK` ve gerekli diğer
  `EXPERIMENT_*` ortam değişkenleri uyarlanmalıdır.
- Sabit container adları nedeniyle mevcut kurulumlarla
  isim veya port çakışması oluşabilir.
- Spark ilk başlatmada gerekli bağımlılıkları indirebilir.
  Servisin yalnızca `Up` durumda olması yeterli değildir;
  akışın başladığı loglardan doğrulanmalıdır.
- `replay` profili canlı deneyler için gerekli değildir.

## 6. Deneylerin çalıştırılması

Çalıştırıcı her deney için kendi karar container'ını açar. Docker servisleri hazır olduktan sonra genel karar servisini durdurun ve aşağıdaki seçeneklerden birini çalıştırın:

```powershell
docker compose @composeArgs stop decision

# Tek deney
.\.venv\Scripts\python.exe -u simulation/aydin/nihai_deney_calistir.py --scenario S2 --seed 42 --mode adaptive

# Alternatif: 18 deneyin tamamı
.\.venv\Scripts\python.exe -u simulation/aydin/nihai_deney_calistir.py
```

- Başarılı deneyin sonunda `EXPERIMENT PASSED: <run_id>` yazar.
- Her 3600 saniyelik başarılı deneyde beklenen kayıtlar: 19.440 ham trafik, 7.200 sinyal, 360 metrik ve 360 yoğunluk kaydı.
- Çıktılar `simulation/aydin/results/` altındadır. Başarılı deneyler manifest sayesinde tekrar çalıştırılmaz.
- Deneyleri aynı anda başlatmayın. Raporlanan 18 deney yaklaşık 6,66 saat sürdü.

### İzleme

| Servis | Adres | Yerel kimlik |
|---|---|---|
| Grafana | http://localhost:3000/d/traffic-control | `admin` / `traffic_grafana_dev` |
| ClickHouse | http://localhost:8123 | `traffic_user` / `traffic_local_dev` |

Kimlik bilgileri yerel geliştirme varsayılanlarıdır; gerçek dağıtımda değiştirilmelidir.

## 7. Grafana Dashboard ve görselleştirme

Grafana dashboard, üç kavşağın yoğunluk durumu, aktif sinyal planı, kuyruk uzunluğu, bekleme süresi, hız, doluluk, kontrol olayları, uçtan uca gecikme, metrik üretim hızı ve veri sürekliliğini gösteren 10 panelden oluşmaktadır.

Aşağıdaki ekran görüntüleri, tamamlanmış **S3 / seed 44 / adaptive** deneyinin ClickHouse'ta saklanan verilerinden alınmıştır; canlı olarak yeniden başlatılmış bir simülasyona ait değildir.

| Deney bilgisi | Değer |
|---|---|
| Run ID | `dc0ee522-0c23-475a-80a9-fb9fe56b4051` |
| Dashboard tarih aralığı (UTC) | 23 Aralık 2026, 18:54:35–19:35:09 |
| Ham trafik kaydı | 19.440 |
| Trafik metriği / yoğunluk kaydı | 360 / 360 |
| Geçersiz kayıt | 0 |
| Metrik bütünlüğü | %100 |
| Uygulanan kontrol olayı | 2/2 |
| Ortalama / maksimum kontrol gecikmesi | 19,322 / 33,499 s |
| Veri sürekliliği | Başarılı |

#### Yoğunluk durumu ve aktif sinyal planları

![Yoğunluk ve aktif sinyal planları](docs/grafana_ekran_goruntuleri/01_yogunluk_ve_sinyal_planlari.png)

Son ölçüm penceresinde üç kavşak da düşük yoğunlukta ve varsayılan sinyal planındadır.

#### Kontrol olayları ve uçtan uca gecikme

![Kontrol olayları ve gecikme](docs/grafana_ekran_goruntuleri/03_kontrol_olaylari_ve_gecikme.png)

K2, 721. simülasyon saniyesinde `k2_yan_yol_aday10` planına geçmiş, 2431. saniyede `fixed_offset45` planına dönmüştür. İki kontrol olayı da uygulanmıştır.

Diğer dashboard görünümleri: [trafik göstergeleri](docs/grafana_ekran_goruntuleri/02_trafik_gostergeleri.png) ve [veri akışı sürekliliği](docs/grafana_ekran_goruntuleri/04_veri_akisi_surekliligi.png). Her kavşakta 120 geçerli metrik ve 120 geçerli yoğunluk penceresi vardır. Metrik üretim hızı 10 saniyelik aralıklarla hesaplanır; sıfır değerleri tek başına veri kaybını göstermez. Bu gösterge ham trafik verisinin işlenme hızından farklıdır.

**Deney kayıtları:** [Sistem deney sonuçları](docs/nihai_deney_sonuclari/sistem_deney_sonuclari.csv) · [Kontrol olayları](docs/nihai_deney_sonuclari/kontrol_olaylari.csv)

### Sistemin durdurulması

```powershell
docker compose @composeArgs stop
```

`stop` verileri korur. Kafka ve ClickHouse volume'lerini silmemek için `docker compose down -v` kullanmayın.

## 8. Testler

Docker ve SUMO gerektirmeyen testlerden örnekler:

```powershell
.\.venv\Scripts\python.exe -m unittest services.decision.decision_engine_test services.decision.density_test services.decision.density_message_test
.\.venv\Scripts\python.exe services/spark/spark_config_test.py
.\.venv\Scripts\python.exe simulation/aydin/kontrol_komut_dogrulama_test.py
```

Güvenli plan geçişi testleri SUMO, Spark metrik testleri PySpark, Kafka entegrasyon testleri çalışan bir Kafka gerektirir.

### Tarihsel kalibrasyon testleri

Seed 42 dondurulmuş yapılandırması ve politikası [docs/calibration/](docs/calibration/) altında saklanır. Eski `validation_analysis_test` proje dışındaki `YazLab-Kalibrasyon-Sonuclar` klasörünü arar; ayrıca tarihsel yapılandırmada K3 kontrolü kapalı, nihai yapılandırmada açıktır.

Aşağıdaki komut tarihsel dosya yollarını geçici olarak yönlendirir. SHA-256 ve politika kontrolleri korunur, yapılandırma eşitliği tarihsel dosyaya göre sınanır. Kaynak kodu değiştirilmez.

<details>
<summary>Tarihsel kalibrasyon testlerini çalıştırma</summary>

```powershell
@'
import unittest
from pathlib import Path
from unittest.mock import patch
from services.decision import validation_analysis as v

base = Path("docs/calibration").resolve()
frozen = base / "decision_config_frozen_seed42.json"
policy = base / "validation_policy_seed42.json"

print("Expected hash:", v.EXPECTED_CONFIG_HASH)
print("Frozen hash:", v.sha256_file(frozen))
print("Current hash:", v.sha256_file(v.CURRENT_CONFIG_PATH))

with patch.multiple(
    v,
    CONFIG_PATH=frozen,
    POLICY_PATH=policy,
    CURRENT_CONFIG_PATH=frozen
):
    suite = unittest.defaultTestLoader.loadTestsFromName(
        "services.decision.validation_analysis_test"
    )
    result = unittest.TextTestRunner(verbosity=2).run(suite)

raise SystemExit(0 if result.wasSuccessful() else 1)
'@ | .\.venv\Scripts\python.exe -
```

</details>

**24 Aralık 2026:** Sistem Python 3.14 ile (`python -`) 43/43 test başarılı, çıkış kodu 0. Sanal ortam komutu ayrıca sınanmamıştır. Sonuç tarihsel yapılandırmaya aittir; nihai yapılandırmanın eşitliğini veya ham kalibrasyon deneylerinin tekrarlandığını göstermez.
## 9. Deney sonuçları

Üç senaryo, üç seed ve iki kontrol yöntemiyle gerçekleştirilen 18 başarılı deneyin sonuçları aşağıda verilmiştir. İkinci bilgisayardaki 900 saniyelik pilot bu performans karşılaştırmasına dahil edilmemiştir.

### Trafik performansı

Üç seed üzerinden hesaplanan senaryo ortalamalarına göre adaptif kontrolün sabit zamanlı kontrole kıyasla yüzdesel değişimi:

| Performans metriği | S1 – Normal trafik | S2 – Ani yoğunluk | S3 – Yan yol yoğunluğu |
|---|---:|---:|---:|
| Bekleme süresinde azalma | %0 | %50,54 | %22,51 |
| Kuyruk uzunluğunda azalma | %0 | %46,31 | %19,90 |
| Seyahat süresinde azalma | %0 | %34,78 | %16,70 |
| Ortalama hız artışı | %0 | %14,94 | %3,63 |
| Duruş sayısında azalma | %0 | %41,36 | %23,41 |
| Throughput artışı | %0 | %0 | %0 |

![Yüzdesel performans karşılaştırması](docs/nihai_deney_sonuclari/grafikler/06_yuzdesel_iyilesme.png)

Grafik, kuyruk uzunluğu dışındaki beş trafik performansı metriğini gösterir. Kuyruk uzunluğu ayrı olarak değerlendirilmiştir. Azalması istenen metriklerde iyileşme `(fixed - adaptive) / fixed × 100`, artması istenen metriklerde ise `(adaptive - fixed) / fixed × 100` ile hesaplanır.

### Sistem performansı

| Sistem göstergesi | Sonuç |
|---|---:|
| Başarılı deney / toplam girişim | 18 / 19 |
| İşlenen ham trafik kaydı | 349.920 |
| Trafik metriği / yoğunluk kaydı | 6.480 / 6.480 |
| Geçersiz kayıt / tanımlanamayan şerit kaydı | 0 / 0 |
| Metrik bütünlüğü | %100 |
| Veri sürekliliği | 18/18 |
| Genel ham veri işleme hızı | 14,59 kayıt/s |
| Uygulanan kontrol olayı (toplam; K1 / K2 / K3) | 12; 6 / 6 / 0 |
| Uçtan uca kontrol gecikmesi (min / ort / maks) | 5,145 / 22,886 / 33,499 s |

Genel ham veri işleme hızı, toplam ham kayıt sayısının başarılı deneylerin toplam gerçek çalışma süresine bölünmesiyle hesaplanmıştır; Spark'ın azami kapasitesi değildir. Kontrol gecikmeleri uygulanan 12 kontrol olayına aittir. Bir deney Kafka offset zaman aşımı nedeniyle tamamlanamamış, tekrarında başarılı olmuş ve başarısız girişim performans istatistiklerine dahil edilmemiştir.

### Kuyruk uzunluğu ve K3 tetikleme doğrulaması

Kuyruk analizi, 18 deneyde üç kavşaktan elde edilen 6.480 metrik kaydına dayanır (her deney ve kavşak için 120 pencere). Aşağıdaki değerler üç seed ve üç kavşağın eşit ağırlıklı ortalamalarıdır.

| Senaryo | Sabit kontrol (m) | Adaptif kontrol (m) | Azalma |
|---|---:|---:|---:|
| S1 | 0,843 | 0,843 | %0 |
| S2 | 12,448 | 6,683 | %46,31 |
| S3 | 9,168 | 7,343 | %19,90 |

[Kuyruk uzunluğu karşılaştırma grafiği](docs/nihai_deney_sonuclari/grafikler/11_kuyruk_uzunlugu.png).

K3 için incelenen 18 deneyde toplam 2.160 geçerli pencere bulunur. Kavşak geneli ve hedef yaklaşım yoğunluğunun aynı anda yüksek olduğu pencere sayısı sıfırdır. Bu nedenle üç ardışık `BOTH_HIGH` pencere koşulu oluşmamış ve adaptif deneylerde otomatik plan değişikliği gerçekleşmemiştir. K3 alternatif planı ayrı testlerde sınanmış olsa da nihai deneylerde gerçek SUMO verisine bağlı otomatik geçiş uçtan uca doğrulanmamıştır.

### Sonuçların değerlendirilmesi

S1'de iki yöntem aynı performansı göstermiş, S2 ve S3'te adaptif kontrol bekleme, kuyruk ve seyahat sürelerini azaltmıştır. Throughput değişmemiştir. Genel iyileşmeye rağmen S2'de K2 ve S3'te K3'ün kuyruk uzunluğu artmıştır; sonuçlar yerel trafik etkilerinin ayrıca değerlendirilmesi gerektiğini göstermektedir.

### Deney verileri ve analiz dosyaları

| Dosya | İçerik |
|---|---|
| [trafik_deney_sonuclari.csv](docs/nihai_deney_sonuclari/trafik_deney_sonuclari.csv) | Deney bazlı trafik performansı |
| [trafik_seed_karsilastirmasi.csv](docs/nihai_deney_sonuclari/trafik_seed_karsilastirmasi.csv) | Seed bazlı karşılaştırmalar |
| [trafik_senaryo_ortalamalari.csv](docs/nihai_deney_sonuclari/trafik_senaryo_ortalamalari.csv) | Senaryo ortalamaları ve yüzdesel değişimler |
| [sistem_deney_sonuclari.csv](docs/nihai_deney_sonuclari/sistem_deney_sonuclari.csv) | Sistem performansı ve veri bütünlüğü |
| [kontrol_olaylari.csv](docs/nihai_deney_sonuclari/kontrol_olaylari.csv) | Kontrol olayları ve gecikmeler |
| [kuyruk_deney_sonuclari.csv](docs/nihai_deney_sonuclari/kuyruk_deney_sonuclari.csv) | 54 kavşak bazlı sonuç |
| [kuyruk_senaryo_karsilastirmasi.csv](docs/nihai_deney_sonuclari/kuyruk_senaryo_karsilastirmasi.csv) | 12 kuyruk karşılaştırması |
| [k3_tetikleme_dogrulamasi.csv](docs/nihai_deney_sonuclari/k3_tetikleme_dogrulamasi.csv) | 18 deney için K3 doğrulaması |
| [deney_kanitlari.zip](docs/nihai_deney_sonuclari/deney_kanitlari.zip) | Nihai deney kanıtları |
| [Grafikler](docs/nihai_deney_sonuclari/grafikler/) | 11 trafik ve sistem performansı grafiği |

Analiz dosyaları [docs/nihai_deney_sonuclari/](docs/nihai_deney_sonuclari/) klasöründe, analiz betikleri ise [simulation/aydin/](simulation/aydin/) altında bulunmaktadır.

### Sonuçları yeniden analiz etme

Arşivi yalnızca boş bir `results` klasörüne açın:

```powershell
.\.venv\Scripts\python.exe -m pip install -r simulation/aydin/requirements-analysis.txt
$resultsPath = 'simulation/aydin/results'
if ((Test-Path $resultsPath) -and (Get-ChildItem $resultsPath -Force)) {
    throw "results klasoru bos degil. Mevcut verileri koruyun."
}
Expand-Archive -LiteralPath 'docs/nihai_deney_sonuclari/deney_kanitlari.zip' -DestinationPath $resultsPath
.\.venv\Scripts\python.exe simulation/aydin/nihai_trafik_analizi.py
.\.venv\Scripts\python.exe simulation/aydin/nihai_sistem_analizi.py
.\.venv\Scripts\python.exe simulation/aydin/nihai_grafik_analizi.py
```

Kuyruk analizi diğer analizlerden farklı olarak, `traffic-clickhouse` container'ının çalışmasını ve `sistem_deney_sonuclari.csv` içindeki 18 run ID'ye ait metriklerin ClickHouse'ta bulunmasını gerektirir. ZIP arşivini açmak tek başına bu veritabanı koşulunu sağlamaz. Bu koşullar sağlandığında [kuyruk analizi betiği](simulation/aydin/nihai_kuyruk_analizi.py) iki kuyruk CSV'sini ve kuyruk grafiğini yeniden üretir:

```powershell
.\.venv\Scripts\python.exe simulation/aydin/nihai_kuyruk_analizi.py
```

Yayımlanmış kuyruk CSV'leri ve grafiği, ClickHouse olmadan da incelenebilir.

## 10. İkinci bilgisayarda kurulum doğrulaması

23–24 Aralık 2026'da proje ikinci bilgisayarda temiz klondan kurulmuştur. Kaynak kodu, senaryolar, eşikler ve sinyal planları değiştirilmemiştir.

**Sonuç: PASS — test edilen kapsamda başarılı.**

- Test edilen dal: `main`
- Test edilen commit: [`fb82a2fe491011636498e0a7964ccb3fa7708166`](https://github.com/ferideguner89-hash/YazLab-Trafik-Kontrol/commit/fb82a2fe491011636498e0a7964ccb3fa7708166)
- İzole Compose proje adı: `yazlab-clean-test`
- Test sonunda yerel HEAD ile uzak main eşleşmiştir.

### Test ortamı ve kaynak kullanımı

Test edilen donanım ve ana bilgisayar yazılım sürümleri [ön koşullar](#1-ön-koşullar) bölümünde verilmiştir. Temiz kurulumda Apache Kafka 3.9.1, Apache Spark 3.5.3, ClickHouse 26.8.61.11, Grafana 13.4.0 ve Grafana ClickHouse eklentisi 4.26.0 doğrulanmıştır.

Pilot sonrasında dokuz çalışan container'ın toplam bellek kullanımı yaklaşık **3,09 GiB** olarak ölçülmüştür. Bu değer maksimum yük ölçümü değildir; test edilen donanım asgari sistem gereksinimi olarak yorumlanmamalıdır.

### Kurulum ve bileşen doğrulaması

| Kontrol | Sonuç |
|---|---|
| Temiz GitHub klonu ve Git bütünlüğü | PASS |
| Docker Compose servisleri | 11/11 (9 çalışan, 2 init servisi Exit 0) |
| Kafka topic'leri | 6/6 (her biri 3 partition, replication factor 1) |
| ClickHouse tabloları | 4/4 |
| Spark ve Decision imajı dosya eşleşmesi | 28 dosya, SHA-256 doğrulaması başarılı |
| SUMO ve TraCI bağlantısı | PASS |
| Trafik senaryoları | 3/3 |
| Grafana panelleri | 10/10 |

S1, S2 ve S3, seed 42 ile ayrı ayrı 3600 simülasyon saniyesi boyunca SUMO–TraCI üzerinde kontrol edilmiştir. S1'de 58/58, S2'de 108/108 ve S3'te 108/108 araç varışını tamamlamış; çarpışma ve teleport oluşmamıştır. Bunlar ağ ve rota çalışabilirliği testleridir; 18 nihai karşılaştırma deneyinin tekrarı değildir.

### Uçtan uca adaptif pilot

| Parametre | Değer |
|---|---|
| Run ID | `2d5f906f-d836-4898-90e8-ea7698fdfabc` |
| Senaryo / seed / mod | S2 / 42 / adaptive |
| Simülasyon süresi / pace | 900 s / 1.0 |
| Test tarihi | 24 Aralık 2026 |
| Test only / synchronized | `false` / `true` |
| Complete / passed / exit code | `true` / `true` / 0 |
| Giren / varan araç | 76 / 40 |
| Çarpışma / teleport | 0 / 0 |

900 saniyelik pilotta tüm araçların varması beklenmez. `simulation/aydin/canli_adaptif_kontrol.py`, `--scenario S2 --seed 42 --duration 900 --pace 1 --run-id` ve `--decision-group` argümanlarıyla çalıştırılmıştır. Yeni pilotta yeni Run ID ve consumer group kullanılmalı, Decision servisi kontrol etkin ve bu kimliklerle uyumlu yapılandırılmalıdır. Standart deneyler için [deneylerin çalıştırılması](#deneylerin-çalıştırılması) bölümüne bakınız.

#### Kafka ve ClickHouse kayıt bütünlüğü

| Kafka topic | Beklenen | Gerçekleşen |
|---|---:|---:|
| `traffic.raw` | 4.860 | 4.860 |
| `signals.raw` | 1.800 | 1.800 |
| `traffic.metrics` | 90 | 90 |
| `traffic.density` | 90 | 90 |
| `control.commands` | 1 | 1 |
| `control.events` | 1 | 1 |
| **Toplam** | **6.842** | **6.842** |

| ClickHouse tablosu | Beklenen | Gerçekleşen |
|---|---:|---:|
| `traffic_metrics` | 90 | 90 |
| `traffic_density` | 90 | 90 |
| `signal_states` | 1.800 | 1.800 |
| `control_events` | 1 | 1 |
| **Toplam** | **1.981** | **1.981** |

Her kavşakta 30 geçerli metrik ve 30 geçerli yoğunluk penceresi oluşmuştur. 90 metrik ile 90 yoğunluk kaydı kimlik bazında eşleşmiş; eksik veya yinelenen pencere ve geçersiz yoğunluk kaydı bulunmamıştır. Kafka teslimat hatası görülmemiş, veri bulunan Decision ve Storage consumer partition'larında lag sıfır olarak doğrulanmıştır.

#### Otomatik sinyal planı geçişi ve gecikme

K1'de kavşak ve hedef yaklaşım yoğunluğu 690, 720 ve 750. simülasyon saniyelerindeki üç ardışık pencerede birlikte yüksek çıkmıştır. Karar servisi 750. saniyede komut üretmiş, TraCI komutu 751. saniyede almış ve güvenli döngü sınırında 811. saniyede `fixed_offset45` planından `k1_ana_yol_aday10` planına geçmiştir. Olay `applied` / `safe_cycle_boundary` olarak kaydedilmiştir. K2 ve K3'te tetikleme koşulu oluşmamış, varsayılan plan korunmuştur.

| Gecikme göstergesi | Sonuç |
|---|---:|
| Geçerli UTC metrik zaman çifti | 90/90 |
| Eksik UTC / negatif gecikme | 0 / 0 |
| Metrik gecikmesi (min / ort / maks) | 1,339 / 3,9004 / 5,193 s |
| Güvenli geçiş beklemesi | 60 simülasyon saniyesi |
| Uçtan uca kontrol gecikmesi | 76,387451 s |
| Kayıtlı ve SQL ile hesaplanan kontrol gecikmesi farkı | 0,451 ms |

Grafana'nın 10 panelinde tamamlanmış pilot verileri görüntülenmiş ve K1 plan değişikliği ile veri sürekliliği doğrulanmıştır. Pilotun tek kontrol olayına ait 76,387 saniyelik gecikmesi, 18 nihai deneyin performans istatistiklerine dahil değildir. Bu ölçüm gerçek UTC zamanları arasındadır; 60 simülasyon saniyelik güvenli geçiş beklemesi ayrı bir ölçümdür.

### Kurulum sırasında karşılaşılan sorunlar

| Sorun | Çözüm |
|---|---|
| Docker Engine çalışmıyordu | Docker Desktop başlatıldı. |
| SUMO ve `SUMO_HOME` eksikti | SUMO 1.28.0 kuruldu ve ortam değişkeni tanımlandı. |
| Python bağımlılıkları eksikti | Ayrı sanal ortam oluşturuldu ve bağımlılıklar yüklendi. |
| Mevcut Kafka container adları çakıştı | Eski container adları değiştirildi; test ortamı ayrı Compose adıyla kuruldu. |
| Kafka, Spark ve Decision Exit 255 ile durdu; Storage bağlantı hatası oluştu | Kafka sağlık kontrolü ve bağlantının yeniden sağlanması sonrasında servisler yeniden başlatıldı. |
| Statik şerit ve rota doğrulamalarında test varsayımları uyuşmadı | Ölçüm şeritleri ve flow tabanlı rota yapısı esas alınarak kontroller tekrarlandı. |

Exit 255 kapanmalarının kesin kök nedeni belirlenmemiştir. Pilot süresince Spark, Decision ve dört Storage servisi loglarında yapılan hata taramasında eşleşen hata satırı bulunmamıştır. Kaynak kodu değiştirilmemiştir; ortak Docker imaj etiketleri güncellenmiş ve eski container isimleri değiştirilmiştir.

### Pilot kapsamı ve kanıtlar

Temiz kurulum doğrulaması için 40 kanıt dosyası içeren `YazLab-Temiz-Kurulum-Kanitlari.zip` arşivi ve ayrı test raporu hazırlanmıştır. Arşivde pilot `report.json`, Kafka topic sayımları, metrik/yoğunluk ve kontrol JSONL kayıtları, ClickHouse bütünlük ve gecikme sorguları, servis logları, kaynak ölçümleri ve dört Grafana ekran görüntüsü bulunmaktadır. Arşiv ayrı teslim kanıtıdır; bu README'deki mevcut depo bağlantıları nihai deney kanıtlarına aittir.

Pilot yalnızca S2 / seed 42 / 900 saniye kapsamındadır. 18 nihai karşılaştırma deneyi tekrar çalıştırılmamış; K2/K3 alternatif plana geçişi veya varsayılan plana otomatik dönüş bu pilotta tetiklenmemiştir. Yoğunluk sınıflandırmalarının iç tutarlılığı kontrol edilmiş, ham veriden bağımsız eşik hesaplaması yapılmamıştır. Grafana'nın canlı otomatik yenilemesi ve her grafik veri noktası ayrıca doğrulanmamış; Storage imajının dosya bazlı hash karşılaştırması yapılmamıştır.

## 11. Proje yapısı

```text
config/                   Eşik, pencere ve sinyal planı ayarları
simulation/aydin/         SUMO ağı, rotalar, TraCI kontrolü, deney programları
services/spark/           Structured Streaming ve metrikler
services/decision/        Yoğunluk sınıflandırma ve karar servisi
services/storage/         ClickHouse consumer'ları
services/replay/          Örnek veri oynatma
storage/clickhouse/init/  Tablo ve yetki şemaları
grafana/                  Dashboard ve veri kaynağı
docs/                     Sözleşmeler, raporlar, deney sonuçları
```

## 12. Bilinen sınırlamalar

- K3'te tetikleme koşulu oluşmadığı için nihai deneylerde otomatik plan geçişi gerçekleşmedi. Plan geçişi ayrı testlerle sınandı; gerçek SUMO verisiyle otomatik tetikleme nihai deneylerde doğrulanmadı.
- Genel iyileşme tüm kavşaklara eşit yansımamıştır (bkz. [sonuçların değerlendirilmesi](#sonuçların-değerlendirilmesi)).
- Bir deney Kafka offset zaman aşımıyla durdu ve tekrarında tamamlandı. Kök neden belirlenmedi.
- Trafik talebi sentetiktir ve gecikmeler saha garantisi değildir.

## 13. Kaynaklar
Projede kullanılan harita verisi, yazılım teknolojileri ve
kütüphanelere ait resmi kaynaklar aşağıda verilmiştir.

| Kaynak | Kullanım amacı |
|---|---|
| [OpenStreetMap](https://www.openstreetmap.org/copyright) | Gerçek yol geometrisi ve harita verisi |
| [SUMO](https://sumo.dlr.de/docs/) / [TraCI](https://sumo.dlr.de/docs/TraCI.html) | Trafik simülasyonu ve sinyal kontrolü |
| [Apache Kafka](https://kafka.apache.org/documentation/) | Gerçek zamanlı veri akışı |
| [Confluent Kafka Python](https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html) | Kafka üretici ve tüketici işlemleri |
| [Apache Spark 3.5.3](https://spark.apache.org/docs/3.5.3/) | Pencere tabanlı veri işleme |
| [ClickHouse](https://clickhouse.com/docs/) | Analitik veri depolama |
| [Grafana](https://grafana.com/docs/) | Trafik ve sistem göstergelerinin görselleştirilmesi |
| [Python](https://docs.python.org/3.12/) | Simülasyon, kontrol, analiz ve test işlemleri |
| [Docker Compose](https://docs.docker.com/compose/) | Servis yönetimi ve sistem kurulumu |
| [Git](https://git-scm.com/doc) | Sürüm kontrolü |
| [Matplotlib](https://matplotlib.org/stable/) / [NumPy](https://numpy.org/doc/) | Deney analizi ve grafik üretimi |
| [Mermaid](https://mermaid.js.org/) | Mimari ve karar akışı diyagramları |

**Harita verisi:** © OpenStreetMap katkıda bulunanlar (ODbL).

Trafik talebi sentetik olarak oluşturulmuş, deney sonuçları
proje kapsamında gerçekleştirilen SUMO simülasyonlarından
elde edilmiştir.