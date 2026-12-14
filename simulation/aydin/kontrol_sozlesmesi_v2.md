# Adaptif sinyal kontrolü — Plan ve komut sözleşmesi v2 (taslak)

Bu dosya ve `sinyal_plan_katalogu_v2.json`, karar servisi ile SUMO/TraCI kontrol katmanı arasındaki entegrasyon için öneridir. Topic, zaman ve komut kuralları ekipçe onaylanacaktır. Canlı Kafka entegrasyonu henüz test edilmemiştir. Bu revizyon K3 planını ekler; v1 mesaj alanları, topic isimleri, mevcut plan ID’leri ve `schema_version: 1` değişmez. Dosya revizyonu 2, mesaj şeması 1’dir. v2 dosyaları v1 dosyalarının yerine referans alınmalıdır.

## 1. Plan kataloğu

| Kavşak | Plan ID | Amaç |
|---|---|---|
| K1, K2, K3 | `fixed_offset45` | Başlangıç, normal trafik, referansa dönüş |
| K1 | `k1_ana_yol_aday10` | K1 ana yol girişinden K2 yönüne akışı rahatlatmak |
| K2 | `k2_yan_yol_aday10` | K2 yan yolundan K3 yönüne katılımı rahatlatmak |
| K3 | `k3_yan_yol_aday10` | K3 yan yolundan K2 yönüne katılımı rahatlatmak |

Katalogdaki alternatifler ayrı kavşaklar için seçilebilir; eşzamanlı uygulanmaları henüz sınanmamıştır. K3 alternatifi yalnız ek tanısal talepte doğrulanmıştır; S1/S2/S3 değişmemiştir. Bir kavşağa ait plan diğer kavşağa gönderilmemelidir.

| TLS | Alternatif plan | Faz 0,1,2,3 (s) |
|---|---|---|
| 8228661646 | K1 ana yol | 49,6,29,6 |
| 1522241730 | K1 ana yol | 29,6,49,6 |
| 2235026743 | K1 ana yol | 29,6,49,6 |
| 2235026471 | K2 yan yol | 29,6,49,6 |
| 2033222259 | K3 yan yol | 49,6,29,6 |

Diğer TLS süreleri 39,6,39,6'dır. Çevrim 90 s, sarı fazlar 6 s; sinyal durum dizileri ve faz sırası aynıdır. 8228661656 için offset 45 korunur. `fixed_offset45` uygulama katmanındaki mantıksal plan ID'sidir; SUMO'daki karşılığı `program_id="0"`dır.

## 2. Topic ve mesaj yönleri (öneri)

| Topic | Üreten | Tüketen |
|---|---|---|
| traffic.raw | SUMO üreticisi | Spark |
| signals.raw | SUMO üreticisi | Veri işleme/saklama |
| traffic.metrics | Spark | Karar servisi, saklama |
| control.commands | Karar servisi | SUMO kontrol katmanı |
| control.events | SUMO kontrol katmanı | Karar servisi, saklama/dashboard |

Kafka key: `run_id|junction_id`. Topic'ler arası sıralama garantisi yoktur. JSON UTF-8, bir nesne bir mesaj. Gerçek broker, topic, eşik, pencere ve zaman aşımı değerleri yapılandırmadan okunmalıdır.

## 3. Karar üretimi

Spark kısa zaman pencerelerinde göstergeleri hesaplar; karar servisi ayrı çalışır. Düşük/orta/yüksek yoğunluk tüm üç kavşak için hesaplanır. Yüksek yoğunluk ardışık pencerelerde sürerse uygun yön planı seçilir; normale dönüş için ayrı eşik ve minimum kontrol aralığı önerilir. Kesin eşikler ve pencere süresi örnek verilerle birlikte belirlenir.

- K1: `884865507#5`, `#6`, `#7` kenarlarının iki ölçüm şeridindeki kuyruk/halting/doluluk ayrı izlenir. Yoğunluk ana yol tarafındaysa K1 planı düşünülür.
- K2: `192776700#8_0`, `192776700#9_0`, `192776700#10_0` yan yol grubunun yoğunluğu ayrı izlenir. K1'den gelen ana yol kuyruğu tek başına K2 yan yol planının tetikleyicisi olmamalıdır.
- K3: `59871343#7_0`, `59871343#7_1` yan yol yaklaşımı ayrı izlenir; K2 yönüne dönüşün rota bağlantısı `_0` şeridindedir. Yalnız K3 toplam yoğunluğu yüksek diye bu plan seçilmemelidir. K3 yan yol yoğunluğu sürekli yüksekse ve K2 yönündeki aşağı akışta kapasite sorunu yoksa `k3_yan_yol_aday10` düşünülür. K3 için eşik kalibrasyonu ve aşağı akış engelleme kuralı Elif ile ortak belirlenecektir. Mevcut S1/S2/S3 örneklerinde K3 yoğunluğu düşük olduğundan bu planın tetiklenmesi şart değildir.
- K1/K2/K3 aşağı akış yoğunluğu ve rakip yönler takip edilir; kapasiteye yakın dolulukta öncelik kararı yeniden değerlendirilir.
- Karar `scenario_id` ya da önceden bilinen 605. saniye gibi senaryo bilgilerine göre değil, ölçülen göstergelere göre verilmelidir. Eksik pencere ile yeni kontrol kararı üretilmemesi önerilir.

## 4. control.commands örneği (temsili, gerçek kayıt değildir)

```json
{
  "schema_version": 1,
  "command_id": "b8708a78-9b19-4bcb-8f93-d0320ff9a404",
  "run_id": "8c2003da-dd8b-4e95-a7e0-25adfddc25e2",
  "scenario_id": "S2",
  "seed": 42,
  "junction_id": "K1",
  "target_plan_id": "k1_ana_yol_aday10",
  "command_seq": 1,
  "source_simulation_time": 625,
  "source_produced_at_utc": "2026-12-10T12:00:00.000Z",
  "decision_at_utc": "2026-12-10T12:00:00.300Z",
  "reason": "sustained_high_main_road",
  "valid_until_simulation_time": 745
}
```

`command_id` benzersiz UUID; `command_seq` her run+kavşak için artan tamsayı; `source_simulation_time` kararın dayandığı son tamamlanmış snapshot; `source_produced_at_utc` o snapshot için gerçek üretim zamanı. Karar servisi bu zaman damgasını ham veriden Spark çıktısına taşımalıdır. `valid_until_simulation_time` örneği 120 simülasyon saniyelik geçerlilik süresi kullanır; nihai değer ortak karardır. Zamanlar ve sıra alanları zorunludur. ISO 8601 UTC gerçek duvar saati alanları sentetik örnek `event_time` ile karıştırılmamalıdır.

## 5. Uygulama ve geri bildirim

SUMO kontrol katmanı sadece adaptif modda, geçerli run ve kavşak için katalogda izin verilen planı kabul eder. Bilinmeyen/eskimiş/tekrarlanan komutlar yeniden uygulanmaz. Aynı kavşakta bir bekleyen komut kuralı, sıra kontrolü ve süresi dolan komutların reddedilmesi önerilir. Aynı aktif plan tekrar istenirse değişiklik yapılmaz.

Doğal 3→0 çevrim başlangıcı beklenir; değiştirilecek TLS'lerin ortak çevrim sınırına gelmesi gerekir. Sarı faz atlanmaz, mevcut state korunur, yeni faz süresi kalan süreye göre ayarlanır. K1 grubu birlikte değiştirilir; K2 için yalnızca 2235026471, K3 için yalnızca 2033222259 değiştirilir. Planı `0` programına döndürmek için karar servisi `fixed_offset45` mantıksal ID'sini gönderir. Katalogdaki diğer TLS'lere gereksiz `setProgram` çağrısı yapılmamalıdır; özellikle offset 45 bozulmamalıdır.

`control.events` önerilen terminal durumları: `applied`, `noop`, `rejected`, `expired`, `failed`. `accepted` isteğe bağlı ara olaydır. Her olay benzersiz `event_id` ile `command_id`'ye bağlanır. Örnek:

```json
{
  "schema_version": 1,
  "event_id": "aef6ac0f-e6e7-4b69-8c61-610fe50b79cf",
  "command_id": "b8708a78-9b19-4bcb-8f93-d0320ff9a404",
  "run_id": "8c2003da-dd8b-4e95-a7e0-25adfddc25e2",
  "scenario_id": "S2",
  "seed": 42,
  "junction_id": "K1",
  "command_seq": 1,
  "status": "applied",
  "previous_plan_id": "fixed_offset45",
  "target_plan_id": "k1_ana_yol_aday10",
  "active_plan_id": "k1_ana_yol_aday10",
  "source_simulation_time": 625,
  "received_simulation_time": 626,
  "applied_simulation_time": 631,
  "source_produced_at_utc": "2026-12-10T12:00:00.000Z",
  "decision_at_utc": "2026-12-10T12:00:00.300Z",
  "received_at_utc": "2026-12-10T12:00:00.400Z",
  "applied_at_utc": "2026-12-10T12:00:05.400Z",
  "event_at_utc": "2026-12-10T12:00:05.400Z",
  "safe_switch_wait_sim_s": 5,
  "end_to_end_latency_ms": 5400,
  "changed_tls_ids": ["8228661646", "1522241730", "2235026743"],
  "reason": "cycle_boundary"
}
```

Uygulanmayan komutlarda `applied_*`, `safe_switch_wait_sim_s`, `end_to_end_latency_ms` null, `changed_tls_ids` boş dizi olmalıdır; `reason` durumu açıklar. Kısmi uygulama olursa hata ve fiilen değişen TLS'ler kaydedilmeli, aktif plan başarılı kabul edilmemeli; bu hata senaryosu ayrıca test edilmelidir.

## 6. Telemetri sözleşmesiyle uyum

`veri_sozlesmesi_v1.md` alanları korunur. Canlı aktarım için `produced_at_utc` gerçek UTC üretim zamanı eklenmesi önerilir; her snapshot'ın tüm şerit ve sinyal kayıtları aynı üretim zamanını taşıyabilir. `event_time` simülasyon pencere zamanı olarak kalır. Bu ek alan ve yeni `plan_id` anlamı ekip onayıyla sürümlenmelidir; eski örnek JSONL dosyaları değiştirilmez.

Adaptif modda `plan_id` kavşak için fiilen uygulanan mantıksal plan olmalıdır; aynı kavşağın şerit ve TLS kayıtlarında ortak etiket kullanılır. `signals.raw.program_id` her TLS'nin gerçek SUMO programını gösterir; K1 alternatifken dahi değişmeyen TLS'lerde `"0"` olabilir.

Uçtan uca gecikme = uygulamanın gerçek UTC zamanı − kararın dayandığı son snapshot'ın gerçek üretim zamanı (ms). Güvenli geçiş beklemesi simülasyon saniyesi olarak ayrı raporlanır. Sistemler arası saatler senkronize edilmelidir. Kafka aktarım gecikmesi ve Spark işleme süresi ayrıca ölçülebilir.

## 7. Doğrulama durumu ve kalanlar

- Sabit alternatif plan taraması: S2/S3, seed 42/43/44, 12 deney, tüm araçlar tamamlandı.
- Dinamik geçiş: S2/S3, seed 42; 626→631 ve 1500→1531, 4 geçiş, 3180 faz geçişi, 0 teleport/çarpışma. Test komutları önceden zamanlandı, gerçek eşik kararları değildi.
- K1 yan yol beklemesinde ve aşağı akış K2/K3 yoğunluğunda artış görüldü; eşik, geri dönüş ve downstream kontrolleri gerekli.
- K3 tanısal test: seed 42/43/44 ile 6 sabit koşu ve seed 42 ile 1 zamanlanmış geçiş koşusu; 756/756 yolculuk, 0 teleport/çarpışma, 2 plan değişikliği ve 1590 faz geçişi. Sabit karşılaştırmada ortalama bekleme 66,07 → 63,00 s (%4,65 azalma); yoğun yan yol 78,99 → 71,39 s. Ters yön 57,38 → 61,63 s ve K2 en yüksek şerit kuyruğu 118,52 → 133,52 m: K3 planı koşullu kullanılmalıdır.
- Eşzamanlı kavşak komutları, yanlış/tekrarlanan/süresi dolmuş komutlar, canlı mesaj akışı, gerçek gecikme ölçümü ve eşik tabanlı kapalı çevrim henüz doğrulanmadı.
- Nihai deneyler: S1/S2/S3 × sabit/adaptif × 42/43/44 = 18 koşu; aynı rotalar, süre, başlangıç koşulları ve ölçüm şeritleri.

Bu belge geliştirme için taslaktır; örnek JSON'lar ve 120 saniye geçerlilik değeri tasarım önerisidir, gerçekleşmiş ölçüm değildir.
