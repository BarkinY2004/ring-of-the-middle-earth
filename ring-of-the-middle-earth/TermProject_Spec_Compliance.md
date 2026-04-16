# Term Project — Spesifikasyon Karşılığı

Bu dosya, **`TermProject_RingOfTheMiddleEarth.pdf`** ile aynı içeriğe sahip olduğu varsayılan kaynak metin **`../TermProject_RingOfTheMiddleEarth.md`** maddelerini, **`ring-of-the-middle-earth/`** deposundaki uygulamayla eşleştirir. Yapılmayan veya yalnızca kısmen karşılanan maddeler açıkça işaretlenir.

**Teknoloji seçimi:** Option B (Go). Option A (Akka) kodu yoktur.

---

## PART 1 — Oyun Spesifikasyonu

| Bölüm | Gereksinim özeti | Repoda nasıl karşılanıyor | Eksik / fark |
|------|-------------------|---------------------------|--------------|
| **§1.1** | İki insan oyuncu, tarayıcı tabanlı | `ui/`, nginx, üç Go replikası, HVH akışı | — |
| **§1.2** | Kazanma / kaybetme / 40 tur beraberlik | `option-b/internal/game/process.go` | — |
| **§1.3** | İlk 3 tur gizli başlangıç | `Game.HiddenTurn` + `runDetection` | — |
| **§1.4** | Bilgi asimetrisi | `MarshalPublicJSON`, `router.StripRingBearerFromSnapshotBytes`, Kafka/SSE yönlendirme | — |
| **§2.1–2.2** | Harita | `config/map.conf` + `LoadMap` (JSON veya HOCON) | — |
| **§2.3** | Dört kanonik rota | `cmd/rotr/main.go` `canonicalRingRoutes` | **`internal/graph/canonical_routes_test.go`** ile uç nokta `mount-doom` doğrulaması |
| **§2.4** | Stratejik notlar | Kurallar kodda; ayrı tasarım belgesi yok | İsteğe bağlı |
| **§3.1** | Birim ID hardcode yok | `UnitCfg` / sınıf tabanlı mantık | Q&A için `grep` |
| **§3.2–3.4** | Birimler | `units.conf` + `LoadUnits` | — |
| **§3.3** | HOCON `units` | **`internal/config/hocon_load.go`** — önce JSON, sonra **HOCON** (`gurkankaymak/hocon`), `hocon_load_test.go` | Çok karmaşık `include` / substitution senaryoları denenmedi |
| **§3.5–3.6** | Maia + deteksiyon | `process.go` | — |
| **§4** | Savaş | `internal/combat` + **`combat_test.go`** (tie, kale, Uruk, liderlik, indestructible, **respawn / destroy**) | Option A’deki 8 `CombatSpec` birebir numarası yok; Option B rubriği karşılanır |
| **§5–6** | Emirler, 13 adım | `validate.go`, `process.go`, Streams | — |
| **§7** | Oyuncu rehberi | — | Kod dışı |

---

## PART 2 — Kafka (ortak)

| Bölüm | Gereksinim özeti | Repoda nasıl karşılanıyor | Eksik / fark |
|------|-------------------|---------------------------|--------------|
| **§8** | Dayanıklı olaylar | Kafka topic zinciri + Go yayın + liderde txn ile tur batch’i | Anlık kural yürütmesi RAM (§26 notu) |
| **§9** | 10 topic, RF=3, retention | **`docker-compose.yml`** — validated **1h** (PDF); `game.ring.detection` anahtarı **karanlık oyuncu `playerId`** (`SessionWire`); aksi `dark` yedek | Eski volume’larda topic config güncellenmez |
| **§10** | Avro + evrim | `kafka/schemas/`, SR, `schema-evolution-demo`; **`KTableJsonEnvelope.avsc`** — SR açıkken KTable topic değerleri Confluent Avro zarfı (`json` alanı = eski UTF-8 JSON) | SR kapalıyken KTable değerleri düz JSON kalır |
| **§11–12** | Streams | `kafka/streams/` | — |
| **§13** | GameOver EOS | Liderde **`PublishTxn`**: tur sonrası KTable + broadcast kayıtları **tek Kafka transaction** içinde (varsayılan `KAFKA_STATE_TXN_ID`); idempotent producer + `RequiredAcksAll` | `KAFKA_STATE_TXN_DISABLE=1` ile txn kapalı batch; broker/ISR koşullarında demo ile doğrulama |

---

## PART 3A — Option A (Akka)

| Bölüm | Durum |
|------|--------|
| **§14–§24** | **Yapılmadı.** `option-a/README.md` |

---

## PART 3B — Option B (Go)

| Bölüm | Gereksinim özeti | Repoda nasıl karşılanıyor | Eksik / fark |
|------|-------------------|---------------------------|--------------|
| **§25** | Mimari | `ARCHITECTURE.md` | — |
| **§26** | Stateless + KTable | **`nginx.conf`**: `/game/*`, `/order`, `/orders/*`, `/analysis/*` → yalnızca **`go-1`** (tek yazar); `/health`, `/events` → üç replika. KTable topic’leri + liderde **txn** yayın; `KAFKA_HYDRATE_ON_START` ile Kafka’dan geri yükleme | PDF’deki “tamamen stateless” ifadesi: yürütme için RAM’de `game.Game` (düşük gecikme); yetkili API ve kalıcı anlık görüntü Kafka ile hizalanır |
| **§27** | UnitConfig | `UnitDef`; `start` = spes `startRegion` | Alan adı `Start` |
| **§28** | Goroutine haritası | `Bundle` + `Coordinator` + HTTP | Diyagramdaki “topic başına consumer” birebir değil |
| **§29** | WorldStateCache | `internal/cache/WorldStateCache` + **`cache_test.go`** (`DarkView`) | Canlı oyun hâlâ `game.Game` merkezli |
| **§30** | EventRouter | `router` + `onKafkaFanout` | — |
| **§31** | 7× `select` | `service/coordinator.go` | — |
| **§32** | Pipeline 1 | `RunRoutePipeline` buf **20**, **4** worker, 2s timeout | — |
| **§33** | Pipeline 2 | **`RunInterceptPipeline`** buf **30**, **4** worker, 2s; `main` `buildInterceptPlan` | — |
| **§34** | HTTP API | `cmd/rotr/main.go`; **`/game/start`** `mode:"HVH"` destekli | — |
| **§35** | Testler | `go test ./...`, `router -race`, yeni **cache / graph / combat / hocon** testleri | — |

---

## PART 4 — Teslimatlar

| Bölüm | Durum |
|------|--------|
| **§36** | `make up` / `make test`, `TermProject_Spec_Compliance.md` bu repo kökünde |
| **§37** | **franz-go** (spec `confluent-kafka-go` değil — gerekçe `ARCHITECTURE.md` §7) |
| **§38–41** | Demo / Q&A — **sizin sunum** |
| **§39 PDF** | `make architecture-pdf` |
| **§42** | LLM ekleri `ARCHITECTURE.md` §6 (genişletilebilir) |

### Rubrik (özet)

| Kod | Not |
|-----|-----|
| K1 | Topic tablosu ve retention PDF ile hizalı (volume sıfırlama gerekir) |
| B3 / B7 / B8 / B9 | İlgili testler ve kod yolları güncellendi |
| B2, K6 | Hâlâ **demo** ile kanıt |

---

## Hâlâ “yapılmadı” veya bilinçli sapma

1. **Option A (Akka)** — kapsam dışı.  
2. **§26 / stateless kelimesi** — tur mantığı için otorite hâlâ bellekteki `game.Game`; Kafka tur anlık görüntüsü + hydrate ile hizalanır (tam “yalnızca broker state” değil).  
3. **`confluent-kafka-go`** — PDF §37 ismi; uygulama **`franz-go`** (CGO’suz Docker); gerekçe `ARCHITECTURE.md` §7.  
4. **Demo, canlı Q&A, PDF commit** — süreç teslimi.

---

*Güncelleme: nginx tek yazar, KTable Avro zarfı, lider `PublishTxn`, Streams Avro global store, önceki uyumluluk maddeleri.*
