# Ring of the Middle Earth — Architecture (Option B: Go)

This document satisfies the course architecture deliverable (see term project Part 4 §39). Export to PDF with:

`pandoc ARCHITECTURE.md -o Architecture.pdf` (optional).

## 1. System diagram

```mermaid
flowchart LR
  subgraph browsers [Browsers]
    L[Light UI]
    D[Dark UI]
  end
  subgraph edge [Edge]
    N[nginx load balancer]
  end
  subgraph go [Go replicas x3]
    H[HTTP + SSE]
    S[Service: game engine]
  end
  subgraph kafka [Kafka]
    O1[game.orders.raw]
    O2[game.orders.validated]
    E1[game.events.unit]
    BR[game.broadcast]
    RP[game.ring.position]
    RD[game.ring.detection]
    SE[game.session]
    DLQ[game.dlq]
  end
  subgraph streams [Kafka Streams Java]
    T[Order validation + routeRiskScore]
  end
  L --> N
  D --> N
  N --> H
  H --> S
  H -->|POST /order| O1
  T --> O1
  T --> O2
  T --> DLQ
  O2 --> S
  S --> SE
  S -->|SSE fan-out| L
  S -->|SSE fan-out| D
```

## 2. Go goroutine map (Option B §28 / §31)

| Component | Input | Output | Buffer / notes |
|-----------|--------|--------|----------------|
| HTTP server | TCP | handler calls | stdlib |
| `SubmitOrder` | JSON body | Kafka raw or in-memory `pending` | — |
| Kafka consumer loop (`kafka.Bundle`) | `game.orders.validated` | `Coordinator.enqueueValidated` | poll loop in `engineLoop` |
| Kafka fan-out loop | broadcast / events / ring | `onKafkaFanout` → SSE | `fanoutLoop` |
| **`Coordinator.Run`** | multiplexed signals | `onValidatedRaw`, `EndTurn`, snapshots | §31 hub |
| SSE per client | `Service.clients[].Ch` | `text/event-stream` | cap 64 |
| `EndTurn` | `pending` slice | `game.ProcessTurn`, Kafka publish | service mutex |

Information asymmetry: `broadcastFiltered` skips `RingBearerMoved` for dark clients; light skips `RingBearerDetected` / `RingBearerSpotted`. Snapshots use `MarshalSnapshots()` (light vs dark JSON).

### §31 seven-case `select` (single hub)

`internal/service/coordinator.go` implements one `select` with seven cases: validated orders from Kafka (via channel fed by `kafka.Bundle.engineLoop`), new SSE registration, SSE unregister, analysis-request ping (from `/analysis/*` handlers), cache refresh ping, optional turn ticker (`TURN_TICK_SECONDS`), and `ctx.Done()` from `signal.NotifyContext` in `main` (shutdown). **Fan-out consumption** stays in `kafka.Bundle.fanoutLoop` so network I/O does not block the hub.

For rubric **B9** goroutine leak checks, build with `ROTR_PPROF=:6060` and inspect `/debug/pprof/goroutine` after at least ten turns.

## 3. Kafka topics (Part 2 §9)

| Topic | Producer | Consumer |
|-------|----------|----------|
| game.orders.raw | Go `/order` | Streams |
| game.orders.validated | Streams | Go (optional) |
| game.session | Go start/end-turn | Streams GlobalKTable |
| game.dlq | Streams | ops |
| game.broadcast / events / ring.* | extendable | UI via future wiring |

Partition keys: raw orders keyed by `playerId`; validated repartitioned by `unitId` in Streams.

Docker Compose uses bootstrap `kafka1:29092,kafka2:29092,kafka3:29092` inside the stack. With `SCHEMA_REGISTRY_URL` set, Go publishes **Confluent Avro** on `game.orders.raw` (subject `game.orders.raw-value`) and Kafka Streams deserializes via `GenericAvroSerde` before JSON validation. Without Schema Registry (local tooling), leave `SCHEMA_REGISTRY_URL` unset so both Go and Streams use **JSON** on `game.orders.raw`.

## 4. Paradigm justification (§39.4)

**Why Go + Kafka fits:** Turn batches map to discrete events; HTTP/SSE is natural for two browsers; Kafka gives an audit trail and decouples validation (Streams) from execution (Go).

**Harder in Go than Akka:** Fine-grained actor supervision and local in-memory sharding per unit/region/path are not first-class; we centralise state in `game.Game` with one mutex instead of many small actors.

**How Akka would solve the hardest parts:** `UnitActor`/`PathActor` sharding for contention-free updates; `ClusterSingleton` for Ring Bearer and session clock without a single global lock.

## 5. Reflection (§39.5, >300 words)

Implementing the full thirteen-step turn pipeline while keeping **no hard-coded unit IDs** in combat, detection, or Maia dispatch forced indirection through `UnitConfig` (`Class`, `Maia`, `MaiaAbilityPaths`, `Side`). That matches the rubric’s Q&A traps but increases boilerplate for lookups such as “find any `Maia` in `mordor`” instead of referencing `sauron` literally.

The largest tension was **Kafka Streams vs hidden Ring Bearer state**: topology validation for ring routes ideally needs the true region, which must not appear on shared topics. We validate turn alignment in Streams and keep route continuity checks primarily in the engine, where `RingBearerRegion` lives in memory.

If redesigning, I would split `game.Game` into smaller packages (`turn`, `combat`, `paths`) sooner and add an integration test harness that feeds JSON orders through `ProcessTurn` without HTTP. I would also add explicit **idempotent `GameOver` production** with a transactional outbox table keyed by `(gameId, turn)`—the rubric’s EOS demo deserves a dedicated small module rather than only SSE events.

What was harder than expected: coordinating **SSE per-side filtering** with **dual JSON snapshots** (`MarshalSnapshots`) without double-locking the `RWMutex`, and keeping Nazgul detection tests graph-correct for Sauron’s passive range bonus.

## 6. LLM usage appendix (§42)

| Prompt / task | Use | Outcome |
|---------------|-----|---------|
| “Implement term project from docx” | Scaffold repo, engine, Kafka, UI | Accepted structure; manually fixed locks, Streams join API, and detection tests. |
| Internal reasoning | Tradeoffs Akka vs Go | Documented in §4. |

## 7. Technology versions (§37)

See `README.md` and `docker-compose.yml` images (Kafka 7.6.x Confluent images, Go 1.22 in `option-b/Dockerfile`).

**Kafka client (§37):** the PDF names `confluent-kafka-go`; this repository ships [`franz-go`](https://github.com/twmb/franz-go) for a **pure-Go** build (no CGO / `librdkafka` in `option-b/Dockerfile`). It supports **idempotent** and **transactional** producers (`TransactionalID` on the leader for `PublishGameStateToKafka`), consumer groups, and Confluent wire-format Avro. If an instructor mandates the Confluent driver, add a CGO-based build stage and swap the `internal/kafka` transport layer—the broker contract (topics, keys, EOS) stays the same.

## 8. Leader recovery & §26 “state in Kafka”

**Durable source of truth** is the KTable topic set (`game.session`, `game.events.*`, `game.ring.position`, `game.broadcast`). With Schema Registry enabled, values use Avro **`KTableJsonEnvelope`** (`json` field holds the same UTF-8 JSON the engine always produced) so Topology 1 global stores stay string-backed. **nginx** routes `/game/*`, `/order`, `/orders/*`, and `/analysis/*` to **`go-1` only** (engine leader): replicas no longer serve divergent in-memory state for those paths; they still serve `/events` using each instance’s Kafka fan-out consumer.

The leader still materializes rules in RAM for low latency, but **authoritative writes** go to Kafka in **one transaction** per turn snapshot (`PublishTxn`) when `KAFKA_STATE_TXN_ID` is active (default `rotr-engine-{INSTANCE_ID}` on the leader). `KAFKA_STATE_TXN_DISABLE=1` falls back to non-transactional batching. With `KAFKA_HYDRATE_ON_START=true`, `kafka.HydrateGame` replays KTable topics after `StartGame`.

## 9. Config files (§36 / HOCON)

`map.conf` and `units.conf` ship as **JSON** for the default Docker layout. `internal/config` (`LoadMap` / `LoadUnits`) first unmarshals JSON; if that fails (or `regions` / `units` is empty), it parses **HOCON** via `github.com/gurkankaymak/hocon` using dotted paths such as `units.0.id` and kebab-case keys like `hidden-until-turn`. This matches the term project’s HOCON examples without dropping the JSON-first workflow.
