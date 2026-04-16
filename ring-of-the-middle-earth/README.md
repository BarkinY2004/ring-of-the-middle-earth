# Ring of the Middle Earth

Distributed turn-based strategy game (course term project).

**Technology choice: Option B — Go** with Kafka as the event backbone. Akka (Option A) is not included; see the architecture PDF (deliverable) for paradigm tradeoffs.

## Prerequisites

- Docker & Docker Compose
- Go 1.22+ (for local `make test`)

## Commands

- `make up` — start Kafka, Schema Registry, Kafka Streams (order validation + route risk), and three Go HTTP instances behind nginx.
- `make test` — `go mod tidy` then unit tests (`go test ./...` and `go test ./internal/router -race`).
- `make schemas-register` — register Avro schemas to Schema Registry at `http://localhost:8081` (requires `jq` and a running stack).

## Play flow (HVH)

1. Open `http://localhost:8080/ui/?side=light` and `...?side=dark` in two windows.
2. **POST /game/start** (button) resets players `light` / `dark`, or body `{"mode":"HVH"}` per spec §34 (optional `lightPlayerId` / `darkPlayerId`).
3. Submit orders as JSON (**POST /order**). `turn` must match current game turn (starts at **1**).
4. **POST /game/end-turn** resolves the turn (or set env `TURN_TICK_SECONDS` on Go containers for auto advance via the central `Coordinator` hub in `internal/service/coordinator.go`).
5. SSE **/events?side=light|dark** streams events with Ring Bearer asymmetry applied.

## Layout

See `../term project.docx` or `../TermProject_RingOfTheMiddleEarth.md` for the authoritative specification.

- `config/` — `map.conf` and `units.conf`: **JSON** (default) or **HOCON** root (`units = [...]`, `regions = [...]`, …) — `internal/config` tries JSON first, then HOCON (`github.com/gurkankaymak/hocon`).
- `kafka/schemas/` — Avro `.avsc` files.
- `kafka/streams/` — Java Kafka Streams (Topology 1: validation, Topology 2: route risk enrichment).
- `option-b/` — Go HTTP layer, game cache, pipelines, tests.
- `option-a/` — placeholder README only (Akka Option A not implemented; Option B is the course choice).
- `ui/` — vanilla JS + SSE client.

## Notes

- Docker Compose runs **three** Kafka brokers; topics are created with **replication factor 3** and brokers use `min.insync.replicas=2` (Part 2 §9 / K1 rubric alignment). From the host, brokers are reachable at `localhost:9092`, `9093`, and `9094`.
- Register schemas with Schema Registry after `make up` (see `Makefile` target `schemas-register`) or rely on the Streams app registration where applicable.
- **Kafka Streams** reads `game.session` and `game.events.*` global stores for Topology 1 (§11) and Topology 2 route risk (§12). Publish a session snapshot (`StartGame` / end-turn) before relying on stream validation.
- **pprof**: set `ROTR_PPROF=:6061` (or any `host:port`) on a Go container to expose the standard library `net/http/pprof` endpoints for goroutine checks (spec §31 / B9).
- **Architecture PDF**: run `make architecture-pdf` (requires [`pandoc`](https://pandoc.org/)) to emit `Architecture.pdf` next to `ARCHITECTURE.md`.
- **Schema evolution demo (§10)**: after `make up`, run `make schema-evolution-demo` (or `EVOLUTION_SUBJECT=... ./scripts/schema-evolution-demo.sh`) to register V1 then V2 Avro on an isolated subject; mirror the same steps for `game.orders.validated-value` during the live demo if your instructor expects the production subject name.
- **Topic retention / cleanup (§9)**: `topic-init` matches the PDF table: **1h** for `game.orders.raw`, `game.orders.validated`, `game.broadcast`, `game.ring.*`; **7d** for `game.events.*` and `game.dlq`; **compact** `game.session` with `retention.ms=-1`. Existing clusters keep old topic configs until volumes are recreated (`docker compose down -v`).
- **Leader hydrate**: `KAFKA_HYDRATE_ON_START=true` on the leader (`go-1` in Compose) replays `game.session`, `game.events.*`, and `game.ring.position` after each process `StartGame` so a restarted leader can catch up from Kafka.
- **§26 single writer (nginx)**: through port **8080**, game API and order paths hit **`go-1` only**; `/events` still load-balances so each replica can fan out its own SSE consumer partition. See `nginx.conf` upstreams `rotr_leader` vs `rotr`.
- **KTable Avro + EOS**: with `SCHEMA_REGISTRY_URL` set, KTable-shaped topic values use Avro **`KTableJsonEnvelope`** (JSON in the `json` field). The leader publishes end-turn state with **`PublishTxn`** (default transactional id `rotr-engine-{INSTANCE_ID}`; disable with `KAFKA_STATE_TXN_DISABLE=1`).
