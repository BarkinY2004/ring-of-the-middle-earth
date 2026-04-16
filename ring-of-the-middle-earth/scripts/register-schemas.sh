#!/usr/bin/env bash
# Register all kafka/schemas/*.avsc with Schema Registry (after `make up`).
set -euo pipefail
SR="${SCHEMA_REGISTRY_URL:-http://localhost:8081}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"

command -v jq >/dev/null || { echo "install jq"; exit 1; }

register() {
  local subject="$1"
  local file="$2"
  echo "POST $subject"
  curl -sS -X POST -H "Content-Type: application/vnd.schemaregistry.v1+json" \
    "$SR/subjects/${subject}/versions" \
    -d "$(jq -n --arg schema "$(jq -c . <"$file")" '{schema: $schema, schemaType: "AVRO"}')" | jq -r '.id // .error_code // .'
}

register "game.orders.raw-value" "$ROOT/kafka/schemas/OrderSubmitted.avsc"
register "game.orders.validated-value" "$ROOT/kafka/schemas/OrderValidated.avsc"
register "game.broadcast-value" "$ROOT/kafka/schemas/KTableJsonEnvelope.avsc"
register "game.dlq-value" "$ROOT/kafka/schemas/DLQEntry.avsc"
register "game.events.unit-value" "$ROOT/kafka/schemas/KTableJsonEnvelope.avsc"
register "game.events.path-value" "$ROOT/kafka/schemas/KTableJsonEnvelope.avsc"
register "game.events.region-value" "$ROOT/kafka/schemas/KTableJsonEnvelope.avsc"
register "game.session-value" "$ROOT/kafka/schemas/KTableJsonEnvelope.avsc"
register "game.ring.position-value" "$ROOT/kafka/schemas/KTableJsonEnvelope.avsc"
register "game.ring.detection-value" "$ROOT/kafka/schemas/KTableJsonEnvelope.avsc"
echo "Done."
