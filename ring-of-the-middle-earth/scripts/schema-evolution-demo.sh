#!/usr/bin/env bash
# Demonstrates Avro backward-compatible evolution (Part 2 §10): V1 writer, V2 reader with new nullable field.
# Uses an isolated Schema Registry subject so your real game.orders.validated-value subject is untouched.
# To mirror the rubric on the real subject, backup first, then replace SUBJECT below.
set -euo pipefail
SR="${SCHEMA_REGISTRY_URL:-http://localhost:8081}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
SUBJECT="${EVOLUTION_SUBJECT:-demo.rotr.OrderValidated-value}"

command -v jq >/dev/null || { echo "install jq"; exit 1; }

register() {
  local file="$1"
  echo "POST $SR/subjects/$SUBJECT/versions < $file"
  curl -sS -X POST -H "Content-Type: application/vnd.schemaregistry.v1+json" \
    "$SR/subjects/$SUBJECT/versions" \
    -d "$(jq -n --arg schema "$(jq -c . <"$file")" '{schema: $schema, schemaType: "AVRO"}')" | jq -r '.id // .error_code // .'
}

echo "=== Register V1 (no routeRiskScore) ==="
register "$ROOT/kafka/schemas/OrderValidated_v1_no_route_risk.avsc"
echo "=== Register V2 (adds nullable routeRiskScore with default null) ==="
register "$ROOT/kafka/schemas/OrderValidated.avsc"
echo "=== Versions ==="
curl -sS "$SR/subjects/$SUBJECT/versions" | jq '.[] | {version, id}'
