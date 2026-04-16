.PHONY: up down test schemas-register tidy architecture-pdf schema-evolution-demo

up:
	docker compose up --build -d

down:
	docker compose down -v

tidy:
	cd option-b && go mod tidy

test: tidy
	cd option-b && go test ./... -count=1
	cd option-b && go test ./internal/router -race -count=1

schemas-register:
	chmod +x scripts/register-schemas.sh
	SCHEMA_REGISTRY_URL=http://localhost:8081 ./scripts/register-schemas.sh

architecture-pdf:
	@if command -v pandoc >/dev/null 2>&1; then pandoc ARCHITECTURE.md -o Architecture.pdf && echo "Wrote Architecture.pdf"; else echo "pandoc not installed; skipping PDF"; exit 0; fi

schema-evolution-demo:
	chmod +x scripts/schema-evolution-demo.sh
	SCHEMA_REGISTRY_URL=http://localhost:8081 ./scripts/schema-evolution-demo.sh
