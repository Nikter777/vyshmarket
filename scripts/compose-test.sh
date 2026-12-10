#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
export COMPOSE_PROJECT_NAME="vyshmarket-test-$$"
scratch="$(mktemp -d)"
export VYSHMARKET_COVER_DIR="$scratch/coverage"
mkdir -p "$VYSHMARKET_COVER_DIR"
chmod a+rwx "$VYSHMARKET_COVER_DIR"

compose() { docker compose -f docker-compose.yml -f scripts/compose-test.yml "$@"; }

cleanup() {
  local status=$?
  if (( status != 0 )); then compose logs --no-color >&2 || true; fi
  compose down -v --remove-orphans || true
  rm -rf "$scratch"
}
trap cleanup EXIT

compose config -q
compose up --build -d --wait --wait-timeout 120
export TEST_GATEWAY_URL="http://$(compose port gateway 8080)"
export TEST_ORDERS_DSN="postgres://orders_dev:orders_demo@$(compose port orders-db 5432)/orders?sslmode=disable"
export TEST_PAYMENTS_DSN="postgres://payments_dev:payments_demo@$(compose port payments-db 5432)/payments?sslmode=disable"
export TEST_AMQP_URL="amqp://market_dev:market_demo@$(compose port rabbit 5672)/"
go test -race -v -count=1 -timeout 4m ./internal/integration

if [[ "${TEST_POSTMAN:-0}" == "1" ]]; then
  npx --yes newman@6.2.3 run postman/vyshmarket.postman_collection.json \
    --env-var "base_url=$TEST_GATEWAY_URL" --reporters cli --color off
fi

compose stop gateway orders payments
go tool covdata textfmt -i="$VYSHMARKET_COVER_DIR" -o="${COVER_PROFILE:-coverage.out}"
go tool cover -func="${COVER_PROFILE:-coverage.out}"
