#!/usr/bin/env bash
set -Eeuo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COMPOSE=(docker compose -f "$ROOT/deployments/docker-compose.yml")

cleanup() {
  status=$?
  if [[ $status -ne 0 ]]; then
    echo "--- docker compose ps --all (failure) ---" >&2
    "${COMPOSE[@]}" ps --all >&2 || true
    echo "--- Redpanda logs (failure) ---" >&2
    "${COMPOSE[@]}" logs --tail=120 redpanda >&2 2>&1 || true
  fi
  if [[ "${KEEP_STACK:-0}" != "1" ]]; then
    "${COMPOSE[@]}" down --volumes --remove-orphans >/dev/null 2>&1 || true
  fi
  exit "$status"
}
trap cleanup EXIT

wait_http() {
  local name="$1"
  local url="$2"
  local attempts="${3:-60}"
  local service="${4:-}"
  for ((i = 1; i <= attempts; i++)); do
    if curl --fail --silent "$url" >/dev/null 2>&1; then
      echo "PASS $name: $url"
      return 0
    fi
    sleep 2
  done
  echo "FAIL $name: $url did not become ready" >&2
  echo "--- docker compose ps --all ---" >&2
  "${COMPOSE[@]}" ps --all >&2 || true
  if [[ -n "$service" ]]; then
    echo "--- $service logs ---" >&2
    "${COMPOSE[@]}" logs --tail=80 "$service" >&2 2>&1 || true
  fi
  return 1
}

echo "Starting StreamForge Compose stack..."
"${COMPOSE[@]}" up -d --build

wait_http "ClickHouse" "http://localhost:8123/ping"
wait_http "Ingestion API" "http://localhost:8081/healthz"
wait_http "Analytics API" "http://localhost:8080/healthz"
wait_http "Prometheus" "http://localhost:9090/-/ready"
wait_http "Grafana" "http://localhost:3000/api/health" 180 grafana

grafana_health="$(curl --fail --silent --show-error http://localhost:3000/api/health)"
if [[ "$grafana_health" != *'"database":"ok"'* && "$grafana_health" != *'"database": "ok"'* ]]; then
  echo "FAIL Grafana health: $grafana_health" >&2
  exit 1
fi

dashboard="$(curl --fail --silent --show-error http://localhost:3000/api/dashboards/uid/streamforge)"
if [[ "$dashboard" != *'"uid":"streamforge"'* && "$dashboard" != *'"uid": "streamforge"'* ]]; then
  echo "FAIL Grafana dashboard: uid streamforge was not loaded" >&2
  exit 1
fi

datasource="$(curl --fail --silent --show-error http://localhost:3000/api/datasources/uid/prom)"
if [[ "$datasource" != *'"uid":"prom"'* && "$datasource" != *'"uid": "prom"'* ]]; then
  echo "FAIL Grafana datasource: uid prom was not loaded" >&2
  exit 1
fi

echo "PASS Grafana: Prometheus datasource and StreamForge dashboard loaded"
