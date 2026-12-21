#!/usr/bin/env bash
# Lien management demo: two services on the orchestrator. See docs/LIENS.md.
set -euo pipefail
cd "$(dirname "$0")/.."
compose() {
  docker compose -p wo-e2e -f deploy/docker-compose.yml -f deploy/docker-compose.mongo.yml \
    -f deploy/docker-compose.lien.yml "$@"
}

case "${1:-}" in
  build) docker build -t worker-orchestrator:dev . ;;
  up)
    compose up -d --no-build lien-worker jaeger loki prometheus grafana
    echo "LMS http://localhost:8090  Grafana http://localhost:3000/d/liens  Jaeger http://localhost:16686" ;;
  load)  # <operations> <accounts>
    ops="${2:-1000}"
    # Trace and log every operation of a small run, and about 5,000 of a large one.
    export LOAD_TRACE_SHARE="${LOAD_TRACE_SHARE:-$(awk -v n="$ops" 'BEGIN { s = 5000 / n; print (s > 1 ? 1 : s) }')}"
    compose run --rm --no-deps -T lien-load load "$ops" "${3:-100}" ;;
  latency) compose run --rm --no-deps -T lien-load latency "${2:-100}" ;;
  down) compose --profile load down -v ;;  # also deletes the test databases of this project
  compose) shift; compose "$@" ;;
  *) echo "usage: $0 build | up | load <operations> <accounts> | latency <operations> | down | compose <args>"; exit 2 ;;
esac
