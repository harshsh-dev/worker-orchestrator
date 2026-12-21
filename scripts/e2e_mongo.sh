#!/usr/bin/env bash
# End-to-end test with MongoDB on restricted resources. See docs/E2E_MONGO.md.
set -euo pipefail
cd "$(dirname "$0")/.."
project=wo-e2e
pidfile="${TMPDIR:-/tmp}/$project-stats.pid"
compose() { docker compose -p "$project" -f deploy/docker-compose.yml -f deploy/docker-compose.mongo.yml "$@"; }

case "${1:-}" in
  build) docker build -t worker-orchestrator:dev . ;;
  up)
    compose up -d --no-build
    if ! { [ -f "$pidfile" ] && kill -0 "$(cat "$pidfile")" 2>/dev/null; }; then
      nohup python3 scripts/docker_stats_exporter.py "$project" >/dev/null 2>&1 &
      echo $! >"$pidfile"
    fi
    echo "Grafana http://localhost:3000  Jaeger http://localhost:16686  Prometheus http://localhost:9090" ;;
  load)
    # Trace and log every workflow of a small run, and about 5,000 of a large one.
    export LOAD_TRACE_SHARE="${LOAD_TRACE_SHARE:-$(awk -v n="${2:-1000}" 'BEGIN { s = 5000 / n; print (s > 1 ? 1 : s) }')}"
    compose run --rm --no-deps -T mongo-load "${2:-1000}" ;;
  down)  # also deletes the test databases of this project
    [ -f "$pidfile" ] && kill "$(cat "$pidfile")" 2>/dev/null || true
    rm -f "$pidfile"
    compose --profile load down -v ;;
  compose) shift; compose "$@" ;;
  *) echo "usage: $0 build | up | load <workflows> | down | compose <args>"; exit 2 ;;
esac
