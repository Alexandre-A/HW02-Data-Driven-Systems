#!/usr/bin/env bash
set -euo pipefail
export PYTHONUNBUFFERED=1           # so the lines show up here as they happen
cd "$(dirname "$0")"

[ -f .env ] || { echo "No .env: run 'cp .env.example .env' first."; exit 1; }
if command -v docker >/dev/null; then COMPOSE="docker compose"; else COMPOSE="podman compose"; fi

stop() {
    trap '' INT TERM EXIT               # ignore further signals while cleaning up
    echo; echo "stopping..."
    pkill -P $$ 2>/dev/null || true     # every process this script started
    wait 2>/dev/null || true
    $COMPOSE stop >/dev/null 2>&1 || true
    echo "stopped"
}
trap stop INT TERM EXIT

$COMPOSE up -d
uv sync -q


echo "waiting for RustFS and Postgres..."
for _ in $(seq 30); do
    .venv/bin/lake up >/dev/null 2>&1 && break
    sleep 1
done
.venv/bin/lake up

.venv/bin/lake watch          > >(sed -u 's/^/[watch]      /') 2>&1 &
.venv/bin/lake middleware run > >(sed -u 's/^/[middleware] /') 2>&1 &
.venv/bin/streamlit run app/streamlit_app.py --server.headless true --server.port "${APP_PORT:-8501}" \
    --browser.gatherUsageStats false > >(sed -u 's/^/[app]        /') 2>&1 &

echo "running... app on http://localhost:${APP_PORT:-8501} · Ctrl+C to stop"
wait
