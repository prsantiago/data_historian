set shell := ["bash", "-euo", "pipefail", "-c"]

export DATABASE_URL := env_var_or_default("DATABASE_URL", "postgres://historian:historian@127.0.0.1:5432/historian")
export HISTORIAN_BIND_ADDR := env_var_or_default("HISTORIAN_BIND_ADDR", "127.0.0.1:8080")

# List available recipes
default:
    @just --list

# Start TimescaleDB in Docker and wait until healthy
db-up:
    docker compose up -d --wait

# Stop TimescaleDB container
db-down:
    docker compose down

# Hybrid local dev: TimescaleDB in Docker + native Rust Historian Server + Factory Simulator + Edge Collector + Vite frontend
dev:
    #!/usr/bin/env bash
    set -euo pipefail
    docker compose up -d --wait
    if [ ! -d web/node_modules ]; then
        npm --prefix web install
    fi
    cargo build -p historian-server -p factory-sim -p edge-collector
    trap 'kill 0' INT TERM EXIT
    HISTORIAN_URL="http://${HISTORIAN_BIND_ADDR}"
    RUST_LOG="${RUST_LOG:-info,historian_server=debug}" ./target/debug/historian-server &
    SERVER_PID=$!
    for _ in $(seq 1 40); do
        if curl -sf "${HISTORIAN_URL}/api/v1/health" >/dev/null; then
            break
        fi
        sleep 0.25
    done
    ./target/debug/factory-sim seed --duration 1h --historian-url "${HISTORIAN_URL}"
    RUST_LOG="${RUST_LOG:-info,factory_sim=info,opcua=warn}" ./target/debug/factory-sim run < /dev/null &
    SIM_PID=$!
    RUST_LOG="${RUST_LOG:-info,edge_collector=debug}" ./target/debug/edge-collector --historian-url "${HISTORIAN_URL}" &
    COLLECTOR_PID=$!
    npm --prefix web run dev &
    WEB_PID=$!
    wait -n "$SERVER_PID" "$SIM_PID" "$COLLECTOR_PID" "$WEB_PID"

# Run fast workspace tests (in-memory storage contract + HTTP seam tests, no Docker required)
test:
    cargo test --workspace

# Run TimescaleDB storage adapter contract tests against Docker TimescaleDB
test-timescale: db-up
    cargo test -p historian-server --test storage_contract -- --ignored --nocapture

# Run Rust Full-System E2E verification suite (real Factory Simulator + Edge Collector + SQLite + Historian Server)
test-e2e:
    cargo test -p edge-collector --test full_system_e2e -- --nocapture

# Run Playwright browser E2E suite against a live Historian Server seeded by `factory-sim seed`
test-e2e-browser:
    #!/usr/bin/env bash
    set -euo pipefail
    if [ ! -d web/node_modules ]; then
        npm --prefix web install
    fi
    npm --prefix web run build
    cargo build -p historian-server -p factory-sim
    E2E_PORT="${E2E_PORT:-18080}"
    E2E_URL="http://127.0.0.1:${E2E_PORT}"
    DATABASE_URL="" HISTORIAN_BIND_ADDR="127.0.0.1:${E2E_PORT}" WEB_DIST_DIR="web/dist" \
        ./target/debug/historian-server &
    SERVER_PID=$!
    trap 'kill "$SERVER_PID" 2>/dev/null || true' INT TERM EXIT
    for _ in $(seq 1 40); do
        if curl -sf "${E2E_URL}/api/v1/health" >/dev/null; then
            break
        fi
        sleep 0.25
    done
    ./target/debug/factory-sim seed \
        --days 7 \
        --tags 6 \
        --rate-ms 300000 \
        --seed 42 \
        --failure-rate 0.03 \
        --inject-spike "PlantA/Line1/Reactor1/Temperature=777.77" \
        --historian-url "${E2E_URL}"
    HISTORIAN_URL="${E2E_URL}" E2E_EXPECTED_SPIKE="777.77" npm --prefix web run test:e2e

# Build web frontend and Rust workspace
build:
    npm --prefix web install
    npm --prefix web run build
    cargo build --workspace
