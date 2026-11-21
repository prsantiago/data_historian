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

# Hybrid local dev: TimescaleDB in Docker + native Rust Historian Server + native Vite frontend
dev:
    #!/usr/bin/env bash
    set -euo pipefail
    docker compose up -d --wait
    if [ ! -d web/node_modules ]; then
        npm --prefix web install
    fi
    trap 'kill 0' INT TERM EXIT
    RUST_LOG="${RUST_LOG:-info,historian_server=debug}" cargo run -p historian-server &
    SERVER_PID=$!
    npm --prefix web run dev &
    WEB_PID=$!
    wait -n "$SERVER_PID" "$WEB_PID"

# Run fast workspace tests (in-memory storage contract + HTTP seam tests, no Docker required)
test:
    cargo test --workspace

# Run TimescaleDB storage adapter contract tests against Docker TimescaleDB
test-timescale: db-up
    cargo test -p historian-server --test storage_contract -- --ignored --nocapture

# Build web frontend and Rust workspace
build:
    npm --prefix web install
    npm --prefix web run build
    cargo build --workspace
