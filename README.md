# OT Data Historian MVP

An end-to-end OT Data Historian MVP built with Rust, TimescaleDB, SQLite, and React/TypeScript (`uPlot` Canvas).

## Architecture at a Glance

- **Factory Simulator (`factory-sim`)** — Live OPC UA server (`opc.tcp://127.0.0.1:4840`) with declarative TOML Scenarios (`normal`, `noisy`, `degraded`), interactive Fault injection, and a parameterized **History Seeder** (`factory-sim seed`).
- **Edge Collector (`edge-collector`)** — Autonomous OPC UA collector with per-Tag **Deadband** & **Heartbeat Interval** filtering, a WAL-mode SQLite **Store-and-Forward Buffer** (`edge-collector-buffer.db`), and gzip-compressed HTTP batch uploads.
- **Historian Server (`historian-server`)** — Rust `axum` API, WebSocket live streaming (`/api/v1/ws/live`), M4 **Downsampling Buckets**, CSV export, and static web UI serving behind `TimeSeriesStore` / `MetadataStore` traits (TimescaleDB or in-memory).
- **Web UI (`web/`)** — **Trend Workspace** (Asset Explorer, multi-Tag `uPlot` Canvas charts, `Bad` Quality Code gap rendering, Live/Paused streaming, CSV export) and **System Health & Config View**.

For canonical terminology and design decisions, see [GLOSSARY.md](GLOSSARY.md) and [docs/adr/](docs/adr/).

---

## Prerequisites

- **Rust** (Cargo & `rustc`)
- **Node.js** & **npm**
- **Docker** & **Docker Compose** (for TimescaleDB)
- **[just](https://github.com/casey/just)** (command runner)

---

## Quick Start (Full Stack with TimescaleDB)

Run a single command from the repository root:

```bash
just dev
```

This starts:
1. **TimescaleDB** in Docker (`postgres://historian:historian@127.0.0.1:5432/historian`)
2. **`historian-server`** on `http://127.0.0.1:8080`
3. **`factory-sim seed --duration 1h`** to populate 1 hour of initial historical Samples
4. **`factory-sim run`** (live OPC UA server on `opc.tcp://127.0.0.1:4840`)
5. **`edge-collector`** streaming live OPC UA Samples into the Historian Server
6. **Vite dev server** on `http://localhost:5173` (proxying `/api` and WebSockets to `:8080`)

Open **http://localhost:5173** in your browser.

To stop TimescaleDB later:

```bash
just db-down
```

---

## Running Without Docker (In-Memory Store)

If Docker is not running, `historian-server` automatically falls back to its in-memory storage adapter when `DATABASE_URL` is unset.

Build the web bundle and Rust binaries once:

```bash
just build
```

Then start each component in separate terminals:

```bash
# Terminal 1: Historian Server (serves API + built web/dist on :8080)
cargo run -p historian-server

# Terminal 2: (Optional) Seed 24h of synthetic history
cargo run -p factory-sim -- seed --duration 24h --failure-rate 0.03

# Terminal 3: Live OPC UA Factory Simulator (interactive prompt enabled)
cargo run -p factory-sim -- run --scenario normal

# Terminal 4: Edge Collector
cargo run -p edge-collector
```

Open **http://127.0.0.1:8080** in your browser.

---

## Things to Try

### 1. Trend Workspace & Downsampling
- Open the **Asset Explorer** sidebar, expand the `Site / Area / Machine` hierarchy, and click one or more **Tags** to plot them.
- Switch between time presets (`5m`, `15m`, `1h`, `24h`, `7d`, `30d`), drag on the chart to brush-zoom, or `Shift + drag` to pan (manual zoom/pan pauses Live mode; click **Live** to resume).
- Toggle between **Multi-Y** and **Stacked** chart layouts, or click **Export CSV** to download the current window.

### 2. Interactive Faults (in `factory-sim run`)
When running `cargo run -p factory-sim -- run` interactively, type commands in its terminal:

```text
list                                      # list simulated Tags
fault bad PlantA/Line1/Reactor1/Temperature
fault spike PlantA/Line1/Reactor1/Temperature 250
fault uncertain all
clear all
set fault-rate 0.05
disconnect 5000                           # drop OPC UA for 5 seconds
status
help
```

`Bad` Quality Code intervals appear as explicit visual gaps on the chart and are excluded from numeric `Min`/`Max` summaries.

### 3. Store-and-Forward Outage Recovery
1. Open **System Health & Config** in the web UI to see `edge-collector-1` (`Online`, ingestion rate, Backlog depth `0`).
2. Stop `historian-server` (`Ctrl-C`) while `factory-sim run` and `edge-collector` keep running.
3. Wait 10–15 seconds (`edge-collector` buffers Samples into `edge-collector-buffer.db`).
4. Restart `historian-server`. Watch the **Backlog** drain to `0` in **System Health & Config** and verify no Samples were lost on the chart.

### 4. Seed Multi-Day History
```bash
cargo run -p factory-sim -- seed \
  --days 7 \
  --tags 12 \
  --rate-ms 60000 \
  --failure-rate 0.02 \
  --inject-spike "PlantA/Line1/Reactor1/Temperature=777.77"
```

---

## Running Tests

```bash
# Fast Rust unit, HTTP/WebSocket seam, and in-memory contract tests (no Docker required)
just test

# Full-system Rust E2E suite (real Factory Simulator + Edge Collector + SQLite + Historian Server)
just test-e2e

# TimescaleDB Storage Adapter Contract Suite (starts Docker TimescaleDB)
just test-timescale

# Frontend unit tests and production build check
npm --prefix web test
npm --prefix web run build

# Playwright browser E2E suite (requires Playwright browser binaries installed)
just test-e2e-browser
```
