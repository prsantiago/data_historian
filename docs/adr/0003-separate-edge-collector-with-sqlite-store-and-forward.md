---
status: accepted
---

# Run Edge Collector as a separate process with SQLite Store-and-Forward and plain HTTP batch uploads

We will split data collection into a separate Rust `edge-collector` binary with an embedded SQLite (WAL mode) Store-and-Forward Buffer that uploads compressed Sample batches to the Historian Server over a plain, concrete HTTP module (`axum`), rather than embedding collection inside the server or introducing gRPC and a generic transport trait.

## Considered Options

- **Single combined Historian binary (in-memory or internal buffer):** Simpler to run, but fails to exercise real plant-floor-to-server network outages, Backlog replay, and multi-collector architecture.
- **Custom append-only binary WAL files:** Potential extreme-throughput edge advantage, but high crash-recovery and corruption complexity for an MVP.
- **gRPC (`tonic` + Protobuf) or generic `BatchSender` trait:** Adds a second server protocol stack, `protoc` build tooling, firewall friction in industrial networks, and speculative trait boilerplate without a current second transport.

## Consequences

- The MVP proves genuine zero-data-loss Store-and-Forward recovery across real process restarts and network cuts while keeping the Historian Server on a single firewall-friendly HTTP port.
- Isolating HTTP transport in one concrete module (without a generic trait) avoids over-abstraction while still keeping a future switch to gRPC straightforward if collector throughput ever demands it.
