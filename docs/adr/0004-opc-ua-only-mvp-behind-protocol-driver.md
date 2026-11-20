---
status: accepted
---

# Support OPC UA only in MVP behind a pluggable Protocol Driver trait

We will implement only OPC UA for MVP ingestion and simulation, isolated behind a Rust `ProtocolDriver` trait inside the Edge Collector, deferring MQTT Sparkplug B, Modbus TCP, and proprietary PLC wire protocols (Rockwell EtherNet/IP, Siemens S7) to later iterations.

## Considered Options

- **OPC UA + MQTT Sparkplug B (+ Modbus TCP) in MVP:** Broader protocol coverage up front, but splits engineering focus across multiple protocol stacks and simulators before the end-to-end historian loop is proven.
- **Direct proprietary PLC drivers (EtherNet/IP, S7):** High maintenance and hardware-testing burden; modern industrial plants already expose Siemens (natively on S7-1200/1500) and Rockwell (via Kepware, FactoryTalk Linx, or Ignition) over OPC UA.

## Consequences

- OPC UA gives immediate universal relevance across both European and North American industrial environments while keeping the MVP focused on deep reliability (Quality Codes, Deadband, Store-and-Forward, downsampling).
- Enforcing the `ProtocolDriver` trait boundary ensures OPC UA specifics never leak into Deadband filtering or Store-and-Forward buffering, making MQTT Sparkplug B and Modbus TCP clean additive modules later.
