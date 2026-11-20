# Data Historian

An operational technology (OT) system that reliably collects, filters, stores, and visualizes time-series measurements from industrial machinery.

## Language

### Asset & Tag Model

**Asset**:
A physical or logical industrial entity such as a site, area, production line, tank, or pump that owns Tags or child Assets.
_Avoid_: Device, node, folder, equipment

**Asset Path**:
The hierarchical address of an Asset or Tag from root to leaf (for example, `Site / Area / Machine / Tag`).
_Avoid_: Topic, namespace path, tree path

**Tag**:
A named measurement or state channel mapped to a single source point on an industrial machine, together with its metadata (Asset Path, Engineering Unit, data type, Interpolation Mode, and Deadband).
_Avoid_: Metric, series, signal, channel, point definition

**Engineering Unit**:
The physical unit of measure associated with a Tag, such as `°C`, `bar`, `L/min`, or `RPM`.
_Avoid_: UOM, unit string

**Interpolation Mode**:
A per-Tag rule defining how values behave between recorded Samples: `linear` for continuous measurements (such as temperature) or `step` for discrete states (such as pump on/off).
_Avoid_: Plot style, line type, fill mode

### Data Fidelity & Filtering

**Sample**:
A single recorded observation of a Tag consisting of a timestamp, a typed value (float, integer, boolean, or string), and a Quality Code.
_Avoid_: Reading, data point, row, event, measurement

**Quality Code**:
The operational trustworthiness status attached to every Sample: `Good` (valid measurement), `Uncertain` (suspect or degraded), or `Bad` (sensor fault, communication loss, or invalid value).
_Avoid_: Status flag, health bit, validity

**Deadband**:
A per-Tag change threshold used by an Edge Collector to discard Samples whose value changed too little since the last forwarded Sample.
_Avoid_: Exception filter, noise gate, threshold filter

**Heartbeat Interval**:
The maximum duration a Tag may remain suppressed by its Deadband before the Edge Collector forces a Sample through to confirm the Tag is still alive.
_Avoid_: Max interval, keepalive, compression timeout

### Collection & Storage

**Edge Collector**:
An autonomous collection process deployed near industrial sources that reads Tags, applies Deadband filtering, buffers Samples locally during outages, and forwards batches to a Historian Server.
_Avoid_: Agent, poller, scraper, sender, gateway

**Protocol Driver**:
A pluggable industrial communications module inside an Edge Collector that reads Samples and Quality Codes from a specific machine protocol.
_Avoid_: Connector, plugin, client, interface

**Store-and-Forward Buffer**:
Durable local storage inside an Edge Collector that queues Samples whenever the Historian Server is unreachable so no history is lost across network or server outages.
_Avoid_: Local cache, offline queue, spill buffer

**Backlog**:
The queued Samples waiting in a Store-and-Forward Buffer to be replayed and confirmed by the Historian Server after an outage.
_Avoid_: Queue lag, pending rows, unsent buffer

**Historian Server**:
The central service that receives Sample batches from Edge Collectors, persists history and Tag configuration, computes downsampled queries, and serves the user interface.
_Avoid_: Backend, core service, receiver, API server

### Querying & Visualization

**Downsampling Bucket**:
A fixed time slice sized to the chart's display width, reduced to its `Min`, `Max`, `First`, and `Last` Good Samples so long time ranges render rapidly without hiding spikes.
_Avoid_: Rollup, aggregate window, decimation bin

**Trend Workspace**:
The interactive multi-Tag charting view where an operator browses the Asset hierarchy, plots live or historical Samples, inspects Quality Code gaps, and exports data.
_Avoid_: Dashboard, graph view, plot screen

**System Health & Config View**:
The operational screen showing live Edge Collector connectivity, ingestion rate, Store-and-Forward Backlog depth, and Tag configuration controls.
_Avoid_: Admin panel, settings page, status view

### Simulation & Verification

**Factory Simulator**:
A software-emulated industrial plant that exposes live machine Tags over an industrial protocol and injects controlled Faults for testing and demonstrations.
_Avoid_: Fake PLC, mock server, data generator

**Scenario**:
A declarative, parameterized profile defining a Factory Simulator's Tag count, sampling cadence, random seed, and Fault rates for repeatable testing.
_Avoid_: Script, test case, simulation config

**Fault**:
An intentionally injected industrial failure in a Factory Simulator—such as a broken sensor (`Bad` Quality Code), value spike, or source disconnect.
_Avoid_: Chaos event, error injection, anomaly

**History Seeder**:
The bulk generation mode of the Factory Simulator that backfills configurable spans of synthetic historical Samples for long-range query and storage testing.
_Avoid_: Backfill tool, loader, dummy seeder
