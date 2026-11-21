import { describe, it } from "node:test";
import assert from "node:assert/strict";
import {
  advanceLiveWindow,
  applyLiveSamplesToAssetTree,
  LiveStreamClient,
  mergeLiveSamplesIntoSeries,
  upsertCollectorHealth,
  type ConnectionState,
  type WebSocketLike,
} from "../src/liveStream.ts";
import {
  buildWebSocketUrl,
  type AssetTreeResponse,
  type CollectorHealth,
  type Sample,
  type TagSeries,
} from "../src/api.ts";
import {
  BAD_QUALITY_LABEL,
  formatQualitySampleLabel,
  qualityBadgeClass,
  qualityDotClass,
  qualityTextClass,
} from "../src/quality.ts";

describe("WebSocket URL builder and shared QualityCode helpers", () => {
  it("builds /api/v1/ws/live WebSocket URL for http and https", () => {
    assert.equal(
      buildWebSocketUrl({ protocol: "http:", host: "127.0.0.1:8080" }),
      "ws://127.0.0.1:8080/api/v1/ws/live"
    );
    assert.equal(
      buildWebSocketUrl({ protocol: "https:", host: "historian.local" }),
      "wss://historian.local/api/v1/ws/live"
    );
  });

  it("provides consistent QualityCode dot, badge, text classes and labels", () => {
    assert.equal(qualityDotClass("Good"), "bg-emerald-400");
    assert.equal(qualityDotClass("Uncertain"), "bg-amber-400");
    assert.equal(qualityDotClass("Bad"), "bg-rose-500");
    assert.equal(qualityDotClass(undefined), "bg-slate-600");

    assert.equal(
      qualityBadgeClass("Good"),
      "bg-emerald-500/20 text-emerald-300"
    );
    assert.equal(
      qualityBadgeClass("Uncertain"),
      "bg-amber-500/20 text-amber-300"
    );
    assert.equal(qualityBadgeClass("Bad"), "bg-rose-500/20 text-rose-300");

    assert.equal(qualityTextClass("Good"), "text-emerald-300");
    assert.equal(qualityTextClass("Uncertain"), "text-amber-300");
    assert.equal(qualityTextClass("Bad"), "font-semibold text-rose-400");

    assert.equal(
      formatQualitySampleLabel(
        {
          tag_id: "t",
          timestamp: "2026-02-01T10:00:00Z",
          value: { type: "float", value: 75.1 },
          quality_code: "Bad",
        },
        "°C"
      ),
      BAD_QUALITY_LABEL
    );
    assert.equal(
      formatQualitySampleLabel(
        {
          tag_id: "t",
          timestamp: "2026-02-01T10:00:00Z",
          value: { type: "float", value: 75.1 },
          quality_code: "Good",
        },
        "°C"
      ),
      "75.10 °C"
    );
  });
});

describe("Live Trend Workspace series merge", () => {
  it("advances sliding Live window when incoming Samples exceed window end", () => {
    const start = new Date("2026-02-01T10:00:00Z");
    const end = new Date("2026-02-01T10:05:00Z");
    const incoming: Sample[] = [
      {
        tag_id: "temp",
        timestamp: "2026-02-01T10:05:02Z",
        value: { type: "float", value: 72.4 },
        quality_code: "Good",
      },
    ];

    const next = advanceLiveWindow({ start, end }, incoming);
    assert.equal(next.start.toISOString(), "2026-02-01T10:00:02.000Z");
    assert.equal(next.end.toISOString(), "2026-02-01T10:05:02.000Z");
  });

  it("merges live Samples chronologically, prunes expired points, and updates summary/quality spans excluding Bad from min/max", () => {
    const initial: Record<string, TagSeries> = {
      temp: {
        tag_id: "temp",
        samples: [
          {
            tag_id: "temp",
            timestamp: "2026-02-01T10:00:00Z",
            value: { type: "float", value: 50.0 },
            quality_code: "Good",
          },
          {
            tag_id: "temp",
            timestamp: "2026-02-01T10:01:00Z",
            value: { type: "float", value: 70.0 },
            quality_code: "Good",
          },
        ],
        summary: {
          min: 50.0,
          max: 70.0,
          good_count: 2,
          uncertain_count: 0,
          bad_count: 0,
        },
        quality_spans: [],
      },
    };

    const incoming: Sample[] = [
      {
        tag_id: "temp",
        timestamp: "2026-02-01T10:02:00Z",
        value: { type: "float", value: 999.0 },
        quality_code: "Bad",
      },
      {
        tag_id: "temp",
        timestamp: "2026-02-01T10:03:00Z",
        value: { type: "float", value: 75.0 },
        quality_code: "Good",
      },
      {
        tag_id: "unselected",
        timestamp: "2026-02-01T10:03:00Z",
        value: { type: "float", value: 12.0 },
        quality_code: "Good",
      },
    ];

    // Window starts at 10:00:30 so the 10:00:00 sample (50.0) is pruned.
    const next = mergeLiveSamplesIntoSeries(
      initial,
      incoming,
      ["temp"],
      new Date("2026-02-01T10:00:30Z"),
      new Date("2026-02-01T10:05:30Z")
    );

    assert.equal(next.unselected, undefined);
    const temp = next.temp;
    assert.equal(temp.samples.length, 3);
    assert.deepEqual(
      temp.samples.map((s) => s.timestamp),
      [
        "2026-02-01T10:01:00Z",
        "2026-02-01T10:02:00Z",
        "2026-02-01T10:03:00Z",
      ]
    );
    assert.equal(temp.summary.min, 70.0);
    assert.equal(temp.summary.max, 75.0);
    assert.equal(temp.summary.good_count, 2);
    assert.equal(temp.summary.bad_count, 1);
    assert.equal(temp.summary.last?.timestamp, "2026-02-01T10:03:00Z");
    assert.equal(temp.quality_spans.length, 1);
    assert.equal(temp.quality_spans[0].quality_code, "Bad");
  });
});

describe("Asset Explorer and Collector Health live state updates", () => {
  it("updates nested and unassigned Tag latest_sample and Quality Code while ignoring stale out-of-order Samples", () => {
    const tree: AssetTreeResponse = {
      assets: [
        {
          asset: {
            id: "site-1",
            name: "Plant A",
            asset_path: "PlantA",
          },
          children: [
            {
              asset: {
                id: "pump-1",
                name: "Pump 1",
                parent_id: "site-1",
                asset_path: "PlantA/Pump1",
              },
              children: [],
              tags: [
                {
                  id: "pump-flow",
                  name: "Flow",
                  asset_id: "pump-1",
                  asset_path: "PlantA/Pump1/Flow",
                  engineering_unit: "L/min",
                  data_type: "float",
                  interpolation_mode: "linear",
                  deadband: 0.1,
                  heartbeat_interval_ms: 10000,
                  source_address: "ns=2;s=Pump1.Flow",
                  latest_sample: {
                    tag_id: "pump-flow",
                    timestamp: "2026-02-01T10:05:00Z",
                    value: { type: "float", value: 42.0 },
                    quality_code: "Good",
                  },
                },
              ],
            },
          ],
          tags: [],
        },
      ],
      unassigned_tags: [
        {
          id: "orphan-temp",
          name: "Orphan Temp",
          asset_id: null,
          asset_path: "Orphan/Temp",
          engineering_unit: "°C",
          data_type: "float",
          interpolation_mode: "linear",
          deadband: 0,
          heartbeat_interval_ms: 10000,
          source_address: "",
          latest_sample: null,
        },
      ],
    };

    const next = applyLiveSamplesToAssetTree(tree, [
      // Stale older sample for pump-flow -> must be ignored
      {
        tag_id: "pump-flow",
        timestamp: "2026-02-01T10:04:55Z",
        value: { type: "float", value: 10.0 },
        quality_code: "Good",
      },
      // Newer Bad sample for pump-flow -> must update value and quality_code
      {
        tag_id: "pump-flow",
        timestamp: "2026-02-01T10:05:05Z",
        value: { type: "float", value: 0.0 },
        quality_code: "Bad",
      },
      // First sample for unassigned tag
      {
        tag_id: "orphan-temp",
        timestamp: "2026-02-01T10:05:01Z",
        value: { type: "float", value: 65.5 },
        quality_code: "Uncertain",
      },
    ]);

    const pumpFlow = next.assets[0].children[0].tags[0];
    assert.equal(pumpFlow.latest_sample?.quality_code, "Bad");
    assert.equal(pumpFlow.latest_sample?.timestamp, "2026-02-01T10:05:05Z");

    const orphan = next.unassigned_tags?.[0];
    assert.equal(orphan?.latest_sample?.quality_code, "Uncertain");
    assert.deepEqual(orphan?.latest_sample?.value, {
      type: "float",
      value: 65.5,
    });
  });

  it("upserts Edge Collector health updates sorted by collector_id", () => {
    const c1: CollectorHealth = {
      collector_id: "edge-b",
      status: "Online",
      samples_per_sec: 10,
      backlog_count: 0,
      buffer_disk_bytes: 4096,
      source_connected: true,
      last_heartbeat_at: "2026-02-01T10:00:00Z",
      evicted_samples: 0,
    };
    const c2: CollectorHealth = {
      collector_id: "edge-a",
      status: "ReplayingBacklog",
      samples_per_sec: 55,
      backlog_count: 200,
      buffer_disk_bytes: 32768,
      source_connected: true,
      last_heartbeat_at: "2026-02-01T10:00:01Z",
      evicted_samples: 0,
    };

    let list = upsertCollectorHealth([], c1);
    list = upsertCollectorHealth(list, c2);
    assert.deepEqual(
      list.map((c) => c.collector_id),
      ["edge-a", "edge-b"]
    );

    const updatedC2: CollectorHealth = {
      ...c2,
      status: "Online",
      backlog_count: 0,
      samples_per_sec: 12,
    };
    list = upsertCollectorHealth(list, updatedC2);
    assert.equal(list.length, 2);
    assert.equal(list[0].status, "Online");
    assert.equal(list[0].backlog_count, 0);
  });
});

class FakeWebSocket implements WebSocketLike {
  static OPEN = 1;
  static CLOSED = 3;
  readyState = 0;
  sent: string[] = [];
  onopen: (() => void) | null = null;
  onmessage: ((event: { data: string }) => void) | null = null;
  onclose: (() => void) | null = null;
  onerror: (() => void) | null = null;
  closedByClient = false;

  send(data: string): void {
    this.sent.push(data);
  }

  close(): void {
    this.closedByClient = true;
    this.readyState = FakeWebSocket.CLOSED;
  }

  triggerOpen(): void {
    this.readyState = FakeWebSocket.OPEN;
    this.onopen?.();
  }

  triggerMessage(payload: unknown): void {
    this.onmessage?.({ data: JSON.stringify(payload) });
  }

  triggerDrop(): void {
    this.readyState = FakeWebSocket.CLOSED;
    this.onclose?.();
  }
}

describe("LiveStreamClient lifecycle and reconnect", () => {
  it("subscribes on open, reconnects with backoff on drop, and triggers resync callback", () => {
    const sockets: FakeWebSocket[] = [];
    const scheduled: { delayMs: number; fn: () => void; cleared: boolean }[] =
      [];
    const states: ConnectionState[] = [];
    const receivedSamples: Sample[][] = [];
    const receivedCollectors: CollectorHealth[] = [];
    let reconnectCount = 0;

    const client = new LiveStreamClient({
      url: "ws://localhost/api/v1/ws",
      createWebSocket: () => {
        const ws = new FakeWebSocket();
        sockets.push(ws);
        return ws;
      },
      scheduleTimeout: (fn, delayMs) => {
        const entry = { delayMs, fn, cleared: false };
        scheduled.push(entry);
        return scheduled.length;
      },
      clearScheduledTimeout: (id) => {
        const entry = scheduled[(id as number) - 1];
        if (entry) entry.cleared = true;
      },
      initialBackoffMs: 500,
      maxBackoffMs: 4000,
      onSamples: (samples) => receivedSamples.push(samples),
      onCollectorHealth: (collector) => receivedCollectors.push(collector),
      onConnectionStateChange: (state) => states.push(state),
      onReconnect: () => {
        reconnectCount += 1;
      },
    });

    client.setSubscriptions({
      tagIds: ["temp-1"],
      allTags: true,
      collectors: true,
    });
    client.connect();

    assert.equal(sockets.length, 1);
    assert.equal(states.at(-1), "connecting");

    sockets[0].triggerOpen();
    assert.equal(states.at(-1), "connected");
    assert.equal(reconnectCount, 0);
    assert.deepEqual(
      sockets[0].sent.map((s) => JSON.parse(s)),
      [
        { type: "subscribe_tags", tag_ids: ["temp-1"] },
        { type: "subscribe_all_tags" },
        { type: "subscribe_collectors" },
      ]
    );

    // Incoming messages dispatch cleanly
    sockets[0].triggerMessage({
      type: "samples",
      samples: [
        {
          tag_id: "temp-1",
          timestamp: "2026-02-01T10:00:00Z",
          value: { type: "float", value: 22.5 },
          quality_code: "Good",
        },
      ],
    });
    assert.equal(receivedSamples.length, 1);
    assert.equal(receivedSamples[0][0].tag_id, "temp-1");

    // Simulate network drop -> schedules reconnect with 500ms backoff
    sockets[0].triggerDrop();
    assert.equal(states.at(-1), "reconnecting");
    assert.equal(scheduled.length, 1);
    assert.equal(scheduled[0].delayMs, 500);

    // Fire reconnect timer -> second socket drops immediately -> backoff doubles to 1000ms
    scheduled[0].fn();
    assert.equal(sockets.length, 2);
    sockets[1].triggerDrop();
    assert.equal(scheduled.length, 2);
    assert.equal(scheduled[1].delayMs, 1000);

    // Fire second reconnect timer -> third socket connects -> invokes onReconnect and re-subscribes
    scheduled[1].fn();
    assert.equal(sockets.length, 3);
    sockets[2].triggerOpen();
    assert.equal(states.at(-1), "connected");
    assert.equal(reconnectCount, 1);
    assert.equal(sockets[2].sent.length, 3);

    // Client close stops further reconnects
    client.close();
    assert.equal(states.at(-1), "disconnected");
    assert.equal(sockets[2].closedByClient, true);
  });
});
