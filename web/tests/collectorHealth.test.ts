import { describe, it } from "node:test";
import assert from "node:assert/strict";
import {
  formatBytes,
  formatCollectorStatus,
  formatIngestionRate,
  formatRelativeTimestamp,
  summarizeCollectors,
} from "../src/collectorHealth.ts";
import type { CollectorHealth } from "../src/api.ts";

describe("collectorHealth formatting helpers", () => {
  it("formats canonical CollectorStatus labels", () => {
    assert.equal(formatCollectorStatus("Online"), "Online");
    assert.equal(formatCollectorStatus("ReplayingBacklog"), "Replaying Backlog");
    assert.equal(formatCollectorStatus("Offline"), "Offline");
  });

  it("formats Store-and-Forward Buffer disk usage cleanly", () => {
    assert.equal(formatBytes(0), "0 B");
    assert.equal(formatBytes(512), "512 B");
    assert.equal(formatBytes(1536), "1.5 KB");
    assert.equal(formatBytes(2_621_440), "2.5 MB");
  });

  it("formats ingestion rate in Samples/s", () => {
    assert.equal(formatIngestionRate(0), "0.0 Samples/s");
    assert.equal(formatIngestionRate(42.56), "42.6 Samples/s");
  });

  it("formats relative last-ACK and heartbeat timestamps", () => {
    const now = Date.parse("2026-02-01T10:05:00Z");
    assert.equal(formatRelativeTimestamp(null, now), "Never");
    assert.equal(formatRelativeTimestamp("2026-02-01T10:04:59Z", now), "Just now");
    assert.equal(formatRelativeTimestamp("2026-02-01T10:04:45Z", now), "15s ago");
    assert.equal(formatRelativeTimestamp("2026-02-01T10:02:00Z", now), "3m ago");
  });

  it("summarizes registered Edge Collectors across statuses and total Backlog", () => {
    const collectors: CollectorHealth[] = [
      {
        collector_id: "edge-1",
        status: "Online",
        samples_per_sec: 12.5,
        backlog_count: 0,
        buffer_disk_bytes: 16_384,
        source_connected: true,
        last_ack_at: "2026-02-01T10:04:59Z",
        last_heartbeat_at: "2026-02-01T10:04:59Z",
        evicted_samples: 0,
      },
      {
        collector_id: "edge-2",
        status: "ReplayingBacklog",
        samples_per_sec: 85.0,
        backlog_count: 340,
        buffer_disk_bytes: 131_072,
        source_connected: true,
        last_ack_at: "2026-02-01T10:04:58Z",
        last_heartbeat_at: "2026-02-01T10:04:58Z",
        evicted_samples: 5,
      },
      {
        collector_id: "edge-3",
        status: "Offline",
        samples_per_sec: 0,
        backlog_count: 120,
        buffer_disk_bytes: 65_536,
        source_connected: false,
        last_ack_at: null,
        last_heartbeat_at: "2026-02-01T10:00:00Z",
        evicted_samples: 0,
      },
    ];

    const summary = summarizeCollectors(collectors);
    assert.deepEqual(summary, {
      total: 3,
      online: 1,
      replaying: 1,
      offline: 1,
      totalBacklog: 460,
      totalRate: 97.5,
    });
  });
});
