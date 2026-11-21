import type { CollectorHealth, CollectorStatus } from "./api";

export interface CollectorFleetSummary {
  total: number;
  online: number;
  replaying: number;
  offline: number;
  totalBacklog: number;
  totalRate: number;
}

export function formatCollectorStatus(status: CollectorStatus): string {
  switch (status) {
    case "Online":
      return "Online";
    case "ReplayingBacklog":
      return "Replaying Backlog";
    case "Offline":
      return "Offline";
  }
}

export function formatBytes(bytes: number): string {
  if (!Number.isFinite(bytes) || bytes <= 0) {
    return "0 B";
  }
  if (bytes < 1024) {
    return `${Math.round(bytes)} B`;
  }
  const kb = bytes / 1024;
  if (kb < 1024) {
    return `${kb.toFixed(1)} KB`;
  }
  const mb = kb / 1024;
  if (mb < 1024) {
    return `${mb.toFixed(1)} MB`;
  }
  return `${(mb / 1024).toFixed(2)} GB`;
}

export function formatIngestionRate(samplesPerSec: number): string {
  const safe = Number.isFinite(samplesPerSec) && samplesPerSec > 0 ? samplesPerSec : 0;
  return `${safe.toFixed(1)} Samples/s`;
}

export function formatRelativeTimestamp(
  iso?: string | null,
  nowMs: number = Date.now()
): string {
  if (!iso) {
    return "Never";
  }
  const ts = Date.parse(iso);
  if (Number.isNaN(ts)) {
    return "Never";
  }
  const diffSec = Math.max(0, Math.floor((nowMs - ts) / 1000));
  if (diffSec < 3) {
    return "Just now";
  }
  if (diffSec < 60) {
    return `${diffSec}s ago`;
  }
  const diffMin = Math.floor(diffSec / 60);
  if (diffMin < 60) {
    return `${diffMin}m ago`;
  }
  const diffHr = Math.floor(diffMin / 60);
  return `${diffHr}h ago`;
}

export function summarizeCollectors(
  collectors: CollectorHealth[]
): CollectorFleetSummary {
  let online = 0;
  let replaying = 0;
  let offline = 0;
  let totalBacklog = 0;
  let totalRate = 0;

  for (const c of collectors) {
    if (c.status === "Online") online += 1;
    else if (c.status === "ReplayingBacklog") replaying += 1;
    else offline += 1;

    totalBacklog += c.backlog_count;
    totalRate += c.samples_per_sec;
  }

  return {
    total: collectors.length,
    online,
    replaying,
    offline,
    totalBacklog,
    totalRate,
  };
}
