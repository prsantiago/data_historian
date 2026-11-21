import {
  sampleValueToNumber,
  type AssetTreeNode,
  type AssetTreeResponse,
  type CollectorHealth,
  type QualitySpan,
  type Sample,
  type SeriesSummary,
  type TagSeries,
  type TagWithLatest,
  type WsClientMessage,
  type WsServerMessage,
} from "./api.ts";

export function advanceLiveWindow(
  current: { start: Date; end: Date },
  incomingSamples: Sample[]
): { start: Date; end: Date } {
  let maxTsMs = current.end.getTime();
  for (const sample of incomingSamples) {
    const tsMs = Date.parse(sample.timestamp);
    if (Number.isFinite(tsMs) && tsMs > maxTsMs) {
      maxTsMs = tsMs;
    }
  }
  const deltaMs = maxTsMs - current.end.getTime();
  if (deltaMs <= 0) {
    return current;
  }
  return {
    start: new Date(current.start.getTime() + deltaMs),
    end: new Date(maxTsMs),
  };
}

function recomputeSummary(samples: Sample[]): SeriesSummary {
  let min: number | null = null;
  let max: number | null = null;
  let goodCount = 0;
  let uncertainCount = 0;
  let badCount = 0;

  for (const sample of samples) {
    if (sample.quality_code === "Good") {
      goodCount += 1;
    } else if (sample.quality_code === "Uncertain") {
      uncertainCount += 1;
    } else {
      badCount += 1;
    }

    if (sample.quality_code !== "Bad") {
      const num = sampleValueToNumber(sample.value);
      if (num !== null && Number.isFinite(num)) {
        min = min === null ? num : Math.min(min, num);
        max = max === null ? num : Math.max(max, num);
      }
    }
  }

  return {
    min,
    max,
    last: samples.length > 0 ? samples[samples.length - 1] : null,
    good_count: goodCount,
    uncertain_count: uncertainCount,
    bad_count: badCount,
  };
}

function recomputeQualitySpans(samples: Sample[]): QualitySpan[] {
  const spans: QualitySpan[] = [];
  let active: QualitySpan | null = null;

  for (const sample of samples) {
    if (sample.quality_code === "Good") {
      if (active) {
        spans.push(active);
        active = null;
      }
      continue;
    }

    if (active && active.quality_code === sample.quality_code) {
      active.end = sample.timestamp;
      active.sample_count += 1;
    } else {
      if (active) {
        spans.push(active);
      }
      active = {
        quality_code: sample.quality_code,
        start: sample.timestamp,
        end: sample.timestamp,
        sample_count: 1,
      };
    }
  }

  if (active) {
    spans.push(active);
  }
  return spans;
}

export function mergeLiveSamplesIntoSeries(
  seriesByTag: Record<string, TagSeries>,
  incomingSamples: Sample[],
  selectedTagIds: string[],
  windowStart: Date,
  windowEnd: Date
): Record<string, TagSeries> {
  if (incomingSamples.length === 0 || selectedTagIds.length === 0) {
    return seriesByTag;
  }

  const selectedSet = new Set(selectedTagIds);
  const grouped = new Map<string, Sample[]>();

  for (const sample of incomingSamples) {
    if (!selectedSet.has(sample.tag_id)) continue;
    const list = grouped.get(sample.tag_id);
    if (list) {
      list.push(sample);
    } else {
      grouped.set(sample.tag_id, [sample]);
    }
  }

  if (grouped.size === 0) {
    return seriesByTag;
  }

  const startMs = windowStart.getTime();
  const endMs = windowEnd.getTime();
  const next: Record<string, TagSeries> = { ...seriesByTag };

  for (const [tagId, added] of grouped.entries()) {
    const existing = seriesByTag[tagId];
    const byTs = new Map<number, Sample>();

    if (existing) {
      for (const s of existing.samples) {
        const tsMs = Date.parse(s.timestamp);
        if (Number.isFinite(tsMs) && tsMs >= startMs && tsMs <= endMs) {
          byTs.set(tsMs, s);
        }
      }
    }

    for (const s of added) {
      const tsMs = Date.parse(s.timestamp);
      if (Number.isFinite(tsMs) && tsMs >= startMs && tsMs <= endMs) {
        byTs.set(tsMs, s);
      }
    }

    const mergedSamples = Array.from(byTs.entries())
      .sort((a, b) => a[0] - b[0])
      .map(([, sample]) => sample);

    next[tagId] = {
      tag_id: tagId,
      samples: mergedSamples,
      downsampled: existing?.downsampled ?? false,
      summary: recomputeSummary(mergedSamples),
      quality_spans: recomputeQualitySpans(mergedSamples),
    };
  }

  return next;
}

function updateTagLatest(
  tag: TagWithLatest,
  newestByTag: Map<string, Sample>
): TagWithLatest {
  const candidate = newestByTag.get(tag.id);
  if (!candidate) {
    return tag;
  }
  const candidateMs = Date.parse(candidate.timestamp);
  const existingMs = tag.latest_sample
    ? Date.parse(tag.latest_sample.timestamp)
    : Number.NEGATIVE_INFINITY;
  if (!Number.isFinite(candidateMs) || candidateMs < existingMs) {
    return tag;
  }
  return {
    ...tag,
    latest_sample: candidate,
  };
}

function updateAssetNode(
  node: AssetTreeNode,
  newestByTag: Map<string, Sample>
): AssetTreeNode {
  let changed = false;

  const nextChildren = node.children.map((child) => {
    const updated = updateAssetNode(child, newestByTag);
    if (updated !== child) changed = true;
    return updated;
  });

  const nextTags = node.tags.map((tag) => {
    const updated = updateTagLatest(tag, newestByTag);
    if (updated !== tag) changed = true;
    return updated;
  });

  if (!changed) {
    return node;
  }
  return {
    asset: node.asset,
    children: nextChildren,
    tags: nextTags,
  };
}

export function applyLiveSamplesToAssetTree(
  tree: AssetTreeResponse,
  incomingSamples: Sample[]
): AssetTreeResponse {
  if (incomingSamples.length === 0) {
    return tree;
  }

  const newestByTag = new Map<string, Sample>();
  for (const sample of incomingSamples) {
    const tsMs = Date.parse(sample.timestamp);
    if (!Number.isFinite(tsMs)) continue;
    const prev = newestByTag.get(sample.tag_id);
    if (!prev || tsMs >= Date.parse(prev.timestamp)) {
      newestByTag.set(sample.tag_id, sample);
    }
  }

  if (newestByTag.size === 0) {
    return tree;
  }

  let changed = false;
  const nextAssets = tree.assets.map((root) => {
    const updated = updateAssetNode(root, newestByTag);
    if (updated !== root) changed = true;
    return updated;
  });

  const existingUnassigned = tree.unassigned_tags ?? [];
  const nextUnassigned = existingUnassigned.map((tag) => {
    const updated = updateTagLatest(tag, newestByTag);
    if (updated !== tag) changed = true;
    return updated;
  });

  if (!changed) {
    return tree;
  }

  return {
    assets: nextAssets,
    unassigned_tags: nextUnassigned,
  };
}

export function upsertCollectorHealth(
  collectors: CollectorHealth[],
  updated: CollectorHealth
): CollectorHealth[] {
  const index = collectors.findIndex(
    (c) => c.collector_id === updated.collector_id
  );
  const next =
    index >= 0
      ? collectors.map((c, i) => (i === index ? updated : c))
      : [...collectors, updated];
  return next.sort((a, b) => a.collector_id.localeCompare(b.collector_id));
}

export type ConnectionState =
  | "connecting"
  | "connected"
  | "reconnecting"
  | "disconnected";

export interface LiveSubscriptionState {
  tagIds: string[];
  allTags: boolean;
  collectors: boolean;
}

export interface WebSocketLike {
  readyState: number;
  send(data: string): void;
  close(): void;
  onopen: (() => void) | null;
  onmessage: ((event: { data: string }) => void) | null;
  onclose: (() => void) | null;
  onerror: (() => void) | null;
}

export interface LiveStreamClientOptions {
  url: string;
  createWebSocket?: (url: string) => WebSocketLike;
  scheduleTimeout?: (fn: () => void, delayMs: number) => unknown;
  clearScheduledTimeout?: (id: unknown) => void;
  initialBackoffMs?: number;
  maxBackoffMs?: number;
  onSamples: (samples: Sample[]) => void;
  onCollectorHealth: (collector: CollectorHealth) => void;
  onConnectionStateChange?: (state: ConnectionState) => void;
  onReconnect?: () => void;
}

const WS_OPEN = 1;

export class LiveStreamClient {
  private readonly url: string;
  private readonly createWebSocket: (url: string) => WebSocketLike;
  private readonly scheduleTimeout: (fn: () => void, delayMs: number) => unknown;
  private readonly clearScheduledTimeout: (id: unknown) => void;
  private readonly initialBackoffMs: number;
  private readonly maxBackoffMs: number;
  private readonly onSamples: (samples: Sample[]) => void;
  private readonly onCollectorHealth: (collector: CollectorHealth) => void;
  private readonly onConnectionStateChange?: (state: ConnectionState) => void;
  private readonly onReconnect?: () => void;

  private ws: WebSocketLike | null = null;
  private closed = false;
  private hasConnectedOnce = false;
  private reconnectAttempts = 0;
  private reconnectTimer: unknown = null;

  private desiredSubs: LiveSubscriptionState = {
    tagIds: [],
    allTags: false,
    collectors: false,
  };
  private activeSubs: LiveSubscriptionState = {
    tagIds: [],
    allTags: false,
    collectors: false,
  };

  constructor(options: LiveStreamClientOptions) {
    this.url = options.url;
    this.createWebSocket =
      options.createWebSocket ??
      ((u: string) => new WebSocket(u) as unknown as WebSocketLike);
    this.scheduleTimeout =
      options.scheduleTimeout ??
      ((fn, ms) => globalThis.setTimeout(fn, ms));
    this.clearScheduledTimeout =
      options.clearScheduledTimeout ??
      ((id) => globalThis.clearTimeout(id as ReturnType<typeof setTimeout>));
    this.initialBackoffMs = options.initialBackoffMs ?? 500;
    this.maxBackoffMs = options.maxBackoffMs ?? 10_000;
    this.onSamples = options.onSamples;
    this.onCollectorHealth = options.onCollectorHealth;
    this.onConnectionStateChange = options.onConnectionStateChange;
    this.onReconnect = options.onReconnect;
  }

  connect(): void {
    if (this.closed || this.ws) {
      return;
    }
    this.openSocket();
  }

  setSubscriptions(next: LiveSubscriptionState): void {
    const normalized: LiveSubscriptionState = {
      tagIds: Array.from(new Set(next.tagIds)),
      allTags: next.allTags,
      collectors: next.collectors,
    };
    this.desiredSubs = normalized;
    if (this.ws && this.ws.readyState === WS_OPEN) {
      this.syncSubscriptions();
    }
  }

  close(): void {
    this.closed = true;
    if (this.reconnectTimer !== null) {
      this.clearScheduledTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    if (this.ws) {
      const socket = this.ws;
      this.ws = null;
      socket.onopen = null;
      socket.onmessage = null;
      socket.onclose = null;
      socket.onerror = null;
      socket.close();
    }
    this.onConnectionStateChange?.("disconnected");
  }

  private openSocket(): void {
    if (this.closed) return;
    this.onConnectionStateChange?.(
      this.hasConnectedOnce ? "reconnecting" : "connecting"
    );

    const socket = this.createWebSocket(this.url);
    this.ws = socket;

    socket.onopen = () => {
      if (this.closed || this.ws !== socket) return;
      const isReconnect = this.hasConnectedOnce;
      this.hasConnectedOnce = true;
      this.reconnectAttempts = 0;
      this.activeSubs = { tagIds: [], allTags: false, collectors: false };
      this.syncSubscriptions();
      this.onConnectionStateChange?.("connected");
      if (isReconnect) {
        this.onReconnect?.();
      }
    };

    socket.onmessage = (event) => {
      if (this.closed || this.ws !== socket) return;
      if (typeof event.data !== "string") return;
      try {
        const parsed = JSON.parse(event.data) as WsServerMessage;
        if (parsed.type === "samples" && Array.isArray(parsed.samples)) {
          this.onSamples(parsed.samples);
        } else if (parsed.type === "collector_health" && parsed.collector) {
          this.onCollectorHealth(parsed.collector);
        }
      } catch {
        // Ignore malformed server frames.
      }
    };

    socket.onerror = () => {
      // Errors are followed by onclose, which schedules reconnection.
    };

    socket.onclose = () => {
      if (this.ws === socket) {
        this.ws = null;
      }
      if (this.closed) return;
      this.scheduleReconnect();
    };
  }

  private scheduleReconnect(): void {
    if (this.closed || this.reconnectTimer !== null) {
      return;
    }
    this.onConnectionStateChange?.("reconnecting");
    const delayMs = Math.min(
      this.maxBackoffMs,
      this.initialBackoffMs * Math.pow(2, this.reconnectAttempts)
    );
    this.reconnectAttempts += 1;
    this.reconnectTimer = this.scheduleTimeout(() => {
      this.reconnectTimer = null;
      this.openSocket();
    }, delayMs);
  }

  private sendMessage(msg: WsClientMessage): void {
    if (this.ws && this.ws.readyState === WS_OPEN) {
      this.ws.send(JSON.stringify(msg));
    }
  }

  private syncSubscriptions(): void {
    const prevTags = new Set(this.activeSubs.tagIds);
    const nextTags = new Set(this.desiredSubs.tagIds);

    const toAdd = this.desiredSubs.tagIds.filter((id) => !prevTags.has(id));
    const toRemove = this.activeSubs.tagIds.filter((id) => !nextTags.has(id));

    if (toAdd.length > 0) {
      this.sendMessage({ type: "subscribe_tags", tag_ids: toAdd });
    }
    if (toRemove.length > 0) {
      this.sendMessage({ type: "unsubscribe_tags", tag_ids: toRemove });
    }

    if (this.desiredSubs.allTags !== this.activeSubs.allTags) {
      this.sendMessage({
        type: this.desiredSubs.allTags
          ? "subscribe_all_tags"
          : "unsubscribe_all_tags",
      });
    }

    if (this.desiredSubs.collectors !== this.activeSubs.collectors) {
      this.sendMessage({
        type: this.desiredSubs.collectors
          ? "subscribe_collectors"
          : "unsubscribe_collectors",
      });
    }

    this.activeSubs = {
      tagIds: [...this.desiredSubs.tagIds],
      allTags: this.desiredSubs.allTags,
      collectors: this.desiredSubs.collectors,
    };
  }
}
