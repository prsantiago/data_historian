export type QualityCode = "Good" | "Uncertain" | "Bad";

export type DataType = "float" | "integer" | "boolean" | "string";

export type InterpolationMode = "linear" | "step";

export type SampleValue =
  | { type: "float"; value: number }
  | { type: "integer"; value: number }
  | { type: "boolean"; value: boolean }
  | { type: "string"; value: string };

export interface Sample {
  tag_id: string;
  timestamp: string;
  value: SampleValue;
  quality_code: QualityCode;
  raw_status_code?: number;
}

export interface Asset {
  id: string;
  name: string;
  parent_id?: string | null;
  asset_path: string;
}

export interface Tag {
  id: string;
  name: string;
  asset_id?: string | null;
  asset_path: string;
  engineering_unit: string;
  data_type: DataType;
  interpolation_mode: InterpolationMode;
  deadband: number;
  heartbeat_interval_ms: number;
  source_address: string;
}

export interface TagWithLatest extends Tag {
  latest_sample?: Sample | null;
}

export interface AssetTreeNode {
  asset: Asset;
  children: AssetTreeNode[];
  tags: TagWithLatest[];
}

export interface AssetTreeResponse {
  assets: AssetTreeNode[];
  unassigned_tags?: TagWithLatest[];
}

export interface SeriesSummary {
  min?: number | null;
  max?: number | null;
  last?: Sample | null;
  good_count: number;
  uncertain_count: number;
  bad_count: number;
}

export interface QualitySpan {
  quality_code: QualityCode;
  start: string;
  end: string;
  sample_count: number;
}

export interface TagSeries {
  tag_id: string;
  samples: Sample[];
  downsampled?: boolean;
  summary: SeriesSummary;
  quality_spans: QualitySpan[];
}

export interface SeriesQueryResponse {
  series: TagSeries[];
}

export type CollectorStatus = "Online" | "ReplayingBacklog" | "Offline";

export interface CollectorHealth {
  collector_id: string;
  status: CollectorStatus;
  samples_per_sec: number;
  backlog_count: number;
  buffer_disk_bytes: number;
  source_connected: boolean;
  last_ack_at?: string | null;
  last_heartbeat_at: string;
  evicted_samples: number;
}

export type WsClientMessage =
  | { type: "subscribe_tags"; tag_ids: string[] }
  | { type: "unsubscribe_tags"; tag_ids: string[] }
  | { type: "subscribe_all_tags" }
  | { type: "unsubscribe_all_tags" }
  | { type: "subscribe_collectors" }
  | { type: "unsubscribe_collectors" };

export type WsServerMessage =
  | { type: "samples"; samples: Sample[] }
  | { type: "collector_health"; collector: CollectorHealth };

export function buildWebSocketUrl(locationLike?: {
  protocol: string;
  host: string;
}): string {
  const loc =
    locationLike ??
    (typeof window !== "undefined"
      ? window.location
      : { protocol: "http:", host: "127.0.0.1:8080" });
  const wsProto = loc.protocol === "https:" ? "wss:" : "ws:";
  return `${wsProto}//${loc.host}/api/v1/ws/live`;
}

export function sampleValueToNumber(val: SampleValue): number | null {
  switch (val.type) {
    case "float":
    case "integer":
      return val.value;
    case "boolean":
      return val.value ? 1 : 0;
    case "string":
      return null;
  }
}

export function formatSampleValue(sample: Sample): string {
  switch (sample.value.type) {
    case "float":
      return sample.value.value.toFixed(2);
    case "integer":
      return String(sample.value.value);
    case "boolean":
      return sample.value.value ? "TRUE" : "FALSE";
    case "string":
      return sample.value.value;
  }
}

async function readErrorMessage(res: Response, fallback: string): Promise<string> {
  try {
    const body = (await res.json()) as { error?: string };
    if (body?.error) {
      return body.error;
    }
  } catch {
    // Ignore JSON parse failures on non-JSON error responses.
  }
  return `${fallback} (${res.status})`;
}

export async function fetchAssetTree(): Promise<AssetTreeResponse> {
  const res = await fetch("/api/v1/assets/tree");
  if (!res.ok) {
    throw new Error(await readErrorMessage(res, "Failed to fetch Asset tree"));
  }
  return res.json();
}

export async function fetchAssets(): Promise<Asset[]> {
  const res = await fetch("/api/v1/assets");
  if (!res.ok) {
    throw new Error(await readErrorMessage(res, "Failed to fetch Assets"));
  }
  return res.json();
}

export async function createAsset(asset: Asset): Promise<Asset> {
  const res = await fetch("/api/v1/assets", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(asset),
  });
  if (!res.ok) {
    throw new Error(await readErrorMessage(res, "Failed to create Asset"));
  }
  return res.json();
}

export async function deleteAsset(assetId: string): Promise<void> {
  const res = await fetch(`/api/v1/assets/${encodeURIComponent(assetId)}`, {
    method: "DELETE",
  });
  if (!res.ok) {
    throw new Error(await readErrorMessage(res, "Failed to delete Asset"));
  }
}

export async function fetchTags(): Promise<Tag[]> {
  const res = await fetch("/api/v1/tags");
  if (!res.ok) {
    throw new Error(await readErrorMessage(res, "Failed to fetch Tags"));
  }
  return res.json();
}

export async function upsertTag(tag: Tag): Promise<Tag> {
  const res = await fetch("/api/v1/tags", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(tag),
  });
  if (!res.ok) {
    throw new Error(await readErrorMessage(res, "Failed to save Tag"));
  }
  return res.json();
}

export async function updateTag(tagId: string, tag: Tag): Promise<Tag> {
  const res = await fetch(`/api/v1/tags/${encodeURIComponent(tagId)}`, {
    method: "PUT",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(tag),
  });
  if (!res.ok) {
    throw new Error(await readErrorMessage(res, "Failed to update Tag"));
  }
  return res.json();
}

export async function deleteTag(tagId: string): Promise<void> {
  const res = await fetch(`/api/v1/tags/${encodeURIComponent(tagId)}`, {
    method: "DELETE",
  });
  if (!res.ok) {
    throw new Error(await readErrorMessage(res, "Failed to delete Tag"));
  }
}

export async function fetchMultipleSeries(
  tagIds: string[],
  start: Date,
  end: Date,
  maxBuckets?: number
): Promise<TagSeries[]> {
  if (tagIds.length === 0) {
    return [];
  }
  const params = new URLSearchParams({
    tag_ids: tagIds.join(","),
    start: start.toISOString(),
    end: end.toISOString(),
  });
  if (maxBuckets !== undefined && maxBuckets > 0) {
    params.set("max_buckets", String(Math.floor(maxBuckets)));
  }
  const res = await fetch(`/api/v1/query/series?${params.toString()}`);
  if (!res.ok) {
    throw new Error(await readErrorMessage(res, "Failed to query series"));
  }
  const payload: SeriesQueryResponse = await res.json();
  return payload.series;
}

export async function fetchCollectors(): Promise<CollectorHealth[]> {
  const res = await fetch("/api/v1/collectors");
  if (!res.ok) {
    throw new Error(await readErrorMessage(res, "Failed to fetch Edge Collectors"));
  }
  return res.json();
}

export function buildCsvExportUrl(
  tagIds: string[],
  start: Date,
  end: Date
): string {
  const params = new URLSearchParams({
    tag_ids: tagIds.join(","),
    start: start.toISOString(),
    end: end.toISOString(),
  });
  return `/api/v1/export/csv?${params.toString()}`;
}
