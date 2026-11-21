export type QualityCode = "Good" | "Uncertain" | "Bad";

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

export interface Tag {
  id: string;
  name: string;
  asset_path: string;
  engineering_unit: string;
  data_type: "float" | "integer" | "boolean" | "string";
  interpolation_mode: "linear" | "step";
  deadband: number;
  heartbeat_interval_ms: number;
  source_address: string;
}

export interface TagSeries {
  tag_id: string;
  samples: Sample[];
}

export interface SeriesQueryResponse {
  series: TagSeries[];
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

export async function fetchTags(): Promise<Tag[]> {
  const res = await fetch("/api/v1/tags");
  if (!res.ok) {
    throw new Error(`Failed to fetch Tags (${res.status})`);
  }
  return res.json();
}

export async function fetchSeries(
  tagId: string,
  start: Date,
  end: Date
): Promise<TagSeries> {
  const params = new URLSearchParams({
    tag_ids: tagId,
    start: start.toISOString(),
    end: end.toISOString(),
  });
  const res = await fetch(`/api/v1/query/series?${params.toString()}`);
  if (!res.ok) {
    throw new Error(`Failed to query series (${res.status})`);
  }
  const payload: SeriesQueryResponse = await res.json();
  return payload.series[0] ?? { tag_id: tagId, samples: [] };
}
