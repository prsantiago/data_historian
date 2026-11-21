import {
  sampleValueToNumber,
  type InterpolationMode,
  type QualityCode,
  type QualitySpan,
  type Sample,
  type SeriesSummary,
} from "./api.ts";

export interface PlottedSeries {
  tagId: string;
  label: string;
  engineeringUnit?: string;
  interpolationMode?: InterpolationMode;
  color: string;
  samples: Sample[];
  summary?: SeriesSummary;
  qualitySpans?: QualitySpan[];
}

export interface ChartQualityBand {
  seriesIndex: number;
  tagId: string;
  color: string;
  qualityCode: "Bad" | "Uncertain";
  startSec: number;
  endSec: number;
  sampleCount: number;
}

export interface PreparedChartData {
  timestamps: number[];
  seriesValues: (number | null | undefined)[][];
  seriesQualities: (QualityCode | undefined)[][];
  badSpans: ChartQualityBand[];
  uncertainSpans: ChartQualityBand[];
}

function deriveSpansFromSamples(samples: Sample[]): QualitySpan[] {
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

export function prepareChartData(seriesList: PlottedSeries[]): PreparedChartData {
  const timestampSet = new Set<number>();

  const perSeriesValueMaps: Map<number, number | null>[] = [];
  const perSeriesQualityMaps: Map<number, QualityCode>[] = [];
  const badSpans: ChartQualityBand[] = [];
  const uncertainSpans: ChartQualityBand[] = [];

  seriesList.forEach((series, seriesIndex) => {
    const valueMap = new Map<number, number | null>();
    const qualityMap = new Map<number, QualityCode>();

    for (const sample of series.samples) {
      const tsSec = Date.parse(sample.timestamp) / 1000;
      timestampSet.add(tsSec);
      qualityMap.set(tsSec, sample.quality_code);
      // Bad Quality Code Samples MUST map to explicit null (gap), never 0 or interpolated.
      valueMap.set(
        tsSec,
        sample.quality_code === "Bad" ? null : sampleValueToNumber(sample.value)
      );
    }

    perSeriesValueMaps.push(valueMap);
    perSeriesQualityMaps.push(qualityMap);

    const spans =
      series.qualitySpans !== undefined
        ? series.qualitySpans
        : deriveSpansFromSamples(series.samples);

    for (const span of spans) {
      if (span.quality_code === "Bad" || span.quality_code === "Uncertain") {
        const band: ChartQualityBand = {
          seriesIndex,
          tagId: series.tagId,
          color: series.color,
          qualityCode: span.quality_code,
          startSec: Date.parse(span.start) / 1000,
          endSec: Date.parse(span.end) / 1000,
          sampleCount: span.sample_count,
        };
        if (span.quality_code === "Bad") {
          badSpans.push(band);
        } else {
          uncertainSpans.push(band);
        }
      }
    }
  });

  const timestamps = Array.from(timestampSet).sort((a, b) => a - b);

  // Use `undefined` for timestamps belonging only to other Tags so uPlot connects
  // valid points without false gaps, while `null` strictly represents Bad Quality gaps.
  const seriesValues: (number | null | undefined)[][] = perSeriesValueMaps.map(
    (valueMap) =>
      timestamps.map((ts) => (valueMap.has(ts) ? valueMap.get(ts)! : undefined))
  );

  const seriesQualities: (QualityCode | undefined)[][] =
    perSeriesQualityMaps.map((qualityMap) =>
      timestamps.map((ts) => qualityMap.get(ts))
    );

  return {
    timestamps,
    seriesValues,
    seriesQualities,
    badSpans,
    uncertainSpans,
  };
}

export function formatLegendValue(
  val: number | null | undefined,
  quality: QualityCode | undefined,
  engineeringUnit?: string
): string {
  if (quality === "Bad") {
    return "BAD";
  }
  if (val === null || val === undefined || Number.isNaN(val)) {
    return "—";
  }
  const formatted = `${val.toFixed(2)}${engineeringUnit ? ` ${engineeringUnit}` : ""}`;
  if (quality === "Uncertain") {
    return `${formatted} [Uncertain]`;
  }
  return formatted;
}

export type ChartLayoutMode = "multi-y" | "stacked";

export interface YAxisDescriptor {
  scaleKey: string;
  label: string;
  /** uPlot axis side: 3 = left, 1 = right */
  side: 1 | 3;
  stroke: string;
}

export interface MultiYAxisConfig {
  scaleKeyBySeries: string[];
  axes: YAxisDescriptor[];
}

export function computeMaxBuckets(chartWidthPx: number): number {
  const floored = Math.floor(chartWidthPx);
  return Math.max(100, Math.min(2000, floored));
}

export function computeBrushZoomRange(
  minSec: number,
  maxSec: number,
  minSpanSec = 1
): { start: Date; end: Date } | null {
  if (
    !Number.isFinite(minSec) ||
    !Number.isFinite(maxSec) ||
    maxSec - minSec < minSpanSec
  ) {
    return null;
  }
  return {
    start: new Date(minSec * 1000),
    end: new Date(maxSec * 1000),
  };
}

export function computeWheelZoomRange(
  currentStart: Date,
  currentEnd: Date,
  cursorSec: number,
  zoomIn: boolean,
  factor = 0.75
): { start: Date; end: Date } {
  const startSec = currentStart.getTime() / 1000;
  const endSec = currentEnd.getTime() / 1000;
  const span = Math.max(endSec - startSec, 1);
  const clampedCursor = Math.min(Math.max(cursorSec, startSec), endSec);
  const leftRatio = (clampedCursor - startSec) / span;
  const rightRatio = 1 - leftRatio;

  const newSpan = Math.max(1, zoomIn ? span * factor : span / factor);
  const nextStartSec = clampedCursor - newSpan * leftRatio;
  const nextEndSec = clampedCursor + newSpan * rightRatio;

  return {
    start: new Date(nextStartSec * 1000),
    end: new Date(nextEndSec * 1000),
  };
}

export function computePanRange(
  currentStart: Date,
  currentEnd: Date,
  fraction: number
): { start: Date; end: Date } {
  const spanMs = Math.max(currentEnd.getTime() - currentStart.getTime(), 1000);
  const deltaMs = spanMs * fraction;
  return {
    start: new Date(currentStart.getTime() + deltaMs),
    end: new Date(currentEnd.getTime() + deltaMs),
  };
}

export function resolveSeriesInterpolation(
  series: PlottedSeries
): "step" | "linear" {
  return series.interpolationMode === "step" ? "step" : "linear";
}

export function buildMultiYAxisConfig(
  seriesList: PlottedSeries[]
): MultiYAxisConfig {
  const groupToScale = new Map<string, string>();
  const groupCounts = new Map<string, number>();
  const groupColors = new Map<string, string>();
  const groupLabels = new Map<string, string>();
  const scaleOrder: string[] = [];
  const scaleKeyBySeries: string[] = [];

  for (const s of seriesList) {
    const unit = (s.engineeringUnit ?? "").trim();
    const interp = resolveSeriesInterpolation(s);
    const groupKey = `${interp}::${unit}`;

    let scaleKey = groupToScale.get(groupKey);
    if (!scaleKey) {
      scaleKey = scaleOrder.length === 0 ? "y" : `y_${scaleOrder.length}`;
      groupToScale.set(groupKey, scaleKey);
      scaleOrder.push(scaleKey);
      groupColors.set(scaleKey, s.color);
      groupLabels.set(
        scaleKey,
        unit || (interp === "step" ? "State" : s.label)
      );
      groupCounts.set(scaleKey, 0);
    }
    groupCounts.set(scaleKey, (groupCounts.get(scaleKey) ?? 0) + 1);
    scaleKeyBySeries.push(scaleKey);
  }

  const axes: YAxisDescriptor[] = scaleOrder.map((scaleKey, idx) => ({
    scaleKey,
    label: groupLabels.get(scaleKey) ?? "",
    side: idx % 2 === 0 ? 3 : 1,
    stroke:
      (groupCounts.get(scaleKey) ?? 0) === 1
        ? (groupColors.get(scaleKey) ?? "#94a3b8")
        : "#94a3b8",
  }));

  return { scaleKeyBySeries, axes };
}

export function formatCrosshairTimestamp(tsSec: number): string {
  const iso = new Date(tsSec * 1000).toISOString();
  return `${iso.slice(0, 10)} ${iso.slice(11, 19)} UTC`;
}
