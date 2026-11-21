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
