import {
  formatSampleValue,
  type QualityCode,
  type QualitySpan,
  type Sample,
} from "./api.ts";

export const BAD_QUALITY_LABEL = "BAD";

export function qualityDotClass(quality?: QualityCode): string {
  switch (quality) {
    case "Good":
      return "bg-emerald-400";
    case "Uncertain":
      return "bg-amber-400";
    case "Bad":
      return "bg-rose-500";
    default:
      return "bg-slate-600";
  }
}

export function qualityBadgeClass(quality?: QualityCode): string {
  switch (quality) {
    case "Good":
      return "bg-emerald-500/20 text-emerald-300";
    case "Uncertain":
      return "bg-amber-500/20 text-amber-300";
    case "Bad":
      return "bg-rose-500/20 text-rose-300";
    default:
      return "bg-slate-800 text-slate-400";
  }
}

export function qualityTextClass(
  quality?: QualityCode,
  goodClass = "text-emerald-300"
): string {
  switch (quality) {
    case "Good":
      return goodClass;
    case "Uncertain":
      return "text-amber-300";
    case "Bad":
      return "font-semibold text-rose-400";
    default:
      return "text-slate-400";
  }
}

export function formatQualitySampleLabel(
  sample?: Sample | null,
  engineeringUnit?: string,
  emptyLabel = "—"
): string {
  if (!sample) {
    return emptyLabel;
  }
  if (sample.quality_code === "Bad") {
    return BAD_QUALITY_LABEL;
  }
  return `${formatSampleValue(sample)}${engineeringUnit ? ` ${engineeringUnit}` : ""}`;
}

export function deriveQualitySpans(samples: Sample[]): QualitySpan[] {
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
