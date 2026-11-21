import { describe, it } from "node:test";
import assert from "node:assert/strict";
import {
  formatLegendValue,
  prepareChartData,
  type PlottedSeries,
} from "../src/chartData.ts";
import type { Sample } from "../src/api.ts";

function floatSample(
  tagId: string,
  iso: string,
  value: number,
  quality: "Good" | "Uncertain" | "Bad"
): Sample {
  return {
    tag_id: tagId,
    timestamp: iso,
    value: { type: "float", value },
    quality_code: quality,
  };
}

describe("prepareChartData", () => {
  it("maps Bad Quality Code Samples to explicit null gaps and preserves Good/Uncertain values", () => {
    const series: PlottedSeries[] = [
      {
        tagId: "reactor-temp",
        label: "Reactor Temp",
        engineeringUnit: "°C",
        color: "#38bdf8",
        samples: [
          floatSample("reactor-temp", "2026-02-01T08:00:00Z", 70.0, "Good"),
          floatSample("reactor-temp", "2026-02-01T08:00:01Z", 72.5, "Uncertain"),
          floatSample("reactor-temp", "2026-02-01T08:00:02Z", -9999.0, "Bad"),
          floatSample("reactor-temp", "2026-02-01T08:00:03Z", 0.0, "Bad"),
          floatSample("reactor-temp", "2026-02-01T08:00:04Z", 74.0, "Good"),
        ],
        qualitySpans: [
          {
            quality_code: "Uncertain",
            start: "2026-02-01T08:00:01Z",
            end: "2026-02-01T08:00:01Z",
            sample_count: 1,
          },
          {
            quality_code: "Bad",
            start: "2026-02-01T08:00:02Z",
            end: "2026-02-01T08:00:03Z",
            sample_count: 2,
          },
        ],
      },
    ];

    const prepared = prepareChartData(series);

    assert.equal(prepared.timestamps.length, 5);
    assert.deepEqual(prepared.seriesValues[0], [70.0, 72.5, null, null, 74.0]);
    assert.deepEqual(prepared.seriesQualities[0], [
      "Good",
      "Uncertain",
      "Bad",
      "Bad",
      "Good",
    ]);

    assert.equal(prepared.badSpans.length, 1);
    assert.equal(
      prepared.badSpans[0].startSec,
      Date.parse("2026-02-01T08:00:02Z") / 1000
    );
    assert.equal(
      prepared.badSpans[0].endSec,
      Date.parse("2026-02-01T08:00:03Z") / 1000
    );
    assert.equal(prepared.badSpans[0].sampleCount, 2);

    assert.equal(prepared.uncertainSpans.length, 1);
    assert.equal(
      prepared.uncertainSpans[0].startSec,
      Date.parse("2026-02-01T08:00:01Z") / 1000
    );
    assert.equal(prepared.uncertainSpans[0].sampleCount, 1);
  });

  it("uses undefined for multi-Tag alignment timestamps so another Tag's Sample never creates a false gap", () => {
    const series: PlottedSeries[] = [
      {
        tagId: "tag-a",
        label: "Tag A",
        color: "#38bdf8",
        samples: [
          floatSample("tag-a", "2026-02-01T08:00:00Z", 10.0, "Good"),
          floatSample("tag-a", "2026-02-01T08:00:02Z", 20.0, "Good"),
        ],
      },
      {
        tagId: "tag-b",
        label: "Tag B",
        color: "#34d399",
        samples: [
          floatSample("tag-b", "2026-02-01T08:00:01Z", 50.0, "Good"),
          floatSample("tag-b", "2026-02-01T08:00:02Z", 0.0, "Bad"),
        ],
      },
    ];

    const prepared = prepareChartData(series);

    assert.equal(prepared.timestamps.length, 3);
    // Tag A has no Sample at t+1 -> undefined (not null!), so uPlot connects 10.0 -> 20.0.
    assert.deepEqual(prepared.seriesValues[0], [10.0, undefined, 20.0]);
    assert.deepEqual(prepared.seriesQualities[0], ["Good", undefined, "Good"]);
    // Tag B has no Sample at t+0 -> undefined, Good at t+1 -> 50.0, Bad at t+2 -> explicit null gap.
    assert.deepEqual(prepared.seriesValues[1], [undefined, 50.0, null]);
    assert.deepEqual(prepared.seriesQualities[1], [undefined, "Good", "Bad"]);
    // Fallback span calculation when qualitySpans is omitted:
    assert.equal(prepared.badSpans.length, 1);
    assert.equal(prepared.badSpans[0].tagId, "tag-b");
  });
});

describe("formatLegendValue", () => {
  it("formats Good, Uncertain, Bad, and missing values clearly", () => {
    assert.equal(formatLegendValue(72.35, "Good", "°C"), "72.35 °C");
    assert.equal(
      formatLegendValue(72.35, "Uncertain", "°C"),
      "72.35 °C [Uncertain]"
    );
    assert.equal(formatLegendValue(null, "Bad", "°C"), "BAD");
    assert.equal(formatLegendValue(undefined, undefined, "°C"), "—");
  });
});
