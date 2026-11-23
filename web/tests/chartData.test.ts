import { describe, it } from "node:test";
import assert from "node:assert/strict";
import {
  buildMultiYAxisConfig,
  computeBrushZoomRange,
  computeMaxBuckets,
  computePanRange,
  computeWheelZoomRange,
  formatCrosshairTimestamp,
  formatLegendValue,
  prepareChartData,
  resolveSeriesInterpolation,
  type PlottedSeries,
} from "../src/chartData.ts";
import { buildCsvExportUrl, type Sample } from "../src/api.ts";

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

describe("Downsampling max_buckets and zoom/pan range helpers", () => {
  it("matches max_buckets to chart pixel width within safe bounds", () => {
    assert.equal(computeMaxBuckets(920.8), 920);
    assert.equal(computeMaxBuckets(50), 100);
    assert.equal(computeMaxBuckets(5000), 2000);
  });

  it("computes brush-zoom range from drag selection and ignores degenerate clicks", () => {
    const t0 = Date.parse("2026-03-15T10:00:00Z") / 1000;
    const t1 = Date.parse("2026-03-15T10:15:00Z") / 1000;
    const zoomed = computeBrushZoomRange(t0, t1);
    assert.ok(zoomed);
    assert.equal(zoomed.start.toISOString(), "2026-03-15T10:00:00.000Z");
    assert.equal(zoomed.end.toISOString(), "2026-03-15T10:15:00.000Z");

    // Too small (< 1s) or inverted selection returns null
    assert.equal(computeBrushZoomRange(t0, t0 + 0.2), null);
    assert.equal(computeBrushZoomRange(t1, t0), null);
  });

  it("computes scroll-wheel zoom centered on cursor timestamp", () => {
    const start = new Date("2026-03-15T10:00:00Z");
    const end = new Date("2026-03-15T11:00:00Z");
    const midSec = Date.parse("2026-03-15T10:30:00Z") / 1000;

    // Zoom in by 0.5 around midpoint -> 10:15 to 10:45
    const zoomedIn = computeWheelZoomRange(start, end, midSec, true, 0.5);
    assert.equal(zoomedIn.start.toISOString(), "2026-03-15T10:15:00.000Z");
    assert.equal(zoomedIn.end.toISOString(), "2026-03-15T10:45:00.000Z");

    // Zoom out by 0.5 around midpoint -> 09:30 to 11:30
    const zoomedOut = computeWheelZoomRange(start, end, midSec, false, 0.5);
    assert.equal(zoomedOut.start.toISOString(), "2026-03-15T09:30:00.000Z");
    assert.equal(zoomedOut.end.toISOString(), "2026-03-15T11:30:00.000Z");
  });

  it("computes pan range shifting window left or right while preserving span", () => {
    const start = new Date("2026-03-15T10:00:00Z");
    const end = new Date("2026-03-15T11:00:00Z");

    const pannedLeft = computePanRange(start, end, -0.25);
    assert.equal(pannedLeft.start.toISOString(), "2026-03-15T09:45:00.000Z");
    assert.equal(pannedLeft.end.toISOString(), "2026-03-15T10:45:00.000Z");

    const pannedRight = computePanRange(start, end, 0.5);
    assert.equal(pannedRight.start.toISOString(), "2026-03-15T10:30:00.000Z");
    assert.equal(pannedRight.end.toISOString(), "2026-03-15T11:30:00.000Z");
  });
});

describe("Multi-Y-axis grouping and Interpolation Mode resolution", () => {
  it("assigns separate Y-axis scales for different Engineering Units and isolates discrete step Tags", () => {
    const series: PlottedSeries[] = [
      {
        tagId: "kiln-temp-1",
        label: "Kiln Temp 1",
        engineeringUnit: "°C",
        interpolationMode: "linear",
        color: "#38bdf8",
        samples: [],
      },
      {
        tagId: "kiln-temp-2",
        label: "Kiln Temp 2",
        engineeringUnit: "°C",
        interpolationMode: "linear",
        color: "#34d399",
        samples: [],
      },
      {
        tagId: "boiler-pressure",
        label: "Boiler Pressure",
        engineeringUnit: "bar",
        interpolationMode: "linear",
        color: "#fbbf24",
        samples: [],
      },
      {
        tagId: "pump-running",
        label: "Pump Running",
        engineeringUnit: "",
        interpolationMode: "step",
        color: "#f472b6",
        samples: [],
      },
    ];

    const config = buildMultiYAxisConfig(series);
    // Two °C linear tags share one scale; bar gets a second scale; step tag gets a third scale.
    assert.equal(config.axes.length, 3);
    assert.equal(config.scaleKeyBySeries[0], config.scaleKeyBySeries[1]);
    assert.notEqual(config.scaleKeyBySeries[0], config.scaleKeyBySeries[2]);
    assert.notEqual(config.scaleKeyBySeries[0], config.scaleKeyBySeries[3]);
    assert.notEqual(config.scaleKeyBySeries[2], config.scaleKeyBySeries[3]);

    // First axis on left (side 3), second on right (side 1)
    assert.equal(config.axes[0].side, 3);
    assert.equal(config.axes[0].label, "°C");
    assert.equal(config.axes[1].side, 1);
    assert.equal(config.axes[1].label, "bar");

    assert.equal(resolveSeriesInterpolation(series[0]), "linear");
    assert.equal(resolveSeriesInterpolation(series[3]), "step");
  });
});

describe("Crosshair formatting and CSV export URL", () => {
  it("formats UTC crosshair timestamps and builds valid CSV export URLs", () => {
    const tsSec = Date.parse("2026-03-15T09:30:05Z") / 1000;
    assert.equal(formatCrosshairTimestamp(tsSec), "2026-03-15 09:30:05 UTC");

    const url = buildCsvExportUrl(
      ["reactor-temp", "pump-running"],
      new Date("2026-03-15T09:00:00Z"),
      new Date("2026-03-15T10:00:00Z")
    );
    assert.equal(
      url,
      "/api/v1/export/csv?tag_ids=reactor-temp%2Cpump-running&start=2026-03-15T09%3A00%3A00.000Z&end=2026-03-15T10%3A00%3A00.000Z"
    );
  });
});
