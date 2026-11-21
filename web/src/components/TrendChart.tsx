import { useEffect, useRef } from "react";
import uPlot from "uplot";
import { InterpolationMode, Sample, sampleValueToNumber } from "../api";

export interface PlottedSeries {
  tagId: string;
  label: string;
  engineeringUnit?: string;
  interpolationMode?: InterpolationMode;
  color: string;
  samples: Sample[];
}

interface TrendChartProps {
  seriesList: PlottedSeries[];
}

export function TrendChart({ seriesList }: TrendChartProps) {
  const containerRef = useRef<HTMLDivElement | null>(null);
  const plotRef = useRef<uPlot | null>(null);

  useEffect(() => {
    const container = containerRef.current;
    if (!container) return;

    plotRef.current?.destroy();
    plotRef.current = null;

    if (seriesList.length === 0) {
      return;
    }

    // Build sorted union of all timestamps across plotted Tags.
    const timestampSet = new Set<number>();
    const perSeriesMaps: Map<number, number | null>[] = seriesList.map((s) => {
      const m = new Map<number, number | null>();
      for (const sample of s.samples) {
        const tsSec = new Date(sample.timestamp).getTime() / 1000;
        timestampSet.add(tsSec);
        m.set(
          tsSec,
          sample.quality_code === "Bad"
            ? null
            : sampleValueToNumber(sample.value)
        );
      }
      return m;
    });

    const timestamps = Array.from(timestampSet).sort((a, b) => a - b);
    const alignedSeries: (number | null)[][] = perSeriesMaps.map((m) =>
      timestamps.map((ts) => (m.has(ts) ? m.get(ts)! : null))
    );

    const data: uPlot.AlignedData = [timestamps, ...alignedSeries];
    const width = Math.max(container.clientWidth, 320);

    const steppedPath = uPlot.paths.stepped?.({ align: 1 });

    const uplotSeries: uPlot.Series[] = [
      {},
      ...seriesList.map((s) => ({
        label: s.engineeringUnit ? `${s.label} (${s.engineeringUnit})` : s.label,
        stroke: s.color,
        width: 2,
        spanGaps: false,
        paths: s.interpolationMode === "step" ? steppedPath : undefined,
      })),
    ];

    const yAxisLabel =
      seriesList.length === 1 && seriesList[0].engineeringUnit
        ? seriesList[0].engineeringUnit
        : undefined;

    const opts: uPlot.Options = {
      width,
      height: 400,
      scales: {
        x: { time: true },
      },
      axes: [
        {
          stroke: "#94a3b8",
          grid: { stroke: "rgba(148, 163, 184, 0.12)" },
          ticks: { stroke: "rgba(148, 163, 184, 0.25)" },
        },
        {
          stroke: "#94a3b8",
          grid: { stroke: "rgba(148, 163, 184, 0.12)" },
          ticks: { stroke: "rgba(148, 163, 184, 0.25)" },
          label: yAxisLabel,
        },
      ],
      series: uplotSeries,
    };

    const plot = new uPlot(opts, data, container);
    plotRef.current = plot;

    const observer = new ResizeObserver(() => {
      if (container && plotRef.current) {
        plotRef.current.setSize({
          width: Math.max(container.clientWidth, 320),
          height: 400,
        });
      }
    });
    observer.observe(container);

    return () => {
      observer.disconnect();
      plotRef.current?.destroy();
      plotRef.current = null;
    };
  }, [seriesList]);

  if (seriesList.length === 0) {
    return (
      <div
        data-testid="trend-chart-empty"
        className="flex min-h-[400px] w-full items-center justify-center rounded-lg border border-dashed border-slate-800 bg-slate-900/50 p-6 text-sm text-slate-400"
      >
        Select one or more Tags in the Asset Explorer to plot their time-series
        Samples.
      </div>
    );
  }

  return (
    <div
      ref={containerRef}
      data-testid="trend-chart"
      className="min-h-[400px] w-full rounded-lg border border-slate-800 bg-slate-900/70 p-3"
    />
  );
}
