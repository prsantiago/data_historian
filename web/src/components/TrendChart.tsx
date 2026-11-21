import { useEffect, useRef } from "react";
import uPlot from "uplot";
import {
  formatLegendValue,
  prepareChartData,
  type PlottedSeries,
} from "../chartData";

export type { PlottedSeries };

interface TrendChartProps {
  seriesList: PlottedSeries[];
}

export function TrendChart({ seriesList }: TrendChartProps) {
  const containerRef = useRef<HTMLDivElement | null>(null);
  const plotRef = useRef<uPlot | null>(null);

  const prepared = prepareChartData(seriesList);
  const hasBadSpans = prepared.badSpans.length > 0;
  const hasUncertainSpans = prepared.uncertainSpans.length > 0;

  useEffect(() => {
    const container = containerRef.current;
    if (!container) return;

    plotRef.current?.destroy();
    plotRef.current = null;

    if (seriesList.length === 0) {
      return;
    }

    const chartData = prepareChartData(seriesList);
    const data: uPlot.AlignedData = [
      chartData.timestamps,
      ...chartData.seriesValues,
    ];
    const width = Math.max(container.clientWidth, 320);

    const steppedPath = uPlot.paths.stepped?.({ align: 1 });

    const uplotSeries: uPlot.Series[] = [
      {},
      ...seriesList.map((s, idx) => ({
        label: s.engineeringUnit ? `${s.label} (${s.engineeringUnit})` : s.label,
        stroke: s.color,
        width: 2,
        // Never interpolate across Bad Quality Code (null) gaps.
        spanGaps: false,
        paths: s.interpolationMode === "step" ? steppedPath : undefined,
        value: (
          _u: uPlot,
          rawValue: number | null,
          _seriesIdx: number,
          dataIdx: number | null
        ) => {
          const quality =
            dataIdx != null
              ? chartData.seriesQualities[idx]?.[dataIdx]
              : undefined;
          return formatLegendValue(rawValue, quality, s.engineeringUnit);
        },
      })),
    ];

    const qualityOverlayPlugin: uPlot.Plugin = {
      hooks: {
        draw: [
          (u: uPlot) => {
            const ctx = u.ctx;
            const { left, top, width: plotWidth, height: plotHeight } = u.bbox;
            const dpr = window.devicePixelRatio || 1;
            const minBandPx = 8 * dpr;

            ctx.save();
            ctx.beginPath();
            ctx.rect(left, top, plotWidth, plotHeight);
            ctx.clip();

            // 1. Draw Uncertain Quality Code subtle amber bands.
            for (const band of chartData.uncertainSpans) {
              const x0 = u.valToPos(band.startSec, "x", true);
              const x1 = u.valToPos(band.endSec, "x", true);
              const rawWidth = x1 - x0;
              const drawWidth = Math.max(rawWidth, minBandPx);
              const drawX = rawWidth < minBandPx ? x0 - drawWidth / 2 : x0;

              ctx.fillStyle = "rgba(245, 158, 11, 0.10)";
              ctx.fillRect(drawX, top, drawWidth, plotHeight);

              ctx.fillStyle = "rgba(245, 158, 11, 0.75)";
              ctx.fillRect(drawX, top, drawWidth, 2 * dpr);
            }

            // 2. Draw Bad Quality Code warning bands and dashed markers.
            for (const band of chartData.badSpans) {
              const x0 = u.valToPos(band.startSec, "x", true);
              const x1 = u.valToPos(band.endSec, "x", true);
              const rawWidth = x1 - x0;
              const drawWidth = Math.max(rawWidth, minBandPx);
              const drawX = rawWidth < minBandPx ? x0 - drawWidth / 2 : x0;

              ctx.fillStyle = "rgba(244, 63, 94, 0.16)";
              ctx.fillRect(drawX, top, drawWidth, plotHeight);

              ctx.fillStyle = "rgba(244, 63, 94, 0.90)";
              ctx.fillRect(drawX, top, drawWidth, 3 * dpr);

              ctx.strokeStyle = "rgba(244, 63, 94, 0.65)";
              ctx.lineWidth = 1 * dpr;
              ctx.setLineDash([4 * dpr, 3 * dpr]);
              ctx.beginPath();
              ctx.moveTo(drawX, top);
              ctx.lineTo(drawX, top + plotHeight);
              ctx.moveTo(drawX + drawWidth, top);
              ctx.lineTo(drawX + drawWidth, top + plotHeight);
              ctx.stroke();
              ctx.setLineDash([]);
            }

            // 3. Draw distinct amber diamond markers for Uncertain Samples.
            const r = 4 * dpr;
            for (let sIdx = 0; sIdx < chartData.seriesQualities.length; sIdx++) {
              const qualities = chartData.seriesQualities[sIdx];
              const values = chartData.seriesValues[sIdx];
              for (let i = 0; i < qualities.length; i++) {
                if (qualities[i] !== "Uncertain") continue;
                const val = values[i];
                if (val === null || val === undefined) continue;

                const cx = u.valToPos(chartData.timestamps[i], "x", true);
                const cy = u.valToPos(val, "y", true);

                ctx.beginPath();
                ctx.moveTo(cx, cy - r);
                ctx.lineTo(cx + r, cy);
                ctx.lineTo(cx, cy + r);
                ctx.lineTo(cx - r, cy);
                ctx.closePath();
                ctx.fillStyle = "#f59e0b";
                ctx.fill();
                ctx.strokeStyle = "#0f172a";
                ctx.lineWidth = 1 * dpr;
                ctx.stroke();
              }
            }

            ctx.restore();
          },
        ],
      },
    };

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
      plugins: [qualityOverlayPlugin],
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
    <div className="rounded-lg border border-slate-800 bg-slate-900/70 p-3">
      {(hasBadSpans || hasUncertainSpans) && (
        <div
          data-testid="quality-overlay-legend"
          className="mb-2 flex flex-wrap items-center gap-4 border-b border-slate-800/80 pb-2 text-[11px] text-slate-400"
        >
          {hasBadSpans && (
            <span className="inline-flex items-center gap-1.5 text-rose-300">
              <span className="inline-block h-2.5 w-3.5 rounded-xs border border-rose-500/80 bg-rose-500/25" />
              Bad Quality Gap ({prepared.badSpans.length} span
              {prepared.badSpans.length === 1 ? "" : "s"})
            </span>
          )}
          {hasUncertainSpans && (
            <span className="inline-flex items-center gap-1.5 text-amber-300">
              <span className="inline-block h-2.5 w-2.5 rotate-45 bg-amber-400" />
              Uncertain Quality ({prepared.uncertainSpans.length} span
              {prepared.uncertainSpans.length === 1 ? "" : "s"})
            </span>
          )}
        </div>
      )}
      <div
        ref={containerRef}
        data-testid="trend-chart"
        className="min-h-[400px] w-full"
      />
    </div>
  );
}
