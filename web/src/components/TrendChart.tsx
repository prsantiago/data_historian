import { useEffect, useMemo, useRef, useState } from "react";
import uPlot from "uplot";
import type { QualityCode } from "../api";
import {
  buildMultiYAxisConfig,
  computeBrushZoomRange,
  computePanRange,
  computeWheelZoomRange,
  formatCrosshairTimestamp,
  formatLegendValue,
  prepareChartData,
  resolveSeriesInterpolation,
  type ChartLayoutMode,
  type PlottedSeries,
  type PreparedChartData,
} from "../chartData";

export type { PlottedSeries };

interface TrendChartProps {
  seriesList: PlottedSeries[];
  layoutMode: ChartLayoutMode;
  timeRange: { start: Date; end: Date };
  onTimeRangeChange: (start: Date, end: Date) => void;
  onChartWidthChange?: (widthPx: number) => void;
}

interface CrosshairReadout {
  tsSec: number;
  values: {
    tagId: string;
    label: string;
    color: string;
    engineeringUnit?: string;
    value: number | null | undefined;
    quality: QualityCode | undefined;
  }[];
}

function createQualityOverlayPlugin(
  getChartData: () => PreparedChartData,
  scaleKeyBySeries: string[]
): uPlot.Plugin {
  return {
    hooks: {
      draw: [
        (u: uPlot) => {
          const chartData = getChartData();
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

          // 3. Draw distinct amber diamond markers for Uncertain Samples on each Tag's Y-scale.
          const r = 4 * dpr;
          for (let sIdx = 0; sIdx < chartData.seriesQualities.length; sIdx++) {
            const qualities = chartData.seriesQualities[sIdx];
            const values = chartData.seriesValues[sIdx];
            const scaleKey = scaleKeyBySeries[sIdx] ?? "y";
            for (let i = 0; i < qualities.length; i++) {
              if (qualities[i] !== "Uncertain") continue;
              const val = values[i];
              if (val === null || val === undefined) continue;

              const cx = u.valToPos(chartData.timestamps[i], "x", true);
              const cy = u.valToPos(val, scaleKey, true);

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
}

function createZoomPanPlugin(
  timeRangeRef: React.MutableRefObject<{ start: Date; end: Date }>,
  onTimeRangeChangeRef: React.MutableRefObject<(start: Date, end: Date) => void>
): uPlot.Plugin {
  return {
    hooks: {
      ready: [
        (u: uPlot) => {
          const over = u.over;

          const onWheel = (e: WheelEvent) => {
            e.preventDefault();
            const rect = over.getBoundingClientRect();
            const leftPx = e.clientX - rect.left;
            const cursorSec = u.posToVal(leftPx, "x");
            const current = timeRangeRef.current;
            const next = computeWheelZoomRange(
              current.start,
              current.end,
              cursorSec,
              e.deltaY < 0
            );
            onTimeRangeChangeRef.current(next.start, next.end);
          };

          let panStartX: number | null = null;
          const onMouseDown = (e: MouseEvent) => {
            if (e.shiftKey || e.button === 1) {
              e.preventDefault();
              panStartX = e.clientX;
            }
          };

          const onMouseUp = (e: MouseEvent) => {
            if (panStartX === null) return;
            const dx = e.clientX - panStartX;
            panStartX = null;
            const widthPx = over.clientWidth;
            if (widthPx <= 0 || Math.abs(dx) < 4) return;
            const fraction = -dx / widthPx;
            const current = timeRangeRef.current;
            const next = computePanRange(current.start, current.end, fraction);
            onTimeRangeChangeRef.current(next.start, next.end);
          };

          over.addEventListener("wheel", onWheel, { passive: false });
          over.addEventListener("mousedown", onMouseDown);
          window.addEventListener("mouseup", onMouseUp);

          u.hooks.destroy = u.hooks.destroy ?? [];
          u.hooks.destroy.push(() => {
            over.removeEventListener("wheel", onWheel);
            over.removeEventListener("mousedown", onMouseDown);
            window.removeEventListener("mouseup", onMouseUp);
          });
        },
      ],
      setSelect: [
        (u: uPlot) => {
          const { left, width } = u.select;
          if (width < 4) return;
          const minSec = u.posToVal(left, "x");
          const maxSec = u.posToVal(left + width, "x");
          u.setSelect({ left: 0, width: 0, top: 0, height: 0 }, false);
          const zoomed = computeBrushZoomRange(minSec, maxSec);
          if (zoomed) {
            onTimeRangeChangeRef.current(zoomed.start, zoomed.end);
          }
        },
      ],
    },
  };
}

function qualityBadgeClass(quality: QualityCode | undefined): string {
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

export function TrendChart({
  seriesList,
  layoutMode,
  timeRange,
  onTimeRangeChange,
  onChartWidthChange,
}: TrendChartProps) {
  const containerRef = useRef<HTMLDivElement | null>(null);
  const plotsRef = useRef<uPlot[]>([]);
  const timeRangeRef = useRef(timeRange);
  const onTimeRangeChangeRef = useRef(onTimeRangeChange);
  const [crosshair, setCrosshair] = useState<CrosshairReadout | null>(null);

  timeRangeRef.current = timeRange;
  onTimeRangeChangeRef.current = onTimeRangeChange;

  const prepared = useMemo(() => prepareChartData(seriesList), [seriesList]);
  const preparedRef = useRef(prepared);
  const seriesListRef = useRef(seriesList);
  preparedRef.current = prepared;
  seriesListRef.current = seriesList;

  const structureKey = useMemo(
    () =>
      `${layoutMode}|${seriesList
        .map(
          (s) =>
            `${s.tagId}:${s.label}:${s.engineeringUnit ?? ""}:${
              s.interpolationMode ?? ""
            }:${s.color}`
        )
        .join(",")}`,
    [layoutMode, seriesList]
  );

  const hasBadSpans = prepared.badSpans.length > 0;
  const hasUncertainSpans = prepared.uncertainSpans.length > 0;

  useEffect(() => {
    const container = containerRef.current;
    if (!container) return;

    const reportWidth = () => {
      if (onChartWidthChange && container.clientWidth > 0) {
        onChartWidthChange(container.clientWidth);
      }
    };
    reportWidth();

    const observer = new ResizeObserver(() => {
      reportWidth();
      const nextWidth = Math.max(container.clientWidth, 320);
      for (const plot of plotsRef.current) {
        plot.setSize({
          width: nextWidth,
          height: layoutMode === "stacked" ? 165 : 400,
        });
      }
    });
    observer.observe(container);
    return () => observer.disconnect();
  }, [layoutMode, onChartWidthChange]);

  useEffect(() => {
    const container = containerRef.current;
    if (!container) return;

    for (const plot of plotsRef.current) {
      plot.destroy();
    }
    plotsRef.current = [];
    container.innerHTML = "";
    setCrosshair(null);

    const currentSeriesList = seriesListRef.current;
    const currentPrepared = preparedRef.current;

    if (currentSeriesList.length === 0) {
      return;
    }

    const width = Math.max(container.clientWidth, 320);
    const steppedPath = uPlot.paths.stepped?.({ align: 1 });
    const getXRange = (): [number, number] => [
      timeRangeRef.current.start.getTime() / 1000,
      timeRangeRef.current.end.getTime() / 1000,
    ];

    const updateCrosshairForIndex = (dataIdx: number | null | undefined) => {
      const latestPrepared = preparedRef.current;
      const latestSeries = seriesListRef.current;
      if (
        dataIdx === null ||
        dataIdx === undefined ||
        dataIdx < 0 ||
        dataIdx >= latestPrepared.timestamps.length
      ) {
        setCrosshair(null);
        return;
      }
      const tsSec = latestPrepared.timestamps[dataIdx];
      setCrosshair({
        tsSec,
        values: latestSeries.map((s, idx) => ({
          tagId: s.tagId,
          label: s.label,
          color: s.color,
          engineeringUnit: s.engineeringUnit,
          value: latestPrepared.seriesValues[idx]?.[dataIdx],
          quality: latestPrepared.seriesQualities[idx]?.[dataIdx],
        })),
      });
    };

    if (layoutMode === "multi-y") {
      const data: uPlot.AlignedData = [
        currentPrepared.timestamps,
        ...currentPrepared.seriesValues,
      ];
      const yConfig = buildMultiYAxisConfig(currentSeriesList);

      const scales: uPlot.Scales = {
        x: {
          time: true,
          range: getXRange,
        },
      };
      for (const axis of yConfig.axes) {
        scales[axis.scaleKey] = { auto: true };
      }

      const axes: uPlot.Axis[] = [
        {
          stroke: "#94a3b8",
          grid: { stroke: "rgba(148, 163, 184, 0.12)" },
          ticks: { stroke: "rgba(148, 163, 184, 0.25)" },
        },
        ...yConfig.axes.map((ax, idx) => ({
          scale: ax.scaleKey,
          side: ax.side,
          stroke: ax.stroke,
          label: ax.label,
          grid:
            idx === 0
              ? { stroke: "rgba(148, 163, 184, 0.12)" }
              : { show: false },
          ticks: { stroke: "rgba(148, 163, 184, 0.25)" },
        })),
      ];

      const uplotSeries: uPlot.Series[] = [
        {},
        ...currentSeriesList.map((s, idx) => ({
          label: s.engineeringUnit
            ? `${s.label} (${s.engineeringUnit})`
            : s.label,
          scale: yConfig.scaleKeyBySeries[idx],
          stroke: s.color,
          width: 2,
          spanGaps: false,
          paths:
            resolveSeriesInterpolation(s) === "step" ? steppedPath : undefined,
          value: (
            _u: uPlot,
            rawValue: number | null,
            _seriesIdx: number,
            dataIdx: number | null
          ) => {
            const quality =
              dataIdx != null
                ? preparedRef.current.seriesQualities[idx]?.[dataIdx]
                : undefined;
            return formatLegendValue(rawValue, quality, s.engineeringUnit);
          },
        })),
      ];

      const opts: uPlot.Options = {
        width,
        height: 400,
        cursor: {
          drag: { x: true, y: false, setScale: false },
        },
        scales,
        axes,
        series: uplotSeries,
        hooks: {
          setCursor: [
            (u: uPlot) => {
              updateCrosshairForIndex(u.cursor.idx);
            },
          ],
        },
        plugins: [
          createQualityOverlayPlugin(
            () => preparedRef.current,
            yConfig.scaleKeyBySeries
          ),
          createZoomPanPlugin(timeRangeRef, onTimeRangeChangeRef),
        ],
      };

      const plot = new uPlot(opts, data, container);
      plotsRef.current = [plot];
    } else {
      // Stacked-lane layout: one synchronized uPlot lane per Tag.
      const sync = uPlot.sync("trend-workspace-lanes");
      const createdPlots: uPlot[] = [];

      currentSeriesList.forEach((s, idx) => {
        const laneHost = document.createElement("div");
        laneHost.className =
          idx > 0 ? "mt-2 border-t border-slate-800/80 pt-2" : "";
        container.appendChild(laneHost);

        const laneData: uPlot.AlignedData = [
          currentPrepared.timestamps,
          currentPrepared.seriesValues[idx],
        ];
        const getLaneOverlayData = (): PreparedChartData => {
          const latestPrepared = preparedRef.current;
          return {
            timestamps: latestPrepared.timestamps,
            seriesValues: [latestPrepared.seriesValues[idx] ?? []],
            seriesQualities: [latestPrepared.seriesQualities[idx] ?? []],
            badSpans: latestPrepared.badSpans.filter(
              (b) => b.seriesIndex === idx
            ),
            uncertainSpans: latestPrepared.uncertainSpans.filter(
              (b) => b.seriesIndex === idx
            ),
          };
        };

        const isBottomLane = idx === currentSeriesList.length - 1;
        const opts: uPlot.Options = {
          width,
          height: 165,
          cursor: {
            drag: { x: true, y: false, setScale: false },
            sync: {
              key: sync.key,
              setSeries: true,
            },
          },
          scales: {
            x: {
              time: true,
              range: getXRange,
            },
            y: { auto: true },
          },
          axes: [
            {
              show: isBottomLane,
              stroke: "#94a3b8",
              grid: { stroke: "rgba(148, 163, 184, 0.12)" },
              ticks: { stroke: "rgba(148, 163, 184, 0.25)" },
            },
            {
              stroke: s.color,
              label:
                s.engineeringUnit ||
                (resolveSeriesInterpolation(s) === "step" ? "State" : s.label),
              grid: { stroke: "rgba(148, 163, 184, 0.12)" },
              ticks: { stroke: "rgba(148, 163, 184, 0.25)" },
            },
          ],
          series: [
            {},
            {
              label: s.engineeringUnit
                ? `${s.label} (${s.engineeringUnit})`
                : s.label,
              stroke: s.color,
              width: 2,
              spanGaps: false,
              paths:
                resolveSeriesInterpolation(s) === "step"
                  ? steppedPath
                  : undefined,
              value: (
                _u: uPlot,
                rawValue: number | null,
                _seriesIdx: number,
                dataIdx: number | null
              ) => {
                const quality =
                  dataIdx != null
                    ? preparedRef.current.seriesQualities[idx]?.[dataIdx]
                    : undefined;
                return formatLegendValue(rawValue, quality, s.engineeringUnit);
              },
            },
          ],
          hooks: {
            setCursor: [
              (u: uPlot) => {
                updateCrosshairForIndex(u.cursor.idx);
              },
            ],
          },
          plugins: [
            createQualityOverlayPlugin(getLaneOverlayData, ["y"]),
            createZoomPanPlugin(timeRangeRef, onTimeRangeChangeRef),
          ],
        };

        const plot = new uPlot(opts, laneData, laneHost);
        sync.sub(plot);
        createdPlots.push(plot);
      });

      plotsRef.current = createdPlots;
    }

    return () => {
      for (const plot of plotsRef.current) {
        plot.destroy();
      }
      plotsRef.current = [];
    };
  }, [structureKey, layoutMode]);

  // Smooth in-place uPlot data & X-axis update for Live Sample streaming without tearing down Canvas.
  useEffect(() => {
    const plots = plotsRef.current;
    if (plots.length === 0) return;

    if (layoutMode === "multi-y") {
      const data: uPlot.AlignedData = [
        prepared.timestamps,
        ...prepared.seriesValues,
      ];
      plots[0].setData(data, true);
    } else {
      plots.forEach((plot, idx) => {
        const laneData: uPlot.AlignedData = [
          prepared.timestamps,
          prepared.seriesValues[idx] ?? [],
        ];
        plot.setData(laneData, true);
      });
    }
  }, [prepared, timeRange, layoutMode]);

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
      <div className="mb-2 flex flex-wrap items-center justify-between gap-2 border-b border-slate-800/80 pb-2 text-[11px] text-slate-400">
        <div
          data-testid="crosshair-readout"
          className="flex flex-wrap items-center gap-3"
        >
          {crosshair ? (
            <>
              <span className="font-mono font-medium text-sky-300">
                {formatCrosshairTimestamp(crosshair.tsSec)}
              </span>
              {crosshair.values.map((item) => (
                <span
                  key={item.tagId}
                  className="inline-flex items-center gap-1.5 rounded bg-slate-950/80 px-2 py-0.5"
                >
                  <span
                    className="h-2 w-2 rounded-full"
                    style={{ backgroundColor: item.color }}
                  />
                  <span className="text-slate-300">{item.label}:</span>
                  <span className="font-mono text-slate-100">
                    {formatLegendValue(
                      item.value,
                      item.quality,
                      item.engineeringUnit
                    )}
                  </span>
                  {item.quality && (
                    <span
                      className={`rounded px-1 py-0.25 text-[10px] font-medium ${qualityBadgeClass(
                        item.quality
                      )}`}
                    >
                      {item.quality}
                    </span>
                  )}
                </span>
              ))}
            </>
          ) : (
            <span className="text-slate-500">
              Drag to zoom • Scroll wheel to zoom • Shift+drag to pan
            </span>
          )}
        </div>

        {(hasBadSpans || hasUncertainSpans) && (
          <div
            data-testid="quality-overlay-legend"
            className="flex flex-wrap items-center gap-3"
          >
            {hasBadSpans && (
              <span className="inline-flex items-center gap-1.5 text-rose-300">
                <span className="inline-block h-2.5 w-3.5 rounded-xs border border-rose-500/80 bg-rose-500/25" />
                Bad Gap ({prepared.badSpans.length})
              </span>
            )}
            {hasUncertainSpans && (
              <span className="inline-flex items-center gap-1.5 text-amber-300">
                <span className="inline-block h-2.5 w-2.5 rotate-45 bg-amber-400" />
                Uncertain ({prepared.uncertainSpans.length})
              </span>
            )}
          </div>
        )}
      </div>

      <div
        ref={containerRef}
        data-testid="trend-chart"
        data-layout-mode={layoutMode}
        className="min-h-[400px] w-full"
      />
    </div>
  );
}
