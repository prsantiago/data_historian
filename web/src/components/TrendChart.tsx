import { useEffect, useRef } from "react";
import uPlot from "uplot";
import { Sample, sampleValueToNumber } from "../api";

interface TrendChartProps {
  tagLabel: string;
  engineeringUnit?: string;
  samples: Sample[];
}

export function TrendChart({
  tagLabel,
  engineeringUnit,
  samples,
}: TrendChartProps) {
  const containerRef = useRef<HTMLDivElement | null>(null);
  const plotRef = useRef<uPlot | null>(null);

  useEffect(() => {
    const container = containerRef.current;
    if (!container) return;

    const timestamps: number[] = [];
    const values: (number | null)[] = [];

    for (const sample of samples) {
      timestamps.push(new Date(sample.timestamp).getTime() / 1000);
      values.push(
        sample.quality_code === "Bad" ? null : sampleValueToNumber(sample.value)
      );
    }

    const data: uPlot.AlignedData = [timestamps, values];
    const width = Math.max(container.clientWidth, 320);

    const opts: uPlot.Options = {
      width,
      height: 380,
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
          label: engineeringUnit || undefined,
        },
      ],
      series: [
        {},
        {
          label: engineeringUnit ? `${tagLabel} (${engineeringUnit})` : tagLabel,
          stroke: "#38bdf8",
          width: 2,
          fill: "rgba(56, 189, 248, 0.08)",
          spanGaps: false,
        },
      ],
    };

    plotRef.current?.destroy();
    const plot = new uPlot(opts, data, container);
    plotRef.current = plot;

    const observer = new ResizeObserver(() => {
      if (container && plotRef.current) {
        plotRef.current.setSize({
          width: Math.max(container.clientWidth, 320),
          height: 380,
        });
      }
    });
    observer.observe(container);

    return () => {
      observer.disconnect();
      plotRef.current?.destroy();
      plotRef.current = null;
    };
  }, [tagLabel, engineeringUnit, samples]);

  return (
    <div
      ref={containerRef}
      data-testid="trend-chart"
      className="w-full min-h-[380px] rounded-lg border border-slate-800 bg-slate-900/70 p-3"
    />
  );
}
