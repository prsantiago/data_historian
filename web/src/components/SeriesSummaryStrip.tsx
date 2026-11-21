import { formatSampleValue, type QualityCode } from "../api";
import type { PlottedSeries } from "../chartData";

interface SeriesSummaryStripProps {
  seriesList: PlottedSeries[];
}

function qualityDotClass(quality?: QualityCode): string {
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

function formatNumericStat(value?: number | null, unit?: string): string {
  if (value === null || value === undefined || Number.isNaN(value)) {
    return "—";
  }
  return `${value.toFixed(2)}${unit ? ` ${unit}` : ""}`;
}

export function SeriesSummaryStrip({ seriesList }: SeriesSummaryStripProps) {
  if (seriesList.length === 0) {
    return null;
  }

  return (
    <section
      data-testid="series-summary-strip"
      aria-label="Plotted Tag Summary Statistics"
      className="rounded-lg border border-slate-800 bg-slate-900/70"
    >
      <div className="border-b border-slate-800 px-4 py-2">
        <h2 className="text-[11px] font-semibold uppercase tracking-wider text-slate-400">
          Series Summary (Bad Quality Excluded from Min / Max)
        </h2>
      </div>
      <div className="overflow-x-auto">
        <table className="w-full text-left text-xs">
          <thead>
            <tr className="border-b border-slate-800/80 text-[11px] uppercase tracking-wider text-slate-500">
              <th className="px-4 py-2 font-medium">Tag</th>
              <th className="px-4 py-2 font-medium">Last</th>
              <th className="px-4 py-2 font-medium">Min</th>
              <th className="px-4 py-2 font-medium">Max</th>
              <th className="px-4 py-2 font-medium">Bad Count</th>
            </tr>
          </thead>
          <tbody className="divide-y divide-slate-800/60">
            {seriesList.map((series) => {
              const summary = series.summary;
              const last = summary?.last ?? null;
              const badCount = summary?.bad_count ?? 0;
              const uncertainCount = summary?.uncertain_count ?? 0;

              return (
                <tr
                  key={series.tagId}
                  data-testid={`summary-row-${series.tagId}`}
                  className="hover:bg-slate-800/30"
                >
                  <td className="px-4 py-2">
                    <div className="flex items-center gap-2">
                      <span
                        className="h-2.5 w-2.5 shrink-0 rounded-full"
                        style={{ backgroundColor: series.color }}
                      />
                      <span className="font-medium text-slate-100">
                        {series.label}
                      </span>
                      {series.engineeringUnit && (
                        <span className="text-[11px] text-slate-500">
                          ({series.engineeringUnit})
                        </span>
                      )}
                    </div>
                  </td>
                  <td className="px-4 py-2 font-mono">
                    {last ? (
                      <span className="inline-flex items-center gap-2">
                        <span
                          className={`h-2 w-2 rounded-full ${qualityDotClass(
                            last.quality_code
                          )}`}
                          title={`Quality: ${last.quality_code}`}
                        />
                        {last.quality_code === "Bad" ? (
                          <span className="font-semibold text-rose-400">
                            BAD
                          </span>
                        ) : (
                          <span
                            className={
                              last.quality_code === "Uncertain"
                                ? "text-amber-300"
                                : "text-slate-200"
                            }
                          >
                            {formatSampleValue(last)}
                            {series.engineeringUnit
                              ? ` ${series.engineeringUnit}`
                              : ""}
                          </span>
                        )}
                        {last.quality_code === "Uncertain" && (
                          <span className="rounded bg-amber-500/20 px-1.5 py-0.5 text-[10px] font-sans font-medium text-amber-300">
                            Uncertain
                          </span>
                        )}
                      </span>
                    ) : (
                      <span className="text-slate-500">—</span>
                    )}
                  </td>
                  <td className="px-4 py-2 font-mono text-slate-200">
                    {formatNumericStat(summary?.min, series.engineeringUnit)}
                  </td>
                  <td className="px-4 py-2 font-mono text-slate-200">
                    {formatNumericStat(summary?.max, series.engineeringUnit)}
                  </td>
                  <td className="px-4 py-2 font-mono">
                    <div className="flex items-center gap-2">
                      <span
                        data-testid={`summary-bad-count-${series.tagId}`}
                        className={`inline-flex items-center rounded px-2 py-0.5 text-[11px] font-semibold ${
                          badCount > 0
                            ? "bg-rose-500/20 text-rose-300 ring-1 ring-rose-500/40"
                            : "bg-slate-800 text-slate-400"
                        }`}
                      >
                        {badCount}
                      </span>
                      {uncertainCount > 0 && (
                        <span
                          className="rounded bg-amber-500/15 px-1.5 py-0.5 text-[10px] font-sans text-amber-300"
                          title="Uncertain Quality Code Samples in range"
                        >
                          {uncertainCount} uncertain
                        </span>
                      )}
                    </div>
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
    </section>
  );
}
