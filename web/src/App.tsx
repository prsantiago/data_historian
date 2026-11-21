import { useCallback, useEffect, useMemo, useState } from "react";
import {
  AssetTreeNode,
  AssetTreeResponse,
  fetchAssetTree,
  fetchMultipleSeries,
  formatSampleValue,
  TagSeries,
  TagWithLatest,
} from "./api";
import { AssetExplorer } from "./components/AssetExplorer";
import { SeriesSummaryStrip } from "./components/SeriesSummaryStrip";
import { SystemConfigView } from "./components/SystemConfigView";
import { PlottedSeries, TrendChart } from "./components/TrendChart";

type ActiveView = "trends" | "config";

type RangePreset = {
  label: string;
  minutes: number;
};

const RANGE_PRESETS: RangePreset[] = [
  { label: "15m", minutes: 15 },
  { label: "1h", minutes: 60 },
  { label: "24h", minutes: 60 * 24 },
  { label: "7d", minutes: 60 * 24 * 7 },
];

const SERIES_PALETTE = [
  "#38bdf8", // sky
  "#34d399", // emerald
  "#fbbf24", // amber
  "#f472b6", // pink
  "#a78bfa", // violet
  "#fb7185", // rose
  "#2dd4bf", // teal
  "#f97316", // orange
];

function collectAllTags(tree: AssetTreeResponse): TagWithLatest[] {
  const result: TagWithLatest[] = [];
  const visit = (node: AssetTreeNode) => {
    for (const tag of node.tags) {
      result.push(tag);
    }
    for (const child of node.children) {
      visit(child);
    }
  };
  for (const root of tree.assets) {
    visit(root);
  }
  for (const tag of tree.unassigned_tags ?? []) {
    result.push(tag);
  }
  return result;
}

export function App() {
  const [activeView, setActiveView] = useState<ActiveView>("trends");
  const [tree, setTree] = useState<AssetTreeResponse>({
    assets: [],
    unassigned_tags: [],
  });
  const [selectedTagIds, setSelectedTagIds] = useState<string[]>([]);
  const [rangeMinutes, setRangeMinutes] = useState<number>(60);
  const [seriesByTag, setSeriesByTag] = useState<Record<string, TagSeries>>({});
  const [loadingTree, setLoadingTree] = useState<boolean>(false);
  const [loadingSeries, setLoadingSeries] = useState<boolean>(false);
  const [error, setError] = useState<string | null>(null);

  const allTags = useMemo(() => collectAllTags(tree), [tree]);
  const tagMap = useMemo(() => {
    const map = new Map<string, TagWithLatest>();
    for (const tag of allTags) {
      map.set(tag.id, tag);
    }
    return map;
  }, [allTags]);

  const tagColors = useMemo(() => {
    const colors: Record<string, string> = {};
    selectedTagIds.forEach((id, idx) => {
      colors[id] = SERIES_PALETTE[idx % SERIES_PALETTE.length];
    });
    return colors;
  }, [selectedTagIds]);

  const loadAssetTree = useCallback(async () => {
    setLoadingTree(true);
    try {
      const loaded = await fetchAssetTree();
      setTree(loaded);
      const availableIds = new Set(collectAllTags(loaded).map((t) => t.id));
      setSelectedTagIds((prev) => {
        const kept = prev.filter((id) => availableIds.has(id));
        if (kept.length > 0) {
          return kept;
        }
        const firstTag = collectAllTags(loaded)[0];
        return firstTag ? [firstTag.id] : [];
      });
    } catch (err) {
      setError(
        err instanceof Error ? err.message : "Failed to load Asset tree"
      );
    } finally {
      setLoadingTree(false);
    }
  }, []);

  useEffect(() => {
    void loadAssetTree();
  }, [loadAssetTree]);

  const loadSeries = useCallback(async () => {
    if (selectedTagIds.length === 0) {
      setSeriesByTag({});
      return;
    }
    setLoadingSeries(true);
    setError(null);
    try {
      const end = new Date();
      const start = new Date(end.getTime() - rangeMinutes * 60_000);
      const results = await fetchMultipleSeries(selectedTagIds, start, end);
      const next: Record<string, TagSeries> = {};
      for (const s of results) {
        next[s.tag_id] = s;
      }
      setSeriesByTag(next);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to load Samples");
    } finally {
      setLoadingSeries(false);
    }
  }, [selectedTagIds, rangeMinutes]);

  useEffect(() => {
    if (activeView === "trends") {
      void loadSeries();
    }
  }, [activeView, loadSeries]);

  const handleToggleTag = (tagId: string) => {
    setSelectedTagIds((prev) =>
      prev.includes(tagId)
        ? prev.filter((id) => id !== tagId)
        : [...prev, tagId]
    );
  };

  const plottedSeries: PlottedSeries[] = useMemo(() => {
    return selectedTagIds.map((tagId, idx) => {
      const meta = tagMap.get(tagId);
      const series = seriesByTag[tagId];
      return {
        tagId,
        label: meta?.name ?? tagId,
        engineeringUnit: meta?.engineering_unit || undefined,
        interpolationMode: meta?.interpolation_mode ?? "linear",
        color: SERIES_PALETTE[idx % SERIES_PALETTE.length],
        samples: series?.samples ?? [],
        summary: series?.summary,
        qualitySpans: series?.quality_spans ?? [],
      };
    });
  }, [selectedTagIds, tagMap, seriesByTag]);

  const totalSamples = plottedSeries.reduce(
    (acc, s) => acc + s.samples.length,
    0
  );

  return (
    <div className="min-h-screen bg-slate-950 text-slate-100">
      <header className="border-b border-slate-800 bg-slate-900/80 px-6 py-3">
        <div className="mx-auto flex max-w-7xl flex-wrap items-center justify-between gap-4">
          <div className="flex items-center gap-3">
            <span className="inline-block h-2.5 w-2.5 rounded-full bg-sky-400" />
            <h1 className="text-base font-semibold tracking-tight">
              Data Historian
            </h1>
          </div>

          <nav className="flex rounded-md border border-slate-700 bg-slate-950 p-0.5 text-xs font-medium">
            <button
              type="button"
              onClick={() => setActiveView("trends")}
              className={`rounded px-3 py-1.5 transition ${
                activeView === "trends"
                  ? "bg-sky-500 text-slate-950"
                  : "text-slate-300 hover:bg-slate-800"
              }`}
            >
              Trend Workspace
            </button>
            <button
              type="button"
              onClick={() => setActiveView("config")}
              className={`rounded px-3 py-1.5 transition ${
                activeView === "config"
                  ? "bg-sky-500 text-slate-950"
                  : "text-slate-300 hover:bg-slate-800"
              }`}
            >
              System Health &amp; Config
            </button>
          </nav>
        </div>
      </header>

      <main className="mx-auto max-w-7xl px-6 py-5">
        {activeView === "trends" ? (
          <div className="grid grid-cols-1 gap-5 lg:grid-cols-[300px_1fr]">
            <div className="min-h-[480px] lg:max-h-[calc(100vh-110px)]">
              <AssetExplorer
                tree={tree}
                selectedTagIds={selectedTagIds}
                tagColors={tagColors}
                onToggleTag={handleToggleTag}
                onRefresh={() => void loadAssetTree()}
                loading={loadingTree}
              />
            </div>

            <div className="space-y-4">
              <section className="flex flex-wrap items-center justify-between gap-3 rounded-lg border border-slate-800 bg-slate-900/60 px-4 py-3">
                <div className="flex flex-wrap items-center gap-3">
                  <span className="text-xs font-medium uppercase tracking-wider text-slate-400">
                    Time Range
                  </span>
                  <div className="flex rounded border border-slate-700 bg-slate-950 p-0.5">
                    {RANGE_PRESETS.map((preset) => (
                      <button
                        key={preset.label}
                        type="button"
                        onClick={() => setRangeMinutes(preset.minutes)}
                        className={`rounded px-3 py-1 text-xs font-medium transition ${
                          rangeMinutes === preset.minutes
                            ? "bg-sky-500 text-slate-950"
                            : "text-slate-300 hover:bg-slate-800"
                        }`}
                      >
                        {preset.label}
                      </button>
                    ))}
                  </div>
                </div>

                <div className="flex items-center gap-3">
                  <span className="text-xs text-slate-400">
                    {totalSamples} Sample{totalSamples === 1 ? "" : "s"}
                  </span>
                  <button
                    type="button"
                    onClick={() => {
                      void loadAssetTree();
                      void loadSeries();
                    }}
                    disabled={loadingSeries}
                    className="rounded bg-sky-500 px-3.5 py-1.5 text-xs font-semibold text-slate-950 transition hover:bg-sky-400 disabled:opacity-50"
                  >
                    {loadingSeries ? "Loading..." : "Refresh"}
                  </button>
                </div>
              </section>

              {error && (
                <div className="rounded-lg border border-rose-800 bg-rose-950/60 px-4 py-3 text-sm text-rose-200">
                  {error}
                </div>
              )}

              {selectedTagIds.length > 0 && (
                <div className="flex flex-wrap gap-2">
                  {selectedTagIds.map((tagId) => {
                    const meta = tagMap.get(tagId);
                    const latest = meta?.latest_sample;
                    const color = tagColors[tagId] ?? "#38bdf8";
                    return (
                      <span
                        key={tagId}
                        className="inline-flex items-center gap-2 rounded-full border border-slate-700 bg-slate-900 px-3 py-1 text-xs"
                      >
                        <span
                          className="h-2 w-2 rounded-full"
                          style={{ backgroundColor: color }}
                        />
                        <span className="font-medium text-slate-100">
                          {meta?.name ?? tagId}
                        </span>
                        {latest && (
                          <span
                            className={`font-mono ${
                              latest.quality_code === "Bad"
                                ? "font-semibold text-rose-400"
                                : latest.quality_code === "Uncertain"
                                  ? "text-amber-300"
                                  : "text-slate-300"
                            }`}
                          >
                            {latest.quality_code === "Bad"
                              ? "BAD"
                              : `${formatSampleValue(latest)}${
                                  meta?.engineering_unit
                                    ? ` ${meta.engineering_unit}`
                                    : ""
                                }`}
                          </span>
                        )}
                        <button
                          type="button"
                          onClick={() => handleToggleTag(tagId)}
                          aria-label={`Remove ${meta?.name ?? tagId} from chart`}
                          className="ml-0.5 text-slate-400 hover:text-slate-100"
                        >
                          ×
                        </button>
                      </span>
                    );
                  })}
                </div>
              )}

              <TrendChart seriesList={plottedSeries} />

              <SeriesSummaryStrip seriesList={plottedSeries} />
            </div>
          </div>
        ) : (
          <SystemConfigView onMetadataChanged={() => void loadAssetTree()} />
        )}
      </main>
    </div>
  );
}
