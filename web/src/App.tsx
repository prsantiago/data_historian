import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  AssetTreeNode,
  AssetTreeResponse,
  buildCsvExportUrl,
  buildWebSocketUrl,
  CollectorHealth,
  fetchAssetTree,
  fetchCollectors,
  fetchMultipleSeries,
  formatSampleValue,
  TagSeries,
  TagWithLatest,
} from "./api";
import {
  computeMaxBuckets,
  computePanRange,
  computeWheelZoomRange,
  type ChartLayoutMode,
} from "./chartData";
import {
  advanceLiveWindow,
  applyLiveSamplesToAssetTree,
  LiveStreamClient,
  mergeLiveSamplesIntoSeries,
  upsertCollectorHealth,
  type ConnectionState,
} from "./liveStream";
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
  { label: "5m", minutes: 5 },
  { label: "15m", minutes: 15 },
  { label: "1h", minutes: 60 },
  { label: "24h", minutes: 60 * 24 },
  { label: "7d", minutes: 60 * 24 * 7 },
  { label: "30d", minutes: 60 * 24 * 30 },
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

function toUtcDatetimeLocal(date: Date): string {
  return date.toISOString().slice(0, 16);
}

function parseUtcDatetimeLocal(value: string): Date | null {
  if (!value) return null;
  const parsed = new Date(`${value}:00Z`);
  return Number.isNaN(parsed.getTime()) ? null : parsed;
}

function makePresetWindow(minutes: number): { start: Date; end: Date } {
  const end = new Date();
  const start = new Date(end.getTime() - minutes * 60_000);
  return { start, end };
}

export function App() {
  const [activeView, setActiveView] = useState<ActiveView>("trends");
  const [tree, setTree] = useState<AssetTreeResponse>({
    assets: [],
    unassigned_tags: [],
  });
  const [selectedTagIds, setSelectedTagIds] = useState<string[]>([]);
  const [activePresetMinutes, setActivePresetMinutes] = useState<number | null>(
    60
  );
  const [timeRange, setTimeRange] = useState<{ start: Date; end: Date }>(() =>
    makePresetWindow(60)
  );
  const [queryRange, setQueryRange] = useState<{ start: Date; end: Date }>(
    () => timeRange
  );
  const [isLive, setIsLive] = useState<boolean>(true);
  const [connectionState, setConnectionState] =
    useState<ConnectionState>("connecting");
  const [collectors, setCollectors] = useState<CollectorHealth[]>([]);
  const [collectorsLoading, setCollectorsLoading] = useState<boolean>(false);
  const [showCustomRange, setShowCustomRange] = useState<boolean>(false);
  const [customStartInput, setCustomStartInput] = useState<string>(() =>
    toUtcDatetimeLocal(timeRange.start)
  );
  const [customEndInput, setCustomEndInput] = useState<string>(() =>
    toUtcDatetimeLocal(timeRange.end)
  );
  const [layoutMode, setLayoutMode] = useState<ChartLayoutMode>("multi-y");
  const [chartWidthPx, setChartWidthPx] = useState<number>(800);
  const [seriesByTag, setSeriesByTag] = useState<Record<string, TagSeries>>({});
  const [loadingTree, setLoadingTree] = useState<boolean>(false);
  const [loadingSeries, setLoadingSeries] = useState<boolean>(false);
  const [error, setError] = useState<string | null>(null);

  const isLiveRef = useRef(isLive);
  const selectedTagIdsRef = useRef(selectedTagIds);
  const timeRangeRef = useRef(timeRange);
  const activePresetMinutesRef = useRef(activePresetMinutes);
  const liveClientRef = useRef<LiveStreamClient | null>(null);

  isLiveRef.current = isLive;
  selectedTagIdsRef.current = selectedTagIds;
  timeRangeRef.current = timeRange;
  activePresetMinutesRef.current = activePresetMinutes;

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

  const maxBuckets = useMemo(
    () => computeMaxBuckets(chartWidthPx),
    [chartWidthPx]
  );

  const applyTimeRange = useCallback(
    (
      start: Date,
      end: Date,
      presetMinutes: number | null,
      liveMode: boolean
    ) => {
      setActivePresetMinutes(presetMinutes);
      setIsLive(liveMode);
      const next = { start, end };
      setTimeRange(next);
      setQueryRange(next);
      setCustomStartInput(toUtcDatetimeLocal(start));
      setCustomEndInput(toUtcDatetimeLocal(end));
    },
    []
  );

  const handleSelectPreset = (minutes: number) => {
    const next = makePresetWindow(minutes);
    applyTimeRange(next.start, next.end, minutes, true);
  };

  const handleChartTimeRangeChange = useCallback(
    (start: Date, end: Date) => {
      // Manual pan or zoom into history pauses Live auto-scroll cleanly.
      applyTimeRange(start, end, null, false);
    },
    [applyTimeRange]
  );

  const handleApplyCustomRange = (e: React.FormEvent) => {
    e.preventDefault();
    const start = parseUtcDatetimeLocal(customStartInput);
    const end = parseUtcDatetimeLocal(customEndInput);
    if (!start || !end) {
      setError("Please enter valid UTC start and end timestamps.");
      return;
    }
    if (start >= end) {
      setError("Start timestamp must be earlier than end timestamp.");
      return;
    }
    setError(null);
    applyTimeRange(start, end, null, false);
  };

  const handlePan = (fraction: number) => {
    const next = computePanRange(timeRange.start, timeRange.end, fraction);
    applyTimeRange(next.start, next.end, null, false);
  };

  const handleZoomOut = () => {
    const midSec =
      (timeRange.start.getTime() + timeRange.end.getTime()) / 2000;
    const next = computeWheelZoomRange(
      timeRange.start,
      timeRange.end,
      midSec,
      false,
      0.5
    );
    applyTimeRange(next.start, next.end, null, false);
  };

  const handleToggleLive = () => {
    if (isLive) {
      setIsLive(false);
      return;
    }
    const end = new Date();
    const spanMs =
      activePresetMinutes !== null
        ? activePresetMinutes * 60_000
        : Math.max(timeRange.end.getTime() - timeRange.start.getTime(), 60_000);
    const start = new Date(end.getTime() - spanMs);
    applyTimeRange(start, end, activePresetMinutes, true);
  };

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

  const loadCollectors = useCallback(async (showSpinner = false) => {
    if (showSpinner) {
      setCollectorsLoading(true);
    }
    try {
      const loaded = await fetchCollectors();
      setCollectors(loaded);
    } catch (err) {
      setError(
        err instanceof Error
          ? err.message
          : "Failed to load Edge Collector health"
      );
    } finally {
      if (showSpinner) {
        setCollectorsLoading(false);
      }
    }
  }, []);

  useEffect(() => {
    void loadAssetTree();
    void loadCollectors(false);
  }, [loadAssetTree, loadCollectors]);

  const loadSeries = useCallback(async () => {
    if (selectedTagIds.length === 0) {
      setSeriesByTag({});
      return;
    }
    setLoadingSeries(true);
    setError(null);
    try {
      const results = await fetchMultipleSeries(
        selectedTagIds,
        queryRange.start,
        queryRange.end,
        maxBuckets
      );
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
  }, [selectedTagIds, queryRange.start, queryRange.end, maxBuckets]);

  useEffect(() => {
    if (activeView === "trends") {
      void loadSeries();
    }
  }, [activeView, loadSeries]);

  useEffect(() => {
    const client = new LiveStreamClient({
      url: buildWebSocketUrl(),
      onSamples: (incomingSamples) => {
        // Always update Asset Explorer latest Sample values and Quality Code dots live.
        setTree((prevTree) =>
          applyLiveSamplesToAssetTree(prevTree, incomingSamples)
        );

        // Append live Samples smoothly onto the Trend Workspace chart when in Live mode.
        if (!isLiveRef.current) {
          return;
        }
        const currentRange = timeRangeRef.current;
        const nextRange = advanceLiveWindow(currentRange, incomingSamples);
        if (nextRange !== currentRange) {
          timeRangeRef.current = nextRange;
          setTimeRange(nextRange);
        }
        setSeriesByTag((prevSeries) =>
          mergeLiveSamplesIntoSeries(
            prevSeries,
            incomingSamples,
            selectedTagIdsRef.current,
            nextRange.start,
            nextRange.end
          )
        );
      },
      onCollectorHealth: (collector) => {
        setCollectors((prev) => upsertCollectorHealth(prev, collector));
      },
      onConnectionStateChange: (state) => {
        setConnectionState(state);
      },
      onReconnect: () => {
        // Resynchronize visible chart, Asset tree, and Edge Collector health after reconnect.
        void loadAssetTree();
        void loadCollectors(false);
        if (isLiveRef.current) {
          const preset = activePresetMinutesRef.current;
          const end = new Date();
          const current = timeRangeRef.current;
          const spanMs =
            preset !== null
              ? preset * 60_000
              : Math.max(current.end.getTime() - current.start.getTime(), 60_000);
          const next = { start: new Date(end.getTime() - spanMs), end };
          setTimeRange(next);
          setQueryRange(next);
        } else {
          const current = timeRangeRef.current;
          setQueryRange({
            start: new Date(current.start.getTime()),
            end: new Date(current.end.getTime()),
          });
        }
      },
    });

    liveClientRef.current = client;
    client.setSubscriptions({
      tagIds: selectedTagIdsRef.current,
      allTags: true,
      collectors: true,
    });
    client.connect();

    return () => {
      client.close();
      if (liveClientRef.current === client) {
        liveClientRef.current = null;
      }
    };
  }, [loadAssetTree, loadCollectors]);

  useEffect(() => {
    liveClientRef.current?.setSubscriptions({
      tagIds: selectedTagIds,
      allTags: true,
      collectors: true,
    });
  }, [selectedTagIds]);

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

  const isDownsampled = selectedTagIds.some(
    (id) => seriesByTag[id]?.downsampled === true
  );

  const csvExportUrl = useMemo(() => {
    if (selectedTagIds.length === 0) return null;
    return buildCsvExportUrl(selectedTagIds, timeRange.start, timeRange.end);
  }, [selectedTagIds, timeRange.start, timeRange.end]);

  return (
    <div className="min-h-screen bg-slate-950 text-slate-100">
      <header className="border-b border-slate-800 bg-slate-900/80 px-6 py-3">
        <div className="mx-auto flex max-w-7xl flex-wrap items-center justify-between gap-4">
          <div className="flex items-center gap-3">
            <span className="inline-block h-2.5 w-2.5 rounded-full bg-sky-400" />
            <h1 className="text-base font-semibold tracking-tight">
              Data Historian
            </h1>
            <span
              data-testid="ws-connection-status"
              data-connection-state={connectionState}
              className={`inline-flex items-center gap-1.5 rounded-full border px-2 py-0.5 text-[11px] font-medium ${
                connectionState === "connected"
                  ? "border-emerald-700/60 bg-emerald-950/60 text-emerald-300"
                  : connectionState === "reconnecting" ||
                      connectionState === "connecting"
                    ? "border-amber-700/60 bg-amber-950/60 text-amber-300"
                    : "border-rose-700/60 bg-rose-950/60 text-rose-300"
              }`}
            >
              <span
                className={`h-1.5 w-1.5 rounded-full ${
                  connectionState === "connected"
                    ? "bg-emerald-400"
                    : connectionState === "reconnecting" ||
                        connectionState === "connecting"
                      ? "bg-amber-400"
                      : "bg-rose-400"
                }`}
              />
              {connectionState === "connected"
                ? "Connected"
                : connectionState === "reconnecting"
                  ? "Reconnecting..."
                  : connectionState === "connecting"
                    ? "Connecting..."
                    : "Disconnected"}
            </span>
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
              <section className="space-y-3 rounded-lg border border-slate-800 bg-slate-900/60 px-4 py-3">
                <div className="flex flex-wrap items-center justify-between gap-3">
                  <div className="flex flex-wrap items-center gap-2">
                    <span className="text-xs font-medium uppercase tracking-wider text-slate-400">
                      Range
                    </span>
                    <div className="flex rounded border border-slate-700 bg-slate-950 p-0.5">
                      {RANGE_PRESETS.map((preset) => (
                        <button
                          key={preset.label}
                          type="button"
                          onClick={() => handleSelectPreset(preset.minutes)}
                          className={`rounded px-2.5 py-1 text-xs font-medium transition ${
                            activePresetMinutes === preset.minutes
                              ? "bg-sky-500 text-slate-950"
                              : "text-slate-300 hover:bg-slate-800"
                          }`}
                        >
                          {preset.label}
                        </button>
                      ))}
                      <button
                        type="button"
                        onClick={() => setShowCustomRange((prev) => !prev)}
                        className={`rounded px-2.5 py-1 text-xs font-medium transition ${
                          showCustomRange || activePresetMinutes === null
                            ? "bg-slate-700 text-slate-100"
                            : "text-slate-300 hover:bg-slate-800"
                        }`}
                      >
                        Custom
                      </button>
                    </div>

                    <div className="flex items-center rounded border border-slate-700 bg-slate-950 p-0.5 text-xs">
                      <button
                        type="button"
                        onClick={() => handlePan(-0.25)}
                        title="Pan earlier"
                        className="rounded px-2 py-1 text-slate-300 hover:bg-slate-800"
                      >
                        ◀
                      </button>
                      <button
                        type="button"
                        onClick={handleZoomOut}
                        title="Zoom out 2×"
                        className="rounded px-2 py-1 text-slate-300 hover:bg-slate-800"
                      >
                        −
                      </button>
                      <button
                        type="button"
                        onClick={() => handlePan(0.25)}
                        title="Pan later"
                        className="rounded px-2 py-1 text-slate-300 hover:bg-slate-800"
                      >
                        ▶
                      </button>
                    </div>
                  </div>

                  <div className="flex flex-wrap items-center gap-2">
                    <button
                      type="button"
                      onClick={handleToggleLive}
                      data-testid="live-mode-toggle"
                      data-live={isLive ? "true" : "false"}
                      title={
                        isLive
                          ? "Streaming live Samples (click to pause)"
                          : "Live auto-scroll paused (click to resume Live mode)"
                      }
                      className={`inline-flex items-center gap-1.5 rounded border px-2.5 py-1 text-xs font-semibold transition ${
                        isLive
                          ? "border-emerald-600/70 bg-emerald-500/15 text-emerald-300 hover:bg-emerald-500/25"
                          : "border-amber-600/60 bg-amber-500/10 text-amber-300 hover:bg-amber-500/20"
                      }`}
                    >
                      <span
                        className={`h-2 w-2 rounded-full ${
                          isLive ? "animate-pulse bg-emerald-400" : "bg-amber-400"
                        }`}
                      />
                      {isLive ? "Live" : "Paused"}
                    </button>

                    <div
                      role="group"
                      aria-label="Chart Layout Mode"
                      className="flex rounded border border-slate-700 bg-slate-950 p-0.5 text-xs font-medium"
                    >
                      <button
                        type="button"
                        onClick={() => setLayoutMode("multi-y")}
                        className={`rounded px-2.5 py-1 transition ${
                          layoutMode === "multi-y"
                            ? "bg-sky-500 text-slate-950"
                            : "text-slate-300 hover:bg-slate-800"
                        }`}
                      >
                        Multi-Y
                      </button>
                      <button
                        type="button"
                        onClick={() => setLayoutMode("stacked")}
                        className={`rounded px-2.5 py-1 transition ${
                          layoutMode === "stacked"
                            ? "bg-sky-500 text-slate-950"
                            : "text-slate-300 hover:bg-slate-800"
                        }`}
                      >
                        Stacked
                      </button>
                    </div>

                    <span className="text-xs text-slate-400">
                      {totalSamples} Sample{totalSamples === 1 ? "" : "s"}
                    </span>
                    {totalSamples > 0 && (
                      <span
                        data-testid="downsampling-badge"
                        className={`rounded px-1.5 py-0.5 text-[10px] font-medium uppercase tracking-wide ${
                          isDownsampled
                            ? "bg-violet-500/20 text-violet-300"
                            : "bg-slate-800 text-slate-400"
                        }`}
                      >
                        {isDownsampled ? "Downsampled" : "Raw"}
                      </span>
                    )}

                    {csvExportUrl ? (
                      <a
                        href={csvExportUrl}
                        download
                        data-testid="csv-export-button"
                        className="rounded border border-slate-700 bg-slate-800 px-3 py-1.5 text-xs font-medium text-slate-100 transition hover:bg-slate-700"
                      >
                        Export CSV
                      </a>
                    ) : (
                      <button
                        type="button"
                        disabled
                        data-testid="csv-export-button"
                        className="rounded border border-slate-800 bg-slate-900 px-3 py-1.5 text-xs font-medium text-slate-500"
                      >
                        Export CSV
                      </button>
                    )}

                    <button
                      type="button"
                      onClick={() => {
                        void loadAssetTree();
                        if (activePresetMinutes !== null) {
                          handleSelectPreset(activePresetMinutes);
                        } else {
                          void loadSeries();
                        }
                      }}
                      disabled={loadingSeries}
                      className="rounded bg-sky-500 px-3.5 py-1.5 text-xs font-semibold text-slate-950 transition hover:bg-sky-400 disabled:opacity-50"
                    >
                      {loadingSeries ? "Loading..." : "Refresh"}
                    </button>
                  </div>
                </div>

                {showCustomRange && (
                  <form
                    onSubmit={handleApplyCustomRange}
                    className="flex flex-wrap items-end gap-3 border-t border-slate-800 pt-3 text-xs"
                  >
                    <label className="flex flex-col gap-1 text-slate-400">
                      Start (UTC)
                      <input
                        type="datetime-local"
                        value={customStartInput}
                        onChange={(e) => setCustomStartInput(e.target.value)}
                        className="rounded border border-slate-700 bg-slate-950 px-2.5 py-1 text-slate-100"
                      />
                    </label>
                    <label className="flex flex-col gap-1 text-slate-400">
                      End (UTC)
                      <input
                        type="datetime-local"
                        value={customEndInput}
                        onChange={(e) => setCustomEndInput(e.target.value)}
                        className="rounded border border-slate-700 bg-slate-950 px-2.5 py-1 text-slate-100"
                      />
                    </label>
                    <button
                      type="submit"
                      className="rounded bg-sky-500 px-3 py-1.5 font-semibold text-slate-950 hover:bg-sky-400"
                    >
                      Apply Range
                    </button>
                  </form>
                )}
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

              <TrendChart
                seriesList={plottedSeries}
                layoutMode={layoutMode}
                timeRange={timeRange}
                onTimeRangeChange={handleChartTimeRangeChange}
                onChartWidthChange={setChartWidthPx}
              />

              <SeriesSummaryStrip seriesList={plottedSeries} />
            </div>
          </div>
        ) : (
          <SystemConfigView
            collectors={collectors}
            collectorsLoading={collectorsLoading}
            connectionState={connectionState}
            onRefreshCollectors={() => void loadCollectors(true)}
            onMetadataChanged={() => void loadAssetTree()}
          />
        )}
      </main>
    </div>
  );
}
