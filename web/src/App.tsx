import { useCallback, useEffect, useState } from "react";
import { fetchSeries, fetchTags, Sample, Tag } from "./api";
import { TrendChart } from "./components/TrendChart";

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

function formatSampleValue(sample: Sample): string {
  switch (sample.value.type) {
    case "float":
      return sample.value.value.toFixed(2);
    case "integer":
      return String(sample.value.value);
    case "boolean":
      return sample.value.value ? "TRUE" : "FALSE";
    case "string":
      return sample.value.value;
  }
}

export function App() {
  const [tags, setTags] = useState<Tag[]>([]);
  const [tagId, setTagId] = useState<string>("reactor-temp");
  const [rangeMinutes, setRangeMinutes] = useState<number>(60);
  const [samples, setSamples] = useState<Sample[]>([]);
  const [loading, setLoading] = useState<boolean>(false);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    fetchTags()
      .then((loadedTags) => {
        setTags(loadedTags);
        if (loadedTags.length > 0) {
          setTagId(loadedTags[0].id);
        }
      })
      .catch(() => {
        // Tags endpoint may be empty on first launch; allow manual Tag ID entry.
      });
  }, []);

  const loadSeries = useCallback(async () => {
    const trimmed = tagId.trim();
    if (!trimmed) return;
    setLoading(true);
    setError(null);
    try {
      const end = new Date();
      const start = new Date(end.getTime() - rangeMinutes * 60_000);
      const result = await fetchSeries(trimmed, start, end);
      setSamples(result.samples);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to load Samples");
    } finally {
      setLoading(false);
    }
  }, [tagId, rangeMinutes]);

  useEffect(() => {
    void loadSeries();
  }, [loadSeries]);

  const activeTag = tags.find((t) => t.id === tagId);
  const latestSample = samples.length > 0 ? samples[samples.length - 1] : null;

  return (
    <div className="min-h-screen bg-slate-950 text-slate-100">
      <header className="border-b border-slate-800 bg-slate-900/80 px-6 py-4">
        <div className="mx-auto flex max-w-6xl items-center justify-between">
          <div className="flex items-center gap-3">
            <span className="inline-block h-2.5 w-2.5 rounded-full bg-sky-400" />
            <h1 className="text-lg font-semibold tracking-tight">
              Data Historian
            </h1>
            <span className="rounded bg-slate-800 px-2 py-0.5 text-xs font-medium text-slate-300">
              Trend Workspace
            </span>
          </div>
          <div className="text-xs text-slate-400">
            OT Time-Series Visualizer
          </div>
        </div>
      </header>

      <main className="mx-auto max-w-6xl space-y-5 px-6 py-6">
        <section className="flex flex-wrap items-end justify-between gap-4 rounded-lg border border-slate-800 bg-slate-900/60 p-4">
          <div className="flex flex-wrap items-end gap-4">
            <div>
              <label
                htmlFor="tag-id-input"
                className="mb-1 block text-xs font-medium uppercase tracking-wider text-slate-400"
              >
                Tag ID
              </label>
              <input
                id="tag-id-input"
                type="text"
                value={tagId}
                onChange={(e) => setTagId(e.target.value)}
                list="available-tags"
                className="w-64 rounded border border-slate-700 bg-slate-950 px-3 py-1.5 text-sm text-slate-100 focus:border-sky-500 focus:outline-none"
                placeholder="e.g. reactor-temp"
              />
              <datalist id="available-tags">
                {tags.map((t) => (
                  <option key={t.id} value={t.id}>
                    {t.asset_path}
                  </option>
                ))}
              </datalist>
            </div>

            <div>
              <span className="mb-1 block text-xs font-medium uppercase tracking-wider text-slate-400">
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
          </div>

          <button
            type="button"
            onClick={() => void loadSeries()}
            disabled={loading}
            className="rounded bg-sky-500 px-4 py-1.5 text-sm font-medium text-slate-950 transition hover:bg-sky-400 disabled:opacity-50"
          >
            {loading ? "Loading..." : "Refresh"}
          </button>
        </section>

        {error && (
          <div className="rounded-lg border border-rose-800 bg-rose-950/60 px-4 py-3 text-sm text-rose-200">
            {error}
          </div>
        )}

        <section className="space-y-3">
          <div className="flex flex-wrap items-center justify-between gap-2 text-xs text-slate-400">
            <div>
              <span className="font-medium text-slate-200">
                {activeTag ? `${activeTag.name} (${activeTag.asset_path})` : tagId}
              </span>
              <span className="ml-3">{samples.length} Samples</span>
            </div>
            {latestSample && (
              <div className="flex items-center gap-3">
                <span>
                  Last:{" "}
                  <strong className="text-slate-100">
                    {formatSampleValue(latestSample)}
                    {activeTag?.engineering_unit
                      ? ` ${activeTag.engineering_unit}`
                      : ""}
                  </strong>
                </span>
                <span
                  className={`rounded px-2 py-0.5 font-medium ${
                    latestSample.quality_code === "Good"
                      ? "bg-emerald-950 text-emerald-300"
                      : latestSample.quality_code === "Uncertain"
                      ? "bg-amber-950 text-amber-300"
                      : "bg-rose-950 text-rose-300"
                  }`}
                >
                  {latestSample.quality_code}
                </span>
              </div>
            )}
          </div>

          <TrendChart
            tagLabel={activeTag?.name ?? tagId}
            engineeringUnit={activeTag?.engineering_unit}
            samples={samples}
          />

          {!loading && samples.length === 0 && (
            <p className="text-xs text-slate-400">
              No Samples found for <code className="text-slate-200">{tagId}</code>{" "}
              in the selected window. Ingest Samples via{" "}
              <code className="text-slate-200">POST /api/v1/ingest</code> and
              click Refresh.
            </p>
          )}
        </section>
      </main>
    </div>
  );
}
