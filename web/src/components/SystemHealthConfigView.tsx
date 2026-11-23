import { FormEvent, useCallback, useEffect, useState } from "react";
import {
  Asset,
  CollectorHealth,
  CollectorStatus,
  createAsset,
  DataType,
  deleteAsset,
  deleteTag,
  fetchAssets,
  fetchTags,
  InterpolationMode,
  Tag,
  updateTag,
  upsertTag,
} from "../api";
import {
  formatBytes,
  formatCollectorStatus,
  formatIngestionRate,
  formatRelativeTimestamp,
  summarizeCollectors,
} from "../collectorHealth";
import type { ConnectionState } from "../liveStream";

interface SystemHealthConfigViewProps {
  collectors: CollectorHealth[];
  collectorsLoading: boolean;
  connectionState: ConnectionState;
  onRefreshCollectors: () => void;
  onMetadataChanged: () => void;
}

const EMPTY_TAG_FORM: Tag = {
  id: "",
  name: "",
  asset_id: null,
  asset_path: "",
  engineering_unit: "",
  data_type: "float",
  interpolation_mode: "linear",
  deadband: 0,
  heartbeat_interval_ms: 10_000,
  source_address: "",
};

const EMPTY_ASSET_FORM: Asset = {
  id: "",
  name: "",
  parent_id: null,
  asset_path: "",
};

function statusBadgeClass(status: CollectorStatus): string {
  switch (status) {
    case "Online":
      return "border-emerald-700/60 bg-emerald-950/70 text-emerald-300";
    case "ReplayingBacklog":
      return "border-amber-700/60 bg-amber-950/70 text-amber-300";
    case "Offline":
      return "border-rose-700/60 bg-rose-950/70 text-rose-300";
  }
}

export function SystemHealthConfigView({
  collectors,
  collectorsLoading,
  connectionState,
  onRefreshCollectors,
  onMetadataChanged,
}: SystemHealthConfigViewProps) {
  const [assets, setAssets] = useState<Asset[]>([]);
  const [tags, setTags] = useState<Tag[]>([]);
  const [tagFilter, setTagFilter] = useState("");
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [statusMessage, setStatusMessage] = useState<string | null>(null);
  const [nowMs, setNowMs] = useState<number>(() => Date.now());

  const [editingTagId, setEditingTagId] = useState<string | null>(null);
  const [tagForm, setTagForm] = useState<Tag>(EMPTY_TAG_FORM);
  const [savingTag, setSavingTag] = useState(false);

  const [assetForm, setAssetForm] = useState<Asset>(EMPTY_ASSET_FORM);
  const [savingAsset, setSavingAsset] = useState(false);

  const loadMetadata = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const [loadedAssets, loadedTags] = await Promise.all([
        fetchAssets(),
        fetchTags(),
      ]);
      setAssets(loadedAssets);
      setTags(loadedTags);
    } catch (err) {
      setError(
        err instanceof Error ? err.message : "Failed to load metadata"
      );
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void loadMetadata();
    onRefreshCollectors();
  }, [loadMetadata, onRefreshCollectors]);

  useEffect(() => {
    const tick = window.setInterval(() => {
      setNowMs(Date.now());
    }, 5000);
    return () => window.clearInterval(tick);
  }, []);

  const handleSelectTagForEdit = (tag: Tag) => {
    setEditingTagId(tag.id);
    setTagForm({ ...tag });
    setError(null);
    setStatusMessage(null);
  };

  const handleResetTagForm = () => {
    setEditingTagId(null);
    setTagForm(EMPTY_TAG_FORM);
  };

  const handleAssetSelectionForTag = (assetId: string) => {
    const selected = assets.find((a) => a.id === assetId);
    setTagForm((prev) => {
      const nextAssetId = assetId || null;
      let nextPath = prev.asset_path;
      if (selected && (!prev.asset_path || prev.asset_id)) {
        const suffix = prev.name ? prev.name.replace(/\s+/g, "") : prev.id;
        nextPath = suffix
          ? `${selected.asset_path}/${suffix}`
          : `${selected.asset_path}/`;
      }
      return {
        ...prev,
        asset_id: nextAssetId,
        asset_path: nextPath,
      };
    });
  };

  const handleSaveTag = async (e: FormEvent) => {
    e.preventDefault();
    setSavingTag(true);
    setError(null);
    setStatusMessage(null);
    try {
      const payload: Tag = {
        ...tagForm,
        id: tagForm.id.trim(),
        name: tagForm.name.trim(),
        asset_id: tagForm.asset_id || null,
        asset_path: tagForm.asset_path.trim(),
        engineering_unit: tagForm.engineering_unit.trim(),
        source_address: tagForm.source_address.trim(),
        deadband: Number(tagForm.deadband) || 0,
        heartbeat_interval_ms: Math.max(
          0,
          Math.floor(Number(tagForm.heartbeat_interval_ms) || 0)
        ),
      };

      if (editingTagId) {
        await updateTag(editingTagId, payload);
        setStatusMessage(`Updated Tag "${payload.name}".`);
      } else {
        await upsertTag(payload);
        setStatusMessage(`Created Tag "${payload.name}".`);
      }

      handleResetTagForm();
      await loadMetadata();
      onMetadataChanged();
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to save Tag");
    } finally {
      setSavingTag(false);
    }
  };

  const handleDeleteTag = async (tag: Tag) => {
    setError(null);
    setStatusMessage(null);
    try {
      await deleteTag(tag.id);
      if (editingTagId === tag.id) {
        handleResetTagForm();
      }
      setStatusMessage(`Deleted Tag "${tag.name}".`);
      await loadMetadata();
      onMetadataChanged();
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to delete Tag");
    }
  };

  const handleParentAssetSelect = (parentId: string) => {
    const parent = assets.find((a) => a.id === parentId);
    setAssetForm((prev) => {
      const leaf = prev.name ? prev.name.replace(/\s+/g, "") : prev.id;
      const suggestedPath = parent
        ? leaf
          ? `${parent.asset_path}/${leaf}`
          : `${parent.asset_path}/`
        : leaf;
      return {
        ...prev,
        parent_id: parentId || null,
        asset_path: prev.asset_path ? prev.asset_path : suggestedPath,
      };
    });
  };

  const handleCreateAsset = async (e: FormEvent) => {
    e.preventDefault();
    setSavingAsset(true);
    setError(null);
    setStatusMessage(null);
    try {
      const payload: Asset = {
        id: assetForm.id.trim(),
        name: assetForm.name.trim(),
        parent_id: assetForm.parent_id || null,
        asset_path: assetForm.asset_path.trim(),
      };
      await createAsset(payload);
      setAssetForm(EMPTY_ASSET_FORM);
      setStatusMessage(`Created Asset "${payload.name}".`);
      await loadMetadata();
      onMetadataChanged();
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to create Asset");
    } finally {
      setSavingAsset(false);
    }
  };

  const handleDeleteAsset = async (asset: Asset) => {
    setError(null);
    setStatusMessage(null);
    try {
      await deleteAsset(asset.id);
      setStatusMessage(`Deleted Asset "${asset.name}".`);
      await loadMetadata();
      onMetadataChanged();
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to delete Asset");
    }
  };

  const filteredTags = tags.filter((t) => {
    const q = tagFilter.trim().toLowerCase();
    if (!q) return true;
    return (
      t.id.toLowerCase().includes(q) ||
      t.name.toLowerCase().includes(q) ||
      t.asset_path.toLowerCase().includes(q) ||
      t.source_address.toLowerCase().includes(q) ||
      t.engineering_unit.toLowerCase().includes(q)
    );
  });

  const collectorSummary = summarizeCollectors(collectors);

  return (
    <div data-testid="system-config-view" className="space-y-6">
      {error && (
        <div className="rounded-lg border border-rose-800 bg-rose-950/60 px-4 py-3 text-sm text-rose-200">
          {error}
        </div>
      )}
      {statusMessage && (
        <div className="rounded-lg border border-emerald-800 bg-emerald-950/50 px-4 py-2.5 text-sm text-emerald-200">
          {statusMessage}
        </div>
      )}

      {/* Edge Collector Health */}
      <section
        data-testid="collector-health-section"
        className="space-y-3 rounded-lg border border-slate-800 bg-slate-900/60 p-4"
      >
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div>
            <h2 className="text-sm font-semibold text-slate-100">
              Edge Collector Health
            </h2>
            <p className="text-xs text-slate-400">
              {collectorSummary.total} registered Edge Collector
              {collectorSummary.total === 1 ? "" : "s"} ·{" "}
              {formatIngestionRate(collectorSummary.totalRate)} ·{" "}
              {collectorSummary.totalBacklog.toLocaleString()} Backlog Sample
              {collectorSummary.totalBacklog === 1 ? "" : "s"}
            </p>
          </div>
          <div className="flex flex-wrap items-center gap-2 text-[11px]">
            <span className="rounded border border-emerald-700/60 bg-emerald-950/50 px-2 py-0.5 text-emerald-300">
              Online: {collectorSummary.online}
            </span>
            <span className="rounded border border-amber-700/60 bg-amber-950/50 px-2 py-0.5 text-amber-300">
              Replaying Backlog: {collectorSummary.replaying}
            </span>
            <span className="rounded border border-rose-700/60 bg-rose-950/50 px-2 py-0.5 text-rose-300">
              Offline: {collectorSummary.offline}
            </span>
            <span
              className={`rounded border px-2 py-0.5 text-[10px] font-medium uppercase tracking-wide ${
                connectionState === "connected"
                  ? "border-emerald-700/60 bg-emerald-950/50 text-emerald-300"
                  : connectionState === "reconnecting" ||
                      connectionState === "connecting"
                    ? "border-amber-700/60 bg-amber-950/50 text-amber-300"
                    : "border-slate-700 bg-slate-900 text-slate-400"
              }`}
            >
              {connectionState === "connected"
                ? "Live Stream"
                : connectionState === "reconnecting"
                  ? "Reconnecting..."
                  : connectionState === "connecting"
                    ? "Connecting..."
                    : "Disconnected"}
            </span>
            <button
              type="button"
              onClick={onRefreshCollectors}
              disabled={collectorsLoading}
              className="rounded border border-slate-700 bg-slate-800 px-2.5 py-0.5 text-xs text-slate-200 hover:bg-slate-700 disabled:opacity-50"
            >
              {collectorsLoading ? "Refreshing..." : "Refresh"}
            </button>
          </div>
        </div>

        <div className="overflow-x-auto">
          <table className="w-full border-collapse text-left text-xs">
            <thead>
              <tr className="border-b border-slate-800 text-[11px] uppercase tracking-wider text-slate-400">
                <th className="py-2 pr-3">Edge Collector</th>
                <th className="py-2 pr-3">Status</th>
                <th className="py-2 pr-3">OPC UA Source</th>
                <th className="py-2 pr-3">Ingestion Rate</th>
                <th className="py-2 pr-3">Store-and-Forward Backlog</th>
                <th className="py-2 pr-3">Last ACK</th>
                <th className="py-2 text-right">Last Heartbeat</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-800/70">
              {collectors.map((collector) => (
                <tr key={collector.collector_id} className="hover:bg-slate-800/40">
                  <td className="py-2 pr-3 font-mono font-medium text-slate-100">
                    {collector.collector_id}
                  </td>
                  <td className="py-2 pr-3">
                    <span
                      className={`inline-flex items-center rounded border px-2 py-0.5 text-[11px] font-medium ${statusBadgeClass(
                        collector.status
                      )}`}
                    >
                      {formatCollectorStatus(collector.status)}
                    </span>
                  </td>
                  <td className="py-2 pr-3">
                    <span
                      className={
                        collector.source_connected
                          ? "text-emerald-300"
                          : "text-rose-300"
                      }
                    >
                      {collector.source_connected ? "Connected" : "Disconnected"}
                    </span>
                  </td>
                  <td className="py-2 pr-3 font-mono text-slate-200">
                    {formatIngestionRate(collector.samples_per_sec)}
                  </td>
                  <td className="py-2 pr-3 font-mono text-slate-200">
                    <span>
                      {collector.backlog_count.toLocaleString()} Samples
                    </span>
                    <span className="ml-1.5 text-[11px] text-slate-400">
                      ({formatBytes(collector.buffer_disk_bytes)})
                    </span>
                    {collector.evicted_samples > 0 && (
                      <span className="ml-2 rounded border border-amber-700/60 bg-amber-950/60 px-1.5 py-0.5 text-[10px] text-amber-300">
                        {collector.evicted_samples.toLocaleString()} evicted
                      </span>
                    )}
                  </td>
                  <td
                    className="py-2 pr-3 font-mono text-[11px] text-slate-300"
                    title={collector.last_ack_at ?? "No batch acknowledged yet"}
                  >
                    {formatRelativeTimestamp(collector.last_ack_at, nowMs)}
                  </td>
                  <td
                    className="py-2 text-right font-mono text-[11px] text-slate-400"
                    title={collector.last_heartbeat_at}
                  >
                    {formatRelativeTimestamp(collector.last_heartbeat_at, nowMs)}
                  </td>
                </tr>
              ))}
              {!collectorsLoading && collectors.length === 0 && (
                <tr>
                  <td colSpan={7} className="py-5 text-center text-slate-500">
                    No Edge Collectors have reported health heartbeats yet.
                  </td>
                </tr>
              )}
            </tbody>
          </table>
        </div>
      </section>

      <div className="grid grid-cols-1 gap-6 lg:grid-cols-3">
        {/* Tag list */}
        <section className="space-y-3 rounded-lg border border-slate-800 bg-slate-900/60 p-4 lg:col-span-2">
          <div className="flex flex-wrap items-center justify-between gap-3">
            <div>
              <h2 className="text-sm font-semibold text-slate-100">
                Tag Configuration
              </h2>
              <p className="text-xs text-slate-400">
                {tags.length} configured Tag{tags.length === 1 ? "" : "s"}
              </p>
            </div>
            <div className="flex items-center gap-2">
              <input
                type="search"
                value={tagFilter}
                onChange={(e) => setTagFilter(e.target.value)}
                placeholder="Filter Tags..."
                className="w-48 rounded border border-slate-700 bg-slate-950 px-2.5 py-1 text-xs text-slate-100 focus:border-sky-500 focus:outline-none"
              />
              <button
                type="button"
                onClick={handleResetTagForm}
                className="rounded bg-sky-500 px-3 py-1 text-xs font-medium text-slate-950 hover:bg-sky-400"
              >
                New Tag
              </button>
            </div>
          </div>

          <div className="overflow-x-auto">
            <table className="w-full border-collapse text-left text-xs">
              <thead>
                <tr className="border-b border-slate-800 text-[11px] uppercase tracking-wider text-slate-400">
                  <th className="py-2 pr-3">Tag</th>
                  <th className="py-2 pr-3">Asset Path</th>
                  <th className="py-2 pr-3">OPC UA Source</th>
                  <th className="py-2 pr-3">Unit / Type</th>
                  <th className="py-2 pr-3">Deadband / HB</th>
                  <th className="py-2 text-right">Actions</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-800/70">
                {filteredTags.map((tag) => (
                  <tr
                    key={tag.id}
                    className={`hover:bg-slate-800/40 ${
                      editingTagId === tag.id ? "bg-sky-500/10" : ""
                    }`}
                  >
                    <td className="py-2 pr-3">
                      <div className="font-medium text-slate-100">
                        {tag.name}
                      </div>
                      <div className="font-mono text-[11px] text-slate-500">
                        {tag.id}
                      </div>
                    </td>
                    <td className="py-2 pr-3 font-mono text-[11px] text-slate-300">
                      {tag.asset_path}
                    </td>
                    <td className="py-2 pr-3 font-mono text-[11px] text-slate-400">
                      {tag.source_address || "—"}
                    </td>
                    <td className="py-2 pr-3 text-slate-300">
                      <span>{tag.engineering_unit || "—"}</span>
                      <span className="ml-1.5 rounded bg-slate-800 px-1.5 py-0.5 text-[10px] text-slate-300">
                        {tag.data_type} · {tag.interpolation_mode}
                      </span>
                    </td>
                    <td className="py-2 pr-3 font-mono text-[11px] text-slate-300">
                      ±{tag.deadband} / {tag.heartbeat_interval_ms}ms
                    </td>
                    <td className="py-2 text-right">
                      <div className="inline-flex gap-2">
                        <button
                          type="button"
                          onClick={() => handleSelectTagForEdit(tag)}
                          className="text-sky-400 hover:text-sky-300"
                        >
                          Edit
                        </button>
                        <button
                          type="button"
                          onClick={() => void handleDeleteTag(tag)}
                          className="text-rose-400 hover:text-rose-300"
                        >
                          Delete
                        </button>
                      </div>
                    </td>
                  </tr>
                ))}
                {!loading && filteredTags.length === 0 && (
                  <tr>
                    <td
                      colSpan={6}
                      className="py-6 text-center text-slate-500"
                    >
                      No Tags match the current filter.
                    </td>
                  </tr>
                )}
              </tbody>
            </table>
          </div>
        </section>

        {/* Create / Edit Tag Form */}
        <section className="rounded-lg border border-slate-800 bg-slate-900/60 p-4">
          <div className="mb-3 flex items-center justify-between">
            <h3 className="text-sm font-semibold text-slate-100">
              {editingTagId ? `Edit Tag: ${editingTagId}` : "Create Tag"}
            </h3>
            {editingTagId && (
              <button
                type="button"
                onClick={handleResetTagForm}
                className="text-xs text-slate-400 hover:text-slate-200"
              >
                Cancel
              </button>
            )}
          </div>

          <form onSubmit={(e) => void handleSaveTag(e)} className="space-y-3">
            <div>
              <label className="mb-1 block text-[11px] font-medium uppercase tracking-wider text-slate-400">
                Tag ID
              </label>
              <input
                type="text"
                required
                disabled={Boolean(editingTagId)}
                value={tagForm.id}
                onChange={(e) =>
                  setTagForm((prev) => ({ ...prev, id: e.target.value }))
                }
                placeholder="e.g. pump4-flow"
                className="w-full rounded border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-slate-100 disabled:opacity-60"
              />
            </div>

            <div>
              <label className="mb-1 block text-[11px] font-medium uppercase tracking-wider text-slate-400">
                Name
              </label>
              <input
                type="text"
                required
                value={tagForm.name}
                onChange={(e) =>
                  setTagForm((prev) => ({ ...prev, name: e.target.value }))
                }
                placeholder="e.g. Discharge Flow"
                className="w-full rounded border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-slate-100"
              />
            </div>

            <div>
              <label className="mb-1 block text-[11px] font-medium uppercase tracking-wider text-slate-400">
                Owning Asset
              </label>
              <select
                value={tagForm.asset_id ?? ""}
                onChange={(e) => handleAssetSelectionForTag(e.target.value)}
                className="w-full rounded border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-slate-100"
              >
                <option value="">— Unassigned —</option>
                {assets.map((asset) => (
                  <option key={asset.id} value={asset.id}>
                    {asset.asset_path} ({asset.name})
                  </option>
                ))}
              </select>
            </div>

            <div>
              <label className="mb-1 block text-[11px] font-medium uppercase tracking-wider text-slate-400">
                Asset Path
              </label>
              <input
                type="text"
                required
                value={tagForm.asset_path}
                onChange={(e) =>
                  setTagForm((prev) => ({
                    ...prev,
                    asset_path: e.target.value,
                  }))
                }
                placeholder="Site/Area/Machine/Tag"
                className="w-full rounded border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-slate-100"
              />
            </div>

            <div>
              <label className="mb-1 block text-[11px] font-medium uppercase tracking-wider text-slate-400">
                OPC UA Source Address
              </label>
              <input
                type="text"
                value={tagForm.source_address}
                onChange={(e) =>
                  setTagForm((prev) => ({
                    ...prev,
                    source_address: e.target.value,
                  }))
                }
                placeholder="ns=2;s=Machine.Temp"
                className="w-full rounded border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-slate-100"
              />
            </div>

            <div className="grid grid-cols-2 gap-2.5">
              <div>
                <label className="mb-1 block text-[11px] font-medium uppercase tracking-wider text-slate-400">
                  Engineering Unit
                </label>
                <input
                  type="text"
                  value={tagForm.engineering_unit}
                  onChange={(e) =>
                    setTagForm((prev) => ({
                      ...prev,
                      engineering_unit: e.target.value,
                    }))
                  }
                  placeholder="°C, bar, RPM"
                  className="w-full rounded border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-slate-100"
                />
              </div>

              <div>
                <label className="mb-1 block text-[11px] font-medium uppercase tracking-wider text-slate-400">
                  Data Type
                </label>
                <select
                  value={tagForm.data_type}
                  onChange={(e) =>
                    setTagForm((prev) => ({
                      ...prev,
                      data_type: e.target.value as DataType,
                    }))
                  }
                  className="w-full rounded border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-slate-100"
                >
                  <option value="float">float</option>
                  <option value="integer">integer</option>
                  <option value="boolean">boolean</option>
                  <option value="string">string</option>
                </select>
              </div>
            </div>

            <div className="grid grid-cols-3 gap-2">
              <div>
                <label className="mb-1 block text-[11px] font-medium uppercase tracking-wider text-slate-400">
                  Interpolation
                </label>
                <select
                  value={tagForm.interpolation_mode}
                  onChange={(e) =>
                    setTagForm((prev) => ({
                      ...prev,
                      interpolation_mode: e.target.value as InterpolationMode,
                    }))
                  }
                  className="w-full rounded border border-slate-700 bg-slate-950 px-2 py-1.5 text-xs text-slate-100"
                >
                  <option value="linear">linear</option>
                  <option value="step">step</option>
                </select>
              </div>

              <div>
                <label className="mb-1 block text-[11px] font-medium uppercase tracking-wider text-slate-400">
                  Deadband
                </label>
                <input
                  type="number"
                  step="any"
                  min={0}
                  value={tagForm.deadband}
                  onChange={(e) =>
                    setTagForm((prev) => ({
                      ...prev,
                      deadband: Number(e.target.value),
                    }))
                  }
                  className="w-full rounded border border-slate-700 bg-slate-950 px-2 py-1.5 text-xs text-slate-100"
                />
              </div>

              <div>
                <label className="mb-1 block text-[11px] font-medium uppercase tracking-wider text-slate-400">
                  Heartbeat (ms)
                </label>
                <input
                  type="number"
                  min={0}
                  step={100}
                  value={tagForm.heartbeat_interval_ms}
                  onChange={(e) =>
                    setTagForm((prev) => ({
                      ...prev,
                      heartbeat_interval_ms: Number(e.target.value),
                    }))
                  }
                  className="w-full rounded border border-slate-700 bg-slate-950 px-2 py-1.5 text-xs text-slate-100"
                />
              </div>
            </div>

            <button
              type="submit"
              disabled={savingTag}
              className="w-full rounded bg-sky-500 px-3 py-1.5 text-xs font-semibold text-slate-950 hover:bg-sky-400 disabled:opacity-50"
            >
              {savingTag
                ? "Saving..."
                : editingTagId
                ? "Save Tag Changes"
                : "Create Tag"}
            </button>
          </form>
        </section>
      </div>

      {/* Asset Hierarchy management */}
      <section className="rounded-lg border border-slate-800 bg-slate-900/60 p-4">
        <h2 className="mb-3 text-sm font-semibold text-slate-100">
          Asset Hierarchy
        </h2>
        <div className="grid grid-cols-1 gap-6 lg:grid-cols-3">
          <div className="overflow-x-auto lg:col-span-2">
            <table className="w-full border-collapse text-left text-xs">
              <thead>
                <tr className="border-b border-slate-800 text-[11px] uppercase tracking-wider text-slate-400">
                  <th className="py-2 pr-3">Name</th>
                  <th className="py-2 pr-3">ID</th>
                  <th className="py-2 pr-3">Asset Path</th>
                  <th className="py-2 pr-3">Parent ID</th>
                  <th className="py-2 text-right">Actions</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-800/70">
                {assets.map((asset) => (
                  <tr key={asset.id} className="hover:bg-slate-800/40">
                    <td className="py-2 pr-3 font-medium text-slate-100">
                      {asset.name}
                    </td>
                    <td className="py-2 pr-3 font-mono text-[11px] text-slate-400">
                      {asset.id}
                    </td>
                    <td className="py-2 pr-3 font-mono text-[11px] text-slate-300">
                      {asset.asset_path}
                    </td>
                    <td className="py-2 pr-3 font-mono text-[11px] text-slate-400">
                      {asset.parent_id ?? "—"}
                    </td>
                    <td className="py-2 text-right">
                      <button
                        type="button"
                        onClick={() => void handleDeleteAsset(asset)}
                        className="text-rose-400 hover:text-rose-300"
                      >
                        Delete
                      </button>
                    </td>
                  </tr>
                ))}
                {!loading && assets.length === 0 && (
                  <tr>
                    <td colSpan={5} className="py-4 text-center text-slate-500">
                      No Assets defined yet. Add a root Site Asset on the right.
                    </td>
                  </tr>
                )}
              </tbody>
            </table>
          </div>

          <form
            onSubmit={(e) => void handleCreateAsset(e)}
            className="space-y-2.5"
          >
            <h3 className="text-xs font-semibold uppercase tracking-wider text-slate-300">
              Add Asset
            </h3>
            <input
              type="text"
              required
              value={assetForm.id}
              onChange={(e) =>
                setAssetForm((prev) => ({ ...prev, id: e.target.value }))
              }
              placeholder="Asset ID (e.g. site-austin)"
              className="w-full rounded border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-slate-100"
            />
            <input
              type="text"
              required
              value={assetForm.name}
              onChange={(e) =>
                setAssetForm((prev) => ({ ...prev, name: e.target.value }))
              }
              placeholder="Display Name (e.g. Austin Plant)"
              className="w-full rounded border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-slate-100"
            />
            <select
              value={assetForm.parent_id ?? ""}
              onChange={(e) => handleParentAssetSelect(e.target.value)}
              className="w-full rounded border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-slate-100"
            >
              <option value="">— Root Asset (no parent) —</option>
              {assets.map((asset) => (
                <option key={asset.id} value={asset.id}>
                  {asset.asset_path}
                </option>
              ))}
            </select>
            <input
              type="text"
              required
              value={assetForm.asset_path}
              onChange={(e) =>
                setAssetForm((prev) => ({
                  ...prev,
                  asset_path: e.target.value,
                }))
              }
              placeholder="Asset Path (e.g. AustinPlant/Bottling)"
              className="w-full rounded border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-slate-100"
            />
            <button
              type="submit"
              disabled={savingAsset}
              className="w-full rounded bg-slate-700 px-3 py-1.5 text-xs font-medium text-slate-100 hover:bg-slate-600 disabled:opacity-50"
            >
              {savingAsset ? "Adding..." : "Add Asset"}
            </button>
          </form>
        </div>
      </section>
    </div>
  );
}
