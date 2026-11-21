import { useMemo, useState } from "react";
import {
  AssetTreeNode,
  AssetTreeResponse,
  formatSampleValue,
  TagWithLatest,
} from "../api";

interface AssetExplorerProps {
  tree: AssetTreeResponse;
  selectedTagIds: string[];
  tagColors: Record<string, string>;
  onToggleTag: (tagId: string) => void;
  onRefresh: () => void;
  loading?: boolean;
}

function tagMatchesQuery(tag: TagWithLatest, query: string): boolean {
  return (
    tag.name.toLowerCase().includes(query) ||
    tag.id.toLowerCase().includes(query) ||
    tag.asset_path.toLowerCase().includes(query) ||
    tag.engineering_unit.toLowerCase().includes(query)
  );
}

function filterNode(node: AssetTreeNode, query: string): AssetTreeNode | null {
  if (!query) {
    return node;
  }

  const assetMatches =
    node.asset.name.toLowerCase().includes(query) ||
    node.asset.asset_path.toLowerCase().includes(query);

  const filteredChildren = node.children
    .map((child) => filterNode(child, query))
    .filter((child): child is AssetTreeNode => child !== null);

  const filteredTags = assetMatches
    ? node.tags
    : node.tags.filter((tag) => tagMatchesQuery(tag, query));

  if (assetMatches || filteredChildren.length > 0 || filteredTags.length > 0) {
    return {
      asset: node.asset,
      children: filteredChildren,
      tags: filteredTags,
    };
  }
  return null;
}

function qualityColorClass(quality?: string): string {
  switch (quality) {
    case "Good":
      return "text-emerald-300";
    case "Uncertain":
      return "text-amber-300";
    case "Bad":
      return "text-rose-400 font-semibold";
    default:
      return "text-slate-400";
  }
}

function qualityDotClass(quality?: string): string {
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

export function AssetExplorer({
  tree,
  selectedTagIds,
  tagColors,
  onToggleTag,
  onRefresh,
  loading,
}: AssetExplorerProps) {
  const [search, setSearch] = useState("");
  const [collapsedIds, setCollapsedIds] = useState<Record<string, boolean>>({});

  const normalizedQuery = search.trim().toLowerCase();

  const filteredAssets = useMemo(() => {
    return tree.assets
      .map((node) => filterNode(node, normalizedQuery))
      .filter((node): node is AssetTreeNode => node !== null);
  }, [tree.assets, normalizedQuery]);

  const filteredUnassigned = useMemo(() => {
    const list = tree.unassigned_tags ?? [];
    if (!normalizedQuery) return list;
    return list.filter((tag) => tagMatchesQuery(tag, normalizedQuery));
  }, [tree.unassigned_tags, normalizedQuery]);

  const toggleCollapse = (assetId: string) => {
    setCollapsedIds((prev) => ({ ...prev, [assetId]: !prev[assetId] }));
  };

  const renderTagRow = (tag: TagWithLatest, depth: number) => {
    const isSelected = selectedTagIds.includes(tag.id);
    const seriesColor = tagColors[tag.id] ?? "#38bdf8";
    const latest = tag.latest_sample;

    return (
      <button
        key={tag.id}
        type="button"
        onClick={() => onToggleTag(tag.id)}
        data-testid={`explorer-tag-${tag.id}`}
        style={{ paddingLeft: `${depth * 14 + 10}px` }}
        className={`flex w-full items-center justify-between gap-2 rounded px-2 py-1.5 text-left text-xs transition ${
          isSelected
            ? "bg-sky-500/15 text-slate-100 ring-1 ring-sky-500/40"
            : "text-slate-300 hover:bg-slate-800/70"
        }`}
        title={`${tag.asset_path}${tag.source_address ? ` (${tag.source_address})` : ""}`}
      >
        <span className="flex min-w-0 items-center gap-2">
          <span
            className="h-2.5 w-2.5 shrink-0 rounded-full border"
            style={{
              backgroundColor: isSelected ? seriesColor : "transparent",
              borderColor: isSelected ? seriesColor : "#64748b",
            }}
          />
          <span className="truncate font-medium">{tag.name}</span>
        </span>
        <span className="flex shrink-0 items-center gap-1.5">
          <span
            data-testid={`explorer-tag-quality-${tag.id}`}
            data-quality={latest?.quality_code ?? "None"}
            title={`Quality Code: ${latest?.quality_code ?? "No Samples"}`}
            aria-label={`Quality Code: ${latest?.quality_code ?? "No Samples"}`}
            className={`h-2 w-2 shrink-0 rounded-full ${qualityDotClass(
              latest?.quality_code
            )}`}
          />
          <span
            className={`font-mono text-[11px] ${qualityColorClass(
              latest?.quality_code
            )}`}
          >
            {latest
              ? latest.quality_code === "Bad"
                ? "BAD"
                : `${formatSampleValue(latest)}${
                    tag.engineering_unit ? ` ${tag.engineering_unit}` : ""
                  }`
              : "—"}
          </span>
        </span>
      </button>
    );
  };

  const renderNode = (node: AssetTreeNode, depth: number) => {
    const isCollapsed = !normalizedQuery && !!collapsedIds[node.asset.id];
    const hasContent = node.children.length > 0 || node.tags.length > 0;

    return (
      <div key={node.asset.id} className="space-y-0.5">
        <button
          type="button"
          onClick={() => toggleCollapse(node.asset.id)}
          style={{ paddingLeft: `${depth * 14 + 6}px` }}
          className="flex w-full items-center gap-1.5 rounded px-1.5 py-1 text-left text-xs font-semibold text-slate-200 hover:bg-slate-800/60"
        >
          <span className="w-3 text-center text-[10px] text-slate-400">
            {hasContent ? (isCollapsed ? "▸" : "▾") : "•"}
          </span>
          <span className="truncate">{node.asset.name}</span>
          <span className="ml-auto text-[10px] font-normal text-slate-500">
            {node.tags.length > 0 ? node.tags.length : ""}
          </span>
        </button>

        {!isCollapsed && (
          <div className="space-y-0.5">
            {node.children.map((child) => renderNode(child, depth + 1))}
            {node.tags.map((tag) => renderTagRow(tag, depth + 1))}
          </div>
        )}
      </div>
    );
  };

  const hasAny = filteredAssets.length > 0 || filteredUnassigned.length > 0;

  return (
    <aside
      data-testid="asset-explorer"
      className="flex h-full flex-col rounded-lg border border-slate-800 bg-slate-900/70"
    >
      <div className="flex items-center justify-between border-b border-slate-800 px-3 py-2.5">
        <h2 className="text-xs font-semibold uppercase tracking-wider text-slate-300">
          Asset Explorer
        </h2>
        <button
          type="button"
          onClick={onRefresh}
          disabled={loading}
          className="rounded px-2 py-0.5 text-[11px] text-slate-400 hover:bg-slate-800 hover:text-slate-200 disabled:opacity-50"
        >
          {loading ? "..." : "Refresh"}
        </button>
      </div>

      <div className="border-b border-slate-800 p-2.5">
        <input
          type="search"
          value={search}
          onChange={(e) => setSearch(e.target.value)}
          placeholder="Search Assets or Tags..."
          aria-label="Search Assets or Tags"
          className="w-full rounded border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-slate-100 placeholder:text-slate-500 focus:border-sky-500 focus:outline-none"
        />
      </div>

      <div className="flex-1 space-y-1 overflow-y-auto p-2">
        {filteredAssets.map((node) => renderNode(node, 0))}

        {filteredUnassigned.length > 0 && (
          <div className="mt-2 space-y-0.5 border-t border-slate-800/80 pt-2">
            <div className="px-2 py-1 text-[10px] font-semibold uppercase tracking-wider text-slate-500">
              Unassigned Tags
            </div>
            {filteredUnassigned.map((tag) => renderTagRow(tag, 0))}
          </div>
        )}

        {!hasAny && (
          <p className="px-2 py-6 text-center text-xs text-slate-500">
            {normalizedQuery
              ? "No matching Assets or Tags."
              : "No Assets or Tags configured yet. Create them in System Health & Config."}
          </p>
        )}
      </div>
    </aside>
  );
}
