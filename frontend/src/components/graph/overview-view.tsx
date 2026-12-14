"use client";

import { startTransition, useCallback, useEffect, useMemo, useOptimistic, useRef, useState, useSyncExternalStore, type ReactNode } from "react";
import dynamic from "next/dynamic";
import Link from "next/link";
import { useRouter, useSearchParams } from "next/navigation";
import { ArrowDown, ArrowUp, CircleX, ExternalLink, FileText, LayoutGrid, Loader2, Map as MapIcon, Maximize, Minus, Plus, Search, X } from "lucide-react";
import { KindShape } from "@/components/kind-shape";
import { Alert, AlertDescription, AlertTitle } from "@/components/ui/alert";
import { Button } from "@/components/ui/button";
import { Sheet, SheetContent, SheetDescription, SheetTitle } from "@/components/ui/sheet";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { ToggleGroup, ToggleGroupItem } from "@/components/ui/toggle-group";
import { getDocumentSource, getGraphNodeSummary, getGraphOverview, getPaperlessDocUrl, usePaperlessUrl, type DocumentSource } from "@/lib/api";
import { kindColor, nodeKind, nodeLabelText, NODE_LABELS, type Kind } from "@/lib/categories";
import { displayName } from "@/lib/graph-encoding";
import { defaultFilters, filterUrl, ownerHidden, parseFilters, type GraphFilters } from "@/lib/graph-filters";
import { plural, rankLinks, shortDate } from "@/lib/graph-inspector";
import { drawableLinks, type NodeSummary } from "@/lib/graph-layout";
import { accountMatches, addMentions, DENSITIES, mentionSelection, parseMention, densityLinks, drawnPair, parseDensity, type Density, drawnRelationships, mainKinds, overviewLinks, readOverview, relationshipParams, type KindCount, type OverviewMap, type OverviewResponse } from "@/lib/graph-overview";
import { GRAPH_VIEWS, graphNavigation, listedViews, parseGraphState, parseLinkKey, type GraphView } from "@/lib/graph-url-state";
import { cn, errMsg } from "@/lib/utils";
import type { ArrangeRequest } from "@/lib/overview.worker";
import { LinkInspector, LinkRow, useReturnFocus } from "./entity-inspector";
import { filterChips, GraphFilterChips, GraphFiltersSheet } from "./graph-filters";
import { GraphHeader } from "./graph-landing";
import { GraphLegend } from "./graph-legend";
import type { OverviewCamera, SavedCamera } from "./overview-canvas";
import { Toggle } from "./path-view";
import { EntityRelationships, MENTION_PAGES, OmittedPanel, PairPanel, RELATIONSHIP_PAGES, useMatches } from "./overview-relationships";
import { HeaderViewSwitcher } from "./view-switcher";

const OverviewCanvas = dynamic(() => import("./overview-canvas").then(module => module.OverviewCanvas), { ssr: false });

const PHONE = "(max-width: 767px)";
const subscribePhone = (change: () => void) => {
  const query = window.matchMedia(PHONE);
  query.addEventListener("change", change);
  return () => query.removeEventListener("change", change);
};
const TOP_ENTITIES = 10;
const count = (value: number) => value.toLocaleString("en-US");
const words = (label: string) => nodeLabelText(label).toLowerCase();
const nameOf = (map: OverviewMap, node: number) => displayName(map.nodes[node].name, map.nodes[node].id, map.nodes[node].label);
const groupName = (map: OverviewMap, group: number) => nameOf(map, map.groups[group].lead);
// On this page the switcher also shows Overview; other pages list it once the owner accepts it (#204).
const OVERVIEW = GRAPH_VIEWS.find(view => view.id === "overview")!;
const SWITCHER_VIEWS = [...listedViews(), { ...OVERVIEW, listed: true }];
const exploreListed = GRAPH_VIEWS.some(view => view.id === "explore" && view.listed);

/**
 * Arranged maps, per response and the filters that shape the groups. Keyed by the response object, not its version:
 * the version covers node ids and pairs only, so a new fetch with new names or counts must arrange again.
 */
const arranged = new WeakMap<OverviewResponse, Map<string, OverviewMap>>();
const filterKey = (filters: GraphFilters) => JSON.stringify([filters.families, filters.support, filters.minDocs, ownerHidden(filters, "overview")]);

type Load = { attempt: number; response?: OverviewResponse; error?: string };
type Arrange = { key: string; map?: OverviewMap; error?: string };

/** The response, then its groups and layout from a Web Worker; each step reports its own failure. */
function useOverviewMap(filters: GraphFilters) {
  const [attempt, setAttempt] = useState(0);
  const [load, setLoad] = useState<Load | null>(null);
  const [arrange, setArrange] = useState<Arrange | null>(null);
  useEffect(() => {
    let active = true;
    getGraphOverview().then(
      response => { if (active) setLoad({ attempt, response }); },
      error => { if (active) setLoad({ attempt, error: errMsg(error, "Request failed.") }); });
    return () => { active = false; };
  }, [attempt]);
  const response = load?.attempt === attempt ? load.response : undefined;
  // Only the filters that shape the groups start a new arrangement; a selection or another filter does not.
  const shape = filterKey(filters);
  const key = response ? `${response.version}|${shape}|${attempt}` : null;
  useEffect(() => {
    if (!response || !key) return;
    if (!arranged.has(response)) arranged.set(response, new Map());
    const cache = arranged.get(response)!;
    const cached = cache.get(shape);
    if (cached) {
      queueMicrotask(() => setArrange({ key, map: cached }));
      return;
    }
    const worker = new Worker(new URL("../../lib/overview.worker.ts", import.meta.url));
    const start = performance.now();
    worker.onmessage = ({ data }: MessageEvent<{ map?: OverviewMap; error?: string }>) => {
      if (data.map) {
        // The real-archive trial reads this measure: worker round trip, with the worker's own group and layout times.
        performance.measure("overview-arrange", { start, end: performance.now(), detail: { entities: data.map.nodes.length, ...data.map.timings } });
        // Keep recent layouts for backtracking without retaining a whole archive per filter change.
        if (cache.size >= 4) cache.delete(cache.keys().next().value!);
        cache.set(shape, data.map);
      }
      setArrange({ key, ...data });
      worker.terminate();
    };
    worker.onerror = event => { setArrange({ key, error: event.message || "The worker stopped." }); worker.terminate(); };
    const [families, support, minDocs, hidden] = JSON.parse(shape);
    worker.postMessage({ response, filters: { families, support, minDocs, owner: hidden ? "hide" : "show" } } satisfies ArrangeRequest);
    return () => worker.terminate();
  }, [response, key, shape]);
  const current = arrange?.key === key ? arrange : null;
  return {
    response, map: current?.map ?? null,
    error: load?.attempt === attempt && load.error ? { step: "load" as const, message: load.error } : current?.error ? { step: "arrange" as const, message: current.error } : null,
    retry: () => setAttempt(value => value + 1),
  };
}

type Summary = { id: string; attempt: number; summary?: NodeSummary; error?: string };

/** The selected entity's links and their documents, fetched on selection; the map holds merged pairs only. */
function useSummary(id: string | null) {
  const [attempt, setAttempt] = useState(0);
  const [loaded, setLoaded] = useState<Summary | null>(null);
  useEffect(() => {
    if (!id) return;
    let active = true;
    getGraphNodeSummary(id).then(
      summary => { if (active) setLoaded({ id, attempt, summary }); },
      error => { if (active) setLoaded({ id, attempt, error: errMsg(error, "Request failed.") }); });
    return () => { active = false; };
  }, [id, attempt]);
  const current = id && loaded?.id === id && loaded.attempt === attempt ? loaded : null;
  return { summary: current?.summary ?? null, error: current?.error ?? null, retry: () => setAttempt(value => value + 1) };
}

type Source = { doc: number; attempt: number; source?: DocumentSource; error?: string };

/** A mentioned document's source, fetched on selection: Paperless decides whether its title and date may show. */
function useDocumentSource(doc: number) {
  const [attempt, setAttempt] = useState(0);
  const [loaded, setLoaded] = useState<Source | null>(null);
  useEffect(() => {
    let active = true;
    getDocumentSource(doc).then(
      source => { if (active) setLoaded({ doc, attempt, source }); },
      error => { if (active) setLoaded({ doc, attempt, error: errMsg(error, "Request failed.") }); });
    return () => { active = false; };
  }, [doc, attempt]);
  const current = loaded?.doc === doc && loaded.attempt === attempt ? loaded : null;
  return { source: current?.source ?? null, error: current?.error ?? null, retry: () => setAttempt(value => value + 1) };
}

/** The layer's mentions of one map node: its entities for a document, its documents for an entity. */
function mentionsOf(map: OverviewMap, node: number): number[] {
  const pairs = map.layer?.mentions ?? [], found: number[] = [];
  for (let index = 0; index < pairs.length; index += 2) {
    if (pairs[index] === node) found.push(pairs[index + 1]);
    else if (pairs[index + 1] === node) found.push(pairs[index]);
  }
  return found;
}

/** A list of map nodes to select in place: a document's entities or an entity's documents. */
function NodeList({ map, nodes, label, current, onSelect }: { map: OverviewMap; nodes: number[]; label: string; current?: number; onSelect: (node: number) => void }) {
  const [all, setAll] = useState(false);
  return <>
    <ul aria-label={label}>
      {nodes.slice(0, all ? undefined : TOP_ENTITIES).map(node => (
        <li key={node}>
          <button type="button" onClick={() => onSelect(node)} aria-current={node === current || undefined}
            className="grid w-full grid-cols-[16px_minmax(0,1fr)] items-center gap-x-2.5 rounded-md px-2 py-1.5 text-left hover:bg-raised aria-[current]:bg-mark aria-[current]:text-on-mark">
            <KindShape label={map.nodes[node].label} bare />
            <span className="truncate label-13">{nameOf(map, node)}</span>
            {map.nodes[node].label !== "Document" && <span className="col-start-2 label-12 text-fg-subtle">{nodeLabelText(map.nodes[node].label)}</span>}
          </button>
        </li>))}
    </ul>
    {nodes.length > TOP_ENTITIES && (
      <Button variant="link" size="xs" className="mt-1 px-0" aria-expanded={all} onClick={() => setAll(value => !value)}>
        {all ? "Show fewer" : `Show all ${nodes.length}`}
      </Button>
    )}
  </>;
}

/**
 * A document on the mentions layer, or one of its mentions: the entities it mentions, and its title, date and links only
 * when Paperless serves the source. A missing or denied source shows its state and nothing of the document.
 */
function DocumentPanel({ map, node, mention, onClose, onSelect }: {
  map: OverviewMap; node: number; mention: number | null; onClose: () => void; onSelect: (node: number) => void;
}) {
  const doc = Number(map.nodes[node].id.slice(4));
  const { source, error, retry } = useDocumentSource(doc);
  const paperlessBaseUrl = usePaperlessUrl();
  const paperlessUrl = getPaperlessDocUrl(doc, paperlessBaseUrl);
  const entities = mentionsOf(map, node);
  return (
    <div className="relative px-4 pb-8 pt-5 md:px-6 md:pt-6" role="region" aria-label={mention === null ? "Inspector: document" : "Inspector: mention"}>
      <p className="flex items-center gap-2 label-13 text-fg-muted"><FileText aria-hidden className="size-4" strokeWidth={1.75} />{mention === null ? "Document" : "Document mention"}</p>
      <Button variant="ghost" size="icon-sm" aria-label="Clear selection" onClick={onClose} className="absolute right-2 top-2 md:right-4 md:top-4"><X /></Button>
      <h2 className="mt-3 doc-title text-[22px] leading-7 text-fg">{source?.state === "available" ? source.title || "Untitled document" : `Document ${doc}`}</h2>
      {mention !== null && <p className="mt-2 copy-14 text-fg-muted">Mentions <Button variant="link" className="h-auto p-0 copy-14" onClick={() => onSelect(mention)}>{nameOf(map, mention)}</Button>.</p>}
      {error ? (
        <Alert className="mt-4">
          <AlertDescription className="flex flex-wrap items-center justify-between gap-2">
            The source details did not load.
            <Button size="xs" variant="outline" onClick={retry}>Retry</Button>
          </AlertDescription>
        </Alert>
      ) : !source ? (
        <p role="status" className="mt-2 flex items-center gap-2 label-13 text-fg-muted"><Loader2 className="size-4 animate-spin" />Loading the source</p>
      ) : source.state === "available" ? <>
        {shortDate(source.created) && <p className="mt-2 label-13 tabular-nums text-fg-muted">{shortDate(source.created)}</p>}
        <div className="mt-4 flex flex-wrap gap-2">
          <Button variant="outline" size="sm" asChild><Link href={`/documents/${doc}`}>Open document</Link></Button>
          {paperlessUrl && <Button variant="outline" size="sm" asChild><a href={paperlessUrl} target="_blank" rel="noopener noreferrer"><ExternalLink />Open in Paperless</a></Button>}
        </div>
      </> : (
        <p className="mt-2 copy-14 text-fg-muted">
          {source.state === "denied" ? "Paperless refused access to this document's source, so its details and links stay hidden."
            : "Paperless does not return this document's source: it is missing, or not visible to the archive. Its details and links stay hidden."}
        </p>
      )}
      <h3 className="mt-6 mb-2 label-13 font-semibold text-fg">Mentions <span className="ml-1 font-normal tabular-nums text-fg-muted">{count(entities.length)}</span></h3>
      <NodeList map={map} nodes={entities} label="Entities this document mentions" current={mention ?? undefined} onSelect={onSelect} />
    </div>
  );
}

/** A group's kinds as one bar of kind colors; the text beside it names them, so color is never the only signal. */
export function KindMix({ kinds, className }: { kinds: KindCount[]; className?: string }) {
  const total = kinds.reduce((sum, kind) => sum + kind.count, 0) || 1;
  return (
    <div aria-hidden className={cn("flex h-1.5 w-full gap-0.5 overflow-hidden rounded-full", className)}>
      {kinds.map(kind => <span key={kind.label} className="h-full rounded-full" style={{ width: `${(100 * kind.count) / total}%`, background: kindColor(nodeKind(kind.label).kind) }} />)}
    </div>
  );
}

const KIND_NAMES: Record<Kind, string> = { people: "People", org: "Organizations", place: "Places", money: "Money", agree: "Agreements",
  thing: "Things", health: "Health", time: "Time", docs: "Documents", unknown: "Other" };

/** Only what is drawn: kind colors at map zoom, shapes and line styles at detail zoom. Collapsed until opened, as on Focus. */
function OverviewLegend({ map, detail, density }: { map: OverviewMap; detail: boolean; density: Density }) {
  const { kinds, labels, inferred, between } = useMemo(() => {
    const seen = new Set(map.nodes.filter((_, at) => !Number.isNaN(map.positions[at * 2])).map(node => node.label));
    return { kinds: (Object.keys(KIND_NAMES) as Kind[]).filter(kind => [...seen].some(label => nodeKind(label).kind === kind)),
      labels: [...NODE_LABELS.filter(label => seen.has(label)), ...([...seen].some(label => nodeKind(label).kind === "unknown") ? ["Other"] : [])],
      inferred: map.links.some(link => link.support === 2), between: densityLinks(map.links, map.groupOf, density).size > 0 };
  }, [map, density]);
  const line = (dash: string | undefined, text: string, stroke = "var(--graph-edge)") => (
    <li className="flex items-center gap-2 label-12 text-fg-muted"><svg aria-hidden width="24" height="10"><line x1="1" y1="5" x2="23" y2="5" stroke={stroke} strokeWidth={detail ? 2 : 1} strokeDasharray={dash} /></svg>{text}</li>);
  return (
    <GraphLegend className="max-md:hidden">
      <ul aria-label="Kinds" className="flex flex-wrap gap-x-4 gap-y-1">
        {detail
          ? labels.map(label => <li key={label}><KindShape label={label} className="whitespace-nowrap label-12 text-fg-muted" /></li>)
          : kinds.map(kind => (
            <li key={kind} className="flex items-center gap-2 label-12 text-fg-muted">
              <span aria-hidden className="size-2 shrink-0 rounded-full" style={{ background: kindColor(kind) }} />{KIND_NAMES[kind]}
            </li>))}
      </ul>
      <ul aria-label="Links" className="flex flex-wrap gap-x-4 gap-y-1">
        {detail && line(undefined, "Supported")}
        {detail && inferred && line("6 4", "Inferred")}
        {map.layer && line(undefined, "Document mentions", "var(--cat-docs)")}
        {!detail && between && (density === "full" ? line(undefined, "Links between groups", "var(--border-strong)") : line("2 3", "Strongest links between groups", "var(--border-strong)"))}
      </ul>
      <p className="label-12 text-fg-muted">
        {detail ? "Size: evidence documents. Zoom out for the map of groups." : "Dots show kind by color. Zoom in for shapes, sizes and names."}
      </p>
      {!detail && <p className="flex items-center gap-2 label-12 text-fg-muted">
        <svg aria-hidden className="size-5 shrink-0 -rotate-90" viewBox="0 0 20 20" fill="none" strokeWidth="2.5">
          <circle cx="10" cy="10" r="8" stroke="var(--cat-org)" strokeDasharray="28 51" />
          <circle cx="10" cy="10" r="8" stroke="var(--cat-people)" strokeDasharray="18 51" strokeDashoffset="-30" />
        </svg>
        Each colored arc shows that kind’s share of a group.
      </p>}
    </GraphLegend>
  );
}

type Counts = { total: number | null; loaded: number; represented: number; omitted: number; complete: boolean; error: string | null; restarts: number };
type MentionCounts = Pick<Counts, "total" | "loaded" | "complete" | "error">;

/** "Map of the archive: …", with the relationships that match, how many are loaded, drawn and omitted, and what the map leaves out. */
function caption(map: OverviewMap, response: OverviewResponse, ownerOff: boolean, relationships: Counts, mentions: MentionCounts | null) {
  const drawn = map.groups.reduce((sum, group) => sum + group.members.length, 0) + map.small.reduce((sum, set) => sum + set.length, 0);
  const parts = [`Map of the archive: ${count(drawn)} ${drawn === 1 ? "entity" : "entities"} in ${plural(map.groups.length, "group")} and ${plural(map.small.length, "small group")}.`];
  const { total, loaded, represented, omitted, complete, error, restarts } = relationships;
  if (total !== null) {
    parts.push(`${count(total)} ${total === 1 ? "relationship matches" : "relationships match"} the filters.`);
    // A line stands for every relationship of its pair, so the drawn count is of relationships, not lines.
    parts.push(`${complete ? `All ${count(loaded)}` : count(loaded)} loaded: ${count(represented)} drawn at this density, ${count(omitted)} omitted.`);
    if (!complete && total > loaded) parts.push(`${count(total - loaded)} not loaded yet.`);
  }
  if (error) parts.push(total !== null ? "Loading more matches stopped." : restarts ? "The archive kept changing while matches loaded." : "The relationship count did not load.");
  else if (restarts) parts.push("The archive changed while matches loaded, so loading started again.");
  if (mentions) {
    // Mentions count apart from relationships: a shared document adds two mentions and no relationship.
    if (mentions.total !== null) {
      const documents = map.layer ? map.nodes.slice(map.layer.start).filter(node => node.label === "Document").length : 0;
      parts.push(`${count(mentions.total)} document ${mentions.total === 1 ? "mention matches" : "mentions match"} the owner filter. ${mentions.complete ? `All ${count(mentions.loaded)}` : count(mentions.loaded)} drawn, in ${plural(documents, "document")}.`);
    }
    if (mentions.error) parts.push(mentions.total !== null ? "Loading more mentions stopped." : "The document mentions did not load.");
  }
  if (response.truncated) parts.push(`The map shows the ${count(response.nodes.length)} most linked entities.`);
  const only = [response.unlinked && `${count(response.unlinked)} ${response.unlinked === 1 ? "entity links" : "entities link"} only to documents`,
    map.ownerOnly && `${count(map.ownerOnly)} only to the owner`].filter(Boolean);
  if (only.length) parts.push(`${only.join(" and ")}.`);
  if (map.hidden) parts.push(`Your filters hide the links of ${plural(map.hidden, "entity", "entities")}.`);
  if (response.owner !== null && ownerOff) parts.push("The owner is hidden.");
  return { drawn, text: parts.join(" "), name: parts[0] };
}

function GroupPanel({ map, group, onClose, onSelectNode, onOpen }: {
  map: OverviewMap; group: number; onClose?: () => void; onSelectNode: (node: number) => void; onOpen: (node: number, view: GraphView) => void;
}) {
  const { members, links, kinds, lead } = map.groups[group];
  const leadName = nameOf(map, lead);
  return (
    <div className="relative px-4 pb-8 pt-5 md:px-6 md:pt-6" role="region" aria-label="Inspector: group">
      <p className="flex items-center gap-2 label-13 text-fg-muted"><LayoutGrid aria-hidden className="size-4" strokeWidth={1.75} />Group</p>
      {onClose && <Button variant="ghost" size="icon-sm" aria-label="Clear selection" onClick={onClose} className="absolute right-2 top-2 md:right-4 md:top-4"><X /></Button>}
      <h2 className="mt-3 font-(family-name:--font-geist-serif-regular) text-[22px] leading-7 text-fg">{leadName}</h2>
      <p className="mt-2 copy-14 text-fg-muted">
        {count(members.length)} entities and {plural(links, "link")}, named after the entity with the most evidence documents.
      </p>
      <div className="mt-4 flex flex-wrap gap-2">
        <Button onClick={() => onOpen(lead, "focus")}>Open {leadName} in Focus</Button>
        {exploreListed && <Button variant="outline" onClick={() => onOpen(lead, "explore")}>Explore from {leadName}</Button>}
      </div>
      <h3 className="mt-6 mb-2 label-13 font-semibold text-fg">Kinds</h3>
      <KindMix kinds={kinds} />
      <ul aria-label="Kinds in this group" className="mt-3 grid grid-cols-2 gap-x-4 gap-y-1.5">
        {kinds.map(kind => (
          <li key={kind.label} className="flex items-center gap-2 label-12 text-fg-muted">
            <KindShape label={kind.label} className="min-w-0 truncate label-12 text-fg-muted" /><b className="ml-auto font-normal tabular-nums text-fg">{count(kind.count)}</b>
          </li>))}
      </ul>
      <h3 className="mt-6 mb-2 label-13 font-semibold text-fg">Most documented</h3>
      <ol aria-label={`The ${Math.min(TOP_ENTITIES, members.length)} entities with the most evidence documents`}>
        {members.slice(0, TOP_ENTITIES).map(node => (
          <li key={node}>
            <button type="button" onClick={() => onSelectNode(node)}
              className="grid w-full grid-cols-[16px_minmax(0,1fr)_auto] items-center gap-x-2.5 rounded-md px-2 py-1.5 text-left hover:bg-raised">
              <KindShape label={map.nodes[node].label} bare />
              <span className="truncate label-13 text-fg">{nameOf(map, node)}</span>
              <span className="label-12 tabular-nums text-fg-muted">{plural(map.nodes[node].documents, "doc")}</span>
              <span className="col-start-2 label-12 text-fg-subtle">{nodeLabelText(map.nodes[node].label)}</span>
            </button>
          </li>))}
      </ol>
    </div>
  );
}

function EntityPanel({ map, node, links, params, onClose, onSelectGroup, onOpen, onSelectLink, onSelectPair, onSelectNode }: {
  map: OverviewMap; node: number; links: ReturnType<typeof useSummary>; params: Record<string, string>; onClose: () => void;
  onSelectGroup: (group: number) => void; onOpen: (node: number, view: GraphView) => void; onSelectLink: (key: string) => void;
  onSelectPair: (a: string, b: string) => void; onSelectNode: (node: number) => void;
}) {
  const entity = map.nodes[node];
  const group = map.groupOf[node];
  const [all, setAll] = useState(false);
  // The relationships behind the lines the map draws under the current filters; the owner's only while it is shown.
  // Focus leaves out the owner's links to its possible duplicates; the map draws them, so the list keeps them.
  const rows = links.summary ? rankLinks(links.summary, drawnRelationships(drawableLinks({ ...links.summary, owner_duplicates: [] }), node, map)) : [];
  return (
    <div className="relative px-4 pb-8 pt-5 md:px-6 md:pt-6" role="region" aria-label="Inspector: entity">
      <KindShape label={entity.label} className="label-13 text-fg-muted" />
      <Button variant="ghost" size="icon-sm" aria-label="Clear selection" onClick={onClose} className="absolute right-2 top-2 md:right-4 md:top-4"><X /></Button>
      <h2 className="mt-3 font-(family-name:--font-geist-serif-regular) text-[22px] leading-7 text-fg">{nameOf(map, node)}</h2>
      <p className="mt-2 copy-14 tabular-nums text-fg-muted">{plural(entity.documents, "evidence document")} · {plural(entity.links, "link")}</p>
      <p className="mt-1 copy-14 text-fg-muted">
        {group >= 0
          ? <>In the group <Button variant="link" className="h-auto p-0 copy-14" onClick={() => onSelectGroup(group)}>{groupName(map, group)}</Button>.</>
          : map.layer && node >= map.layer.start ? "Placed beside a document that mentions it." : "In the small groups."}
      </p>
      <div className="mt-4 flex flex-wrap gap-2">
        <Button onClick={() => onOpen(node, "focus")}>Open in Focus</Button>
        {exploreListed && <Button variant="outline" onClick={() => onOpen(node, "explore")}>Explore from here</Button>}
      </div>
      <h3 className="mt-6 mb-2 label-13 font-semibold text-fg">Links</h3>
      {links.error ? (
        <Alert>
          <AlertDescription className="flex flex-wrap items-center justify-between gap-2">
            The links of this entity did not load.
            <Button size="xs" variant="outline" onClick={links.retry}>Retry</Button>
          </AlertDescription>
        </Alert>
      ) : !links.summary ? (
        <p role="status" className="flex items-center gap-2 label-13 text-fg-muted"><Loader2 className="size-4 animate-spin" />Loading links</p>
      ) : rows.length ? (
        <>
          <ul aria-label={`Links of ${nameOf(map, node)}`}>
            {rows.slice(0, all ? undefined : TOP_ENTITIES).map(link => <LinkRow key={link.key} link={link} onSelectLink={onSelectLink} onFocusRow={() => {}} />)}
          </ul>
          {rows.length > TOP_ENTITIES && (
            <Button variant="link" size="xs" className="mt-1 px-0" aria-expanded={all} onClick={() => setAll(value => !value)}>
              {all ? "Show fewer" : `Show all ${rows.length}`}
            </Button>
          )}
        </>
      ) : <p className="label-13 text-fg-muted">No links to other entities.</p>}
      {map.layer && <>
        <h3 className="mt-6 mb-2 label-13 font-semibold text-fg">Document mentions <span className="ml-1 font-normal tabular-nums text-fg-muted">{count(mentionsOf(map, node).length)}</span></h3>
        <NodeList map={map} nodes={mentionsOf(map, node)} label={`Documents that mention ${nameOf(map, node)}`} onSelect={onSelectNode} />
      </>}
      <EntityRelationships entity={entity.id} params={params} onSelectPair={onSelectPair} />
    </div>
  );
}

/** "Show as list": the groups as a table, sortable by size; each row opens its group in the inspector. */
function GroupTable({ map, selected, onSelectGroup }: { map: OverviewMap; selected: number | null; onSelectGroup: (group: number) => void }) {
  const [descending, setDescending] = useState(true);
  const rows = useMemo(() => {
    const order = map.groups.map((_, index) => index);
    return descending ? order : order.reverse();
  }, [map, descending]);
  return (
    <section aria-label="Groups" className="absolute inset-0 overflow-auto px-4 pb-8 pt-16 md:px-8">
      <Table aria-label="Groups of the archive" className="label-13">
        <TableHeader>
          <TableRow className="hover:bg-transparent">
            <TableHead scope="col" className="label-12">Group</TableHead>
            <TableHead scope="col" aria-sort={descending ? "descending" : "ascending"} className="text-right text-fg">
              <button type="button" onClick={() => setDescending(!descending)} className="inline-flex min-h-11 items-center gap-1 label-12 md:min-h-9">
                Entities{descending ? <ArrowDown aria-hidden className="size-3.5" /> : <ArrowUp aria-hidden className="size-3.5" />}
              </button>
            </TableHead>
            <TableHead scope="col" className="text-right label-12">Links</TableHead>
            <TableHead scope="col" className="label-12">Kinds</TableHead>
          </TableRow>
        </TableHeader>
        <TableBody>
          {rows.map(index => {
            const group = map.groups[index];
            return (
              <TableRow key={group.id} data-state={index === selected ? "selected" : undefined} className="[&>td]:h-12 md:[&>td]:h-10 data-[state=selected]:[&>td]:text-on-mark data-[state=selected]:[&>td:first-child]:shadow-[inset_2px_0_0_var(--mark-line)]">
                <TableCell>
                  <button type="button" onClick={() => onSelectGroup(index)} aria-pressed={index === selected} className="inline-flex max-w-72 items-center gap-2 text-left hover:underline hover:underline-offset-4">
                    <KindShape label={map.nodes[group.lead].label} bare /><span className="truncate">{groupName(map, index)}</span>
                  </button>
                </TableCell>
                <TableCell className="text-right tabular-nums">{count(group.members.length)}</TableCell>
                <TableCell className="text-right tabular-nums text-fg-muted">{count(group.links)}</TableCell>
                <TableCell className="text-fg-muted">{group.kinds.map(kind => `${nodeLabelText(kind.label)} ${count(kind.count)}`).join(" · ")}</TableCell>
              </TableRow>);
          })}
        </TableBody>
      </Table>
      {map.small.length > 0 && <p className="mt-4 label-13 text-fg-muted">And {plural(map.small.length, "small group")} of fewer than 4 entities.</p>}
    </section>
  );
}

/**
 * Phone: the groups as 56 px rows, and Map for the canvas. A row opens a sheet with its top entities, and a row there opens
 * Focus. Another selection, such as a relationship picked on the map, opens the map's inspector in the sheet. The sheet's
 * "Show on map" keeps the selection.
 */
function PhoneGroups({ map, intro, selected, inspector, onSelectGroup, onOpen, onMap }: {
  map: OverviewMap; intro: string; selected: number | null; inspector: ReactNode; onSelectGroup: (group: number | null) => void;
  onOpen: (node: number, view: GraphView) => void; onMap: () => void;
}) {
  const group = selected === null ? null : map.groups[selected];
  const mapButton = useRef<HTMLButtonElement>(null);
  // The control that had focus when the sheet opened; "Show as list" unmounts with the map, so Map takes its place.
  const opener = useRef<Element | null>(null);
  const showOnMap = <Button variant="outline" className="h-11 self-start" onClick={onMap}><MapIcon aria-hidden />Show on map</Button>;
  return (
    <div className="min-h-0 flex-1 overflow-y-auto">
      <div className="flex items-center gap-3 border-b px-4 py-3">
        <p className="min-w-0 flex-1 copy-14 text-fg-muted">{intro}</p>
        <Button ref={mapButton} variant="outline" className="h-11 shrink-0" onClick={onMap}><MapIcon aria-hidden />Map</Button>
      </div>
      <ul aria-label="Groups">
        {map.groups.map((item, index) => (
          <li key={item.id} className="border-b border-border">
            <button type="button" onClick={() => onSelectGroup(index)} className="grid min-h-14 w-full gap-1.5 px-4 py-2.5 text-left">
              <span className="flex items-baseline justify-between gap-3">
                <span className="truncate text-[15px] leading-5 text-fg">{groupName(map, index)}</span>
                <span className="shrink-0 label-12 tabular-nums text-fg-muted">{count(item.members.length)} entities</span>
              </span>
              <KindMix kinds={item.kinds} />
              <span className="label-12 text-fg-muted">Mostly {mainKinds(item.kinds, words)}</span>
            </button>
          </li>))}
      </ul>
      {map.small.length > 0 && <p className="px-4 py-4 label-13 text-fg-muted">And {plural(map.small.length, "small group")} of fewer than 4 entities.</p>}
      <Sheet open={group !== null || inspector !== null} onOpenChange={open => { if (!open) onSelectGroup(null); }}>
        <SheetContent side="bottom" showCloseButton={group !== null} {...(group ? {} : { "aria-describedby": undefined })}
          onOpenAutoFocus={() => { opener.current = document.activeElement; }}
          onCloseAutoFocus={event => {
            if (opener.current instanceof HTMLElement && opener.current !== document.body && opener.current.isConnected) return;
            event.preventDefault();
            mapButton.current?.focus();
          }}
          className={cn("max-h-[85vh] gap-0 overflow-y-auto rounded-t-xl", group ? "px-4 pt-4" : "p-0", "pb-[calc(16px+env(safe-area-inset-bottom))]")}>
          {group && selected !== null && <>
            <SheetTitle className="font-(family-name:--font-geist-serif-regular) text-lg font-normal">{groupName(map, selected)}</SheetTitle>
            <SheetDescription className="mt-1">{count(group.members.length)} entities and {plural(group.links, "link")}. Open one in Focus.</SheetDescription>
            <div className="mt-3">{showOnMap}</div>
            <ul aria-label="Most documented" className="mt-3 border-t border-border">
              {group.members.slice(0, TOP_ENTITIES).map(node => (
                <li key={node} className="border-b border-border">
                  <button type="button" onClick={() => onOpen(node, "focus")} className="grid min-h-14 w-full grid-cols-[16px_minmax(0,1fr)_auto] items-center gap-x-3 py-2 text-left">
                    <KindShape label={map.nodes[node].label} bare />
                    <span className="grid min-w-0"><span className="truncate text-[15px] leading-5 text-fg">{nameOf(map, node)}</span>
                      <span className="label-12 text-fg-muted">{nodeLabelText(map.nodes[node].label)}</span></span>
                    <span className="label-12 tabular-nums text-fg-muted">{plural(map.nodes[node].documents, "doc")}</span>
                  </button>
                </li>))}
            </ul>
          </>}
          {!group && inspector && <><SheetTitle className="sr-only">Evidence inspector</SheetTitle><div className="px-4 pt-4">{showOnMap}</div>{inspector}</>}
        </SheetContent>
      </Sheet>
    </div>
  );
}

/** A centered message for the states in which the map has nothing to draw. */
function Message({ children }: { children: ReactNode }) {
  return <div className="flex min-h-0 flex-1 flex-col items-center justify-center gap-4 p-8 text-center">{children}</div>;
}

/** `/graph?view=overview`: the whole archive in groups of entities that link to each other. Reached by URL until #204. */
export function OverviewPage() {
  const router = useRouter();
  const params = useSearchParams();
  const state = parseGraphState(new URLSearchParams(params));
  const phone = useSyncExternalStore(subscribePhone, () => window.matchMedia(PHONE).matches, () => false);
  const parsed = useMemo(() => parseFilters(new URLSearchParams(params)), [params]);
  const [filters, setOptimisticFilters] = useOptimistic(parsed);
  const changeFilters = (next: GraphFilters) => startTransition(() => {
    setOptimisticFilters(next);
    router.replace(filterUrl(new URLSearchParams(params), next), { scroll: false });
  });
  const { response, map: base, error, retry } = useOverviewMap(filters);
  const ownerOff = ownerHidden(filters, "overview");
  const density = parseDensity(params.get("density"));
  const changeDensity = (next: Density) => {
    const url = new URLSearchParams(params);
    if (next === "low") url.delete("density");
    else url.set("density", next);
    router.replace(`/graph?${url}`, { scroll: false });
  };
  const query = useMemo(() => relationshipParams(filters), [filters]);
  const matches = useMatches(query, RELATIONSHIP_PAGES);
  // The Document mentions layer starts off. Only the owner filter applies to it; turning it off drops any page in flight.
  const layerOn = params.get("layer") === "mentions";
  const mentionQuery = useMemo(() => layerOn ? { owner: query.owner } : null, [layerOn, query.owner]);
  const mentions = useMatches(mentionQuery, MENTION_PAGES, true);
  const map = useMemo(() => base && layerOn ? addMentions(base, mentions.items, mentions.nodes) : base, [base, layerOn, mentions.items, mentions.nodes]);
  const [notice, setNotice] = useState<{ selection: string | null; text: string } | null>(null);
  const [omittedOpen, setOmittedOpen] = useState(false);
  // A phone opens on the list of groups; Map shows the canvas. Wider screens open on the map.
  const [listChoice, setList] = useState<boolean | null>(null);
  const list = listChoice ?? phone;
  const [detail, setDetail] = useState(false);
  const camera = useRef<OverviewCamera | null>(null);
  // Filters that hide every relationship replace the map; hiding and showing Document mentions there returns to this camera.
  const held = useRef<SavedCamera | null>(null);
  // Leaving the list draws a new map at the fit view, so switching it drops the held camera; a resize past the phone
  // width does not.
  useEffect(() => { held.current = null; }, [listChoice]);
  const onReady = useCallback((value: OverviewCamera | null) => { camera.current = value; }, []);

  const navigate = useCallback((change: Parameters<typeof graphNavigation>[1]) => {
    setNotice(null);
    const { href, method } = graphNavigation(new URLSearchParams(params), change);
    router[method](href, { scroll: false });
  }, [params, router]);
  // A selection the map does not hold (an old group key, an entity not drawn) is ignored.
  const index = useMemo(() => map ? new Map(map.nodes.map((node, at) => [node.id, at])) : null, [map]);
  const selectedGroup = map && state.selection?.startsWith("grp:") ? map.groups.findIndex(group => `grp:${group.id}` === state.selection) : -1;
  const selectedNodeAt = map && index && state.selection && !state.selection.startsWith("grp:") ? index.get(state.selection) ?? -1 : -1;
  const drawnAt = (id: string) => {
    const at = index?.get(id) ?? -1;
    return map && at >= 0 && !Number.isNaN(map.positions[at * 2]) ? at : -1;
  };
  const selectedNode = map && selectedNodeAt >= 0 && !Number.isNaN(map.positions[selectedNodeAt * 2]) ? selectedNodeAt : -1;
  const isDocument = (node: number) => !!map?.layer && node >= map.layer.start && map.nodes[node].label === "Document";
  // A selected mention: its document and entity on the layer, and its index there.
  const mention = parseMention(state.selection);
  const mentionDoc = mention ? drawnAt(mention.doc) : -1, mentionEntity = mention ? drawnAt(mention.entity) : -1;
  let selectedMention = -1;
  for (let at = 0; mentionDoc >= 0 && map?.layer && at < map.layer.mentions.length; at += 2)
    if (map.layer.mentions[at] === mentionDoc && map.layer.mentions[at + 1] === mentionEntity) selectedMention = at / 2;
  // A selected link: its inspector reads the summary of an end on the map; both ends on the map highlight the pair.
  const linkKey = selectedNodeAt < 0 && state.selection && !state.selection.startsWith("grp:") ? parseLinkKey(state.selection) : null;
  const linkEnds = linkKey ? [drawnAt(linkKey.source), drawnAt(linkKey.target)] : [-1, -1];
  const linkFrom = linkKey ? (linkEnds[0] >= 0 ? linkKey.source : linkEnds[1] >= 0 ? linkKey.target : null) : null;
  const links = useSummary(selectedNode >= 0 && !isDocument(selectedNode) ? map!.nodes[selectedNode].id : linkFrom);
  const selectedLink = linkFrom && links.summary?.focus.id === linkFrom ? links.summary.links.find(link => link.key === state.selection) ?? null : null;
  // A line's two ends, as `pair:<a>~<b>`; the pair panel reads its relationships from the server, so any two ids hold.
  const pair = state.selection?.startsWith("pair:") ? state.selection.slice(5).split("~") : null;
  // A selected link or pair whose line the map draws highlights that line.
  const ends = pair?.length === 2 ? [drawnAt(pair[0]), drawnAt(pair[1])] : linkEnds;
  const selectedPair = map ? drawnPair(map.links, ends[0], ends[1]) : null;
  const selectGroup = useCallback((group: number | null) => {
    if (!map) return;
    navigate({ selection: group === null ? null : `grp:${map.groups[group].id}` });
  }, [map, navigate]);
  const selectNode = useCallback((node: number) => { if (map) navigate({ selection: map.nodes[node].id }); }, [map, navigate]);
  const selectPair = useCallback((a: string, b: string) => navigate({ selection: `pair:${a}~${b}` }), [navigate]);
  const open = useCallback((node: number, view: GraphView) => { if (map) navigate({ focus: map.nodes[node].id, view }); }, [map, navigate]);
  // Following a link's end keeps the archive map open; an end the map does not draw (the owner, a filtered entity) opens in Focus.
  const follow = (id: string) => {
    const at = drawnAt(id);
    if (at < 0) return navigate({ focus: id, view: "focus" });
    navigate({ selection: id });
    camera.current?.revealNode(at);
  };

  // A focus alone changes the view switcher but would leave the map unchanged.
  // Search selects the result on the map, or opens Focus for an off-map match.
  const findEntity = (id: string) => {
    const at = drawnAt(id);
    const current = new URLSearchParams(params);
    current.delete("q");
    const { href, method } = graphNavigation(current, { focus: id, view: at < 0 ? "focus" : "overview", selection: at < 0 ? null : id });
    setNotice(null);
    setOmittedOpen(false);
    router[method](href, { scroll: false });
    if (at >= 0) camera.current?.showNode(at);
  };

  const selectMention = (at: number) => {
    const pairs = map!.layer!.mentions;
    navigate({ selection: mentionSelection(Number(map!.nodes[pairs[at * 2]].id.slice(4)), map!.nodes[pairs[at * 2 + 1]].id) });
  };
  // Hiding the layer keeps every other selection. A selected mention moves to its entity when the map still draws it;
  // an entity that only documents placed leaves the map, and a notice says why.
  const toggleLayer = () => {
    const url = new URLSearchParams(params);
    if (layerOn) url.delete("layer");
    else url.set("layer", "mentions");
    let selection = state.selection;
    setNotice(null);
    const onBase = (id: string) => {
      const at = base?.nodes.findIndex(node => node.id === id) ?? -1;
      return at >= 0 && !Number.isNaN(base!.positions[at * 2]);
    };
    if (layerOn && mention && onBase(mention.entity)) {
      selection = mention.entity;
      setNotice({ selection, text: "Document mentions are hidden, so the selection moved from the mention to this entity." });
    } else if (layerOn && selectedNode >= 0 && !isDocument(selectedNode) && !onBase(map!.nodes[selectedNode].id)) {
      selection = null;
      setNotice({ selection, text: `Document mentions are hidden, so ${nameOf(map!, selectedNode)}, which only documents place on the map, is no longer shown.` });
    }
    const { href } = graphNavigation(url, { selection });
    router.replace(href, { scroll: false });
  };

  const focusName = state.focus ? (index?.has(state.focus) ? nameOf(map!, index.get(state.focus)!) : state.focus) : null;
  const switcher = { views: SWITCHER_VIEWS, current: "overview" as const, focusName, onSwitch: (view: GraphView) => navigate({ view }) };
  // Only after the worker arranged the response, so a response it rejects shows the error instead of throwing here.
  const pairs = useMemo(() => response && base ? readOverview(response).links : [], [response, base]);
  const total = response ? overviewLinks(pairs, response.owner, defaultFilters()).length : 0;
  const filterCount = useCallback((next: GraphFilters) => overviewLinks(pairs, response?.owner ?? null, next).length, [pairs, response]);
  const filterSheet = response && <GraphFiltersSheet filters={filters} view="overview" onChange={changeFilters} count={filterCount} />;
  // Counted without a selection: a selected group's extra lines do not change what the density represents.
  // Relationships count against the map without the layer, so mentions never change their totals.
  const account = useMemo(() => base ? accountMatches(base, densityLinks(base.links, base.groupOf, density), matches.items) : null, [base, density, matches.items]);
  const counts = { total: matches.total, loaded: matches.items.length, represented: account?.represented ?? 0,
    omitted: account?.omitted.length ?? 0, complete: matches.complete, error: matches.error, restarts: matches.restarts };
  const text = map && response ? caption(map, response, ownerOff, counts,
    layerOn ? { total: mentions.total, loaded: mentions.items.length, complete: mentions.complete, error: mentions.error } : null) : null;
  const filtering = filterChips(filters).length > 0;

  // The selection's inspector: beside the map from 1024 px, a sheet under it below, and in the phone list's sheet.
  const inspector = !map ? null : pair?.length === 2
    ? <PairPanel key={pair.join("~")} a={pair[0]} b={pair[1]} params={query} onClose={() => navigate({ selection: null })} onSelectNode={follow}
        nameOf={id => { const at = index?.get(id); return map && at !== undefined ? nameOf(map, at) : id; }} />
    : selectedMention >= 0
    ? <DocumentPanel key={state.selection} map={map} node={mentionDoc} mention={mentionEntity} onClose={() => navigate({ selection: null })} onSelect={node => follow(map.nodes[node].id)} />
    : selectedNode >= 0 && isDocument(selectedNode)
    ? <DocumentPanel key={state.selection} map={map} node={selectedNode} mention={null} onClose={() => navigate({ selection: null })} onSelect={node => follow(map.nodes[node].id)} />
    : /^(doc|men):/.test(state.selection ?? "")
    ? (
      <div className="relative px-4 pb-8 pt-5 md:px-6 md:pt-6" role="region" aria-label="Inspector: document">
        <Button variant="ghost" size="icon-sm" aria-label="Clear selection" onClick={() => navigate({ selection: null })} className="absolute right-2 top-2 md:right-4 md:top-4"><X /></Button>
        {layerOn && mentions.loading
          ? <p role="status" className="mt-8 flex items-center gap-2 label-13 text-fg-muted"><Loader2 className="size-4 animate-spin" />Loading document mentions</p>
          : <p className="mt-8 copy-14 text-fg-muted">{layerOn ? "This document mention is no longer on the map." : "Document mentions are hidden, so this selection is not on the map."}</p>}
        <div className="mt-4 flex flex-wrap gap-2">
          {!layerOn && <Button variant="outline" size="sm" onClick={toggleLayer}>Show document mentions</Button>}
          {mention && drawnAt(mention.entity) >= 0 && <Button variant="outline" size="sm" onClick={() => follow(mention.entity)}>Select {nameOf(map, drawnAt(mention.entity))}</Button>}
          {mention && mentionDoc >= 0 && <Button variant="outline" size="sm" onClick={() => follow(mention.doc)}>Select {nameOf(map, mentionDoc)}</Button>}
        </div>
      </div>)
    : selectedGroup >= 0
    ? <GroupPanel map={map} group={selectedGroup} onClose={() => selectGroup(null)} onOpen={open} onSelectNode={node => { selectNode(node); camera.current?.showNode(node); }} />
    : selectedNode >= 0
      ? <EntityPanel map={map} node={selectedNode} links={links} params={query} onClose={() => navigate({ selection: null })} onOpen={open}
          onSelectGroup={group => { selectGroup(group); camera.current?.showGroup(group); }} onSelectLink={key => navigate({ selection: key })} onSelectPair={selectPair}
          onSelectNode={node => follow(map.nodes[node].id)} />
      : selectedLink
        ? <LinkInspector summary={links.summary!} link={selectedLink} onClose={() => navigate({ selection: null })} onSelectEntity={follow} />
        : linkFrom
          ? (
            <div className="relative px-4 pb-8 pt-5 md:px-6 md:pt-6" role="region" aria-label="Inspector: link">
              <Button variant="ghost" size="icon-sm" aria-label="Clear selection" onClick={() => navigate({ selection: null })} className="absolute right-2 top-2 md:right-4 md:top-4"><X /></Button>
              {links.error ? (
                <Alert className="mt-8">
                  <AlertDescription className="flex flex-wrap items-center justify-between gap-2">
                    This link did not load.
                    <Button size="xs" variant="outline" onClick={links.retry}>Retry</Button>
                  </AlertDescription>
                </Alert>
              ) : links.summary
                ? <p className="mt-8 copy-14 text-fg-muted">This link is no longer in the archive.</p>
                : <p role="status" className="mt-8 flex items-center gap-2 label-13 text-fg-muted"><Loader2 className="size-4 animate-spin" />Loading the link</p>}
            </div>)
          : omittedOpen && account
            ? <OmittedPanel key={JSON.stringify(query)} matches={matches} omitted={account.omitted} onClose={() => setOmittedOpen(false)} onSelectPair={selectPair}
                nameOf={id => { const at = index?.get(id); return map && at !== undefined ? nameOf(map, at) : id; }} />
            : null;
  // With no entity relationship to draw, the layer still shows when documents mention entities.
  const layered = layerOn && mentions.items.length > 0;
  const layerToggle = (<>
    <div className="flex h-10 items-center rounded-md border border-border-strong bg-surface pl-2.5 pr-1">
      <Toggle on={layerOn} label="Document mentions" onClick={toggleLayer} />
    </div>
    {layerOn && mentions.error && <Button variant="outline" size="sm" className="h-10 bg-surface" onClick={() => mentions.retry(true)}>Retry mentions</Button>}
  </>);
  // The notice of the last layer switch, until the next selection.
  const shownInspector = notice && !layerOn && notice.selection === state.selection
    ? <><p role="status" className="mx-4 mt-4 rounded-md border border-border px-3 py-2 label-13 text-fg md:mx-6">{notice.text}</p>{inspector}</> : inspector;
  useReturnFocus(inspector !== null);
  // A new selection or Show on map can remove the focused control; keep the keyboard position in the inspector.
  const aside = useRef<HTMLElement>(null);
  const shown = useRef(`${state.selection}|${list}`);
  useEffect(() => {
    const key = `${state.selection}|${list}`;
    if (shown.current === key) return;
    shown.current = key;
    if (!document.activeElement || document.activeElement === document.body) aside.current?.focus();
  }, [state.selection, list]);

  // Omitted opens in place of any selection's inspector.
  const omittedShown = omittedOpen && !state.selection;
  const toggleOmitted = () => { if (omittedShown) setOmittedOpen(false); else { setOmittedOpen(true); navigate({ selection: null }); } };
  // After a failed page, the same button retries it; the pages before it stay loaded.
  const everyMatch = (className?: string) => (
    <Button variant="outline" size={className ? "sm" : "default"} className={className} disabled={matches.complete && density === "full"}
      onClick={() => { changeDensity("full"); if (matches.error) matches.retry(true); else matches.all(); }}>
      {matches.error ? "Retry loading matches" : "Show every match"}
    </Button>);
  const side = shownInspector && <aside ref={aside} tabIndex={-1} aria-label="Evidence inspector" className="h-[min(300px,40dvh)] shrink-0 overflow-y-auto outline-none border-t border-border bg-surface max-lg:rounded-t-xl max-lg:shadow-(--shadow-overlay) lg:h-auto lg:w-[380px] lg:border-l lg:border-t-0">{shownInspector}</aside>;
  let body;
  if (error) body = (
    <Message>
      <Alert variant="destructive" className="max-w-md text-left">
        <CircleX aria-hidden strokeWidth={1.75} />
        <AlertTitle>{error.step === "load" ? "The archive map did not load." : "The archive map could not be arranged."}</AlertTitle>
        <AlertDescription>
          <p>{error.message}</p>
          <Button size="sm" variant="outline" className="mt-1" onClick={retry}>Retry</Button>
        </AlertDescription>
      </Alert>
    </Message>);
  else if (!response || !map) body = (
    <Message>
      <p role="status" className="flex items-center gap-2 copy-14 text-fg-muted">
        <Loader2 className="size-4 animate-spin" />
        {response ? `Arranging ${count(response.nodes.length - (response.owner !== null && ownerOff ? 1 : 0))} entities` : "Loading the archive map"}
      </p>
    </Message>);
  else if (!layered && !text!.drawn && filtering && total) body = (
    <div className="graph-inspection flex min-h-0 flex-1 flex-col lg:flex-row">
      <Message>
        <p className="copy-14 text-fg-muted">Your filters hide every link on the map.</p>
        <div className="flex flex-wrap justify-center gap-2">
          <Button variant="outline" onClick={() => changeFilters(defaultFilters())}>Reset filters</Button>
          {/* Matches whose ends are off the map have no line, so the omitted list is the only place they show. */}
          {everyMatch()}
          {!!counts.omitted && <Button variant="outline" className="tabular-nums" aria-pressed={omittedShown} onClick={toggleOmitted}>Omitted {count(counts.omitted)}</Button>}
          {layerToggle}
        </div>
      </Message>
      {side}
    </div>);
  else if (!layered && !text!.drawn) body = (
    <div className="graph-inspection flex min-h-0 flex-1 flex-col lg:flex-row">
      <Message>
        <p className="max-w-sm text-balance font-(family-name:--font-geist-serif-regular) text-xl text-fg">
          {response.nodes.length && ownerOff ? "Every link between entities runs through the owner." : "No links between entities yet."}
        </p>
        <p className="max-w-sm text-balance copy-14 text-fg-muted">
          {response.nodes.length && ownerOff
            ? "The owner is hidden, so the map has nothing to draw. Show the owner in Filters to see those links."
            : `Run a sync, then come back.${response.unlinked ? ` ${count(response.unlinked)} ${response.unlinked === 1 ? "entity links" : "entities link"} only to documents.` : ""}`}
        </p>
        <Button variant="outline" asChild><Link href="/graph"><Search />Search entities</Link></Button>
        <div className="flex flex-wrap justify-center gap-2">{layerToggle}</div>
      </Message>
      {side}
    </div>);
  else if (phone && list) body = (
    <PhoneGroups map={map} selected={selectedGroup >= 0 ? selectedGroup : null} inspector={selectedGroup >= 0 ? null : inspector}
      onSelectGroup={group => { setOmittedOpen(false); selectGroup(group); }} onOpen={open} onMap={() => setList(false)}
      intro={map.groups.length
        ? `The archive in ${plural(map.groups.length, "group")} and ${plural(map.small.length, "small group")}, largest first. The bar shows the kinds in each group.`
        : `No group has 4 or more entities yet. The archive has ${plural(map.small.length, "small group")} of 2 or 3 entities.`} />);
  else {
    body = (
      <div className="graph-inspection flex min-h-0 flex-1 flex-col lg:flex-row">
        <div className="flex min-h-0 min-w-0 flex-1 flex-col">
          <section aria-label="Graph workspace" className="relative min-h-0 min-w-0 flex-1">
            {list
              ? <GroupTable map={map} selected={selectedGroup >= 0 ? selectedGroup : null} onSelectGroup={selectGroup} />
              : <OverviewCanvas map={map} name={text!.name} selectedGroup={selectedGroup >= 0 ? selectedGroup : null} selectedNode={selectedNode >= 0 ? selectedNode : null}
                  selectedPair={selectedPair} selectedMention={selectedMention >= 0 ? selectedMention : null} onSelectMention={selectMention} cameraKey={`${params.toString()}|${response.version}`} held={held} heldKey={`${[...params].filter(([name]) => name !== "sel").map(pair => pair.join("=")).sort().join("&")}|${response.version}`}
                  onSelectGroup={group => (group === null ? navigate({ selection: null }) : selectGroup(group))} onSelectNode={selectNode} onSelectPair={(a, b) => selectPair(map.nodes[a].id, map.nodes[b].id)} onReady={onReady}
                  detail={detail} onDetail={setDetail} density={density} members={matches.complete ? account?.members ?? null : null} />}
            {/* One row that wraps on a narrow canvas; the gaps between the controls still reach the map. */}
            <div className="pointer-events-none absolute inset-x-4 top-3 flex flex-wrap items-start gap-2 *:pointer-events-auto">
              {!list && (
                <div className="flex flex-wrap items-center gap-2">
                  <ToggleGroup type="single" aria-label="Density" value={density} onValueChange={value => { if (value) changeDensity(value as Density); }}
                    className="border border-border-strong bg-surface p-1">
                    {DENSITIES.map(level => <ToggleGroupItem key={level.id} value={level.id} className="h-8 px-2.5 label-13">{level.label}</ToggleGroupItem>)}
                  </ToggleGroup>
                  {everyMatch("h-10 bg-surface")}
                  <Button variant="outline" size="sm" className="h-10 bg-surface tabular-nums" aria-pressed={omittedShown} onClick={toggleOmitted}>
                    Omitted {count(counts.omitted)}
                  </Button>
                  {layerToggle}
                </div>
              )}
              <div className="ml-auto rounded-md border border-border-strong bg-surface pl-2.5 pr-1">
                <Toggle on={list} label="Show as list" onClick={() => setList(!list)} />
              </div>
            </div>
            {!list && (
              <div role="group" aria-label="Zoom" className="absolute bottom-4 right-4 flex flex-col overflow-hidden rounded-(--r-ctl) border border-border-strong bg-surface">
                {([["Zoom in", Plus, 1.5], ["Zoom out", Minus, 1 / 1.5], ["Fit view", Maximize, 0]] as const).map(([label, Icon, factor]) => (
                  <Button key={label} variant="ghost" size="icon-lg" aria-label={label} title={label}
                    onClick={() => (factor ? camera.current?.zoomBy(factor) : camera.current?.fit())}
                    className="rounded-none text-fg not-first:border-t not-first:border-border md:size-8"><Icon /></Button>
                ))}
              </div>
            )}
          </section>
          {!list && <OverviewLegend map={map} detail={detail} density={density} />}
        </div>
        {side}
      </div>);
  }

  return (
    <div className="flex h-full min-h-0 flex-col bg-background">
      <GraphHeader onFind={findEntity} controls={<><HeaderViewSwitcher {...switcher} />{filterSheet}</>}>
        {text && <p role="status" className="mt-1 text-pretty label-13 tabular-nums text-fg-muted max-md:sr-only">{text.text}</p>}
      </GraphHeader>
      <GraphFilterChips filters={filters} onChange={changeFilters} />
      {body}
    </div>
  );
}
