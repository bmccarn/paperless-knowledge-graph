"use client";

import { startTransition, useOptimistic, useCallback, useEffect, useMemo, useRef, useState, useSyncExternalStore } from "react";
import dynamic from "next/dynamic";
import { useRouter, useSearchParams } from "next/navigation";
import { ChevronsDownUp, Loader2, Maximize, Minus, PanelRightClose, PanelRightOpen, Plus, Search } from "lucide-react";
import { Button } from "@/components/ui/button";
import { ArchiveIllustration } from "@/components/archive-illustration";
import { Input } from "@/components/ui/input";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { defaultFilters, filterLayout, filterLinks, filterUrl, parseFilters, showMoreFiltered, type GraphFilters } from "@/lib/graph-filters";
import { GraphFilterChips, GraphFiltersSheet, filterChips } from "./graph-filters";
import { cn, errMsg } from "@/lib/utils";
import { ApiError, getGraphSubgraph } from "@/lib/api";
import { graphNavigation, listedViews, parseGraphState, parseLinkKey, phoneTab, phoneTabChange, phoneViewChange, shownView, type GraphTab } from "@/lib/graph-url-state";
import type { ExplorerGraph, ExplorerLink, ExplorerNode } from "@/lib/graph-data";
import {
  crossCap,
  crossLinks,
  drawableLinks,
  familyCap,
  neighborhoodLayout,
  PHONE_PILL_RADIUS,
  PILL_RADIUS,
  VIEW_LIMIT,
  type NodeSummary,
  type Subgraph,
  type SubgraphLink,
  type SummaryLink,
} from "@/lib/graph-layout";
import { canvasName, documentsByDate, entityName, hiddenLinksText, legendItems, linksByFamily, linksOfDocument, plural } from "@/lib/graph-inspector";
import type { Camera } from "./force-graph-client";
import { EvidenceShelf } from "./evidence-shelf";
import { ExploreView } from "./explore-view";
import { EntityFacts, FocusInspector, GroupInspector, LinkInspector, NeighborInspector, useReturnFocus } from "./entity-inspector";
import { GraphLegend, PhoneFamilyKey } from "./graph-legend";
import { PhoneAsk, PhoneEvidence, PhoneLinks } from "./phone-entity";
import { focusSummary, forgetRecent, GraphHeader, rememberRecent } from "./graph-landing";
import { LinkTable } from "./link-table";
import { TimelineView } from "./timeline-view";
import { PathView } from "./path-view";
import { HeaderViewSwitcher, ViewSheet } from "./view-switcher";

const ForceGraphClient = dynamic(
  () => import("./force-graph-client").then((module) => module.ForceGraphClient),
  { ssr: false },
);

const VIEWS = listedViews();
const PHONE = "(max-width: 767px)";
const SIDE_INSPECTOR = "(min-width: 560px) and (max-height: 560px)";
const phoneLayout = () => !window.matchMedia(PHONE).matches ? null : window.matchMedia(SIDE_INSPECTOR).matches ? "side" : "sheet";
const subscribePhone = (change: () => void) => {
  const queries = [PHONE, SIDE_INSPECTOR].map(query => window.matchMedia(query));
  for (const query of queries) query.addEventListener("change", change);
  return () => { for (const query of queries) query.removeEventListener("change", change); };
};

/** `/graph?focus=<id>`: the focus entity and its capped neighbors in fixed radial sectors. */
export function NeighborhoodView({ focusId }: { focusId: string }) {
  const router = useRouter();
  const params = useSearchParams();
  const urlState = useMemo(() => parseGraphState(new URLSearchParams(params)), [params]);
  const [rawSummary, setSummary] = useState<NodeSummary | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [missing, setMissing] = useState(false);
  const [query, setQuery] = useState("");
  const [attempt, setAttempt] = useState(0);
  const [extra, setExtra] = useState<Record<string, number>>({});
  const [detailsHidden, setDetailsHidden] = useState(false);
  const [atLimit, setAtLimit] = useState(false);
  const view = useMemo(() => shownView(urlState.view), [urlState.view]);
  const hasExpansions = Object.keys(extra).length > 0;
  const layoutMode = useSyncExternalStore(subscribePhone, phoneLayout, () => null);
  const phone = layoutMode !== null;
  const isPath = view === "path";
  // On phone every view but Paths is a tab of the entity page, and Table is its Links tab.
  const phoneTabs = phone && !isPath;
  const tab = phoneTabs ? phoneTab(urlState) : null;
  const isTable = view === "table" && !phoneTabs;
  const isExplore = view === "explore";
  const isTimeline = view === "timeline";
  const selectedLinkId = urlState.selection && parseLinkKey(urlState.selection) ? urlState.selection : null;
  const selectedNodeId = selectedLinkId ? null : urlState.selection;
  const [keyboardNodeId, setKeyboardNodeId] = useState<string | null>(null);
  const [selectedDoc, setSelectedDoc] = useState<number | null>(null);
  const [markedDoc, setMarkedDoc] = useState<number | null>(null);
  const cameraRef = useRef<Camera | null>(null);
  const [expandedSheet, setExpandedSheet] = useState<string | null>(null);
  // The links between neighbors, for the drawn neighbor ids they were requested with.
  const [cross, setCross] = useState<{ ids: string; data: Subgraph | null } | null>(null);
  const [crossAttempt, setCrossAttempt] = useState(0);
  const [crossSlow, setCrossSlow] = useState<string | null>(null);

  useEffect(() => {
    let active = true;
    focusSummary(focusId)
      .then((data) => {
        if (!active) return;
        setSummary(data);
        const { id, name, label, evidence_doc_count } = data.focus;
        rememberRecent({ id, name, label, documents: evidence_doc_count });
      })
      .catch((error) => {
        if (!active) return;
        if (error instanceof ApiError && error.status === 404) setMissing(true);
        else setError(errMsg(error, "Request failed."));
      });
    return () => { active = false; };
  }, [focusId, attempt]);

  const parsedFilters = useMemo(() => parseFilters(new URLSearchParams(params)), [params]);
  const [filters, setOptimisticFilters] = useOptimistic(parsedFilters);
  const summary = useMemo(() => rawSummary && ({ ...rawSummary,
    documents: isTimeline ? Object.fromEntries(Object.entries(rawSummary.documents)
      .filter(([, doc]) => filters.types === null || Boolean(doc.doc_type && filters.types.includes(doc.doc_type)))) : rawSummary.documents,
    links: filterLinks(rawSummary.links, rawSummary.documents, isTimeline ? { ...filters, from: "", to: "" } : filters,
      undefined, view) }), [rawSummary, filters, view, isTimeline]);
  const filtering = filterChips(filters).length > 0;
  const changeFilters = (next: GraphFilters) => startTransition(() => {
    setOptimisticFilters(next);
    router.replace(filterUrl(new URLSearchParams(params), next), { scroll: false });
  });
  const rawTotal = rawSummary ? (isTable ? filterLinks(rawSummary.links, rawSummary.documents, defaultFilters()).length : drawableLinks(rawSummary).length) : 0;
  const cap = summary ? familyCap(summary.focus.is_hub, phone) : 0;
  // The phone View button and inspector peek leave a shorter canvas; give its pills more room.
  const pillRadius = phone ? PHONE_PILL_RADIUS + (urlState.selection ? 100 : 0) : PILL_RADIUS;
  const original = useMemo(() => rawSummary && neighborhoodLayout(rawSummary, cap, extra, pillRadius),
    [rawSummary, cap, extra, pillRadius]);
  const layout = useMemo(() => summary && original && filterLayout(original, summary), [original, summary]);
  // The route needs 2 to 150 ids; pills and their members are not sent. "+N more" requests again.
  const crossIds = useMemo(() => layout?.nodes.filter(node => node.kind === "neighbor").map(node => node.id).sort().join(",") ?? "", [layout]);
  const wantCross = !isTable && !isPath && !isExplore && !isTimeline && tab !== "links" && tab !== "evidence" && urlState.cross && crossIds.includes(",");
  useEffect(() => {
    if (!wantCross) return;
    let active = true;
    const slow = setTimeout(() => setCrossSlow(crossIds), 1000);
    getGraphSubgraph(crossIds.split(","))
      .then(data => { if (active) setCross({ ids: crossIds, data }); }, () => { if (active) setCross({ ids: crossIds, data: null }); })
      .finally(() => clearTimeout(slow));
    return () => { active = false; clearTimeout(slow); };
  }, [wantCross, crossIds, crossAttempt]);
  const crossLoading = wantCross && cross?.ids !== crossIds;
  const crossFailed = wantCross && !crossLoading && !cross?.data;
  // Until a new request returns, the last response still draws its links among the neighbors that remain.
  const filteredCross = useMemo(() => {
    if (!cross?.data || !rawSummary) return null;
    const ownerIds = new Set([...(rawSummary.focus.is_owner ? [rawSummary.focus.id] : []),
      ...rawSummary.links.filter(link => link.neighbor.is_owner).map(link => link.neighbor.id)]);
    return { ...cross.data, links: filterLinks(cross.data.links, cross.data.documents, filters, ownerIds, view) };
  }, [cross, rawSummary, filters, view]);
  const crossData = wantCross ? filteredCross : null;
  const shownCross = useMemo(() => layout && crossData ? crossLinks(layout, crossData, crossCap(phone)) : null, [layout, crossData, phone]);
  const { graph, positions } = useMemo(() => {
    // The canvas sizes and rings nodes from these fields of the summary.
    const fields = new Map<string, Record<string, unknown>>(summary ? [
      ...summary.links.map(({ neighbor }) => [neighbor.id, neighbor] as const),
      [summary.focus.id, summary.focus] as const,
    ] : []);
    const graph: ExplorerGraph = {
      nodes: (layout?.nodes ?? []).map(({ id, name, label, family }) => {
        const { evidence_doc_count, link_count, is_hub, is_owner } = fields.get(id) ?? {};
        return { id, name, label, props: { evidence_doc_count, link_count, is_hub, is_owner, family } };
      }),
      // Array order is drawing order: links between neighbors go under the focus links.
      links: [...(shownCross?.links ?? []).map(({ key, source, target, type, link, curvature }) => ({
        id: key, source, target, type,
        props: { implied: link.support_state === "inferred", source_doc_ids: link.records.map((record) => record.doc_id), curvature },
      })), ...(layout?.links ?? []).map(({ key, source, target, type, link }) => ({
        id: key, source, target, type,
        props: link
          ? { implied: link.support_state === "inferred", source_doc_ids: link.records.map((record) => record.doc_id) }
          : { aggregate: true },
      }))],
      discarded: 0,
    };
    return { graph, positions: new Map(layout?.nodes.map(({ id, x, y }) => [id, { x, y }])) };
  }, [layout, summary, shownCross]);

  const navigate = useCallback((change: Parameters<typeof graphNavigation>[1]) => {
    const { href, method } = graphNavigation(new URLSearchParams(params), change);
    router[method](href, { scroll: false });
  }, [params, router]);
  /** "+N more": add up to 25 neighbors of the family to its sector. */
  const addMore = useCallback((family: string) => {
    if (!rawSummary || !summary) return;
    const next = showMoreFiltered(rawSummary, summary, cap, extra, family);
    if (next !== extra) {
      setExtra(next);
      setAtLimit(false);
    } else if (original && original.entities >= VIEW_LIMIT) setAtLimit(true);
    else navigate({ selection: `pill:${family}` });
  }, [rawSummary, summary, cap, extra, original, navigate]);
  // A pill click selects it and lists its members; Shift+click adds them, as "+N more" does.
  const selectNode = useCallback((node: ExplorerNode, event?: MouseEvent) => {
    if (node.label === "Aggregate" && event?.shiftKey) return addMore(node.id.slice("pill:".length));
    navigate({ selection: node.id });
    setKeyboardNodeId(null);
  }, [addMore, navigate]);
  const selectLinkKey = useCallback((key: string) => {
    if (parseLinkKey(key)) navigate({ selection: key });
    setKeyboardNodeId(null);
  }, [navigate]);
  const selectLink = useCallback((link: ExplorerLink) => {
    // A pill's dashed link stands for the pill.
    if (link.props.aggregate === true) navigate({ selection: link.target });
    else selectLinkKey(link.id);
  }, [navigate, selectLinkKey]);
  const openTable = useCallback(() => navigate(phone ? phoneViewChange("table") : { view: "table" }), [navigate, phone]);
  const openFocus = useCallback((id: string) => navigate({ focus: id }), [navigate]);
  const clearSelection = useCallback(() => {
    navigate({ selection: null });
    setKeyboardNodeId(null);
    setExpandedSheet(null);
    setSelectedDoc(null);
  }, [navigate, setExpandedSheet, setSelectedDoc]);
  const onReady = useCallback((camera: Camera | null) => { cameraRef.current = camera; }, []);
  const collapseFamilies = () => {
    setExtra({});
    setAtLimit(false);
    if (urlState.selection) clearSelection();
  };
  // Fit after an explicit expansion or collapse. Hover, selection and filters keep the user's camera.
  const previousExtra = useRef(extra);
  useEffect(() => {
    if (previousExtra.current === extra) return;
    previousExtra.current = extra;
    cameraRef.current?.fit();
  }, [extra]);

  const linkTotal = layout?.sectors.reduce((sum, sector) => sum + sector.total, 0) ?? 0;
  const documents = useMemo(() => (summary ? documentsByDate(summary) : []), [summary]);
  const markedLinkIds = useMemo(() => {
    if (!summary || markedDoc === null) return undefined;
    const keys = linksOfDocument(summary, markedDoc);
    for (const { key, link } of shownCross?.links ?? [])
      if (link.records.some(record => record.doc_id === markedDoc)) keys.add(key);
    return keys;
  }, [summary, markedDoc, shownCross]);
  const legend = useMemo(() => layout && legendItems({ nodes: layout.nodes, links: [...layout.links, ...(shownCross?.links ?? [])] }), [layout, shownCross]);
  const leaf = rawSummary !== null && drawableLinks(rawSummary).length === 0;
  const hiddenAll = !leaf && summary !== null && drawableLinks(summary).length === 0;
  /** A link between neighbors as a link of `from`, so the inspector rows and link summary can show it. */
  const asLink = useCallback(({ source, target, ...link }: SubgraphLink, from: string): SummaryLink => {
    const other = source === from ? target : source;
    return { ...link, direction: source === from ? "out" : "in", neighbor: summary!.links.find(item => item.neighbor.id === other)!.neighbor };
  }, [summary]);
  const selectedCross = useMemo(() => shownCross?.links.find(link => link.key === selectedLinkId), [shownCross, selectedLinkId]);
  const selectedLink = summary?.links.find(link => link.key === selectedLinkId)
    ?? (selectedCross && asLink(selectedCross.link, selectedCross.source));
  const neighborRecords = useMemo(() => {
    if (!selectedNodeId || !summary || selectedNodeId === summary.focus.id) return undefined;
    const records = summary.links.filter(link => link.neighbor.id === selectedNodeId).flatMap(link => link.records);
    return records.length ? records : undefined;
  }, [selectedNodeId, summary]);
  const crossDocuments = useMemo(() => {
    if (!selectedCross || !summary || !crossData) return null;
    return documentsByDate({ documents: { ...summary.documents, ...crossData.documents } }, selectedCross.link.records);
  }, [selectedCross, summary, crossData]);
  const timelineDocument = isTimeline && selectedDoc !== null && selectedLink?.records.some(record => record.doc_id === selectedDoc) ? selectedDoc : null;
  const pill = !isTable && selectedNodeId?.startsWith("pill:") ? layout?.sectors.find(sector => `pill:${sector.family}` === selectedNodeId) : undefined;
  const adds = useMemo(() => {
    if (!rawSummary || !summary || !pill) return 0;
    const next = showMoreFiltered(rawSummary, summary, cap, extra, pill.family);
    return next === extra ? 0 : filterLayout(neighborhoodLayout(rawSummary, cap, next), summary).sectors.find(sector => sector.family === pill.family)!.drawn - pill.drawn;
  }, [rawSummary, summary, cap, extra, pill]);
  const selected = Boolean(selectedLink || pill || (selectedNodeId && (positions.has(selectedNodeId) || ((isTable || isTimeline) && summary?.links.some(link => link.neighbor.id === selectedNodeId)))));
  const rowEvents = { onSelectLink: selectLinkKey, onFocusRow: setKeyboardNodeId };
  const crossCount = !urlState.cross ? null : !wantCross ? 0 : shownCross && !crossLoading ? shownCross.links.length : null;
  let crossCaption = null;
  // On phone the plain count and "none" are for screen readers only, so the canvas keeps its height.
  let crossQuiet = false;
  if (crossLoading) crossCaption = crossSlow === crossIds ? "Loading links between neighbors" : null;
  else if (crossFailed) crossCaption = (
    <>Links between neighbors did not load.{" "}
      <Button variant="link" size="xs" className="h-auto p-0 text-sm" onClick={() => { setCross(null); setCrossAttempt(value => value + 1); }}>Retry</Button>
    </>);
  else if (crossCount === 0 && !leaf) [crossCaption, crossQuiet] = ["No links between these neighbors.", true];
  else if (shownCross) [crossCaption, crossQuiet] = shownCross.total > shownCross.links.length
    ? [`Showing the ${shownCross.links.length} strongest of ${shownCross.total} links between neighbors.`, false]
    : [`${plural(shownCross.total, "link")} between neighbors.`, true];
  if (crossData?.truncated && filtering) {
    crossCaption = <>{crossCaption} Filters apply to the 600 strongest links between neighbors.</>;
    crossQuiet = false;
  }
  const identityChanged = (kept: string, removed: string[]) => {
    removed.forEach(forgetRecent);
    if (kept !== focusId) {
      const { href } = graphNavigation(new URLSearchParams(params), { focus: kept, selection: null });
      router.replace(href, { scroll: false });
    } else {
      setCross(null);
      setCrossAttempt(value => value + 1);
      setAttempt(value => value + 1);
    }
  };
  const switcher = { views: VIEWS, current: shownView(urlState.view), focusName: summary ? entityName(summary.focus) : null, onSwitch: (view: typeof urlState.view) => navigate(phone ? phoneViewChange(view) : { view }) };

  useReturnFocus(selected);
  const sheetKey = selectedLinkId ?? selectedNodeId ?? "focus";
  // Landscape phones use a column. Only the bottom sheet has an expansion handle.
  const resizable = layoutMode === "sheet" && !isTable && !isTimeline;
  const expandedOpen = resizable && expandedSheet === sheetKey;
  let inspector = null;
  if (summary && layout && !isPath && !isExplore) {
    if (selectedCross && selectedLink) inspector = (
      <LinkInspector summary={{ ...summary, documents: { ...cross?.data?.documents, ...summary.documents } }} link={selectedLink}
        end={summary.links.find(link => link.neighbor.id === selectedCross.source)!.neighbor} onClose={clearSelection} />);
    else if (selectedLink) inspector = <LinkInspector summary={summary} link={selectedLink} onClose={clearSelection} />;
    else if (pill) {
      const drawn = new Set(layout.links.map(link => link.key));
      inspector = (
        <GroupInspector sector={pill} adds={adds} onAdd={() => addMore(pill.family)} onClose={clearSelection}
          atLimit={Boolean(original && original.entities >= VIEW_LIMIT)} onOpenTable={openTable} {...rowEvents}
          links={linksByFamily(summary).find(group => group.family === pill.family)!.links.filter(link => !drawn.has(link.key))} />);
    }
    else if (selectedNodeId && selectedNodeId !== summary.focus.id && (((isTable || isTimeline) && summary.links.some(link => link.neighbor.id === selectedNodeId)) || (!isTable && positions.has(selectedNodeId))))
      inspector = <NeighborInspector summary={summary} neighborId={selectedNodeId} onClose={clearSelection} onFocusEntity={openFocus} {...rowEvents}
        crossLinks={shownCross?.links.filter(link => link.source === selectedNodeId || link.target === selectedNodeId).map(link => asLink(link.link, selectedNodeId))} />;
    else if (!isTable && !isTimeline && (!detailsHidden || selected || leaf) && (!phoneTabs || (tab === "graph" && selected))) inspector = <FocusInspector onIdentityChanged={identityChanged} onOpenTable={openTable} onExplore={() => switcher.onSwitch("explore")} summary={summary} onClose={selected ? clearSelection : undefined} {...rowEvents} />;
  }
  // A selection that the tab has no inspector for must not keep the canvas at its expanded height.
  const expanded = expandedOpen && inspector !== null;
  // Leave 45px for tabs, 55px for controls and at least 126px of graph on a small phone.
  const compactPeek = resizable && !expanded && tab === "graph" && !isExplore;

  const graphContent = (
    isTimeline && summary ? (
      <>
        <TimelineView summary={summary} unfilteredTotal={rawTotal} filters={filters} phone={phone} selection={urlState.selection} onRange={(from, to) => changeFilters({ ...filters, from, to })} onSelect={(id, docId) => { navigate({ selection: id }); setSelectedDoc(docId ?? null); }} onMark={setMarkedDoc} onReset={() => changeFilters(defaultFilters())} />
        <EvidenceShelf documents={documents} entityId={summary.focus.id} owner={entityName(summary.focus)} selectedDocument={timelineDocument} records={selectedLink?.records ?? neighborRecords} hoverDocument={markedDoc} onMark={setMarkedDoc} className={selected ? "max-md:hidden" : undefined} />
      </>
    ) : isTable && summary && layout ? (
      <LinkTable summary={summary} layout={layout} unfilteredTotal={rawTotal} onResetFilters={() => changeFilters(defaultFilters())} selection={urlState.selection} onSelectLink={selectLinkKey} />
    ) : <>
    <section className="map-workspace relative flex min-h-0 flex-1 flex-col" aria-label="Graph workspace">
      {hiddenAll ? (
        <div className="flex h-full flex-col items-center justify-center gap-3 p-8 text-center">
          <p className="copy-14 text-fg-muted">{hiddenLinksText(rawTotal)}</p>
          <Button variant="outline" onClick={() => changeFilters(defaultFilters())}>Reset filters</Button>
        </div>
      ) : leaf ? (
        <div className="flex h-full items-center justify-center p-8">
          <p className="max-w-sm text-balance text-center copy-14 text-fg-muted">
            No direct links extracted. This entity appears in {plural(documents.length, "document")}.
          </p>
        </div>
      ) : layout ? (
        <ForceGraphClient
          graph={graph}
          positions={positions}
          sectors={layout.sectors}
          focusId={focusId}
          keyboardNodeId={keyboardNodeId}
          markedLinkIds={markedLinkIds}
          showLabels
          selectedNodeId={selected ? selectedNodeId : null}
          selectedLinkId={selected ? selectedLinkId : null}
          onSelectNode={selectNode}
          onSelectLink={selectLink}
          onClear={clearSelection}
          onReady={onReady}
          name={canvasName(summary!, layout, crossCount)}
          phone={phone}
        />
      ) : !error && (
        <div role="status" className="flex h-full items-center justify-center gap-2 text-sm">
          <Loader2 className="h-5 w-5 animate-spin" />
          {isTimeline ? "Loading timeline…" : "Loading neighbors…"}
        </div>
      )}
      <div className={hiddenAll ? "hidden" : "map-tools contents"}>
        {phone && layout && !leaf && !hiddenAll && !selected && (
          <PhoneFamilyKey sectors={layout.sectors} cap={cap} onCollapse={hasExpansions ? collapseFamilies : undefined}
            onGroup={family => navigate({ selection: `pill:${family}` })} />
        )}
        {legend && !leaf && !expanded && (
          <div className="map-options absolute right-3 top-3 flex gap-2 md:right-4">
            {hasExpansions && (!phone || selected) && <Button size="sm" variant="outline" aria-label="Collapse families" title="Collapse families"
              className="label-12 max-md:w-11" onClick={collapseFamilies}>
              <ChevronsDownUp /><span className="max-xl:sr-only">Collapse families</span>
            </Button>}
            {!selected && <Button size="sm" variant="outline" aria-expanded={!detailsHidden}
              className="hidden label-12 lg:inline-flex" onClick={() => setDetailsHidden(value => !value)}>
              {detailsHidden ? <PanelRightOpen /> : <PanelRightClose />}{detailsHidden ? "Show details" : "Hide details"}
            </Button>}
            <button type="button" title="Links between neighbors" aria-pressed={urlState.cross} onClick={() => { if (urlState.cross) setCross(null); navigate({ cross: !urlState.cross }); }}
              className="map-cross inline-flex h-8 items-center gap-2 rounded-md border border-border-strong bg-surface pl-2.5 pr-3 label-12 font-medium text-fg hover:bg-raised max-md:h-11">
              <span aria-hidden className={cn("relative h-[18px] w-8 shrink-0 rounded-full border", urlState.cross ? "border-ink bg-accent-solid" : "border-border-strong")}>
                <span className={cn("absolute top-[2px] size-3 rounded-full", urlState.cross ? "left-4 bg-on-accent" : "left-[2px] bg-fg-muted")} />
              </span>
              <span>Links between neighbors</span>
              <span className="hidden">Cross-links</span>
            </button>
          </div>
        )}
        {layout && !leaf && !expanded && (
          <div role="group" aria-label="Zoom" className="map-zoom absolute bottom-3 right-3 flex md:flex-col overflow-hidden rounded-(--r-ctl) border border-border-strong bg-surface md:bottom-4 md:right-4">
            {([["Zoom in", Plus, 1.5], ["Zoom out", Minus, 1 / 1.5], ["Fit view", Maximize, 0]] as const).map(([label, Icon, factor]) => (
              <Button key={label} variant="ghost" size="icon-lg" aria-label={label} title={label}
                onClick={() => (factor ? cameraRef.current?.zoomBy(factor) : cameraRef.current?.fit())}
                className="rounded-none text-fg not-first:border-border max-md:not-first:border-l md:not-first:border-t md:size-8"><Icon /></Button>
            ))}
          </div>
        )}
      </div>
    </section>
    {legend && !leaf && <GraphLegend items={legend} className="max-md:hidden" />}
    {summary && (
      <EvidenceShelf documents={crossDocuments ?? documents} entityId={summary.focus.id} owner={entityName(summary.focus)} linkOnly={Boolean(crossDocuments)}
        records={selectedLink?.records ?? neighborRecords} onMark={setMarkedDoc}
        className={selected || phoneTabs ? "max-md:hidden" : undefined} />
    )}
    </>
  );

  // The phone entity page: the facts and Ask about this above Links, Evidence and Graph. Only the Graph tab draws a canvas.
  const tabbed = Boolean(phoneTabs && summary && layout);
  const countOf = (count: number) => <span className="tabular-nums text-fg-muted">{count}</span>;
  const tabs = summary && tab && (
    <Tabs value={tab} onValueChange={value => navigate(phoneTabChange(urlState, value as GraphTab))}
      className={cn("flex min-h-0 flex-1 flex-col gap-0", tab !== "graph" && "overflow-y-auto")}>
      {tab !== "graph" && <div className="shrink-0 px-4 pb-3 pt-4"><EntityFacts summary={summary} detail="facts" onIdentityChanged={identityChanged} /></div>}
      <TabsList aria-label={`Sections of ${entityName(summary.focus)}`} className="sticky top-0 z-10 shrink-0 flex-nowrap bg-background [@media(max-height:560px)]:[&>button]:gap-1 [@media(max-height:560px)]:[&>button]:px-1">
        <TabsTrigger value="links" className="flex-1">Links {countOf(drawableLinks(summary).length)}</TabsTrigger>
        <TabsTrigger value="evidence" className="flex-1">Evidence {countOf(documents.length)}</TabsTrigger>
        <TabsTrigger value="graph" className="flex-1">Graph</TabsTrigger>
      </TabsList>
      <TabsContent value="links" className="mt-0">
        <PhoneLinks summary={summary} selection={selectedLinkId} onSelectLink={selectLinkKey} unfilteredTotal={rawTotal} onResetFilters={() => changeFilters(defaultFilters())} />
      </TabsContent>
      <TabsContent value="evidence" className="mt-0"><PhoneEvidence summary={summary} /></TabsContent>
      <TabsContent value="graph" className="mt-0 flex min-h-0 flex-1 flex-col">
        {isExplore && rawSummary ? (
          <ExploreView root={rawSummary} filters={filters} url={urlState} phone={phone} navigate={navigate} onResetFilters={changeFilters} />
        ) : graphContent}
      </TabsContent>
    </Tabs>
  );

  if (missing) return (
    <div className="flex h-full flex-col overflow-y-auto bg-background px-4 py-6 md:px-12 md:py-10">
      <h1 className="page-title">Graph</h1>
      <div className="mx-auto flex w-full max-w-md flex-1 flex-col justify-center gap-6 py-6 md:pb-16">
        <ArchiveIllustration className="mx-auto w-64 max-w-full [@media(max-height:560px)]:hidden" />
        <p role="status" className="text-center font-(family-name:--font-geist-serif-regular) text-xl text-balance text-foreground">
          This entity no longer exists. It may have been merged.
        </p>
        <form className="space-y-2" onSubmit={(event) => {
          event.preventDefault();
          if (query.trim()) router.push(`/graph?${new URLSearchParams({ q: query.trim() })}`);
        }}>
          <label htmlFor="missing-entity-search" className="text-sm font-medium">Find an entity</label>
          <div className="flex gap-2">
            <Input id="missing-entity-search" placeholder="Search by name or alias…" value={query}
              onChange={(event) => setQuery(event.target.value)} className="h-11 text-base md:h-9 md:text-sm" />
            <Button type="submit" className="h-11 md:h-9" disabled={!query.trim()}>
              <Search className="size-4" />Search
            </Button>
          </div>
        </form>
      </div>
    </div>
  );

  return (
    <div className="flex h-full min-h-0 flex-col bg-background">
      <GraphHeader action={tab === "graph" && summary && !selected && <PhoneAsk name={entityName(summary.focus)} />} controls={<>
        {tab === "graph" && <ViewSheet {...switcher} className="min-w-0 shrink [@media(max-width:400px)]:[&_span]:sr-only" />}
        {VIEWS.length > 1 && !phoneTabs && <HeaderViewSwitcher {...switcher} />}
        <GraphFiltersSheet summary={rawSummary ?? undefined} filters={filters} view={phoneTabs && view === "table" ? "focus" : view} onChange={changeFilters}
          legend={phoneTabs && tab === "graph" && view === "focus" && !leaf ? legend ?? undefined : undefined} />
      </>}>
        {!isTable && !isPath && !isExplore && !isTimeline && tab !== "links" && tab !== "evidence" && summary && layout && (
          <p className="label-13 text-fg-muted tabular-nums">
            {/* The phone Graph tab gives its height to the canvas; the error and Retry below stay visible. */}
            <span className={phoneTabs ? "sr-only" : undefined}>
              {entityName(summary.focus)}: {plural(linkTotal, "link")} in {plural(layout.sectors.length, "family", "families")}.
              {hasExpansions || filtering
                ? ` ${layout.sectors.reduce((sum, sector) => sum + sector.drawn, 0)} shown.`
                : summary.focus.is_hub && ` Large hub: the top ${cap} of each family are shown.`}
            </span>
            {" "}<span role="status" className={crossQuiet ? "text-ink max-md:sr-only" : undefined}>{crossCaption}</span>
          </p>
        )}
      </GraphHeader>
      <GraphFilterChips filters={filters} onChange={changeFilters} />
      {summary && filtering && !isTable && !isPath && !isTimeline && <p role="status" className="border-b px-4 py-2 label-13 tabular-nums text-fg-muted">
        {linkTotal} of {plural(rawTotal, "link")} {linkTotal === 1 ? "matches" : "match"}, {drawableLinks(summary).filter(link => link.support_state === "inferred").length} inferred.
      </p>}
      {error && (
        <div role="alert" className="flex items-center justify-between gap-2 border-b border-destructive/30 bg-destructive/10 px-4 py-2 text-sm">
          <span>Could not load the neighborhood: {error}</span>
          <Button size="sm" variant="outline" onClick={() => { setError(null); setAttempt((value) => value + 1); }}>
            Retry
          </Button>
        </div>
      )}
      {atLimit && original && original.entities >= VIEW_LIMIT && !isTable && !isPath && !isExplore && !isTimeline && (
        <p role="status" className="border-b px-4 py-2 text-sm">
          The canvas shows at most {VIEW_LIMIT} entities. No more neighbors can be added to this view.
        </p>
      )}
      {isPath && <PathView focus={summary?.focus ?? null} phone={phone} />}
      {isExplore && rawSummary && !tabbed ? (
        <ExploreView root={rawSummary} filters={filters} url={urlState} phone={phone} navigate={navigate} onResetFilters={changeFilters} />
      ) : !isPath && <div className="relative graph-inspection flex min-h-0 flex-1 flex-col lg:flex-row">
        <div className={`flex min-h-0 min-w-0 flex-1 flex-col ${expanded ? "max-md:h-[120px] max-md:flex-none" : ""}`}>
          {tabbed ? tabs : graphContent}
        </div>
        {inspector && (
          <aside
            key={sheetKey}
            aria-label="Evidence inspector"
            className={`${compactPeek ? "max-h-[max(110px,calc(100%-226px))]" : ""} shrink-0 overflow-y-auto border-t border-border bg-surface max-lg:rounded-t-xl max-lg:shadow-(--shadow-overlay) lg:h-auto lg:w-[380px] lg:border-l lg:border-t-0 ${expanded ? "max-md:min-h-0 max-md:flex-1" : "h-[min(300px,40dvh,50%)]"} ${selected || (leaf && !phoneTabs) ? "" : "max-lg:hidden"}`}
          >
            {resizable && selected && (
              <button type="button" aria-expanded={expanded} onClick={() => setExpandedSheet(expanded ? null : sheetKey)}
                className="sticky top-0 z-10 flex h-8 w-full items-center justify-center bg-background">
                <span aria-hidden className="h-1 w-9 rounded-full bg-border-strong" />
                <span className="sr-only">{expanded ? "Collapse inspector" : "Expand inspector"}</span>
              </button>
            )}
            {inspector}
          </aside>
        )}
      </div>}
    </div>
  );
}
