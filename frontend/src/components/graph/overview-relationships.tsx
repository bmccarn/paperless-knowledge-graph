"use client";

import { useEffect, useMemo, useState } from "react";
import { ArrowRight, ChevronDown, ChevronRight, Loader2, X } from "lucide-react";
import { KindShape } from "@/components/kind-shape";
import { Alert, AlertDescription } from "@/components/ui/alert";
import { Button } from "@/components/ui/button";
import { getGraphMentions, getGraphRelationships, type ArchiveMention, type ArchiveRelationship, type MentionPage, type RelationshipPage } from "@/lib/api";
import { displayName } from "@/lib/graph-encoding";
import { plural, typeWords } from "@/lib/graph-inspector";
import { errMsg } from "@/lib/utils";
import { LinkEvidence } from "./link-evidence";

const PAGE = "100";
const SUPPORT = { supported: "Supported", mixed: "Mixed", inferred: "Inferred" } as const;

type Request = { key: string; after: string; previous: RelationshipPage[]; attempt: number };
type Result = { id: string; pages: RelationshipPage[]; error: string | null };
const NONE: RelationshipPage[] = [];

/**
 * Pages of `GET /graph/relationships` for one query, loaded in order. A failed page keeps the pages before it and
 * offers a retry of that page; until the first page arrives, nothing is counted.
 */
function useRelationshipPages(params: Record<string, string>) {
  const key = JSON.stringify(params);
  const [request, setRequest] = useState<Request | null>(null);
  const [result, setResult] = useState<Result | null>(null);
  // A new query starts again at its first page.
  const current = request?.key === key ? request : null;
  const id = JSON.stringify([key, current?.after ?? "", current?.attempt ?? 0]);
  useEffect(() => {
    let live = true;
    const previous = current?.previous ?? NONE;
    getGraphRelationships({ ...JSON.parse(key), limit: PAGE, ...(current?.after ? { after: current.after } : {}) }).then(
      page => { if (live) setResult({ id, pages: [...previous, page], error: null }); },
      error => { if (live) setResult({ id, pages: previous, error: errMsg(error, "Request failed.") }); });
    return () => { live = false; };
  }, [key, current, id]);
  const done = result?.id === id ? result : null;
  const pages = done?.pages ?? current?.previous ?? NONE;
  const last = pages.at(-1);
  const relationships = useMemo(() => pages.flatMap(page => page.relationships), [pages]);
  const nodes = useMemo(() => Object.assign({}, ...pages.map(page => page.nodes)) as RelationshipPage["nodes"], [pages]);
  const documents = useMemo(() => Object.assign({}, ...pages.map(page => page.documents)) as RelationshipPage["documents"], [pages]);
  return {
    relationships, nodes, documents, loading: !done, error: done?.error ?? null, total: last?.total ?? null,
    more: last?.next ? () => setRequest({ key, after: last.next!, previous: pages, attempt: 0 }) : null,
    retry: () => setRequest({ key, after: current?.after ?? "", previous: current?.previous ?? NONE, attempt: (current?.attempt ?? 0) + 1 }),
  };
}

/** The largest page the route serves. */
const MATCH_PAGE = "1000";
/** When the archive changes this many times in one load, loading stops with an error until Retry. */
const RESTARTS = 3;

/** One load of the matches for one query. `after` is the cursor being fetched; null while idle. */
type Run<P> = { key: string; token: object; pages: P[]; all: boolean; after: string | null; attempt: number; error: string | null; restarts: number };
const fresh = <P,>(key: string, all = false, restarts = 0): Run<P> => ({ key, token: {}, pages: [], all, after: key === "null" ? null : "", attempt: 0, error: null, restarts });

type MatchPage = { version: string; total: number; next: string | null; nodes: RelationshipPage["nodes"] };
/** A paged route and the rows of its pages. */
type Source<P extends MatchPage, T extends { key: string }> = { load: (params: Record<string, string>) => Promise<P>; rows: (page: P) => T[] };
export const RELATIONSHIP_PAGES: Source<RelationshipPage, ArchiveRelationship> = { load: getGraphRelationships, rows: page => page.relationships };
export const MENTION_PAGES: Source<MentionPage, ArchiveMention> = { load: getGraphMentions, rows: page => page.mentions };

/**
 * Every row of a paged route that matches the filters, page by page, for the map's counts. The first page loads at once;
 * `more` loads one more and `all` loads the rest. A failed page keeps the pages before it, and Retry asks for that page again.
 * A new query starts a new run and drops any page the old one still waits for; null params load nothing, and `allPages`
 * loads every page from the start. A page from a
 * changed archive (another `version` or filtered total, or a last page that leaves the count short of the total) starts the
 * run again from its first page, so the load is never complete across two archives.
 */
export function useMatches<P extends MatchPage, T extends { key: string }>(params: Record<string, string> | null, source: Source<P, T>, allPages = false) {
  const key = JSON.stringify(params);
  const start = useMemo(() => fresh<P>(key, allPages), [key, allPages]);
  const [stored, setRun] = useState<Run<P> | null>(null);
  // A new query drops the old run, so returning to a query (a layer shown again) reads its pages afresh.
  const [query, setQuery] = useState(key);
  if (query !== key) { setQuery(key); setRun(null); }
  const run = stored?.key === key ? stored : start;
  const { token, after, attempt, error } = run;
  const { load, rows } = source;
  useEffect(() => {
    if (after === null || error) return;
    let live = true;
    // Only the run and cursor that asked may take the page.
    const apply = (change: (current: Run<P>) => Run<P>) => setRun(previous => {
      const current = previous?.key === key ? previous : start;
      return live && current.token === token && current.after === after ? change(current) : previous;
    });
    load({ ...JSON.parse(key), limit: MATCH_PAGE, ...(after ? { after } : {}) }).then(
      page => apply(current => {
        const first = current.pages[0];
        // A last page whose run holds another count than its total also read across a change, so it restarts too.
        const short = !page.next && new Set([...current.pages, page].flatMap(item => rows(item).map(r => r.key))).size !== page.total;
        if (short || (first && (page.version !== first.version || page.total !== first.total)))
          return current.restarts + 1 >= RESTARTS
            ? { ...fresh<P>(key, current.all, current.restarts + 1), after: null, error: "The archive kept changing while the matches loaded." }
            : fresh<P>(key, current.all, current.restarts + 1);
        return { ...current, pages: [...current.pages, page], after: current.all && page.next ? page.next : null };
      }),
      failure => apply(current => ({ ...current, error: errMsg(failure, "Request failed.") })));
    return () => { live = false; };
  }, [key, start, token, after, attempt, error, load, rows]);
  const last = run.pages.at(-1);
  // Keys are unique across the pages of one run; should a page ever repeat one, the first copy counts.
  const items = useMemo(() => {
    const seen = new Map<string, T>();
    for (const page of run.pages) for (const item of rows(page)) if (!seen.has(item.key)) seen.set(item.key, item);
    return [...seen.values()];
  }, [run.pages, rows]);
  const nodes = useMemo(() => Object.assign({}, ...run.pages.map(page => page.nodes)) as RelationshipPage["nodes"], [run.pages]);
  const next = last?.next ?? null;
  return {
    items, nodes, total: run.pages[0]?.total ?? null, loading: run.after !== null && !run.error, error: run.error,
    restarts: run.restarts, complete: !!last && !next && !run.error && run.after === null && items.length === last.total,
    more: next && run.after === null && !run.error ? () => setRun({ ...run, after: next }) : null,
    all: () => setRun(run.after === null && !run.error && next ? { ...run, all: true, after: next } : { ...run, all: true }),
    /** Asks again for the page that failed; `all` then also loads the rest. */
    retry: (all = run.all) => setRun(run.restarts >= RESTARTS ? fresh<P>(key, all) : { ...run, all, error: null, attempt: run.attempt + 1 }),
  };
}

const nodeName = (nodes: RelationshipPage["nodes"], id: string) => nodes[id] ? displayName(nodes[id].name, id, nodes[id].label) : id;

/** "Load 100 more", or the retry for a failed page; the loaded rows stay either way. */
function Paging({ state, noun }: { state: Pick<ReturnType<typeof useRelationshipPages>, "loading" | "error" | "more" | "retry" | "relationships" | "total">; noun: string }) {
  const { loading, error, more, retry, relationships, total } = state;
  return <>
    {error && (
      <Alert variant="destructive" className="mt-3">
        <AlertDescription className="flex flex-wrap items-center justify-between gap-2">
          {relationships.length && total !== null
            ? `More ${noun} did not load: ${relationships.length.toLocaleString("en-US")} loaded, ${(total - relationships.length).toLocaleString("en-US")} remaining.`
            : `The ${noun} did not load.`} {error}
          <Button size="xs" variant="outline" onClick={() => retry()}>Retry</Button>
        </AlertDescription>
      </Alert>
    )}
    {loading && <p role="status" className="mt-3 flex items-center gap-2 label-13 text-fg-muted"><Loader2 aria-hidden className="size-4 animate-spin" />Loading {noun}</p>}
    {!loading && !error && more && total !== null && (
      <Button variant="outline" size="sm" className="mt-3" onClick={more}>Load more ({relationships.length.toLocaleString("en-US")} of {total.toLocaleString("en-US")})</Button>
    )}
  </>;
}

/** An entity's relationships, one row per neighbor with its count; a row opens the pair. */
export function EntityRelationships({ entity, params, onSelectPair }: {
  entity: string; params: Record<string, string>; onSelectPair: (a: string, b: string) => void;
}) {
  const state = useRelationshipPages({ ...params, entity });
  const neighbors = useMemo(() => {
    const rows = new Map<string, ArchiveRelationship[]>();
    for (const item of state.relationships) {
      const other = item.source === entity ? item.target : item.source;
      rows.set(other, [...(rows.get(other) ?? []), item]);
    }
    return [...rows];
  }, [state.relationships, entity]);
  return (
    <section aria-label="Relationships" className="mt-6">
      <h3 className="mb-2 label-13 font-semibold text-fg">
        Relationships{state.total !== null && <> <span className="ml-1 font-normal tabular-nums text-fg-muted">{state.total.toLocaleString("en-US")}</span></>}
      </h3>
      {!state.loading && !state.error && state.total === 0 && <p className="label-13 text-fg-muted">No relationship matches the filters.</p>}
      <ul aria-label="Relationships by neighbor">
        {neighbors.map(([other, items]) => (
          <li key={other}>
            <button type="button" onClick={() => onSelectPair(entity, other)}
              className="grid w-full grid-cols-[16px_minmax(0,1fr)_auto] items-center gap-x-2.5 rounded-md px-2 py-1.5 text-left hover:bg-raised">
              <KindShape label={state.nodes[other]?.label ?? ""} bare />
              <span className="truncate label-13 text-fg">{nodeName(state.nodes, other)}</span>
              {/* Until the last page arrives, a later page can add to a neighbor's count. */}
              <span className="label-12 tabular-nums text-fg-muted">{plural(items.length, "relationship")}{state.more ? " loaded" : ""}</span>
              <span className="col-start-2 truncate label-12 text-fg-subtle">{items.map(item => typeWords(item.type)).join(" · ")}</span>
            </button>
          </li>))}
      </ul>
      <Paging state={state} noun="relationships" />
    </section>
  );
}

/** One relationship between the pair: its direction, type, support and documents; its evidence on request. */
function RelationshipRow({ item, nodes, documents }: { item: ArchiveRelationship; nodes: RelationshipPage["nodes"]; documents: RelationshipPage["documents"] }) {
  const [open, setOpen] = useState(false);
  const [from, to] = [nodeName(nodes, item.source), nodeName(nodes, item.target)];
  const documentCount = new Set(item.records.map(record => record.doc_id)).size;
  return (
    <li className="border-b border-border py-3" data-key={item.key}>
      <p className="flex flex-wrap items-center gap-x-1.5 label-13 text-fg">
        <span>{from}</span><ArrowRight aria-label="to" className="size-3.5 text-fg-muted" /><span>{to}</span>
      </p>
      <p className="mt-0.5 font-(family-name:--font-geist-serif-regular) text-base leading-6 text-fg">{typeWords(item.type)}</p>
      <p className="mt-1 flex flex-wrap gap-x-3 label-12 tabular-nums text-fg-muted">
        <span className="font-semibold text-fg">{SUPPORT[item.support_state]}</span>
        {item.support_state === "mixed" && <span>Stated in {item.stated_count}, inferred in {item.inferred_count}</span>}
        <span>{plural(documentCount, "document")}</span>
      </p>
      {documentCount > 0 && (
        <Button variant="link" size="xs" className="mt-1 px-0" aria-expanded={open} onClick={() => setOpen(value => !value)}>
          {open ? <ChevronDown /> : <ChevronRight />}{open ? "Hide evidence" : "Show evidence"}<span className="sr-only"> for {from} {typeWords(item.type).toLowerCase()} {to}</span>
        </Button>
      )}
      {open && <LinkEvidence link={item} documents={documents} names={[from, to]} />}
    </li>
  );
}

/** A line between two entities: every relationship in both directions, each with its own type, support and evidence. */
export function PairPanel({ a, b, params, onClose, onSelectNode, nameOf }: {
  a: string; b: string; params: Record<string, string>; onClose: () => void; onSelectNode: (id: string) => void; nameOf: (id: string) => string;
}) {
  const state = useRelationshipPages({ ...params, entity: a, neighbor: b });
  // A page with no matches names no entities; the map still does.
  const name = (id: string) => state.nodes[id] ? nodeName(state.nodes, id) : nameOf(id);
  return (
    <div className="relative px-4 pb-8 pt-5 md:px-6 md:pt-6" role="region" aria-label="Inspector: relationships">
      <p className="label-13 text-fg-muted">Relationships between two entities</p>
      <Button variant="ghost" size="icon-sm" aria-label="Clear selection" onClick={onClose} className="absolute right-2 top-2 md:right-4 md:top-4"><X /></Button>
      <h2 className="mt-3 flex flex-wrap items-baseline gap-x-2 font-(family-name:--font-geist-serif-regular) text-[22px] leading-7 text-fg">
        {[a, b].map((id, index) => (
          <span key={id} className="contents">
            {index > 0 && <span className="font-sans label-13 text-fg-muted">and</span>}
            <button type="button" className="text-left underline-offset-4 hover:underline" onClick={() => onSelectNode(id)}>{name(id)}</button>
          </span>))}
      </h2>
      {state.total !== null && (
        <p className="mt-2 copy-14 tabular-nums text-fg-muted">
          {state.total ? `${state.total.toLocaleString("en-US")} ${state.total === 1 ? "relationship matches" : "relationships match"} the filters. Each type and direction counts once, however many documents support it.`
            : "No relationship between them matches the filters."}
        </p>
      )}
      <ul aria-label="Individual relationships" className="mt-3 border-t border-border">
        {state.relationships.map(item => <RelationshipRow key={item.key} item={item} nodes={state.nodes} documents={state.documents} />)}
      </ul>
      <Paging state={state} noun="relationships" />
    </div>
  );
}

/** Matches the map draws no line for at this density, listed 100 at a time; a row opens its pair. */
export function OmittedPanel({ matches, omitted, nameOf, onSelectPair, onClose }: {
  matches: ReturnType<typeof useMatches<RelationshipPage, ArchiveRelationship>>; omitted: ArchiveRelationship[]; nameOf: (id: string) => string;
  onSelectPair: (a: string, b: string) => void; onClose: () => void;
}) {
  const [shown, setShown] = useState(Number(PAGE));
  const name = (id: string) => matches.nodes[id] ? nodeName(matches.nodes, id) : nameOf(id);
  const loaded = matches.items.length;
  return (
    <div className="relative px-4 pb-8 pt-5 md:px-6 md:pt-6" role="region" aria-label="Inspector: omitted relationships">
      <Button variant="ghost" size="icon-sm" aria-label="Close omitted relationships" onClick={onClose} className="absolute right-2 top-2 md:right-4 md:top-4"><X /></Button>
      <h2 className="font-(family-name:--font-geist-serif-regular) text-[22px] leading-7 text-fg">Omitted relationships</h2>
      <p className="mt-2 copy-14 tabular-nums text-fg-muted">
        {`${omitted.length.toLocaleString("en-US")} loaded ${omitted.length === 1 ? "match has" : "matches have"} no line on the map at this density.`}
        {matches.total !== null && matches.total > loaded && ` ${(matches.total - loaded).toLocaleString("en-US")} more not loaded yet.`}
      </p>
      <ul aria-label="Omitted relationships" className="mt-3 border-t border-border">
        {omitted.slice(0, shown).map(item => (
          <li key={item.key} className="border-b border-border">
            <button type="button" data-key={item.key} onClick={() => onSelectPair(item.source, item.target)} className="grid w-full gap-0.5 py-2 text-left hover:bg-raised">
              <span className="flex flex-wrap items-center gap-x-1.5 label-13 text-fg">
                <span>{name(item.source)}</span><ArrowRight aria-label="to" className="size-3.5 text-fg-muted" /><span>{name(item.target)}</span>
              </span>
              <span className="label-12 text-fg-muted">{typeWords(item.type)} · {SUPPORT[item.support_state]}</span>
            </button>
          </li>))}
      </ul>
      {shown < omitted.length
        ? <Button variant="outline" size="sm" className="mt-3" onClick={() => setShown(value => value + Number(PAGE))}>Show more ({shown.toLocaleString("en-US")} of {omitted.length.toLocaleString("en-US")})</Button>
        : <Paging state={{ ...matches, relationships: matches.items }} noun="matches" />}
    </div>
  );
}
