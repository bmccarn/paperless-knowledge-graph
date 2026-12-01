"use client";

import { useEffect, useMemo, useState } from "react";
import { ArrowRight, ChevronDown, ChevronRight, Loader2, X } from "lucide-react";
import { KindShape } from "@/components/kind-shape";
import { Alert, AlertDescription } from "@/components/ui/alert";
import { Button } from "@/components/ui/button";
import { getGraphRelationships, type ArchiveRelationship, type RelationshipPage } from "@/lib/api";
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

const nodeName = (nodes: RelationshipPage["nodes"], id: string) => nodes[id] ? displayName(nodes[id].name, id, nodes[id].label) : id;

/** "Load 100 more", or the retry for a failed page; the loaded rows stay either way. */
function Paging({ state, noun }: { state: ReturnType<typeof useRelationshipPages>; noun: string }) {
  const { loading, error, more, retry, relationships, total } = state;
  return <>
    {error && (
      <Alert variant="destructive" className="mt-3">
        <AlertDescription className="flex flex-wrap items-center justify-between gap-2">
          {relationships.length && total !== null
            ? `More ${noun} did not load: ${relationships.length.toLocaleString("en-US")} loaded, ${(total - relationships.length).toLocaleString("en-US")} remaining.`
            : `The ${noun} did not load.`} {error}
          <Button size="xs" variant="outline" onClick={retry}>Retry</Button>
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
