"use client";

import { useEffect, useMemo, useRef, useState, useSyncExternalStore } from "react";
import Link from "next/link";
import { useRouter, useSearchParams } from "next/navigation";
import { ChevronLeft, ChevronRight, CircleX, Map, Search } from "lucide-react";
import { ArchiveIllustration } from "@/components/archive-illustration";
import { KindShape } from "@/components/kind-shape";
import { Alert, AlertDescription, AlertTitle } from "@/components/ui/alert";
import { Button } from "@/components/ui/button";
import { Kbd } from "@/components/ui/kbd";
import { ApiError, getGraphNodeSummary, searchEntities } from "@/lib/api";
import { getIdentity } from "@/lib/identity-review";
import { nodeLabelText } from "@/lib/categories";
import {
  addRecent, defaultFocus, entityName, exactAlias, exactMatch, groupResults, highlight, parseRecent, RECENT_KEY,
  type EntityRow, type RecentEntity,
} from "@/lib/graph-landing";
import type { NodeSummary } from "@/lib/graph-layout";
import { graphNavigation } from "@/lib/graph-url-state";
import { cn, errMsg } from "@/lib/utils";

const slug = (title: string) => title.toLowerCase().replace(/\s+/g, "-");
const documentsText = (count: number) => `${count} ${count === 1 ? "document" : "documents"}`;

// Browser storage can be missing or blocked; Recent is then empty.
const readRecent = () => { try { return localStorage.getItem(RECENT_KEY); } catch { return null; } };
const writeRecent = (list: RecentEntity[]) => {
  try { localStorage.setItem(RECENT_KEY, JSON.stringify(list)); } catch { /* Recent is a convenience */ }
};
const subscribeRecent = (change: () => void) => {
  window.addEventListener("storage", change);
  return () => window.removeEventListener("storage", change);
};

/** Put a focused entity first in Recent. */
export const rememberRecent = (entity: RecentEntity) => writeRecent(addRecent(parseRecent(readRecent()), entity));
export const forgetRecent = (id: string) => writeRecent(parseRecent(readRecent()).filter(item => item.id !== id));

// The summary `/graph` fetched to check that the last Recent entity still exists; the view uses it once.
let opened: { id: string; summary: Promise<NodeSummary> } | null = null;
export function focusSummary(id: string) {
  const summary = opened?.id === id ? opened.summary : getGraphNodeSummary(id);
  opened = null;
  return summary;
}

function Marked({ text, query }: { text: string; query: string }) {
  return highlight(text, query).map((part, index) => part.match
    ? <mark key={index} className="rounded-[2px] bg-mark px-px text-on-mark">{part.text}</mark>
    : part.text);
}

/** One entity: kind shape, name, type label (not on phone), an evidence bar and evidence documents. */
function EntityLine({ entity, query = "", alias = null, bar }: { entity: RecentEntity; query?: string; alias?: string | null; bar?: number }) {
  return (
    <>
      <KindShape label={entity.label} bare />
      <span className="truncate copy-14 text-fg">
        <Marked text={entityName(entity)} query={query} />
        {alias && <span className="ml-2 label-12 text-fg-subtle">Also <Marked text={alias} query={query} /></span>}
      </span>
      <span className="w-[104px] truncate label-12 text-fg-subtle max-md:sr-only">{nodeLabelText(entity.label)}</span>
      {bar !== undefined && (
        <span aria-hidden className="hidden h-1 w-14 overflow-hidden rounded-[2px] bg-border md:block">
          <span className="block h-full rounded-r-[2px] bg-accent-solid" style={{ width: `${bar}%` }} />
        </span>
      )}
      <span className="min-w-[84px] whitespace-nowrap text-right label-12 tabular-nums text-fg-muted">{documentsText(entity.documents)}</span>
    </>
  );
}

const lineGrid = (bars = false) => `grid items-center gap-3 grid-cols-[16px_minmax(0,1fr)_auto] ${bars ? "md:grid-cols-[16px_minmax(0,1fr)_auto_56px_auto]" : "md:grid-cols-[16px_minmax(0,1fr)_auto_auto]"}`;

type Group = { title: string; rows: (RecentEntity & { alias?: string | null })[]; bars?: boolean };

/**
 * The graph header's entity search: grouped typeahead after 2 characters; with focus and no text, Recent and
 * Most connected. `/` focuses it. A choice opens that entity in the current view.
 */
export function GraphSearch({ className, onFind }: { className?: string; onFind?: (id: string) => void }) {
  const router = useRouter();
  const params = useSearchParams();
  const initialQuery = params.get("q") ?? "";
  const input = useRef<HTMLInputElement>(null);
  const [query, setQuery] = useState(initialQuery);
  // Back and Forward can change `q` without a new focus; the box follows the address.
  const [shownQuery, setShownQuery] = useState(initialQuery);
  const [offsets, setOffsets] = useState<number[]>([0]);
  if (shownQuery !== initialQuery) {
    setShownQuery(initialQuery);
    setQuery(initialQuery);
    setOffsets([0]);
  }
  const offset = offsets[offsets.length - 1];
  const [results, setResults] = useState<{ query: string; offset: number; rows: EntityRow[]; next: number | null } | null>(null);
  const [searchError, setSearchError] = useState<{ query: string; offset: number; message: string } | null>(null);
  const [closed, setClosed] = useState(true);
  const [active, setActive] = useState(0);
  const [retry, setRetry] = useState(0);
  const [top, setTop] = useState<EntityRow[] | null>(null);
  const [topError, setTopError] = useState<string | null>(null);
  const [topAttempt, setTopAttempt] = useState(0);
  const recentText = useSyncExternalStore(subscribeRecent, readRecent, () => null);
  const recent = useMemo(() => parseRecent(recentText), [recentText]);
  const search = query.trim();
  const browsing = !closed && !query;

  useEffect(() => {
    if (!browsing || top) return;
    const controller = new AbortController();
    const { signal } = controller;
    searchEntities("", 10, signal)
      .then(data => { if (!signal.aborted) setTop(data.rows); })
      .catch(error => { if (!signal.aborted) setTopError(errMsg(error, "Request failed.")); });
    return () => controller.abort();
  }, [browsing, top, topAttempt]);

  useEffect(() => {
    if (search.length < 2 || closed) return;
    const controller = new AbortController();
    const { signal } = controller;
    const timer = setTimeout(() => {
      searchEntities(search, 8, signal, offset)
        .then(({ rows, next }) => { if (!signal.aborted) setResults({ query: search, offset, rows, next }); })
        .catch(error => { if (!signal.aborted) setSearchError({ query: search, offset, message: errMsg(error, "Request failed.") }); });
    }, offset ? 0 : 150);
    return () => { controller.abort(); clearTimeout(timer); };
  }, [search, offset, retry, closed]);

  // `/graph?q=` opens with its results showing.
  useEffect(() => { if (initialQuery.trim()) input.current?.focus(); }, [initialQuery]);
  useEffect(() => {
    const onKey = (event: KeyboardEvent) => {
      const target = event.target as HTMLElement;
      if (event.key !== "/" || event.ctrlKey || event.metaKey || event.altKey || event.defaultPrevented
        || target.closest('[role="dialog"], [role="alertdialog"]') || target.isContentEditable
        || ["INPUT", "TEXTAREA", "SELECT"].includes(target.tagName)) return;
      event.preventDefault();
      input.current?.focus();
    };
    document.addEventListener("keydown", onKey);
    return () => document.removeEventListener("keydown", onKey);
  }, []);

  const page = results?.query === search && results.offset === offset ? results : null;
  const shown = page?.rows ?? null;
  const failed = searchError?.query === search && searchError.offset === offset && !shown ? searchError.message : null;
  const changePage = (next: number | null) => {
    setOffsets(next === null ? offsets.slice(0, -1) : [...offsets, next]);
    setActive(0);
    input.current?.focus({ preventScroll: true });
  };
  const groups: Group[] = useMemo(() => browsing
    ? [{ title: "Recent", rows: recent }, { title: "Most connected", rows: top ?? [], bars: true }].filter(group => group.rows.length)
    : groupResults(shown ?? []), [browsing, recent, top, shown]);
  const options = groups.flatMap(group => group.rows);
  const typing = !closed && search.length >= 2 && (shown !== null || failed !== null);
  const open = browsing || typing;
  const choose = (row: RecentEntity) => {
    const current = new URLSearchParams(params);
    current.delete("q");
    // In Paths the choice becomes the start of the path, as "Path from here" does.
    if (current.get("view") === "path") current.set("a", row.id);
    if (onFind) onFind(row.id);
    else router.push(graphNavigation(current, { focus: row.id }).href, { scroll: false });
    setActive(0);
    setClosed(true);
    setOffsets([0]);
    setQuery("");
    input.current?.blur();
  };
  const activeId = open && options[active] ? `graph-option-${active}` : undefined;
  useEffect(() => {
    if (activeId) document.getElementById(activeId)?.scrollIntoView({ block: "nearest" });
  }, [activeId]);
  const searchKeys = (event: React.KeyboardEvent<HTMLElement>) => {
    if (event.nativeEvent.isComposing || event.currentTarget !== event.target) return;
    const list = event.currentTarget !== input.current;
    if (event.key === "Escape") {
      // Escape closes the list here; it does not reach the graph's own Escape handling.
      if (open) { event.preventDefault(); event.stopPropagation(); }
      if (list) input.current?.focus({ preventScroll: true });
      setClosed(true);
    } else if (typing && event.key === "PageDown" && page?.next != null) {
      event.preventDefault();
      changePage(page.next);
    } else if (typing && event.key === "PageUp" && offset > 0) {
      event.preventDefault();
      changePage(null);
    } else if (list && (event.key === "Home" || event.key === "End")) {
      event.preventDefault();
      setActive(event.key === "Home" ? 0 : options.length - 1);
    } else if (["ArrowDown", "ArrowUp"].includes(event.key)) {
      event.preventDefault();
      setClosed(false);
      if (options.length && open) setActive((active + (event.key === "ArrowDown" ? 1 : -1) + options.length) % options.length);
    } else if (event.key === "Enter" && open && options[active]) {
      event.preventDefault();
      choose(options[active]);
    }
  };
  const most = Math.max(1, ...(top ?? []).map(entity => entity.documents));

  return (
    <div className={cn("lg:relative", className)} onFocus={() => setClosed(false)}
      onBlur={event => { if (!event.currentTarget.contains(event.relatedTarget)) setClosed(true); }}>
      <label className="flex h-11 items-center gap-2.5 rounded-(--r-ctl) border border-border-strong bg-background pl-3 pr-1.5 text-fg-muted transition-colors focus-within:border-fg-subtle focus-within:outline-2 focus-within:outline-offset-2 focus-within:outline-ring md:h-10">
        <Search aria-hidden className="size-4 shrink-0" strokeWidth={1.75} />
        <span className="sr-only">Search entities</span>
        <input ref={input} type="search" value={query} autoComplete="off" spellCheck={false} placeholder="Search entities"
          role="combobox" aria-autocomplete="list" aria-expanded={open} aria-controls={open ? "graph-results" : undefined}
          aria-activedescendant={activeId}
          className="min-w-0 flex-1 bg-transparent text-base text-fg outline-none focus-visible:outline-none! placeholder:text-fg-subtle md:text-sm [&::-webkit-search-cancel-button]:hidden"
          onChange={event => { setQuery(event.target.value); setActive(0); setOffsets([0]); setClosed(false); }}
          onKeyDown={searchKeys} />
        <Kbd aria-hidden className="hidden lg:inline-flex">/</Kbd>
      </label>
      {open && (
        <div className="absolute inset-x-2 top-[calc(100%+4px)] z-40 max-h-[min(560px,calc(100dvh-140px))] overflow-y-auto rounded-(--r-panel) border border-border bg-overlay px-2 pb-2 pt-1 shadow-(--shadow-overlay) lg:inset-x-auto lg:left-0 lg:top-[calc(100%+6px)] lg:w-[520px]">
          <div id="graph-results" role={options.length ? "listbox" : undefined}
            tabIndex={options.length ? 0 : undefined} aria-activedescendant={activeId} onKeyDown={searchKeys}
            aria-label={options.length ? (browsing ? "Recent and most connected entities" : `${options.length} results`) : undefined}>
          {failed ? (
            <Alert variant="destructive" className="my-1">
              <CircleX aria-hidden strokeWidth={1.75} />
              <AlertTitle>The search failed.</AlertTitle>
              <AlertDescription>
                <p>{failed}</p>
                <Button size="sm" variant="outline" className="mt-1" onMouseDown={event => event.preventDefault()}
                  onClick={() => { setSearchError(null); setRetry(value => value + 1); }}>Retry</Button>
              </AlertDescription>
            </Alert>
          ) : options.length || browsing ? groups.map(group => (
            <div key={group.title} role="group" aria-labelledby={`graph-group-${slug(group.title)}`}>
              <p id={`graph-group-${slug(group.title)}`} aria-hidden className="px-2 pb-1 pt-3 label-12 text-fg-subtle">{group.title}</p>
              {group.rows.map(row => {
                const index = options.indexOf(row);
                return (
                  <div key={row.id} id={`graph-option-${index}`} role="option" aria-selected={index === active}
                    className={`${lineGrid(group.bars)} h-12 scroll-mb-12 cursor-pointer rounded-(--r-ctl) px-2 md:h-10 ${index === active ? "bg-raised shadow-[inset_0_0_0_1px_var(--border-strong)] [:root:not(.dark)_&]:bg-accent-bg" : ""}`}
                    onMouseDown={event => event.preventDefault()} onMouseMove={() => setActive(index)} onClick={() => choose(row)}>
                    <EntityLine entity={row} query={browsing ? "" : search} alias={row.alias}
                      bar={group.bars ? Math.round((row.documents / most) * 100) : undefined} />
                  </div>
                );
              })}
            </div>
          )) : (
            <div role="status" className="px-2 py-3 copy-14 text-fg-muted">
              <span>{offset ? "No further matches." : `No match for ‘${search}’.`}</span>{" "}
              <Link href={`/documents?q=${encodeURIComponent(search)}`} onMouseDown={event => event.preventDefault()}
                className="text-fg underline decoration-border-strong underline-offset-4 hover:decoration-fg">
                Search documents instead
              </Link>
            </div>
          )}
          </div>
          {typing && (offset > 0 || page?.next != null) && (
            <div className="sticky bottom-0 mt-1 flex items-center justify-between gap-2 border-t border-border bg-overlay pt-2">
              <Button type="button" variant="ghost" size="sm" disabled={!offset} aria-label="Previous matches"
                onClick={() => changePage(null)}><ChevronLeft aria-hidden /> Previous</Button>
              <span role="status" className="label-12 tabular-nums text-fg-muted">Page {offsets.length}</span>
              <Button type="button" variant="ghost" size="sm" disabled={page?.next == null} aria-label="Next matches"
                onClick={() => { if (page?.next != null) changePage(page.next); }}>Next <ChevronRight aria-hidden /></Button>
            </div>
          )}
          {browsing && (topError ? (
            <Alert variant="destructive" className="mt-2">
              <CircleX aria-hidden strokeWidth={1.75} />
              <AlertTitle>The most connected entities could not be loaded.</AlertTitle>
              <AlertDescription>
                <p>{topError}</p>
                <Button size="sm" variant="outline" className="mt-1" onMouseDown={event => event.preventDefault()}
                  onClick={() => { setTopError(null); setTopAttempt(value => value + 1); }}>Retry</Button>
              </AlertDescription>
            </Alert>
          ) : !top ? <p role="status" className="px-2 pb-1 pt-3 copy-14 text-fg-muted">Loading the most connected entities…</p>
            : top.length ? <p className="px-2 pt-2 label-12 text-fg-subtle">Ranked by evidence documents. Your own entity is left out.</p>
            : !recent.length && <p className="px-2 pt-3 copy-14 text-fg-muted">No entities yet.</p>)}
        </div>
      )}
    </div>
  );
}

/** The graph page header: title, entity search, then the view controls on the right. */
export function GraphHeader({ controls, action, children, onFind }: { controls?: React.ReactNode; action?: React.ReactNode; children?: React.ReactNode; onFind?: (id: string) => void }) {
  const previewLink = useSearchParams().get("view") !== "overview" && (
    <Link href="/graph?view=overview" className="inline-flex min-h-11 items-center justify-center gap-2 rounded-md text-center label-13 font-medium text-ink underline-offset-4 hover:underline md:min-h-6">
      <Map aria-hidden className="hidden size-4 md:block" />Preview archive map
    </Link>
  );
  return (
    <div className="graph-toolbar shrink-0">
      <header className="relative shrink-0 border-b bg-surface px-4 py-1 md:px-5 md:py-2.5 xl:px-6 xl:pt-4 [@media(max-height:500px)]:py-1">
        <div className="flex items-center gap-3 lg:gap-5">
          <h1 className="page-title">Graph</h1>
          <GraphSearch onFind={onFind} className="min-w-0 flex-1 md:max-w-[340px]" />
          {action}
          {controls && <div className="ml-auto flex shrink-0 items-center gap-3 max-md:hidden">{controls}</div>}
        </div>
        <div className="flex items-center justify-between gap-3 md:mt-1.5 [@media(max-height:500px)]:mt-0">
          {children}
          {previewLink && <div className={controls ? "ml-auto hidden shrink-0 md:block" : "shrink-0"}>{previewLink}</div>}
        </div>
      </header>
      {controls && <div className="flex min-h-14 shrink-0 items-center justify-between gap-1 border-b bg-surface px-4 max-[365px]:px-2 md:hidden [&_button]:gap-1 [&_button:has(>svg)]:px-1.5">
        {controls}
        {previewLink}
      </div>}
    </div>
  );
}

const focusUrl = (id: string, query: string) =>
  `/graph?${new URLSearchParams(query ? { focus: id, q: query } : { focus: id })}`;

/**
 * `/graph` without a focus opens a graph at once: the last entity in Recent if it still exists, else the owner,
 * else the first Most connected. The chosen focus replaces the address, so Back leaves the Graph page.
 * `?q=` with exactly one equal name opens that entity; other text stays in the address and shows its results.
 */
export function GraphOpener({ query }: { query: string }) {
  const router = useRouter();
  const [state, setState] = useState<{ error: string } | "empty" | null>(null);
  const [attempt, setAttempt] = useState(0);

  useEffect(() => {
    const controller = new AbortController();
    const { signal } = controller;
    const text = query.trim();
    const open = (id: string, summary?: Promise<NodeSummary>, keepQuery = true) => {
      if (signal.aborted) return;
      if (summary) opened = { id, summary };
      router.replace(focusUrl(id, keepQuery ? text : ""), { scroll: false });
    };
    (async () => {
      if (text.length >= 2) {
        // Only the primary spelling and confirmed aliases can open directly.
        const page = await searchEntities(text, 2, signal);
        const match = exactMatch(page.rows, text, page.next !== null);
        if (match) return open(match.id, undefined, false);
        const alias = exactAlias(page.rows, text, page.next !== null);
        if (alias) {
          const review = await getIdentity(alias.id, signal).catch(() => null);
          if (signal.aborted) return;
          if (review?.aliases.some(row => (row.status === "confirmed" || row.status === "spelling") && [row.name, ...row.forms].some(
            name => name.trim().toLowerCase() === text.toLowerCase()))) return open(alias.id, undefined, false);
        }
      }
      const last = parseRecent(readRecent())[0];
      if (last) {
        const summary = getGraphNodeSummary(last.id);
        try {
          await summary;
          return open(last.id, summary);
        } catch (error) {
          // Another failure is the view's to show, with its Retry.
          if (!(error instanceof ApiError && error.status === 404)) return open(last.id, summary);
          forgetRecent(last.id);
        }
      }
      const data = await searchEntities("", 1, signal);
      const id = defaultFocus(data.owner, data.rows);
      if (id) open(id);
      else if (!signal.aborted) setState("empty");
    })().catch(error => { if (!signal.aborted) setState({ error: errMsg(error, "Request failed.") }); });
    return () => controller.abort();
  }, [query, attempt, router]);

  return (
    <div className="flex h-full min-h-0 flex-col bg-background">
      <GraphHeader />
      <div className="flex flex-1 items-center justify-center px-4 pb-16">
        {state === "empty" ? (
          <div className="max-w-[44ch] text-center">
            <ArchiveIllustration className="mx-auto mb-4 w-72 max-w-full" />
            <p className="page-title text-fg">No entities yet.</p>
            <p className="mt-2 copy-14 text-fg-muted">The graph fills in as documents are read. Run a sync, then come back.</p>
            <Button asChild className="mt-4"><Link href="/">Open Status</Link></Button>
          </div>
        ) : state ? (
          <Alert variant="destructive" className="max-w-lg">
            <CircleX aria-hidden strokeWidth={1.75} />
            <AlertTitle>The graph could not be opened.</AlertTitle>
            <AlertDescription>
              <p>{state.error}</p>
              <Button size="sm" variant="outline" className="mt-1" onClick={() => { setState(null); setAttempt(value => value + 1); }}>Retry</Button>
            </AlertDescription>
          </Alert>
        ) : <p role="status" className="copy-14 text-fg-muted">Opening the graph…</p>}
      </div>
    </div>
  );
}
