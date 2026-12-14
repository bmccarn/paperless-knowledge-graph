"use client";

import { useEffect, useRef, useState } from "react";
import { useRouter } from "next/navigation";
import { ArrowUpRight, FileText, History, PanelsTopLeft, Search } from "lucide-react";
import { KindShape } from "@/components/kind-shape";
import { nodeLabelText } from "@/lib/categories";
import { apiFetch, getDocuments, searchEntities } from "@/lib/api";
import { Button } from "@/components/ui/button";
import { Dialog, DialogContent, DialogTitle, DialogDescription } from "@/components/ui/dialog";
import { Input } from "@/components/ui/input";
import { Kbd } from "@/components/ui/kbd";
import { displayName } from "@/lib/graph-encoding";

const pages = [
  { title: "Ask", href: "/query" },
  { title: "Documents", href: "/documents" },
  { title: "Graph", href: "/graph" },
  { title: "Entities", href: "/entities/review" },
  { title: "Status", href: "/" },
  { title: "Hubs", href: "/hubs" },
  { title: "Logs", href: "/debug" },
];
type Row = { title: string; href: string; label?: string };
type Group = { title: string; rows: Row[]; failed?: boolean };

async function findEntities(query: string, signal: AbortSignal): Promise<Row[]> {
  const { rows } = await searchEntities(query, 5, signal);
  return rows.map(row => ({ label: row.label, title: displayName(row.name, row.id, row.label),
    href: `/graph?focus=${encodeURIComponent(row.id)}` }));
}

async function findConversations(query: string, signal: AbortSignal): Promise<Row[]> {
  const rows: Row[] = [];
  const needle = query.toLocaleLowerCase();
  for (let offset = 0; rows.length < 5 && !signal.aborted; offset += 50) {
    const conversations: { id: string; title: string }[] = await apiFetch(`/conversations?limit=50&offset=${offset}`, { signal });
    rows.push(...conversations.filter(row => row.title.toLocaleLowerCase().includes(needle))
      .map(row => ({ title: row.title, href: `/query?conversation=${encodeURIComponent(row.id)}` })));
    if (conversations.length < 50) break;
  }
  return rows.slice(0, 5);
}

export function CommandPalette({ open, onOpenChange, returnFocus }: {
  open: boolean; onOpenChange: (open: boolean) => void; returnFocus: () => void;
}) {
  const router = useRouter();
  const [query, setQuery] = useState("");
  const [groups, setGroups] = useState<Group[]>([]);
  const [loading, setLoading] = useState(false);
  const [activeRow, setActiveRow] = useState<Row | null>(null);
  const [retry, setRetry] = useState(0);
  const list = useRef<HTMLDivElement>(null);
  const rows = groups.flatMap(group => group.rows);
  const active = Math.max(0, rows.indexOf(activeRow!));
  const search = query.trim();

  useEffect(() => {
    if (!open || search.length < 2) return;
    const controller = new AbortController();
    const { signal } = controller;
    const timer = setTimeout(async () => {
      const searches = [
        getDocuments(search, "", 0, 5, "relevance", "desc", "", signal).then(data => data.results.map((node: { properties: { title: string; paperless_id: number } }) => ({
          title: node.properties.title || `Document #${node.properties.paperless_id}`, href: `/documents/${node.properties.paperless_id}`,
        }))),
        findEntities(search, signal),
        findConversations(search, signal),
      ];
      setGroups([
        { title: "Pages", rows: pages.filter(page => page.title.toLocaleLowerCase().includes(search.toLocaleLowerCase())) },
        ...["Documents", "Entities", "Conversations"].map(title => ({ title, rows: [] })),
      ]);
      await Promise.all(searches.map(async (request, index) => {
        let group: Group;
        try { group = { title: ["Documents", "Entities", "Conversations"][index], rows: await request }; }
        catch { group = { title: ["Documents", "Entities", "Conversations"][index], rows: [], failed: true }; }
        if (!signal.aborted) setGroups(groups => groups.map((old, i) => i === index + 1 ? group : old));
      }));
      if (!signal.aborted) setLoading(false);
    }, 150);
    return () => { controller.abort(); clearTimeout(timer); };
  }, [open, search, retry]);

  useEffect(() => { list.current?.querySelector('[aria-selected="true"]')?.scrollIntoView({ block: "nearest" }); }, [active]);

  function choose(row: Row) {
    onOpenChange(false);
    router.push(row.href);
  }

  return <Dialog open={open} onOpenChange={onOpenChange}>
    <DialogContent data-palette className="gap-0 p-0 md:max-w-xl md:p-0" onCloseAutoFocus={event => { event.preventDefault(); returnFocus(); }}>
      <div className="space-y-2 border-b p-4 pr-14">
        <DialogTitle>Search pages and archive</DialogTitle>
        <DialogDescription>Find a page, document, entity or saved conversation.</DialogDescription>
      </div>
      <div className="relative p-4 pb-3">
        <Search aria-hidden className="absolute top-1/2 left-7 size-4 -translate-y-1/2 text-fg-muted" />
        <label htmlFor="palette-query" className="sr-only">Search pages and archive</label>
        <Input id="palette-query" className="h-11 pl-10" role="combobox" aria-autocomplete="list" aria-expanded={rows.length > 0} aria-controls={rows.length ? "palette-results" : undefined}
          aria-activedescendant={rows[active] ? `palette-option-${active}` : undefined}
          placeholder="Type at least 2 characters…" value={query}
          onChange={event => {
            setQuery(event.target.value);
            if (event.target.value.trim() !== search) {
              setGroups([]); setActiveRow(null); setLoading(event.target.value.trim().length >= 2);
            }
          }}
          onKeyDown={event => {
            if (event.nativeEvent.isComposing) return;
            if (["ArrowDown", "ArrowUp"].includes(event.key)) {
              event.preventDefault();
              if (rows.length) setActiveRow(rows[(active + (event.key === "ArrowDown" ? 1 : -1) + rows.length) % rows.length]);
            } else if (event.key === "Enter") {
              event.preventDefault();
              if (rows[active]) choose(rows[active]);
            }
          }} />
      </div>
      <p role="status" className="label-12 px-4 pb-3 text-fg-muted">
        {search.length < 2 ? "Type at least 2 characters to search." : loading ? "Searching…" : `${rows.length} results`}
      </p>
      <div ref={list} id="palette-results" role={rows.length ? "listbox" : undefined} aria-label={rows.length ? "Search results" : undefined} aria-busy={loading}
        className="max-h-[45dvh] overflow-y-auto px-2 pb-2">
        {!loading && search.length >= 2 && groups.length > 0 && !rows.length && !groups.some(group => group.failed)
          && <p className="label-13 px-2 py-2 text-fg-muted">No matches.</p>}
        {groups.filter(group => group.rows.length || group.failed).map(group => <div key={group.title} role={group.rows.length ? "group" : undefined} aria-label={group.rows.length ? group.title : undefined} className="mb-2">
          <p aria-hidden="true" className="label-12 px-2 py-2 text-fg-muted">{group.title}</p>
          {group.rows.map(row => {
            const index = rows.indexOf(row);
            const kind = row.label ? nodeLabelText(row.label) : undefined;
            const ambiguous = group.rows.some(other => other !== row && other.title === row.title);
            const Icon = group.title === "Documents" ? FileText : group.title === "Conversations" ? History : PanelsTopLeft;
            return <div key={`${index}-${row.href}`} id={`palette-option-${index}`} role="option" aria-selected={active === index}
              aria-label={row.title} aria-describedby={kind ? `palette-kind-${index}` : undefined}
              className={`flex min-h-11 cursor-pointer items-center gap-3 rounded-md px-3 py-2.5 label-14 ${active === index ? "bg-accent-bg text-ink" : "hover:bg-raised"}`}
              onMouseDown={event => event.preventDefault()} onMouseMove={() => setActiveRow(row)} onClick={() => choose(row)}>
              {row.label ? <KindShape label={row.label} bare /> : <Icon className="size-4 shrink-0 text-fg-muted" aria-hidden />}
              <span className={`min-w-0 flex-1 [overflow-wrap:anywhere] ${group.title === "Documents" ? "doc-title" : ""}`}>{row.title}</span>
              {kind && <span id={`palette-kind-${index}`} hidden={!ambiguous} className="label-12 text-fg-muted">{kind}</span>}
              {active === index && <ArrowUpRight className="size-4 shrink-0" aria-hidden />}
            </div>;
          })}
          {group.failed && <p className="label-13 px-2 py-1 text-fg-muted">Search unavailable.</p>}
        </div>)}
      </div>
      {groups.some(group => group.failed) && <div role="alert" className="flex items-center justify-between gap-2 border-t p-4">
        <p className="label-13">Some searches failed.</p>
        <Button variant="outline" onClick={() => { setLoading(true); setRetry(value => value + 1); }}>Retry</Button>
      </div>}
      <div className="label-12 flex flex-wrap gap-4 border-t p-4 text-fg-muted">
        <span><Kbd>↑</Kbd> <Kbd>↓</Kbd> Move</span><span><Kbd>Enter</Kbd> Open</span><span><Kbd>Esc</Kbd> Close</span>
      </div>
    </DialogContent>
  </Dialog>;
}

export function PaletteSearchButton({ onClick, className }: { onClick: () => void; className?: string }) {
  return <Button variant="outline" className={className} onClick={onClick} aria-label="Search Ctrl K, pages and archive">
    <Search className="size-4" strokeWidth={1.75} aria-hidden="true" />
    Search <Kbd aria-hidden="true" className="ml-auto hidden md:inline-flex">Ctrl K</Kbd>
  </Button>;
}
