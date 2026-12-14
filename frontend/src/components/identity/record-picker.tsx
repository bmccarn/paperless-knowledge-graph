"use client";

import { useEffect, useState } from "react";
import { ArrowUpRight, ChevronLeft, ChevronRight, Search, X } from "lucide-react";
import { KindShape } from "@/components/kind-shape";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { findIdentities, type Identity, type Match, type Review } from "@/lib/identity-review";
import { plural } from "@/lib/graph-inspector";
import { errMsg } from "@/lib/utils";

type SearchPage = Awaited<ReturnType<typeof findIdentities>>;

function Results({ query, label, offset, onPage, children }: {
  query: string; label: string; offset: number; onPage: (page: number) => void;
  children: (rows: SearchPage["rows"]) => React.ReactNode;
}) {
  const [page, setPage] = useState<SearchPage>();
  const [error, setError] = useState("");
  useEffect(() => {
    const controller = new AbortController();
    const timer = setTimeout(() => {
      findIdentities(query, label, offset, controller.signal).then(data => {
        if (!controller.signal.aborted) setPage(data);
      }).catch(error => {
        if (!controller.signal.aborted) setError(errMsg(error, "Search failed. Try again."));
      });
    }, 220);
    return () => { clearTimeout(timer); controller.abort(); };
  }, [query, label, offset]);
  if (error) return <p role="alert" className="py-3 text-error">{error}</p>;
  if (!page) return <p role="status" className="py-4 text-fg-muted">Searching…</p>;
  return (
    <>
      {children(page.rows)}
      {(page.more || offset > 0) && (
        <div className="flex items-center justify-between gap-2 pt-3">
          <Button variant="outline" size="sm" disabled={!offset} onClick={() => onPage(offset - 20)}><ChevronLeft />Previous</Button>
          <span className="label-12 tabular-nums">Page {offset / 20 + 1}</span>
          <Button variant="outline" size="sm" disabled={!page.more} onClick={() => onPage(offset + 20)}>Next<ChevronRight /></Button>
        </div>
      )}
    </>
  );
}

type PickerProps =
  | { review?: never; onChoose: (record: Identity) => void; selected?: never; onSelect?: never }
  | { review: Review; onChoose?: never; selected: Match[]; onSelect: (next: Match[]) => void };

export function RecordPicker({ review, onChoose, selected = [], onSelect }: PickerProps) {
  const [query, setQuery] = useState("");
  const [offset, setOffset] = useState(0);
  const [shown, setShown] = useState(12);
  const [onlySelected, setOnlySelected] = useState(false);
  const term = query.trim();
  const ids = new Set(selected.map(row => row.uuid));
  const label = review?.label ?? "";
  const placeholder = review ? "Search for another name" : "Search people, organizations and other entities";
  const renderRows = (results: (Match & { label?: string })[]) => {
    const rows = results.filter(row => row.uuid !== review?.uuid);
    const unchecked = rows.filter(row => !ids.has(row.uuid));
    const canSelect = unchecked.length + selected.length < 200;
    const count = review && !term && !onlySelected ? review.matches.length : rows.length;
    if (!rows.length) return <p role="status" className="py-5 text-fg-muted">
      {onlySelected ? "No additional records selected." : term ? "No other named records on this page." : "No suggestions yet. Search for a different spelling or a former name."}
    </p>;
    return (
      <>
        <div className="flex min-h-11 flex-wrap items-center justify-between gap-x-2 border-b">
          <span className="label-13 font-medium text-fg-muted">
            {onlySelected ? "Selected records" : term ? "Search results" : `Suggestions · ${rows.length} of ${count}`}
          </span>
          {review && !onlySelected && rows.length > 1 && (
            <Button size="sm" variant="link" className="px-0" disabled={!canSelect}
              onClick={() => onSelect(unchecked.length ? [...selected, ...unchecked] : selected.filter(row => !rows.some(r => r.uuid === row.uuid)))}>
              {unchecked.length ? `Select ${unchecked.length} shown` : "Clear shown"}
            </Button>
          )}
        </div>
        <ul className="divide-y">
          {rows.map(row => {
            const description = (
              <>
                <KindShape label={row.label || label} bare />
                <span className="min-w-0 flex-1 [overflow-wrap:anywhere]">
                  <span className="block label-14 text-fg">{row.name}</span>
                  <span className="block label-12 text-fg-muted">
                    {!review && <>{row.label} · </>}{row.reason && <>{row.reason} · </>}
                    {plural(row.documents, "document")}
                    {!!row.shared?.length && <> · {row.shared.length} shared</>}
                    <span className="whitespace-nowrap tabular-nums"> · {row.uuid.slice(-8)}</span>
                  </span>
                </span>
              </>
            );
            return (
              <li key={row.uuid} className="flex items-center gap-2 rounded-md px-2 hover:bg-raised has-[:checked]:bg-accent-bg">
                {review ? (
                  <>
                    <label className="flex min-h-14 min-w-0 flex-1 cursor-pointer items-center gap-3 py-2">
                      <input type="checkbox" className="size-4 shrink-0 accent-[var(--accent-solid)]" checked={ids.has(row.uuid)}
                        disabled={!ids.has(row.uuid) && selected.length >= 199}
                        onChange={event => onSelect(event.target.checked ? [...selected, row] : selected.filter(other => other.uuid !== row.uuid))} />
                      {description}
                    </label>
                    <Button variant="ghost" size="icon-sm" asChild>
                      <a href={`/graph?focus=${encodeURIComponent(row.uuid)}`} target="_blank" rel="noreferrer"
                        aria-label={`Inspect ${row.name} in a new tab`} title="Open graph in a new tab"><ArrowUpRight /></a>
                    </Button>
                  </>
                ) : (
                  <button type="button" className="flex min-h-14 w-full items-center gap-3 py-2 text-left"
                    onClick={() => onChoose({ uuid: row.uuid, label: row.label!, name: row.name })}>
                    {description}<ChevronRight className="size-4 shrink-0 text-fg-muted" aria-hidden />
                  </button>
                )}
              </li>
            );
          })}
        </ul>
        {!term && !onlySelected && shown < count && (
          <Button variant="link" className="px-0" onClick={() => setShown(n => n + 30)}>
            Show {Math.min(count - shown, 30)} more
          </Button>
        )}
      </>
    );
  };
  return (
    <div className="space-y-2 copy-14">
      <div className="relative">
        <Search className="pointer-events-none absolute top-1/2 left-3 size-4 -translate-y-1/2 text-fg-muted" aria-hidden />
        <Input type="search" className="pl-9" aria-label={placeholder} placeholder={placeholder} value={query}
          onChange={event => { setOffset(0); setOnlySelected(false); setQuery(event.target.value); }} />
      </div>
      {review && (selected.length > 0 || onlySelected) && (
        <div className="flex flex-wrap items-center justify-between gap-2">
          <Button size="sm" variant="link" className="px-0" aria-pressed={onlySelected} onClick={() => setOnlySelected(!onlySelected)}>
            {onlySelected ? "Back to results" : `Review ${selected.length} selected`}
          </Button>
          <Button size="sm" variant="ghost" onClick={() => { onSelect([]); setOnlySelected(false); }}><X />Clear selection</Button>
        </div>
      )}
      {selected.length >= 199 && <p role="status" className="label-13 text-fg-muted">The selection limit is 200 records, including the starting record.</p>}
      {onlySelected ? renderRows(selected) : term ? (
        <Results key={JSON.stringify([term, label, offset])} query={term} label={label} offset={offset} onPage={setOffset}>
          {renderRows}
        </Results>
      ) : review ? renderRows(review.matches.slice(0, shown)) : (
        <p className="pt-2 text-fg-muted">Choose a starting record to review its aliases or combine duplicates.</p>
      )}
    </div>
  );
}
