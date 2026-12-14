"use client";

import { useEffect, useMemo, useRef, useState, type KeyboardEvent } from "react";
import { ArrowDown, ArrowLeft, ArrowRight, ArrowUp, Check, TableProperties } from "lucide-react";
import { Button } from "@/components/ui/button";
import { KindShape } from "@/components/kind-shape";
import { Pager } from "@/components/pager";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { entityName, hiddenLinksText, plural, shortDate } from "@/lib/graph-inspector";
import type { NeighborhoodLayout, NodeSummary, SummaryLink } from "@/lib/graph-layout";
import { TABLE_COLUMNS, TABLE_PAGE_SIZE, sortTableRows, tableRows, type TableColumn } from "@/lib/graph-table";

/** Native table with one Tab stop across headers and rows. Arrow Up from the first row reaches the headers. */
export function LinkTable({ summary, layout, selection, onSelectLink, unfilteredTotal = 0, onResetFilters }: {
  unfilteredTotal?: number; onResetFilters?: () => void;
  summary: NodeSummary; layout: NeighborhoodLayout; selection: string | null; onSelectLink: (key: string) => void;
}) {
  const isSelected = (link: SummaryLink) => link.key === selection || (selection !== summary.focus.id && link.neighbor.id === selection);
  const [sort, setSort] = useState<{ column: TableColumn; descending: boolean }>({ column: "documents", descending: true });
  const rows = useMemo(() => sortTableRows(tableRows(summary, layout), sort.column, sort.descending), [summary, layout, sort]);
  const [page, setPage] = useState(() => Math.max(0, Math.floor(rows.findIndex(row => isSelected(row.link)) / TABLE_PAGE_SIZE)));
  const [active, setActive] = useState<string | null>(() => rows.find(row => isSelected(row.link))?.link.key ?? null);
  const [previousSelection, setPreviousSelection] = useState(selection);
  if (previousSelection !== selection) {
    setPreviousSelection(selection);
    const index = rows.findIndex(row => isSelected(row.link));
    if (index >= 0) { setPage(Math.floor(index / TABLE_PAGE_SIZE)); setActive(rows[index].link.key); }
  }
  const table = useRef<HTMLDivElement>(null);
  useEffect(() => {
    table.current?.querySelector('[data-state="selected"]')?.scrollIntoView({ block: "nearest", inline: "nearest" });
  }, [selection]);
  const maxDocuments = useMemo(() => rows.reduce((max, row) => Math.max(max, row.documents), 1), [rows]);
  const pageCount = Math.max(1, Math.ceil(rows.length / TABLE_PAGE_SIZE));
  const currentPage = Math.min(page, pageCount - 1);
  const visible = rows.slice(currentPage * TABLE_PAGE_SIZE, (currentPage + 1) * TABLE_PAGE_SIZE);
  const headers = TABLE_COLUMNS.map(([key]) => `header:${key}`);
  const tabStop = visible.some(row => row.link.key === active) || headers.includes(active ?? "")
    ? active : visible[0]?.link.key ?? headers[0];
  const move = (event: KeyboardEvent, key: string) => {
    const header = headers.indexOf(key), row = visible.findIndex(row => row.link.key === key);
    let next: string | undefined;
    if (header >= 0) {
      if (event.key === "ArrowRight") next = headers[(header + 1) % headers.length];
      if (event.key === "ArrowLeft") next = headers[(header - 1 + headers.length) % headers.length];
      if (event.key === "Home") next = headers[0];
      if (event.key === "End") next = headers.at(-1);
      if (event.key === "ArrowDown") next = visible[0]?.link.key;
    } else {
      if (event.key === "ArrowDown") next = visible[Math.min(row + 1, visible.length - 1)]?.link.key;
      if (event.key === "ArrowUp") next = row > 0 ? visible[row - 1].link.key : `header:${sort.column}`;
      if (event.key === "Home") next = visible[0]?.link.key;
      if (event.key === "End") next = visible.at(-1)?.link.key;
      if (event.key === "Enter" || event.key === " ") { event.preventDefault(); onSelectLink(key); }
    }
    if (next) {
      event.preventDefault();
      setActive(next);
      const target = Array.from(table.current?.querySelectorAll<HTMLElement>("[data-table-key]") ?? []).find(element => element.dataset.tableKey === next);
      const heading = headers.includes(next);
      target?.focus({ preventScroll: heading });
      // Native focus can leave part of a heading behind the pinned entity.
      if (heading) target?.scrollIntoView({ block: "nearest", inline: "nearest" });
    }
  };
  return (
    <section aria-label={`Links of ${entityName(summary.focus)}`} className="flex min-h-0 min-w-0 flex-1 flex-col">
      <div className="flex flex-wrap items-center gap-x-4 gap-y-1 px-4 py-4 md:px-6">
        <h2 className="flex items-center gap-2 font-(family-name:--font-geist-serif-regular) text-xl leading-7">
          <TableProperties aria-hidden className="size-[18px] text-ink" />Links of {entityName(summary.focus)}
        </h2>
        <p role="status" className="label-13 tabular-nums text-fg-muted">{plural(rows.length, "link")}, {rows.filter(row => row.link.support_state === "inferred").length} inferred</p>
        <p id="link-table-keys" className="label-12 text-fg-subtle max-xl:sr-only xl:ml-auto">Arrow keys move. Enter opens evidence.<span className="sr-only"> Arrow Up from the first row reaches sortable headers.</span></p>
      </div>
      {/* At the minimum table width, the pinned name occupies 14.5% of 1040 px. */}
      <div ref={table} className="mx-4 min-h-0 flex-1 scroll-pt-14 scroll-pl-[152px] overflow-auto rounded-t-lg border-x border-t md:mx-6 [&>[data-slot=table-container]]:overflow-visible">
        <Table aria-label={`Links of ${entityName(summary.focus)}`} aria-describedby="link-table-keys" className="min-w-[1040px] table-fixed label-13">
          <colgroup>
            {[14.5, 11, 8.5, 10.5, 10, 9, 7.5, 10, 10, 9].map((width, index) => <col key={TABLE_COLUMNS[index][0]} style={{ width: `${width}%` }} />)}
          </colgroup>
          <TableHeader className="sticky top-0 z-10 bg-raised shadow-[0_1px_var(--border-strong)]">
            <TableRow className="hover:bg-transparent">
              {TABLE_COLUMNS.map(([column, label]) => (
                <TableHead key={column} scope="col" aria-sort={sort.column === column ? sort.descending ? "descending" : "ascending" : undefined}
                  className={`whitespace-normal px-1.5 first:sticky first:left-0 first:z-[1] first:bg-raised first:shadow-[1px_0_var(--border)] aria-[sort]:text-ink ${column === "documents" || column === "confidence" ? "text-right" : ""}`}>
                  <button type="button" data-table-key={`header:${column}`} tabIndex={tabStop === `header:${column}` ? 0 : -1}
                    onFocus={() => setActive(`header:${column}`)} onKeyDown={event => move(event, `header:${column}`)}
                    onClick={() => { setSort({ column, descending: sort.column === column ? !sort.descending : column === "documents" || column === "confidence" || column === "latest" }); setPage(0); table.current?.scrollTo({ top: 0 }); }}
                    className="inline-flex min-h-12 w-full items-center gap-1 label-12 [text-align:inherit] hover:text-ink">
                    <span className="min-w-0 flex-1">{label}</span>
                    {sort.column === column && (sort.descending ? <ArrowDown aria-hidden className="size-3.5 shrink-0" /> : <ArrowUp aria-hidden className="size-3.5 shrink-0" />)}
                  </button>
                </TableHead>
              ))}
            </TableRow>
          </TableHeader>
          <TableBody>
            {visible.map(row => (
              <TableRow key={row.link.key} data-table-key={row.link.key} data-link-key={row.link.key} data-on-canvas={row.onCanvas}
                data-state={isSelected(row.link) ? "selected" : undefined}
                aria-current={isSelected(row.link) || undefined}
                tabIndex={row.link.key === tabStop ? 0 : -1} onFocus={() => setActive(row.link.key)}
                onKeyDown={event => move(event, row.link.key)} onClick={() => onSelectLink(row.link.key)} className="cursor-pointer bg-background [&>td]:h-12 [&>td]:py-1.5 [&>td]:whitespace-normal [&>td]:wrap-anywhere md:[&>td]:h-10 data-[state=selected]:[&>td]:text-on-mark data-[state=selected]:[&>td:first-child]:shadow-[inset_2px_0_0_var(--mark-line)]">
                <TableCell className="sticky left-0 z-[1] bg-inherit shadow-[1px_0_var(--border)]"><span className="flex min-w-0 items-center gap-1.5 font-medium"><KindShape bare label={row.link.neighbor.label} className="shrink-0" /><span className="line-clamp-2" title={row.name}>{row.name}</span></span></TableCell>
                <TableCell>{row.relationship}</TableCell>
                <TableCell className="text-fg-muted"><span className="inline-flex items-center gap-1">{row.direction === "In" ? <ArrowLeft aria-hidden className="size-3.5" /> : <ArrowRight aria-hidden className="size-3.5" />}{row.direction}</span></TableCell>
                <TableCell className="text-fg-muted">{row.family}</TableCell>
                <TableCell className="text-fg-muted">{row.type}</TableCell>
                <TableCell className={row.link.support_state === "supported" ? "text-fg-muted" : undefined}>{row.support}</TableCell>
                <TableCell>{row.onCanvas ? <><Check aria-hidden className="mx-auto size-4 text-ink" /><span className="sr-only">On canvas</span></> : <span className="sr-only">Not on canvas</span>}</TableCell>
                <TableCell className="text-right">
                  <span className="flex items-center justify-end gap-2">
                    <span aria-hidden className="h-1 flex-1 overflow-hidden rounded-full bg-border">
                      <span className="block h-full rounded-full bg-ink" style={{ width: `${100 * row.documents / maxDocuments}%` }} />
                    </span>
                    <span className="min-w-4">{row.documents}</span>
                  </span>
                </TableCell>
                <TableCell className="text-right text-fg-muted">{row.confidence === null ? "No score" : row.confidence.toFixed(2)}</TableCell>
                <TableCell className="text-fg-muted">{shortDate(row.latest) || "No date"}</TableCell>
              </TableRow>
            ))}
            {!rows.length && <TableRow><TableCell colSpan={TABLE_COLUMNS.length} className="py-8 text-center text-fg-muted">{unfilteredTotal ? <><p>{hiddenLinksText(unfilteredTotal)}</p><Button variant="outline" className="mt-3" onClick={onResetFilters}>Reset filters</Button></> : "No direct links extracted. Open Focus to see this entity's documents."}</TableCell></TableRow>}
          </TableBody>
        </Table>
      </div>
      <Pager page={currentPage} pageCount={pageCount} pageSize={TABLE_PAGE_SIZE} total={rows.length} onPage={value => { setPage(value); setActive(null); table.current?.scrollTo({ top: 0 }); }} />
    </section>
  );
}
