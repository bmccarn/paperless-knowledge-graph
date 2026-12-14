"use client";

import { useEffect, useMemo, useRef, useState } from "react";
import Link from "next/link";
import { ArrowRight, ChevronLeft, ChevronRight, FileText } from "lucide-react";
import { documentType } from "@/lib/categories";
import { plural, shortDate, type SummaryDocument } from "@/lib/graph-inspector";
import type { SummaryRecord } from "@/lib/graph-layout";
import { cn } from "@/lib/utils";

/** Keep the shelf small. The final link opens the entity's complete document list. */
const SHELF_CHIPS = 12;

/** Bring a selected source into view, even when it is older than the newest twelve. */
export function EvidenceShelf({ documents, entityId, owner, linkOnly = false, records, onMark, selectedDocument = null, hoverDocument, className }: {
  documents: SummaryDocument[];
  entityId: string;
  owner: string;
  linkOnly?: boolean;
  records?: SummaryRecord[];
  hoverDocument?: number | null;
  onMark: (docId: number | null) => void;
  selectedDocument?: number | null;
  className?: string;
}) {
  const list = useRef<HTMLUListElement>(null);
  const [scroll, setScroll] = useState({ left: false, right: false });
  const more = documents.length - SHELF_CHIPS;
  // A deliberate selection pins its evidence. Hover only changes the highlight, never the order.
  const marked = useMemo(() => new Set(selectedDocument !== null ? [selectedDocument] : records?.map(record => record.doc_id)), [records, selectedDocument]);
  const shown = useMemo(() => {
    if (!marked.size) return documents.slice(0, SHELF_CHIPS);
    const pinned: SummaryDocument[] = [], rest: SummaryDocument[] = [];
    for (const doc of documents) {
      if (marked.has(doc.id)) pinned.push(doc);
      else if (rest.length < SHELF_CHIPS) rest.push(doc);
      if (pinned.length === SHELF_CHIPS || (pinned.length === marked.size && pinned.length + rest.length >= SHELF_CHIPS)) break;
    }
    return pinned.concat(rest.slice(0, SHELF_CHIPS - pinned.length));
  }, [documents, marked]);
  const first = shown[0]?.id;
  useEffect(() => {
    const row = list.current;
    if (!row) return;
    const update = () => {
      const left = row.scrollLeft > 1, right = row.scrollLeft + row.clientWidth < row.scrollWidth - 1;
      setScroll(previous => previous.left === left && previous.right === right ? previous : { left, right });
    };
    const observer = new ResizeObserver(update);
    observer.observe(row);
    for (const item of row.children) observer.observe(item);
    row.addEventListener("scroll", update, { passive: true });
    update();
    return () => { observer.disconnect(); row.removeEventListener("scroll", update); };
  }, [shown]);
  useEffect(() => {
    list.current?.scrollTo({ left: 0, behavior: "instant" });
  }, [first, selectedDocument, records]);
  const page = (direction: number) => {
    const row = list.current;
    if (!row) return;
    row.scrollBy({ left: direction * Math.max(120, row.clientWidth - 60), behavior: matchMedia("(prefers-reduced-motion: reduce)").matches ? "instant" : "smooth" });
  };
  return (
    <section aria-labelledby="evidence-shelf-title" aria-describedby="evidence-shelf-scope"
      className={cn("flex h-16 shrink-0 items-center gap-3 border-t border-border bg-surface px-4 md:pl-5", className)}>
      <div className="shrink-0 max-w-[45%] md:max-w-[188px]">
        <h2 id="evidence-shelf-title" className="label-13 font-semibold text-fg">
          Evidence · <span className="tabular-nums">{plural(documents.length, "document")}</span>
        </h2>
        <p id="evidence-shelf-scope" title={linkOnly ? undefined : owner} className="mt-1 truncate label-12 text-fg-muted">
          {linkOnly ? (more > 0 ? `Selected link · first ${SHELF_CHIPS}` : "Selected link") : (
            <><span>{owner}</span>{marked.size > 0 && ` · ${shown.filter(doc => marked.has(doc.id)).length} highlighted`}</>
          )}
        </p>
      </div>
      <ul ref={list} className="flex min-w-0 flex-1 snap-x scroll-px-1 items-center gap-2 overflow-x-auto overflow-y-hidden p-1 [scrollbar-width:none]">
        {shown.map(doc => {
          const date = shortDate(doc.date);
          const type = documentType(doc.doc_type || "");
          return (
            <li key={doc.id} className="min-w-0 max-w-full shrink-0 snap-start">
              <Link href={`/documents/${doc.id}`} data-document-id={doc.id} data-marked={marked.has(doc.id) || doc.id === hoverDocument || undefined}
                title={doc.title}
                onMouseEnter={() => onMark(doc.id)} onMouseLeave={() => onMark(null)}
                onFocus={() => onMark(doc.id)} onBlur={() => onMark(null)}
                className="group flex h-11 w-56 max-w-full items-center gap-2.5 rounded-md border border-border bg-background px-3 text-fg transition-colors duration-(--dur-2) hover:border-ink hover:bg-raised data-marked:border-mark-line data-marked:bg-mark data-marked:text-on-mark">
                <FileText aria-hidden className="size-[18px] shrink-0" style={{ color: type.color }} strokeWidth={1.7} />
                <span className="grid min-w-0 gap-0.5">
                  <span className="truncate label-13 font-medium">{doc.title}</span>
                  {date && <span className="truncate label-12 tabular-nums text-fg-subtle group-data-marked:text-on-mark">{date}</span>}
                </span>
              </Link>
            </li>
          );
        })}
        {more > 0 && !linkOnly && (
          <li className="shrink-0 snap-end">
            <Link href={`/documents?entity=${encodeURIComponent(entityId)}`}
              className="flex h-11 items-center gap-2 rounded-md px-3 label-13 font-medium tabular-nums text-ink hover:bg-raised">
              {records ? `All documents for ${owner}` : `${more} more`} <ArrowRight aria-hidden className="size-4" />
            </Link>
          </li>
        )}
      </ul>
      {(scroll.left || scroll.right) && <div className="hidden shrink-0 items-center gap-1 md:flex">
        {([-1, 1] as const).map(direction => {
          const Icon = direction < 0 ? ChevronLeft : ChevronRight;
          const label = direction < 0 ? "Previous documents" : "Next documents";
          return <button key={label} type="button" title={label} aria-label={label} onClick={() => page(direction)}
            className="grid size-8 place-items-center rounded-md border border-border-strong hover:bg-raised disabled:opacity-40"
            disabled={direction < 0 ? !scroll.left : !scroll.right}><Icon className="size-4" /></button>;
        })}
      </div>}
    </section>
  );
}
