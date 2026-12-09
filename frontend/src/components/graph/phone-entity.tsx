"use client";

import { useState, type ReactNode } from "react";
import Link from "next/link";
import { ChevronRight, MessageSquareText } from "lucide-react";
import { Button } from "@/components/ui/button";
import { KindShape } from "@/components/kind-shape";
import { documentsByDate, entityName, linksByFamily, plural, supportText, typeWords, type FamilyGroup } from "@/lib/graph-inspector";
import type { NodeSummary, SummaryLink } from "@/lib/graph-layout";
import { askHref, DocumentList } from "./entity-inspector";

/** Links per family before "Show all"; the phone page is a list, so a family never fills the screen. */
const FAMILY_ROWS = 6;
const DOCUMENT_ROWS = 20;

/** A 48 px row: its button opens the link's evidence, and the chevron opens the other entity's own page. */
function LinkRow({ link, selected, onSelectLink }: { link: SummaryLink; selected: boolean; onSelectLink: (key: string) => void }) {
  const name = entityName(link.neighbor);
  return (
    <li className="grid grid-cols-[minmax(0,1fr)_48px] border-b border-border last:border-b-0">
      <button type="button" aria-current={selected || undefined} onClick={() => onSelectLink(link.key)}
        className="grid min-h-12 min-w-0 grid-cols-[minmax(0,1fr)_auto] content-center gap-x-2 rounded-md px-1 text-left hover:bg-raised aria-[current]:bg-mark aria-[current]:[&_span]:text-on-mark">
        <span className="truncate label-14 text-fg">{name}</span>
        <span className="label-12 tabular-nums text-fg-muted">{plural(link.records.length, "doc")}</span>
        <span className="col-span-2 flex min-w-0 items-center gap-x-1.5 truncate label-12 text-fg-subtle">
          <KindShape label={link.neighbor.label} className="label-12 text-fg-subtle" />
          <span aria-hidden>·</span>
          <span className="truncate">{typeWords(link.type)}{link.support_state !== "supported" && ` · ${supportText(link)}`}</span>
        </span>
      </button>
      <Link href={`/graph?focus=${encodeURIComponent(link.neighbor.id)}`} aria-label={`Open ${name}`} className="flex items-center justify-center rounded-md text-fg-muted hover:bg-raised hover:text-fg">
        <ChevronRight aria-hidden className="size-4" />
      </Link>
    </li>
  );
}

function FamilySection({ group, selection, onSelectLink }: { group: FamilyGroup; selection: string | null; onSelectLink: (key: string) => void }) {
  const [all, setAll] = useState(false);
  // A selected row stays on screen after a reload even when it is past the first rows.
  const shown = all ? group.links : group.links.slice(0, FAMILY_ROWS);
  const rows = selection && !shown.some(link => link.key === selection) ? [...shown, ...group.links.filter(link => link.key === selection)] : shown;
  return (
    <section aria-labelledby={`family-${group.family}`} className="mt-5 first:mt-0">
      <h3 id={`family-${group.family}`} className="flex h-9 items-baseline gap-2 border-b border-border-strong label-13 font-semibold text-fg">
        {group.name}
        {group.inferred > 0 && <span className="font-normal text-fg-subtle label-12">{group.inferred} inferred</span>}
        <span className="ml-auto font-normal tabular-nums text-fg-muted">{group.links.length}</span>
      </h3>
      <ul aria-label={`${group.name} links`}>
        {rows.map(link => <LinkRow key={link.key} link={link} selected={link.key === selection} onSelectLink={onSelectLink} />)}
      </ul>
      {group.links.length > FAMILY_ROWS && (
        <Button variant="link" className="h-11 px-1" aria-expanded={all} onClick={() => setAll(value => !value)}>
          {all ? "Show fewer" : `Show all ${group.links.length}`}
        </Button>
      )}
    </section>
  );
}

/** The Graph tab's bar: the view selector and Ask about this, in the height the canvas cannot spare for the entity facts. */
export function GraphBar({ name, children }: { name: string; children: ReactNode }) {
  return (
    <div className="flex shrink-0 items-center gap-2 border-b px-4 py-1">
      {children}
      <Button variant="outline" asChild className="h-11 shrink-0 gap-2 text-sm"><Link href={askHref(name)}><MessageSquareText />Ask about this</Link></Button>
    </div>
  );
}

/** The Links tab: the entity's links by family, with the filters applied. */
export function PhoneLinks({ summary, selection, onSelectLink, unfilteredTotal, onResetFilters }: {
  summary: NodeSummary; selection: string | null; onSelectLink: (key: string) => void; unfilteredTotal: number; onResetFilters: () => void;
}) {
  const groups = linksByFamily(summary);
  if (!groups.length) return (
    <div className="flex flex-col items-center gap-3 px-4 py-10 text-center">
      {unfilteredTotal ? (
        <>
          <p className="copy-14 text-fg-muted">Your filters hide all {unfilteredTotal} links.</p>
          <Button variant="outline" onClick={onResetFilters}>Reset filters</Button>
        </>
      ) : <p className="copy-14 text-fg-muted">No direct links extracted. This entity appears in {plural(documentsByDate(summary).length, "document")}.</p>}
    </div>
  );
  return (
    <div className="px-4 pb-8 pt-2">
      {groups.map(group => <FamilySection key={group.family} group={group} selection={selection} onSelectLink={onSelectLink} />)}
    </div>
  );
}

/** The Evidence tab: the documents that mention the entity, newest first. */
export function PhoneEvidence({ summary }: { summary: NodeSummary }) {
  const documents = documentsByDate(summary);
  return (
    <div className="px-4 pb-8 pt-2">
      {documents.length
        ? <DocumentList documents={documents} limit={DOCUMENT_ROWS} />
        : <p className="px-1 py-8 text-center copy-14 text-fg-muted">No documents mention this entity.</p>}
    </div>
  );
}
