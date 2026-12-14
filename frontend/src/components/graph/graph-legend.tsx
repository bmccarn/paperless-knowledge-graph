"use client";

import { useState, type ReactNode } from 'react';
import { ChevronDown, ChevronRight, ChevronUp, Shapes } from 'lucide-react';
import { KindShape } from '@/components/kind-shape';
import { Sheet, SheetClose, SheetContent, SheetDescription, SheetTitle, SheetTrigger } from '@/components/ui/sheet';
import { familyInk, type LayoutSector } from '@/lib/graph-layout';
import type { LegendItems } from '@/lib/graph-inspector';
import { cn } from '@/lib/utils';

const STYLES = {
  supported: { text: 'Supported', stroke: 'var(--graph-edge)', width: 2, dash: undefined },
  inferred: { text: 'Inferred', stroke: 'var(--graph-edge)', width: 2, dash: '6 4' },
  aggregate: { text: 'Hidden group', stroke: 'var(--border-strong)', width: 1, dash: '3 3' },
};

/** The legend's rows: kinds in view, link styles in view, and the size rule; `inline` puts them on wrapping lines. */
export function LegendContent({ items, inline = false }: { items: LegendItems; inline?: boolean }) {
  return (
    <>
      <ul aria-label="Kinds" className={inline ? "flex flex-wrap gap-x-4 gap-y-1" : "grid grid-cols-2 gap-x-3 gap-y-1 border-b border-border pb-2"}>
        {items.labels.map(label => <li key={label}><KindShape label={label} className="whitespace-nowrap label-12 text-fg-muted" /></li>)}
      </ul>
      <ul aria-label="Links" className={cn("flex flex-wrap gap-x-4 gap-y-1", !inline && "py-2")}>
        {items.styles.map(style => (
          <li key={style} data-style={style} className="flex items-center gap-2 label-12 text-fg-muted">
            <svg aria-hidden width="24" height="10">
              <line x1="1" y1="5" x2="23" y2="5" stroke={STYLES[style].stroke} strokeWidth={STYLES[style].width} strokeDasharray={STYLES[style].dash} />
            </svg>
            {STYLES[style].text}
          </li>
        ))}
      </ul>
      <p className="flex items-center gap-2 label-12 text-fg-muted">
        <svg aria-hidden width="46" height="20" className="fill-none stroke-fg-subtle" strokeWidth={1.5}>
          <circle cx="7" cy="12" r="4" /><circle cx="20" cy="12" r="6" /><circle cx="36" cy="10" r="9" />
        </svg>
        Size: evidence documents
      </p>
      {items.styles.includes("aggregate") && (
        <p className="flex items-center gap-2 label-12 text-fg-muted">
          <svg aria-hidden width="28" height="16" fill="none" strokeLinecap="round">
            <path d="M2 13a13 13 0 0 1 24 0" stroke="var(--border-strong)" />
            <path d="M2 13A13 13 0 0 1 14 5" stroke="var(--accent)" strokeWidth="3" />
          </svg>
          The solid arc shows the share of family links drawn. Select +N to see the rest.
        </p>
      )}
    </>
  );
}

/** Each compact count has a named counterpart, in the same order as the ring. */
export function PhoneFamilyKey({ sectors, cap, onGroup, onCollapse }: {
  sectors: LayoutSector[];
  cap: number;
  onGroup: (family: string) => void;
  onCollapse?: () => void;
}) {
  const shown = sectors.reduce((sum, sector) => sum + sector.drawn, 0);
  const total = sectors.reduce((sum, sector) => sum + sector.total, 0);
  return (
    <Sheet>
      <SheetTrigger className="map-key absolute bottom-3 left-3 flex h-11 max-w-[116px] flex-col items-start justify-center gap-0.5 rounded-md border border-border-strong bg-surface px-2 label-12">
        <span className="flex items-center gap-1 font-semibold"><Shapes className="size-3.5 text-ink" />Family key</span>
        <span className="tabular-nums text-fg-muted">{shown} of {total} {total === 1 ? "link" : "links"}</span>
      </SheetTrigger>
      <SheetContent side="bottom" className="max-h-[88dvh] gap-2 overflow-y-auto rounded-t-xl p-4 pb-[calc(16px+env(safe-area-inset-bottom))]">
        <SheetTitle>Family key</SheetTitle>
        <SheetDescription>
          Focus starts with up to {cap} neighbors per family. The map shows {shown} of {total} direct {total === 1 ? "link" : "links"}. Select a count to see the rest.
        </SheetDescription>
        {onCollapse && <SheetClose onClick={onCollapse} className="min-h-11 rounded-md border border-border-strong label-14">Collapse families</SheetClose>}
        <ul aria-label="Links by family" className="divide-y border-t text-sm">
          {sectors.map(sector => (
            <li key={sector.family}>
              {sector.hidden ? (
                <SheetClose className="flex min-h-12 w-full items-center gap-2 text-left" onClick={() => onGroup(sector.family)}>
                  <span style={{ borderColor: `var(--${familyInk(sector.family)})` }} className="min-w-11 rounded-full border px-1 py-1 text-center label-12 tabular-nums">+{sector.hidden}</span>
                  {sector.name}
                  <ChevronRight className="ml-auto size-4 shrink-0" />
                </SheetClose>
              ) : (
                <span className="flex min-h-12 items-center justify-between gap-2">{sector.name}<span className="label-12 text-fg-muted">All shown</span></span>
              )}
            </li>
          ))}
        </ul>
      </SheetContent>
    </Sheet>
  );
}

const OPEN_KEY = "graph-legend-open";

/**
 * Desktop legend, placed under the canvas. Collapsed (the default) it is a button at the canvas's bottom left;
 * open, a strip above the evidence shelf, so it never covers a node. The open state is kept in browser storage,
 * unless `defaultOpen` sets it (the gallery). `children` replaces the rows (Overview draws dots, not shapes).
 */
export function GraphLegend({ items, children, className, defaultOpen }: { items?: LegendItems; children?: ReactNode; className?: string; defaultOpen?: boolean }) {
  const [open, setOpen] = useState(() => {
    if (defaultOpen !== undefined) return defaultOpen;
    try { return localStorage.getItem(OPEN_KEY) === "1"; } catch { return false; }
  });
  const toggle = () => {
    setOpen(!open);
    if (defaultOpen !== undefined) return;
    try { localStorage.setItem(OPEN_KEY, open ? "0" : "1"); } catch { /* storage unavailable: keep it for this view */ }
  };
  // One element tree in both states keeps keyboard focus on the toggle.
  return (
    <section aria-labelledby={open ? "graph-legend-title" : undefined} className={cn(open
      ? "flex shrink-0 items-start gap-x-6 border-t border-border bg-background py-2.5 pl-4 pr-4 md:pl-6"
      : "relative h-0", className)}>
      <div className={open ? "flex h-6 shrink-0 items-center gap-1" : "absolute bottom-4 left-4"}>
        {open && <h2 id="graph-legend-title" className="label-13 font-semibold text-fg">Legend</h2>}
        <button type="button" aria-expanded={open} aria-controls="graph-legend-content" onClick={toggle}
          className={cn("inline-flex items-center gap-1.5 rounded-md text-fg", open
            ? "size-6 justify-center text-fg-muted hover:bg-raised"
            : "h-8 border border-border-strong bg-surface px-3 label-12 font-medium hover:bg-raised")}>
          {!open && <Shapes aria-hidden className="size-4 text-ink" />}
          {open ? <ChevronDown aria-hidden className="size-3.5" /> : <ChevronUp aria-hidden className="size-3.5" />}
          <span className={open ? "sr-only" : undefined}>Legend</span>
        </button>
      </div>
      {open && (
        <div id="graph-legend-content" className="flex min-w-0 flex-1 flex-wrap items-center gap-x-6 gap-y-1 py-0.5">
          {children ?? (items && <LegendContent items={items} inline />)}
        </div>
      )}
    </section>
  );
}
