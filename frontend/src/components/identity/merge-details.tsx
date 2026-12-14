"use client";

import { useState } from "react";
import { ArrowDownLeft, ArrowUpRight, Check, FileText, GitMerge, RotateCcw, TriangleAlert } from "lucide-react";
import { KindShape } from "@/components/kind-shape";
import { Button } from "@/components/ui/button";
import { flagWord, type MergePreview } from "@/lib/identity-review";
import { plural, supportText, typeWords } from "@/lib/graph-inspector";

function Expandable({ total, children }: { total: number; children: (count: number) => React.ReactNode }) {
  const [count, setCount] = useState(8);
  return (
    <>
      {children(count)}
      {count < total && (
        <Button variant="link" className="px-0 tabular-nums" onClick={() => setCount(n => n + 40)}>
          Show {Math.min(40, total - count)} more · {count} of {total}
        </Button>
      )}
    </>
  );
}

function DocumentLink({ id, title }: { id: number; title?: string | null }) {
  return (
    <a className="inline-flex min-h-8 max-w-full items-center gap-1.5 text-ink underline-offset-4 hover:underline"
      href={`/documents/${id}`} target="_blank" rel="noreferrer">
      <FileText aria-hidden className="size-3.5 shrink-0" />
      <span className="min-w-0 [overflow-wrap:anywhere]">{title || `Document ${id}`}</span>
      <span className="sr-only"> (opens in a new tab)</span>
    </a>
  );
}

export function MergeDetails({ plan, selected, choose, busy }: {
  plan: MergePreview; selected: string; choose: (id: string) => void; busy: boolean;
}) {
  const primary = plan.records.find(row => row.uuid === plan.primary_uuid)!;
  const aliases = [...new Set(plan.records.flatMap(row => [row.name, ...row.reviewed]))].filter(name => name !== primary.name);
  const members = new Map(plan.records.map(row => [row.uuid, plan.records.some(other => other.uuid !== row.uuid && other.name === row.name)
    ? `${row.name} (${row.uuid.slice(-8)})` : row.name]));
  const sources = new Map<number, string[]>();
  for (const row of plan.records) for (const id of row.documents) {
    const names = sources.get(id) ?? [];
    names.push(members.get(row.uuid)!);
    sources.set(id, names);
  }
  const documents = [...sources].sort((a, b) => b[1].length - a[1].length || a[0] - b[0]);
  const links = plan.links;
  const flags = plan.risk_flags.filter(flag => flag !== "shared_source_document");
  const affected = plan.records.filter(row => row.conflicts.length);
  return (
    <div className="space-y-5 copy-14 [overflow-wrap:anywhere]">
      <div role="status" className="flex items-center gap-3 rounded-lg bg-accent-bg p-3 text-ink">
        <GitMerge className="size-6 shrink-0" aria-hidden />
        <div className="min-w-0">
          <p className="heading-16">{selected === plan.primary_uuid ? primary.name : "Updating preview…"}</p>
          <p className="label-13 tabular-nums">{plural(sources.size, "document")} · {plural(links.length, "relationship")} after merging</p>
        </div>
      </div>
      {flags.length > 0 && (
        <div className="flex items-start gap-2">
          <TriangleAlert className="mt-0.5 size-4 shrink-0 text-partial" aria-hidden />
          <div>
            <h3 className="label-14 font-semibold">Check before merging</h3>
            <p className="text-fg-muted">{flags.map(flagWord).join(" · ")}.</p>
            <p className="text-fg-muted">Check the marked records and their documents. The primary keeps its details. For missing fields, the first record by ID with that field supplies the value.</p>
            {affected.length > 0 && (
              <details className="mt-1">
                <summary className="cursor-pointer py-1 font-medium text-ink">Compare {plural(affected.length, "affected record")}</summary>
                <ul className="divide-y">
                  {affected.map(row => (
                    <li className="py-2" key={row.uuid}>
                      <p className="label-14">{members.get(row.uuid)}</p>
                      <p className="label-13 text-fg-muted">{row.conflicts.map(flagWord).join(" · ")}</p>
                      {row.documents.length ? <DocumentLink id={row.documents[0]} title={plan.documents[row.documents[0]]?.title} />
                        : <span className="label-13 text-fg-muted">No linked document</span>}
                    </li>
                  ))}
                </ul>
              </details>
            )}
          </div>
        </div>
      )}
      <fieldset disabled={busy}>
        <legend className="mb-1 label-14 font-semibold">Choose the primary record</legend>
        <Expandable total={plan.records.length}>{count => (
          <ul className="divide-y border-y">
            {plan.records.slice(0, count).map(row => (
              <li key={row.uuid} className="flex items-center justify-between gap-2 px-1 hover:bg-raised">
                <label className="flex min-h-14 min-w-0 flex-1 cursor-pointer items-center gap-2.5 py-2">
                  <input type="radio" name="primary-record" className="size-4 shrink-0 accent-[var(--accent-solid)]"
                    checked={row.uuid === selected} onChange={() => choose(row.uuid)} />
                  <KindShape label={plan.label} bare />
                  <span className="min-w-0">
                    <span className="block label-14 text-fg">{row.name}</span>
                    {row.conflicts.length > 0 && <span className="flex items-start gap-1 label-12 text-partial">
                      <TriangleAlert className="mt-0.5 size-3 shrink-0" aria-hidden />{row.conflicts.map(flagWord).join(" · ")}
                    </span>}
                    <span className="block label-12 tabular-nums text-fg-muted">{plural(row.documents.length, "document")} · {row.uuid.slice(-8)}</span>
                    {row.documents.length > 0 && <span className="line-clamp-1 label-12 text-fg-muted">
                      {plan.documents[row.documents[0]]?.title || `Document ${row.documents[0]}`}
                    </span>}
                  </span>
                </label>
                {row.uuid === selected && <span className="inline-flex items-center gap-1 label-12 font-medium text-ink"><Check className="size-4" aria-hidden />Kept</span>}
                <Button variant="ghost" size="icon-sm" asChild>
                  <a href={`/graph?focus=${encodeURIComponent(row.uuid)}`} target="_blank" rel="noreferrer"
                    aria-label={`Inspect ${row.name} in a new tab`}><ArrowUpRight /></a>
                </Button>
              </li>
            ))}
          </ul>
        )}</Expandable>
      </fieldset>
      {aliases.length > 0 && <p className="text-fg-muted"><strong className="text-fg">Confirmed aliases</strong> · {aliases.join(" · ")}</p>}
      <div className="divide-y border-y">
        <details>
          <summary className="cursor-pointer py-3 label-14 font-semibold tabular-nums">Documents ({documents.length})</summary>
          <Expandable total={documents.length}>{count => (
            <ul className="divide-y pb-2">
              {documents.slice(0, count).map(([id, names]) => (
                <li key={id} className="pb-2">
                  <DocumentLink id={id} title={plan.documents[id]?.title} />
                  <p className="label-12 text-fg-muted">{names.join(" · ")}</p>
                </li>
              ))}
            </ul>
          )}</Expandable>
        </details>
        <details>
          <summary className="cursor-pointer py-3 label-14 font-semibold tabular-nums">Relationships ({links.length})</summary>
          <Expandable total={links.length}>{count => (
            <ul className="divide-y pb-2">
              {links.slice(0, count).map(link => {
                const Icon = link.direction === "self" ? RotateCcw : link.direction === "out" ? ArrowUpRight : ArrowDownLeft;
                return (
                  <li key={JSON.stringify([link.neighbor, link.direction, link.type])} className="py-2">
                    <p className="flex items-start gap-2 label-14"><Icon className="mt-0.5 size-4 shrink-0 text-ink" aria-hidden />
                      <span>{link.direction === "self" ? "Self link" : link.direction === "out" ? "Outgoing" : "Incoming"} · {typeWords(link.type)} · {link.name || "Unnamed record"}</span>
                    </p>
                    <p className="label-12 text-fg-muted">{supportText(link)} · {link.members.map(id => members.get(id)).join(" · ")}</p>
                    {link.documents.length > 0 && <details className="mt-1 label-13">
                      <summary className="cursor-pointer py-1 text-ink">{plural(link.documents.length, "source")}</summary>
                      <ul>{link.documents.map(id => <li key={id}><DocumentLink id={id} title={plan.documents[id]?.title} /></li>)}</ul>
                    </details>}
                  </li>
                );
              })}
            </ul>
          )}</Expandable>
        </details>
      </div>
      <p className="label-13 text-fg-muted">The graph removes the other records and keeps their document links. Paperless files stay unchanged. You can undo the group in Recent merges while the merged record is unchanged.</p>
    </div>
  );
}
