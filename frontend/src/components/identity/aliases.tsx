"use client";

import { useState } from "react";
import { Check, Plus, Trash2, Undo2 } from "lucide-react";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import type { AliasAction, Review } from "@/lib/identity-review";

const statuses = {
  confirmed: "Confirmed",
  spelling: "Primary name spelling",
  unverified: "Search only",
  blocked: "Blocked by an earlier review",
};

export function AliasList({ review, onReview }: { review: Review; onReview: (action: AliasAction) => void }) {
  const [alias, setAlias] = useState("");
  return (
    <div className="space-y-4">
      <form onSubmit={event => { event.preventDefault(); if (alias.trim()) onReview({ action: "confirm", alias: alias.trim() }); }}>
        <label className="label-14 font-medium" htmlFor="new-alias">Add an alternate name</label>
        <div className="mt-2 flex items-center gap-2">
          <Input id="new-alias" autoComplete="off" maxLength={256} value={alias} placeholder="Former name"
            onChange={event => setAlias(event.target.value)} />
          <Button type="submit" variant="outline" disabled={!alias.trim()}><Plus />Add</Button>
        </div>
      </form>
      <p className="copy-14 text-fg-muted">Confirmed names can match future documents. Search-only names help you find the record until you confirm them.</p>
      {!review.aliases.length ? <p className="border-t pt-4 copy-14 text-fg-muted">No alternate names yet.</p> : (
        <ul aria-label="Alternate names" className="divide-y border-y">
          {review.aliases.map(entry => (
            <li key={entry.name} className="flex flex-wrap items-center justify-between gap-2 py-3">
              <div className="min-w-36 flex-1 [overflow-wrap:anywhere]">
                <p className="label-14 font-medium">{entry.name}</p>
                {entry.forms.length > 0 && <p className="label-12 text-fg-muted">{entry.forms.join(" · ")}</p>}
                <p className="flex items-center gap-1 label-12 text-fg-muted">
                  {entry.status === "confirmed" && <Check className="size-3.5 text-ink" aria-hidden />}{statuses[entry.status]}
                </p>
              </div>
              <div className="flex gap-1">
                {entry.status === "unverified" && <Button size="sm" variant="outline" onClick={() => onReview({ action: "confirm", alias: entry.name })}>Confirm</Button>}
                {["confirmed", "unverified"].includes(entry.status) && <Button size="icon-sm" variant="ghost"
                  aria-label={`Remove ${entry.name}`} title="Remove alias" onClick={() => onReview({ action: "remove", alias: entry.name })}><Trash2 /></Button>}
              </div>
            </li>
          ))}
        </ul>
      )}
    </div>
  );
}

export function AliasHistory({ review, onReview }: { review: Review; onReview: (change: AliasAction) => void }) {
  return (
    <section aria-label="Alias history" className="space-y-3">
      <h3 className="label-14 font-semibold">Alias changes</h3>
      {review.alias_history.length ? (
        <ul className="divide-y border-y">
          {review.alias_history.map(row => (
            <li key={row.review_id} className="flex flex-wrap items-center justify-between gap-2 py-2.5">
              <div className="min-w-0 flex-1 [overflow-wrap:anywhere]">
                <p className="label-14">{row.action === "alias_confirmed" ? "Confirmed" : "Removed"} {row.alias}</p>
                <p className="label-12 tabular-nums text-fg-muted">
                  <time dateTime={row.created_at}>{new Date(row.created_at).toLocaleString()}</time>
                  {row.status === "reverted" ? " · Undone" : row.status === "pending" ? " · Pending" : ""}
                </p>
              </div>
              {row.can_undo && <Button size="sm" variant="outline" onClick={() => onReview({ action: "undo", alias: row.alias, review_id: row.review_id })}><Undo2 />Undo</Button>}
            </li>
          ))}
        </ul>
      ) : <p className="copy-14 text-fg-muted">No alias changes for this record yet.</p>}
      <p className="label-13 text-fg-muted">Undo the latest change first. Removing an alias keeps the existing documents and relationships together.</p>
    </section>
  );
}
