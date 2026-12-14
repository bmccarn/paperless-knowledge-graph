import { apiFetch } from "./api";
import type { SummaryLink } from "./graph-layout";

export interface Identity { uuid: string; label: string; name: string }
export interface Match {
  uuid: string;
  name: string;
  documents: number;
  reason?: string;
  shared?: number[];
}

export interface AliasEntry {
  name: string;
  forms: string[];
  status: "confirmed" | "unverified" | "blocked" | "spelling";
}

export interface AliasHistory {
  review_id: string;
  alias: string;
  action: "alias_confirmed" | "alias_removed";
  status: string;
  can_undo: boolean;
  created_at: string;
}

export interface Review extends Identity {
  matches: Match[];
  aliases: AliasEntry[];
  alias_history: AliasHistory[];
  version: string;
}

export interface MergePreview {
  primary_uuid: string;
  version: string;
  label: string;
  records: { uuid: string; name: string; documents: number[]; aliases: string[]; reviewed: string[]; conflicts: string[] }[];
  risk_flags: string[];
  documents: Record<string, { title: string | null }>;
  links: (Pick<SummaryLink, "support_state" | "stated_count" | "inferred_count" | "type"> & {
    neighbor: string; name: string | null; members: string[]; direction: "in" | "out" | "self"; documents: number[];
  })[];
}

export interface AliasAction { action: "confirm" | "remove" | "undo"; alias: string; review_id?: string }

export function getIdentity(uuid: string, signal?: AbortSignal): Promise<Review> {
  return apiFetch(`/entity-review/identity/${encodeURIComponent(uuid)}`, { signal });
}

export function editAlias(review: Review, change: AliasAction) {
  return apiFetch("/entity-review/alias", { method: "POST",
    body: JSON.stringify({ node_uuid: review.uuid, version: review.version, ...change }) });
}

function selection(primary: string, records: { uuid: string }[]) {
  return { primary_uuid: primary, duplicate_uuids: records.map(row => row.uuid).filter(id => id !== primary) };
}

export function previewMerge(primary: string, records: { uuid: string }[], signal: AbortSignal): Promise<MergePreview> {
  return apiFetch("/entity-review/preview", { method: "POST", body: JSON.stringify(selection(primary, records)), signal });
}

export function commitMerge(plan: MergePreview): Promise<{ merge_id: string; primary_uuid: string; merged_count: number }> {
  return apiFetch("/entity-review/merge-group", { method: "POST",
    body: JSON.stringify({ ...selection(plan.primary_uuid, plan.records), version: plan.version }) });
}

export async function findIdentities(query: string, type: string, offset: number, signal: AbortSignal) {
  const params = new URLSearchParams({ q: query, exclude_documents: "1", limit: "20", offset: String(offset) });
  if (type) params.set("type", type);
  const page: { results: { labels: string[]; properties: { uuid?: string; name?: string };
    evidence_doc_count: number; matched_alias?: string }[]; has_more: boolean } = await apiFetch(`/graph/search?${params}`, { signal });
  const rows = page.results.flatMap(({ labels, properties, evidence_doc_count, matched_alias }) => {
    if (labels.length !== 1 || !properties.uuid || !properties.name?.trim() || (type && labels[0] !== type)) return [];
    return [{ uuid: properties.uuid, name: properties.name, label: labels[0], documents: evidence_doc_count,
      reason: matched_alias ? `Also ${matched_alias}` : "" }];
  });
  return { rows, more: page.has_more };
}

const flags: Record<string, string> = {
  shared_source_document: "Shared source document",
  direct_edge: "Directly linked",
  conflicting_identifiers: "Conflicting identifiers",
  different_identity_hints: "Different identifying details",
  status_carried_over: "Review status carried over",
};

export const flagWord = (flag: string) => flag.startsWith("scalar_clash:")
  ? `Different ${flag.slice("scalar_clash:".length).replaceAll("_", " ")}`
  : flags[flag] ?? flag.charAt(0).toUpperCase() + flag.slice(1).replaceAll("_", " ");
