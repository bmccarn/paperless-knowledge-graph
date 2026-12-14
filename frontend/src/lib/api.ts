import { useEffect, useState } from "react";
import type { StatusResponse } from "@/lib/types";
import type { NodeSummary, Subgraph } from "@/lib/graph-layout";
import type { PathsResponse } from "@/lib/graph-paths";
import type { OverviewResponse } from "@/lib/graph-overview";
import { parseDocumentDate } from "@/lib/answer-state";
import { rejectionDetail } from "@/lib/api-detail";
import { taskFailureMessage } from "@/lib/task-failure";
import { entityRow, type EntityRow } from "@/lib/graph-landing";

export const API_URL = "/api";

export class ApiError extends Error {
  constructor(public status: number, public detail: string) {
    super(`API error: ${status} ${detail}`);
  }
}

export async function apiFetch(path: string, options?: RequestInit) {
  const res = await fetch(`${API_URL}${path}`, {
    ...options,
    headers: {
      "Content-Type": "application/json",
      ...options?.headers,
    },
  });
  if (!res.ok) throw new ApiError(res.status, (await rejectionDetail(res)) || res.statusText);
  return res.json();
}

let statusRequest: Promise<StatusResponse> | null = null;
const statusListeners = new Set<(healthy: boolean) => void>();

/** Callers join the request in flight, so the Status page and the sidebar share one, and its results arrive in order. */
export function getStatus(): Promise<StatusResponse> {
  if (!statusRequest) {
    // The first status after a start or a graph change reads all of Paperless and can outlast a 10-second poll; 30 seconds only frees a hung request.
    const request: Promise<StatusResponse> = apiFetch("/status", { signal: AbortSignal.timeout(30000) });
    statusRequest = request;
    request.then((s) => s?.status === "healthy", () => false).then((healthy) => {
      statusRequest = null;
      statusListeners.forEach((listener) => listener(healthy));
    });
  }
  return statusRequest;
}

/** Report the backend health from every status request, whoever started it. */
export function onStatusHealth(listener: (healthy: boolean) => void) {
  statusListeners.add(listener);
  return () => { statusListeners.delete(listener); };
}

/** Compare Paperless with the index now, instead of reading the stored comparison. Can take as long as listing the archive. */
export function refreshFreshness() {
  return apiFetch("/freshness?force=true");
}

/** Call `poll` every `ms` while the tab is visible, and once more when the tab returns. Returns the cleanup. */
export function pollWhileVisible(poll: () => void, ms: number) {
  const tick = () => { if (!document.hidden) poll(); };
  const interval = setInterval(tick, ms);
  document.addEventListener("visibilitychange", tick);
  return () => { clearInterval(interval); document.removeEventListener("visibilitychange", tick); };
}

export async function postSync() {
  return apiFetch("/sync", { method: "POST" });
}

export async function postReindex() {
  return apiFetch("/reindex", { method: "POST" });
}

export async function postReindexDoc(docId: number, waitForCompletion = true) {
  const response = await apiFetch(`/reindex/${docId}`, { method: "POST" });
  if (waitForCompletion && response.task_id) {
    await waitForTask(response.task_id);
  }
  return response;
}

export async function postRepairDrift() {
  return apiFetch("/freshness/repair", { method: "POST" });
}

export async function getDocumentDetail(docId: number) {
  return apiFetch(`/document/${docId}/detail`);
}

export async function postDocumentFeedback(docId: number, reason: string, note = "") {
  return apiFetch(`/document/${docId}/feedback`, {
    method: "POST",
    body: JSON.stringify({ reason, note }),
  });
}

export async function resolveDocumentFeedback(docId: number, feedbackId: number, resolution: string, note: string) {
  return apiFetch(`/document/${docId}/feedback/${feedbackId}/resolve`, {
    method: "POST",
    body: JSON.stringify({ resolution, note }),
  });
}

export async function getTask(taskId: string) {
  return apiFetch(`/task/${taskId}`);
}

/** With `retrySignal`, retry failed status reads until the deadline or until the reader leaves. */
export async function waitForTask(taskId: string, intervalMs = 2000, timeoutMs = 15 * 60 * 1000, retrySignal?: AbortSignal) {
  const started = Date.now();
  while (Date.now() - started < timeoutMs && !retrySignal?.aborted) {
    let task;
    try {
      task = await getTask(taskId);
    } catch (err) {
      if (!retrySignal) throw err;
    }
    if (task?.status === "completed") return task;
    if (task?.status === "failed" || task?.status === "cancelled") {
      throw new Error(taskFailureMessage(task));
    }
    await new Promise((resolve) => setTimeout(resolve, intervalMs));
  }
  throw new Error(retrySignal?.aborted ? "Stopped waiting for the task" : "Timed out waiting for task to finish");
}

/** A rejected tracked submission: the server's 409 `detail` (see README, tracked Ask attempts). */
export class AttemptConflict extends Error {
  constructor(public detail: { reason: string; attempt_id?: string; state?: string }) {
    super(`Ask attempt conflict: ${detail.reason}`);
  }
}

/** With `retryOf`, the server runs that failed or interrupted attempt's saved question, mode and model again. */
export async function* postQueryStream(question: string, conversationId?: string, model?: string, mode = "strict", onAccepted?: () => void, submissionId?: string, retryOf?: string) {
  const response = await fetch(`${API_URL}/query/stream`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ question, conversation_id: conversationId, model, mode, submission_id: submissionId, retry_of: retryOf }),
  });

  if (response.status === 409) {
    const body = await response.clone().json().catch(() => null);
    if (typeof body?.detail?.reason === "string") throw new AttemptConflict(body.detail);
  }
  // A rejected request carries the server's public detail, which the page shows.
  if (!response.ok) throw new ApiError(response.status, await rejectionDetail(response));
  onAccepted?.();

  const reader = response.body?.getReader();
  if (!reader) throw new Error("No response body reader");

  const decoder = new TextDecoder();
  let buffer = "";

  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;

      buffer += decoder.decode(value, { stream: true });
      const events = buffer.split("\n\n");
      buffer = events.pop() || "";

      for (const event of events) {
        if (!event.trim()) continue;
        const match = event.match(/^data: (.+)$/m);
        if (match) {
          try {
            yield JSON.parse(match[1]);
          } catch {
            console.warn("SSE parse error:", event);
          }
        }
      }
    }
  } finally {
    reader.releaseLock();
  }
}

// Conversation API
export async function listConversations(limit = 50) {
  return apiFetch(`/conversations?limit=${limit}`);
}

export async function createConversation(title = "New conversation") {
  return apiFetch("/conversations", {
    method: "POST",
    body: JSON.stringify({ title }),
  });
}

export async function getConversation(id: string) {
  return apiFetch(`/conversations/${id}`);
}

export interface AttemptStatus {
  attempt_id: string;
  state: "running" | "succeeded" | "failed" | "interrupted";
  step: string;
  mode: string;
  model: string;
  elapsed_ms: number;
  question: { message_id: string; content: string };
  assistant_message_id: string | null;
  /** With `failed`: the public failure text the server saved. */
  error?: string | null;
}

/** The conversation's latest Ask attempt, or the named one. A 404 ApiError means there is none. */
export async function getAttemptStatus(conversationId: string, attemptId?: string): Promise<AttemptStatus> {
  return apiFetch(`/conversations/${conversationId}/status${attemptId ? `?attempt_id=${attemptId}` : ""}`);
}

export async function renameConversation(id: string, title: string) {
  return apiFetch(`/conversations/${id}`, {
    method: "PATCH",
    body: JSON.stringify({ title }),
  });
}

export async function deleteConversation(id: string) {
  return apiFetch(`/conversations/${id}`, { method: "DELETE" });
}

export async function generateTitle(message: string): Promise<string> {
  const resp = await apiFetch("/generate-title", {
    method: "POST",
    body: JSON.stringify({ message }),
  });
  return resp.title;
}

export async function graphSearch(q: string, type?: string, limit = 20, offset = 0) {
  const params = new URLSearchParams({ q, limit: String(limit), offset: String(offset) });
  if (type) params.set("type", type);
  return apiFetch(`/graph/search?${params}`);
}

export async function getDocuments(q = "", docType = "", offset = 0, limit = 25, sort = "title", direction = "asc", entity = "", signal?: AbortSignal) {
  const params = new URLSearchParams({ q, doc_type: docType, offset: String(offset), limit: String(limit), sort, direction });
  if (entity) params.set("entity", entity);
  return apiFetch(`/documents?${params}`, { signal });
}

export async function getGraphNode(uuid: string) {
  return apiFetch(`/graph/node/${uuid}`);
}

/** Stored dates can be named; every graph view compares calendar dates in ISO order. */
function isoDates(documents: NodeSummary["documents"]) {
  for (const document of Object.values(documents)) {
    // The server distinguishes an unknown date (null) from a missing field on older responses.
    if (document.parsed_date !== undefined) {
      document.date = document.parsed_date;
      continue;
    }
    const parts = parseDocumentDate(document.date ?? "");
    document.date = parts?.map((part, index) => String(part).padStart(index === 0 ? 4 : 2, "0")).join("-") ?? null;
  }
}

export async function getGraphNodeSummary(uuid: string): Promise<NodeSummary> {
  const summary: NodeSummary = await apiFetch(`/graph/node/${encodeURIComponent(uuid)}?summary=1`);
  isoDates(summary.documents);
  return summary;
}

export interface LinkRecord { doc_id: number; inferred: boolean; confidence: number | null; quotes: string[]; rationale: string | null }

/** One link's records with quotes and rationale, fetched when the link is selected. */
export async function getGraphLink(key: string): Promise<{ records: LinkRecord[] }> {
  const [source, type, target] = key.split("~");
  return apiFetch(`/graph/link?${new URLSearchParams({ source, type, target })}`);
}

/** The links among 2 to 150 entities, for the links between neighbors in Focus. */
export async function getGraphSubgraph(ids: string[]): Promise<Subgraph> {
  const graph: Subgraph = await apiFetch(`/graph/subgraph?${new URLSearchParams({ ids: ids.join(",") })}`);
  isoDates(graph.documents);
  return graph;
}

/** Every linked entity and the merged links between them, for Overview. */
export async function getGraphOverview(): Promise<OverviewResponse> {
  return apiFetch("/graph/overview");
}

export interface ArchiveRelationship {
  key: string; source: string; target: string; type: string; family: string;
  support_state: "supported" | "inferred" | "mixed"; stated_count: number; inferred_count: number;
  records: { doc_id: number; inferred: boolean; confidence: number | null }[];
}
export interface RelationshipPage {
  version: string;
  /** Every relationship that matches the filters, beyond this page. */
  total: number;
  relationships: ArchiveRelationship[];
  /** Pass as `after` for the next page; null on the last page. */
  next: string | null;
  owner: string | null;
  nodes: Record<string, { label: string; name: string }>;
  documents: NodeSummary["documents"];
}

/** One page of individual directed relationships in the archive, in key order, with the exact filtered total. */
export async function getGraphRelationships(params: Record<string, string>): Promise<RelationshipPage> {
  const page: RelationshipPage = await apiFetch(`/graph/relationships?${new URLSearchParams(params)}`);
  isoDates(page.documents);
  return page;
}

/** A recorded mention of an entity in a document, keyed `<doc_id>~<entity>`. */
export interface ArchiveMention { key: string; doc_id: number; entity: string }
/** One page of document mentions: document ids only, never their titles or dates. */
export interface MentionPage {
  version: string;
  total: number;
  mentions: ArchiveMention[];
  next: string | null;
  owner: string | null;
  nodes: Record<string, { label: string; name: string }>;
}

export async function getGraphMentions(params: Record<string, string>): Promise<MentionPage> {
  return apiFetch(`/graph/mentions?${new URLSearchParams(params)}`);
}

/** A mentioned document's source: its title and date only when Paperless serves it. */
export type DocumentSource = { doc_id: number; state: "available"; title: string; created: string | null } | { doc_id: number; state: "missing" | "denied" };

export async function getDocumentSource(docId: number): Promise<DocumentSource> {
  return apiFetch(`/graph/document-source/${docId}`);
}

/** Up to five paths between two entities; a 503 with `path_search_timeout` when the 5 s budget runs out. */
export async function getGraphPaths(a: string, b: string, maxLen: number, includeOwner: boolean, allowInferred: boolean): Promise<PathsResponse> {
  return apiFetch(`/graph/paths?${new URLSearchParams({ a, b, max_len: String(maxLen), include_owner: includeOwner ? "1" : "0", allow_inferred: allowInferred ? "1" : "0" })}`);
}

/** Read through document references and, in Most connected, owner matches.
 * The next offset counts server rows, including the hidden ones. */
export async function searchEntities(q: string, count: number, signal: AbortSignal, offset = 0) {
  const browsing = !q;
  const sort = browsing ? "documents" : "relevance";
  const rows: EntityRow[] = [];
  let limit = browsing ? 20 : count;
  for (;;) {
    const params = new URLSearchParams({ q, limit: String(limit), sort, exclude_documents: "1" });
    if (offset) params.set("offset", String(offset));
    const page: { results: unknown[]; owner?: string; has_more?: boolean } =
      await apiFetch(`/graph/search?${params}`, { signal });
    // Opening the graph can go directly to its owner even if the first page is all references.
    if (browsing && count === 1 && page.owner) return { rows, owner: page.owner, next: null };
    for (const raw of page.results) {
      const row = entityRow(raw);
      if (row && !(browsing && (row.owner || row.ownerMatch))) {
        if (rows.length === count) return { rows, owner: page.owner, next: offset };
        rows.push(row);
      }
      offset++;
    }
    if (!page.has_more || !page.results.length) return { rows, owner: page.owner, next: null };
    if (rows.length === count) return { rows, owner: page.owner, next: offset };
    limit = Math.min(200, limit * 2);
  }
}

export async function getEntityReviewCandidates(limit = 50) {
  return apiFetch(`/entity-review/candidates?limit=${limit}`);
}

export async function ignoreEntityCandidate(left_uuid: string, right_uuid: string, note = "") {
  return apiFetch("/entity-review/ignore", {
    method: "POST",
    body: JSON.stringify({ left_uuid, right_uuid, note }),
  });
}

export async function splitEntityCandidate(left_uuid: string, right_uuid: string, note = "") {
  return apiFetch("/entity-review/split", {
    method: "POST",
    body: JSON.stringify({ left_uuid, right_uuid, note }),
  });
}

export async function mergeEntityCandidate(primary_uuid: string, duplicate_uuid: string) {
  return apiFetch("/entity-review/merge", {
    method: "POST",
    body: JSON.stringify({ primary_uuid, duplicate_uuid }),
  });
}

export interface EntityMerge {
  merge_id: string;
  primary_uuid: string;
  duplicate_uuid: string;
  primary_name: string | null;
  duplicate_name: string | null;
  duplicate_names?: string[];
  status: string;
  created_at: string;
  risk_flags: string[];
}

export async function getEntityMerges(): Promise<{ merges: EntityMerge[] }> {
  return apiFetch("/entity-review/merges");
}

export async function unmergeEntity(merge_id: string, note = "") {
  return apiFetch("/entity-review/unmerge", {
    method: "POST",
    body: JSON.stringify({ merge_id, note }),
  });
}

export async function runEntitySteward(limit = 75) {
  return apiFetch(`/entity-review/steward/task?limit=${limit}`, { method: "POST" });
}

export async function cancelTask(taskId: string) {
  return apiFetch(`/task/${taskId}/cancel`, { method: "POST" });
}

// Models API
export interface ModelInfo {
  id: string;
  name: string;
}

export async function getModels(): Promise<{ models: ModelInfo[]; default: string }> {
  return apiFetch("/models");
}

// Config (paperless URL, etc.)
let _configCache: { paperless_url: string } | null = null;

export async function getConfig(): Promise<{ paperless_url: string }> {
  if (_configCache) return _configCache;
  _configCache = await apiFetch("/config");
  return _configCache!;
}

export function usePaperlessUrl(): string {
  const [url, setUrl] = useState("");
  useEffect(() => { getConfig().then((c) => setUrl(c.paperless_url)).catch(() => {}); }, []);
  return url;
}

export { getPaperlessDocUrl } from "./paperless-url";
