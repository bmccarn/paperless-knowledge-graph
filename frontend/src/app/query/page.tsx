"use client";

import { ArchiveIllustration } from "@/components/archive-illustration";
import { PageTitle } from "@/components/page-title";
import { TimelineDates, TimelineEvent, TimelineReceipt } from "@/components/timeline-dates";
import { QuestionCoverage, QuestionCoverageReceipt } from "@/components/question-coverage";
import { ClaimProse } from "@/components/claim-prose";
import { ClaimTable, type OmittedUnit, type TableClaim } from "@/components/claim-table";
import { SourceLinks, SourceList } from "@/components/source-list";
import { TypeDot } from "@/components/kind-shape";
import { formatSourceDate } from "@/lib/answer-state";
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from "@/components/ui/collapsible";
import { answerView } from "@/lib/answer-state";
import { StreamStatus, VerdictLine } from "@/components/answer-status";
import { Alert, AlertDescription } from "@/components/ui/alert";

import { useState, useRef, useEffect, useEffectEvent, useCallback, useLayoutEffect, useMemo, Suspense } from "react";
import { useSearchParams } from "next/navigation";
import { Button } from "@/components/ui/button";
import { ConversationList } from "@/components/conversation-list";
import { QueryModes, QueryModel, modeName, type QueryMode } from "@/components/query-controls";
import { Textarea } from "@/components/ui/textarea";
import { Badge } from "@/components/ui/badge";

import { Tooltip, TooltipContent, TooltipTrigger } from "@/components/ui/tooltip";
import { Sheet, SheetContent, SheetHeader, SheetTitle, SheetDescription } from "@/components/ui/sheet";
import {
  postQueryStream,
  AttemptConflict,
  ApiError,
  getAttemptStatus,
  type AttemptStatus,
  listConversations,
  createConversation,
  getConversation,
  renameConversation,
  deleteConversation, getModels, generateTitle, usePaperlessUrl, ModelInfo} from "@/lib/api";
import {
  Send,
  ArrowUpRight,
  House,
  Receipt,
  ShieldCheck,
  Loader2,
  History,
  Copy,
  Check,
  ChevronRight,
} from "lucide-react";

interface Source {
  document_id?: number;
  title?: string;
  doc_type?: string;
  excerpt_count?: number;
  similarity?: number;
  paperless_url?: string;
  chunk_index?: number;
  excerpt?: string;
  date?: string;
  date_signals?: Record<string, string[]>;
  source_quality?: { score?: number; tier?: string; reasons?: string[] };
}

interface SourceSummary {
  latest_source_date?: string | null;
  latest_check_used?: boolean;
  source_count?: number;
  newer_docs_may_exist?: boolean;
  trust_score?: number;
  trust_level?: string;
  trust_reasons?: string[];
  trust_penalties?: string[];
  trust_dimensions?: Record<string, number>;
  audit_status?: string;
  claim_summary?: Record<string, number>;
  evidence_coverage?: Record<string, unknown>;
  verification_status?: string;
  unsupported_claim_count?: number;
  stale_or_conflicting_claim_count?: number;
  timeline_event_count?: number;
}

interface QueryPlan {
  mode?: string;
  intent?: string;
  domain?: string;
  requires_current?: boolean;
  needs_timeline?: boolean;
  strategy?: string;
  planner?: string;
  subqueries?: Array<{ role?: string; query?: string }>;
}

interface TraceStep {
  step: string;
  status?: string;
  detail?: string;
  data?: Record<string, unknown>;
}

interface Verification {
  status?: string;
  partial?: { omitted_count: number; original_total: number; original_supported: number; omitted_units?: OmittedUnit[] };
  supported_claims?: string[];
  unsupported_claims?: string[];
  stale_or_conflicting_claims?: string[];
  missing_evidence?: string[];
  notes?: string[];
}

interface ClaimLedger {
  candidate_text?: string;
  summary?: Record<string, number>;
  claims?: Array<{
    claim?: string;
    support_status?: string;
    status?: string;
    document_id?: number;
    source_title?: string;
    evidence_id?: string;
    evidence_excerpt?: string;
    evidence_quote?: string;
    references?: Array<{ document_id: number; quote: string; source_title?: string }>;
    date?: string;
    source_quality?: string;
    notes?: string;
  }>;
}

interface EvidencePack {
  coverage?: Record<string, unknown>;
  source_documents?: Array<{
    document_id?: number;
    title?: string;
    doc_type?: string;
    chunks?: number;
    best_quality_score?: number;
    best_quality_tier?: string;
    structured_fact_count?: number;
    date_signals?: Record<string, string[]>;
  }>;
  items?: Array<{
    id?: string;
    document_id?: number;
    chunk_index?: number;
    title?: string;
    doc_type?: string;
    source_quality?: { score?: number; tier?: string; reasons?: string[] };
    date_signals?: Record<string, string[]>;
    structured_fact_count?: number;
    exact_term_hits?: number;
    excerpt?: string;
  }>;
}

interface Message {
  id?: string;
  role: "user" | "assistant";
  content: string;
  sources?: Source[];
  timestamp?: number;
  queryTime?: number;
  query_time_ms?: number;
  /** No complete event arrived: a stream error, an HTTP error or a dropped stream. */
  failed?: boolean;
  /** With `failed`: the server lost the worker before it answered. */
  interrupted?: boolean;
  /** With `failed`: the server's public failure text; without it the page shows a generic failure. */
  failure?: string;
  /** With `failed`: the tracked attempt that Retry runs again, with its submitted settings. */
  attempt?: RetryTarget;
  cached?: boolean;
  confidence?: number;
  evidence?: { score?: number; level?: string };
  source_dates?: Record<string, string>;
  follow_ups?: string[];
  source_summary?: SourceSummary;
  query_plan?: QueryPlan;
  trace?: TraceStep[];
  verification?: Verification;
  claim_ledger?: ClaimLedger;
  evidence_pack?: EvidencePack;
  timeline_events?: TimelineEvent[];
  finalization?: { disposition?: string; timeline?: TimelineReceipt; pipeline_version?: string; answer_verified?: boolean;
    question_coverage?: QuestionCoverageReceipt };
}

interface RetryTarget { id: string; mode: string; model: string }

interface Conversation {
  id: string;
  title: string;
  message_count: number;
  last_message_at?: string;
  messages?: Message[];
}

// Unsent composer text by conversation ID, in this tab only. The key "" is the unsaved new conversation.
const DRAFTS = "ask-drafts";
function readDrafts(): Record<string, string> {
  try { return JSON.parse(sessionStorage.getItem(DRAFTS) || "{}"); } catch { return {}; }
}
/** Saves or, for empty text, removes a draft; with `onlyIf`, only while the stored draft still equals it. */
function writeDraft(id: string, text: string, onlyIf?: string) {
  const drafts = readDrafts();
  if (onlyIf !== undefined && drafts[id] !== onlyIf) return;
  if (text) drafts[id] = text; else delete drafts[id];
  try { sessionStorage.setItem(DRAFTS, JSON.stringify(drafts)); } catch { /* storage unavailable: the text stays on screen */ }
}

// The Ask destination and, by conversation, the tracked submission not yet seen to finish, in this tab only.
const TAB = "ask-tab";
interface Pending { id: string; question: string; mode: QueryMode; model?: string; retryOf?: string }
interface TabState { conversation?: string; pending?: Record<string, Pending> }
function readTab(): TabState {
  try { return JSON.parse(sessionStorage.getItem(TAB) || "{}"); } catch { return {}; }
}
function writeTab(tab: TabState) {
  try { sessionStorage.setItem(TAB, JSON.stringify(tab)); } catch { /* storage unavailable: a reload opens a new conversation */ }
}
/** Forgets the conversation's pending submission once the server has decided it. */
function settlePending(convId: string, id: string) {
  const tab = readTab();
  if (tab.pending?.[convId]?.id !== id) return;
  delete tab.pending[convId];
  writeTab(tab);
}
/** A version 4 UUID; crypto.randomUUID needs a secure context, and the app may be served over plain HTTP. */
function newSubmissionId() {
  const b = crypto.getRandomValues(new Uint8Array(16));
  b[6] = (b[6] & 0x0f) | 0x40;
  b[8] = (b[8] & 0x3f) | 0x80;
  const h = Array.from(b, x => x.toString(16).padStart(2, "0")).join("");
  return `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20)}`;
}
const sleep = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));

/** Saved history; a failed or interrupted attempt's question gets that outcome right after it. Other unanswered questions stay as saved. */
function withFailure(messages: Message[], status: AttemptStatus | null): Message[] {
  if (status?.state !== "failed" && status?.state !== "interrupted") return messages;
  const at = messages.findIndex(m => m.id === status.question.message_id);
  if (at < 0 || messages[at + 1]?.role === "assistant") return messages;
  const outcome: Message = { role: "assistant", content: "", failed: true, interrupted: status.state === "interrupted",
    failure: status.error || undefined, attempt: { id: status.attempt_id, mode: status.mode, model: status.model } };
  return [...messages.slice(0, at + 1), outcome, ...messages.slice(at + 1)];
}

/** The new conversation's composer text: unsent typed text wins over a draft link's text. */
function newConversationDraft(link = "") {
  const kept = readDrafts()[""] ?? "";
  return kept.trim() || !link ? kept : link;
}

function CopyButton({ text }: { text: string }) {
  const [copied, setCopied] = useState(false);
  const handleCopy = async () => {
    await navigator.clipboard.writeText(text);
    setCopied(true);
    setTimeout(() => setCopied(false), 2000);
  };
  return (
    <Tooltip>
      <TooltipTrigger asChild>
        <button aria-label={copied ? "Answer copied" : "Copy answer"} onClick={handleCopy} className="text-muted-foreground hover:text-foreground transition-colors p-1 rounded hover:bg-accent">
          {copied ? <Check className="h-3 w-3 text-verified" /> : <Copy className="h-3 w-3" />}
        </button>
      </TooltipTrigger>
      <TooltipContent>{copied ? "Copied!" : "Copy answer"}</TooltipContent>
    </Tooltip>
  );
}

/**
 * The query plan, the trace and the evidence summary, closed by default.
 * Claim text from the verifier only shows with answer text, so a withheld draft never reaches the page.
 */
function HowChecked({ msg, showClaims }: { msg: Message; showClaims: boolean }) {
  const plan = msg.query_plan, summary = msg.source_summary, verification = msg.verification;
  const planLine = [plan?.intent && `Intent ${plan.intent}`, plan?.domain && `Domain ${plan.domain}`, plan?.planner && `${plan.planner} planner`]
    .filter(Boolean).join(" · ");
  const flagged = (summary?.unsupported_claim_count || 0) + (summary?.stale_or_conflicting_claim_count || 0);
  const notes = [
    ...(summary?.newer_docs_may_exist ? ["Retrieval does not establish completeness of the archive; newer or conflicting records may exist."] : []),
    ...(flagged ? [`The verifier flagged ${summary?.unsupported_claim_count || 0} unsupported and ${summary?.stale_or_conflicting_claim_count || 0} stale or conflicting claims.`] : []),
    ...(summary?.trust_penalties ?? []),
    ...(summary?.trust_reasons ?? []),
    ...(showClaims ? [
      ...(verification?.unsupported_claims ?? []).map(claim => `Unsupported: ${claim}`),
      ...(verification?.stale_or_conflicting_claims ?? []).map(claim => `Stale or conflicting: ${claim}`),
      ...(verification?.missing_evidence ?? []).map(gap => `Missing evidence: ${gap}`),
    ] : []),
  ];
  const trace = msg.trace ?? [];
  if (!planLine && !plan?.strategy && !plan?.subqueries?.length && !trace.length && !notes.length) return null;
  const heading = "mb-1 label-12 font-medium text-fg";
  return (
    <Collapsible>
      <CollapsibleTrigger className="group inline-flex min-h-11 items-center gap-1.5 label-14 text-fg md:min-h-8">
        <ChevronRight aria-hidden className="size-4 text-fg-muted transition-transform duration-(--dur-2) group-aria-expanded:rotate-90" strokeWidth={1.75} />
        How this was checked
      </CollapsibleTrigger>
      <CollapsibleContent className="space-y-4 pt-2 pl-[22px] label-13 text-fg-muted">
        {(planLine || plan?.strategy || plan?.subqueries?.length) && (
          <div>
            <h3 className={heading}>Query plan</h3>
            {planLine && <p>{planLine}</p>}
            {plan?.strategy && <p>{plan.strategy}</p>}
            {plan?.subqueries?.length ? (
              <ul className="mt-1 space-y-0.5">
                {plan.subqueries.map((q, idx) => <li key={idx}><span className="text-fg-subtle">{q.role || "query"}</span> {q.query}</li>)}
              </ul>
            ) : null}
          </div>
        )}
        {trace.length > 0 && (
          <div>
            <h3 className={heading}>Trace</h3>
            <ol className="space-y-0.5">
              {trace.map((step, idx) => <li key={idx}><span className="text-fg">{step.step}</span>: {step.detail || step.status}</li>)}
            </ol>
          </div>
        )}
        {notes.length > 0 && (
          <div>
            <h3 className={heading}>Evidence summary</h3>
            <ul className="space-y-0.5">{notes.map((note, idx) => <li key={idx}>{note}</li>)}</ul>
          </div>
        )}
      </CollapsibleContent>
    </Collapsible>
  );
}

function QueryContent() {
  const searchParams = useSearchParams();
  const initialQuery = searchParams.get("q") || "";
  const selectedConversation = searchParams.get("conversation") || "";
  const initialDraft = searchParams.get("draft") || "";

  const paperlessBaseUrl = usePaperlessUrl();
  const [conversations, setConversations] = useState<Conversation[]>([]);
  const [conversationsError, setConversationsError] = useState(false);
  const [modelsError, setModelsError] = useState(false);
  const [activeConvId, setActiveConvId] = useState<string | null>(null);
  const [messages, setMessages] = useState<Message[]>([]);
  // The page renders only in the browser (useSearchParams under Suspense), so tab storage is readable on the first render.
  const [input, setInput] = useState(() => selectedConversation ? "" : newConversationDraft(initialDraft));
  const [loading, setLoading] = useState(false);
  const [showHistory, setShowHistory] = useState(false);
  const [showHistoryDesktop, setShowHistoryDesktop] = useState(true);
  const [statusMessage, setStatusMessage] = useState("");
  // A stream error's reason is on screen while the saved attempt is still being read: no progress line.
  const [failureShown, setFailureShown] = useState(false);
  const [elapsed, setElapsed] = useState(0);
  const [followUpSuggestions, setFollowUpSuggestions] = useState<string[]>([]);
  const [models, setModels] = useState<ModelInfo[]>([]);
  const [selectedModel, setSelectedModel] = useState<string>("");
  const [defaultModel, setDefaultModel] = useState<string>("");
  const [selectedSource, setSelectedSource] = useState<Source | null>(null);
  // The selected claim of each answer, by message index; shared by its prose, margin notes, claim table and sources.
  const [activeClaims, setActiveClaims] = useState<Record<number, number>>({});
  const [queryMode, setQueryMode] = useState<QueryMode>("strict");
  // The running question's mode and resolved model, for the status line.
  const [submitted, setSubmitted] = useState<{ mode: string; model: string } | null>(null);
  const [missing, setMissing] = useState(false);
  // Elapsed time at a known moment; ticks add monotonic time, so a wrong or changed wall clock cannot skew it.
  const timerAnchor = useRef({ ms: 0, at: 0 });
  const composerRef = useRef<HTMLDivElement>(null);
  const messagesRef = useRef<HTMLDivElement>(null);
  const textareaRef = useRef<HTMLTextAreaElement>(null);
  const viewVersion = useRef(0);
  const activeConversation = useRef<string | null>(null);
  const busy = useRef(false);
  const startTimer = (ms: number) => {
    timerAnchor.current = { ms, at: performance.now() };
    setElapsed(Math.floor(ms / 1000));
  };
  const clearStream = () => {
    setStatusMessage("");
    setFailureShown(false);
    startTimer(0);
    setSubmitted(null);
  };
  const invalidateView = () => {
    viewVersion.current++;
    busy.current = false;
    setLoading(false);
    clearStream();
    setFollowUpSuggestions([]);
    setSelectedSource(null);
    setActiveClaims({});
    setMissing(false);
  };
  useEffect(() => () => { viewVersion.current++; busy.current = false; }, []);
  useEffect(() => {
    const composer = composerRef.current;
    const messages = messagesRef.current;
    if (!composer || !messages) return;
    const observer = new ResizeObserver(() => {
      messages.style.setProperty("--composer-height", `${composer.getBoundingClientRect().height}px`);
    });
    observer.observe(composer);
    return () => observer.disconnect();
  }, []);


  // Only the newest list request may replace the sidebar, so a slow earlier response cannot hide a new conversation.
  // A failed request is not an empty list: the error stays until a request succeeds, so Retry never flashes "No conversations yet".
  const listVersion = useRef(0);
  const loadConversations = useCallback(() => {
    const version = ++listVersion.current;
    return listConversations().then(list => {
      if (version !== listVersion.current) return;
      setConversations(list);
      setConversationsError(false);
    }).catch((e) => {
      console.error("Failed to load conversations:", e);
      if (version === listVersion.current) setConversationsError(true);
    });
  }, []);

  // Without models the Send still works: the request names no model, so the server chooses its default.
  const loadModels = useCallback(() => getModels().then(data => {
    setModels(data.models);
    setDefaultModel(data.default);
    setSelectedModel((current) => current || data.default);
    setModelsError(false);
  }).catch((e) => {
    console.error("Failed to load models:", e);
    setModelsError(true);
  }), []);

  useEffect(() => {
    loadModels();
  }, [loadModels]);

  useEffect(() => {
    loadConversations();
  }, [loadConversations]);

  useEffect(() => {
    // Keep the new verdict visible instead of jumping to the end of a long answer.
    const latest = messagesRef.current?.querySelectorAll("article[aria-label=Answer], h2.question");
    latest?.[latest.length - 1]?.scrollIntoView({ block: "start", behavior: "instant" });
  }, [messages, loading]);

  // Whole seconds since the question started (by the server's count when following an attempt), for the status line.
  useEffect(() => {
    if (!loading) return;
    const timer = setInterval(() => {
      const { ms, at } = timerAnchor.current;
      setElapsed(Math.floor((ms + performance.now() - at) / 1000));
    }, 1000);
    return () => clearInterval(timer);
  }, [loading]);

  /**
   * Reads an attempt's status (the latest one without an ID) until it ends. Returns null when the server has no
   * such attempt, and undefined when the view changed. Transport errors show Reconnecting and read again; this never sends.
   * With `showQuestion`, a running attempt's question joins the transcript if it is not there yet.
   */
  const followAttempt = async (convId: string, attemptId: string | undefined, isCurrent: () => boolean, showQuestion = false): Promise<AttemptStatus | null | undefined> => {
    for (;;) {
      let status: AttemptStatus;
      try {
        status = await getAttemptStatus(convId, attemptId);
      } catch (e) {
        if (!isCurrent()) return undefined;
        if (e instanceof ApiError && e.status === 404) return null;
        setStatusMessage("Reconnecting…");
        await sleep(2000);
        if (!isCurrent()) return undefined;
        continue;
      }
      if (!isCurrent()) return undefined;
      attemptId = status.attempt_id;
      if (status.state !== "running") return status;
      const question = status.question;
      if (showQuestion) setMessages(current => current.some(m => m.id === question.message_id) ? current
        : [...current, { id: question.message_id, role: "user", content: question.content }]);
      startTimer(status.elapsed_ms);
      setStatusMessage(status.step || "Starting");
      setSubmitted({ mode: status.mode, model: status.model });
      await sleep(1000);
      if (!isCurrent()) return undefined;
    }
  };

  /** Reads the saved history, showing Reconnecting and reading again after a transport error. A 404 is thrown. */
  const readHistory = async (convId: string, isCurrent: () => boolean): Promise<Message[] | undefined> => {
    for (;;) {
      try {
        const full = await getConversation(convId);
        return isCurrent() ? full.messages || [] : undefined;
      } catch (e) {
        if (!isCurrent() || (e instanceof ApiError && e.status === 404)) throw e;
        setStatusMessage("Reconnecting…");
        await sleep(2000);
        if (!isCurrent()) return undefined;
      }
    }
  };

  /** Shows the attempt's outcome, reading history again only when it lacks that outcome. Returns the history shown. */
  const showOutcome = async (convId: string, history: Message[], status: AttemptStatus | null, isCurrent: () => boolean,
    earlier: AttemptStatus | null = null) => {
    const outcome = status && (status.assistant_message_id ?? status.question.message_id);
    if (outcome && !history.some(m => m.id === outcome)) {
      const fresh = await readHistory(convId, isCurrent);
      if (!fresh) return undefined;
      history = fresh;
    }
    // This tab's own earlier attempt keeps its failure when a newer attempt ends after it; on a shared turn (a retry), the newer outcome wins.
    setMessages(withFailure(withFailure(history, status), earlier));
    setFollowUpSuggestions(history.findLast(m => m.role === "assistant")?.follow_ups ?? []);
    return history;
  };

  /** A question this tab sent is now known to the server: its composer text is no longer a draft. */
  const accepted = (convId: string, question: string) => {
    if ((readDrafts()[convId] ?? "").trim() !== question) return;
    writeDraft(convId, "");
    if (activeConversation.current === convId) setInput("");
  };

  const updateInput = (text: string) => {
    setInput(text);
    writeDraft(activeConversation.current ?? "", text);
  };

  const showNewConversation = (draft: string) => {
    invalidateView();
    activeConversation.current = null;
    setActiveConvId(null);
    writeTab({ pending: readTab().pending });
    setMessages([]);
    updateInput(draft);
    setFollowUpSuggestions([]);
    setShowHistory(false);
    textareaRef.current?.focus();
  };
  const handleNewConversation = () => showNewConversation("");

  /** With `retry`, runs that tracked attempt's saved question again on its own turn instead of adding a turn. */
  const handleSubmit = async (question?: string, mode: QueryMode = queryMode, retry?: RetryTarget) => {
    // Composer text stays, and stays saved, until the server accepts it.
    const text = input;
    const q = question || text.trim();
    if (!q || busy.current) return;
    const version = ++viewVersion.current;
    const isCurrent = () => version === viewVersion.current;
    busy.current = true;
    setLoading(true);
    clearStream();
    setFollowUpSuggestions([]);
    setSubmitted(retry ? { mode: retry.mode, model: retry.model } : { mode, model: selectedModel || defaultModel });

    let convId = activeConversation.current;
    if (!convId) {
      try {
        const conv = await createConversation();
        if (!isCurrent()) return;
        convId = conv.id as string;
        activeConversation.current = convId;
        setActiveConvId(convId);
        loadConversations();
        // The new conversation's composer text now belongs to the saved conversation.
        writeDraft(convId, readDrafts()[""] ?? "");
        writeDraft("", "");
      } catch (e) {
        console.error("Failed to create conversation:", e);
      }
    }
    if (!isCurrent()) return;

    const userMsg: Message = { role: "user", content: q, timestamp: Date.now() };
    const newMessages = retry ? messages.filter(m => m.attempt !== retry) : [...messages, userMsg];
    // A retry's outcome takes the retried outcome's place, right after its question, even if later turns follow.
    const at = retry ? messages.findIndex(m => m.attempt === retry) : -1;
    const withOutcome = (outcome: Message) => at < 0 ? [...newMessages, outcome]
      : [...newMessages.slice(0, at), outcome, ...newMessages.slice(at)];
    setMessages(newMessages);

    const startTime = Date.now();
    let completed = false;
    let submissionId = "";
    // The server's public failure text for this send: a stream error event or a rejected request.
    let reported = "";
    // Accumulates the final answer and its trust artifacts; nothing shows until the complete event.
    const acc: Message = {
      role: "assistant", content: "", sources: [], cached: false,
      follow_ups: [], trace: [], timeline_events: [],
    };
    const snapshot = (): Message => ({ ...acc, timestamp: Date.now(), queryTime: Date.now() - startTime });

    try {
      // Without a saved conversation the question is not sent; the failure below offers Retry.
      if (!convId) throw new Error("The conversation could not be saved");
      // A deliberate resend of a question whose acceptance was never confirmed keeps its ID, so the server runs it at most once.
      let model = retry ? retry.model : selectedModel || undefined;
      const tab = readTab();
      const pending = tab.pending?.[convId];
      // A send made before the model list loaded omitted the model; the loaded default is the same request.
      const reuse = pending && pending.question === q && pending.mode === mode && pending.retryOf === retry?.id
        && (pending.model === model || (pending.model === undefined && model === defaultModel));
      if (reuse) model = pending.model;
      submissionId = reuse ? pending.id : newSubmissionId();
      writeTab({ conversation: convId, pending: { ...tab.pending, [convId]: { id: submissionId, question: q, mode, model, retryOf: retry?.id } } });
      const submitted = convId;
      const accepted = () => {
        // A suggestion leaves unrelated text; Retry of the composer's own question clears it.
        // A tracked Retry runs its saved question, so the composer holds an independent draft even if the text matches.
        if (retry || text.trim() !== q) return;
        writeDraft(submitted, "", text);
        if (activeConversation.current === submitted) setInput(current => current === text ? "" : current);
      };
      for await (const event of postQueryStream(q, convId, model, mode, accepted, submissionId, retry?.id)) {
        if (!isCurrent()) return;
        switch (event.type) {
          case "status":
            setStatusMessage(event.message || "");
            break;
          case "complete":
            completed = true;
            if (event.answer) acc.content = event.answer;
            acc.sources = event.sources || [];
            acc.cached = event.cached || false;
            acc.confidence = event.confidence;
            acc.follow_ups = event.follow_up_suggestions || [];
            acc.source_summary = event.source_summary || undefined;
            acc.query_plan = event.query_plan || undefined;
            acc.trace = event.trace || acc.trace;
            acc.verification = event.verification || undefined;
            acc.claim_ledger = event.claim_ledger || undefined;
            acc.evidence_pack = event.evidence_pack || undefined;
            acc.timeline_events = event.timeline_events || [];
            acc.finalization = event.finalization;
            acc.evidence = event.evidence;
            acc.source_dates = event.source_dates;
            break;
          case "error":
            reported = event.message || "";
            throw new Error(reported || "Stream error");
        }
      }

      if (!isCurrent()) return;
      if (!completed) throw new Error("Stream ended before final verification");
      settlePending(convId, submissionId);
      const followUps = acc.follow_ups || [];
      const allMessages = withOutcome(snapshot());
      setMessages(allMessages);
      clearStream();
      setFollowUpSuggestions(followUps);
      loadConversations();

      // Generate AI title after first assistant response
      const userMsgCount = allMessages.filter((m: Message) => m.role === "user").length;
      const assistantMsgCount = allMessages.filter((m: Message) => m.role === "assistant").length;
      if (userMsgCount === 1 && assistantMsgCount === 1 && convId) {
        const firstUserMsg = allMessages.find((m: Message) => m.role === "user")?.content;
        if (firstUserMsg) {
          generateTitle(firstUserMsg).then(async (title) => {
            try {
              await renameConversation(convId, title);
              // Update sidebar immediately
              setConversations(prev => prev.map(c => c.id === convId ? { ...c, title } : c));
            } catch (e) {
              console.error("Failed to set AI title:", e);
            }
          }).catch(() => {});
        }
      }
    } catch (e) {
      if (!isCurrent()) return;
      if (e instanceof ApiError) reported = e.detail;
      // A terminal stream error shows its reason now, with no progress line; reading the saved attempt below adds Retry's settings and can take a while.
      // A 4xx rejection is final, and shows now too. A 5xx waits for that read: a proxy 502 can follow a failure the server saved.
      if (reported && (!(e instanceof ApiError) || e.status < 500)) {
        setMessages(withOutcome({ role: "assistant", content: "", failed: true, failure: reported, attempt: retry, timestamp: Date.now(), queryTime: Date.now() - startTime }));
        setFailureShown(true);
      }
      // The server decides what happened: read the attempt instead of guessing from the broken stream.
      let attemptId: string | undefined = submissionId || undefined;
      if (e instanceof AttemptConflict) {
        if (convId) settlePending(convId, submissionId);
        attemptId = e.detail.attempt_id;
        // A losing retry follows the winning reader's attempt; its question is not a draft.
        if (e.detail.reason === "attempt_active" && !retry) {
          // Another reader's question is running here: follow it, and keep this one as an editable draft.
          setMessages(messages);
          if (convId && text.trim() !== q) { setInput(q); writeDraft(convId, q); }
        }
      }
      if (convId && attemptId) {
        try {
          // Another reader's question is not on screen yet; this tab's own question already is.
          const status = await followAttempt(convId, attemptId, isCurrent, attemptId !== submissionId);
          if (status === undefined) return;
          if (status) {
            if (status.attempt_id === submissionId) { settlePending(convId, submissionId); if (!retry) accepted(convId, q); }
            // The stream's own error text is the saved text, shown as received. A rejection's detail (a proxy 502) never replaces the saved failure.
            const own = reported && !(e instanceof ApiError) && status.state === "failed" && status.attempt_id === submissionId;
            await showOutcome(convId, newMessages, own ? { ...status, error: reported } : status, isCurrent);
            if (isCurrent()) { clearStream(); loadConversations(); }
            return;
          }
        } catch { /* the conversation is gone: show the failure below */ }
        if (!isCurrent()) return;
      }
      // Not accepted: the composer keeps the question, and Retry resends it with the same submission ID.
      setMessages(withOutcome({ role: "assistant", content: "", failed: true, failure: reported || undefined, attempt: retry, timestamp: Date.now(), queryTime: Date.now() - startTime }));
      clearStream();
    } finally {
      if (isCurrent()) { busy.current = false; setLoading(false); }
    }
  };

  // The memoized answers call the latest render's submit handler: its mode, model, messages and composer text.
  const latestSubmit = useRef(handleSubmit);
  useLayoutEffect(() => { latestSubmit.current = handleSubmit; });

  const restored = useRef(false);
  const submitInitialQuery = useEffectEvent((question: string) => handleSubmit(question));

  useEffect(() => {
    // Let Strict Mode cancel its rehearsal before consuming the question.
    const timer = setTimeout(() => {
      // Only on arrival: a later URL change must not reopen the tab destination.
      const arrival = !restored.current;
      restored.current = true;
      const url = new URL(window.location.href);
      const draft = url.searchParams.get("draft");
      // A draft link or a question link opens a new conversation, which becomes the tab destination.
      if (draft || url.searchParams.has("q")) writeTab({ pending: readTab().pending });
      if (draft) {
        url.searchParams.delete("draft");
        window.history.replaceState(null, "", url);
        const text = newConversationDraft(draft);
        setInput(text);
        writeDraft("", text);
        textareaRef.current?.focus();
        return;
      }
      const question = url.searchParams.get("q");
      if (!question) {
        // An explicit conversation link wins over the tab destination.
        const destination = readTab().conversation;
        if (arrival && destination && !url.searchParams.has("conversation")) loadSelectedConversation(destination);
        return;
      }
      url.searchParams.delete("q");
      // Consume the question before any request so a reload cannot submit it again.
      window.history.replaceState(null, "", url);
      submitInitialQuery(question);
    }, 0);
    return () => clearTimeout(timer);
  }, [initialQuery, initialDraft]);

  const handleKeyDown = (e: React.KeyboardEvent) => {
    if (e.key === "Enter" && !e.shiftKey && !e.nativeEvent.isComposing) {
      e.preventDefault();
      handleSubmit();
    }
  };

  const loadConversation = async (conv: Pick<Conversation, "id" | "title">) => {
    invalidateView();
    const version = viewVersion.current;
    const isCurrent = () => version === viewVersion.current;
    activeConversation.current = conv.id;
    setActiveConvId(conv.id);
    writeTab({ ...readTab(), conversation: conv.id });
    setMessages([]);
    // Shown before the request, so a failed open keeps the draft.
    setInput(readDrafts()[conv.id] ?? "");
    busy.current = true;
    setLoading(true);
    setStatusMessage("Loading conversation...");
    try {
      let history = await readHistory(conv.id, isCurrent);
      if (!history) return;
      setMessages(history);
      setShowHistory(false);
      // Send stays disabled until the status reads show whether a question is still running here.
      const mine = readTab().pending?.[conv.id];
      let ownStatus: AttemptStatus | null = null;
      if (mine) {
        // The first history read can precede the question's admission, so the status supplies it if needed.
        const own = await followAttempt(conv.id, mine.id, isCurrent, true);
        if (own === undefined) return;
        const draft = (readDrafts()[conv.id] ?? "").trim();
        ownStatus = own;
        if (own) {
          settlePending(conv.id, mine.id);
          if (!mine.retryOf) accepted(conv.id, mine.question);
          // Its outcome shows now, even if a newer attempt runs after it.
          history = await showOutcome(conv.id, history, own, isCurrent);
          if (!history) return;
        } else if (!mine.retryOf && (!draft || draft === mine.question)) {
          // Never accepted and not edited since: offer it again with its settings. Send reuses its submission ID.
          setInput(mine.question);
          writeDraft(conv.id, mine.question);
          setQueryMode(mine.mode);
          setSelectedModel(mine.model ?? "");
        }
      }
      // The latest attempt can be another reader's, newer than this tab's own.
      const status = await followAttempt(conv.id, undefined, isCurrent, true);
      if (status === undefined) return;
      await showOutcome(conv.id, history, status, isCurrent, ownStatus);
    } catch (e) {
      if (!isCurrent()) return;
      if (e instanceof ApiError && e.status === 404) setMissing(true);
      console.error("Failed to load conversation:", e);
    } finally {
      if (isCurrent()) {
        busy.current = false;
        setLoading(false);
        clearStream();
      }
    }
  };

  const loadSelectedConversation = useEffectEvent((id: string) => loadConversation({ id, title: "" }));
  useEffect(() => {
    if (!selectedConversation) return;
    const timer = setTimeout(() => {
      const url = new URL(window.location.href);
      url.searchParams.delete("conversation");
      window.history.replaceState(null, "", url);
      loadSelectedConversation(selectedConversation);
    }, 0);
    return () => clearTimeout(timer);
  }, [selectedConversation]);

  const handleDeleteConversation = async (id: string) => {
    await deleteConversation(id);
    writeDraft(id, "");
    if (activeConversation.current === id) showNewConversation(readDrafts()[""] ?? "");
    await loadConversations();
  };

  const handleRename = async (id: string, title: string) => {
    await renameConversation(id, title);
    await loadConversations();
  };

  // The sheet shows a source's date only from the answer's source_dates, like the source list.
  const openSource = useCallback((source: Source, dates?: Record<string, string>) =>
    setSelectedSource({ ...source, date: dates?.[String(source.document_id)] }), []);

  const renderConversationList = () => <ConversationList conversations={conversations} unavailable={conversationsError} onRetry={loadConversations} activeId={activeConvId}
    onNew={handleNewConversation} onOpen={loadConversation} onRename={handleRename} onDelete={handleDeleteConversation} />;

  return (
    <div className="flex h-full overflow-hidden">
      {/* Desktop history sidebar */}
      {showHistoryDesktop && (
        <div className="hidden md:flex w-64 min-w-[180px] max-w-[400px] resize-x overflow-hidden border-r flex-col bg-surface shrink-0">
          <div className="flex items-center justify-between border-b px-3 py-2.5 flex-none">
            <span className="text-xs font-medium flex items-center gap-1.5 text-muted-foreground">
              <History className="h-3.5 w-3.5" /> Conversations
            </span>
          </div>
          {renderConversationList()}
        </div>
      )}

      {/* Mobile history sheet */}
      <Sheet open={showHistory} onOpenChange={setShowHistory}>
        <SheetContent side="left" className="w-[300px] p-0 flex flex-col" onEscapeKeyDown={event => {
          if ((event.target as HTMLElement)?.getAttribute("aria-label") === "Conversation title") event.preventDefault();
        }}>
          <SheetHeader className="border-b px-4 py-3">
            <SheetTitle className="text-sm flex items-center gap-1.5">
              <History className="h-4 w-4" /> Conversations
            </SheetTitle>
            <SheetDescription className="sr-only">Open, rename, or delete a saved conversation.</SheetDescription>
          </SheetHeader>
          {renderConversationList()}
        </SheetContent>
      </Sheet>

      <Sheet open={!!selectedSource} onOpenChange={(open) => !open && setSelectedSource(null)}>
        <SheetContent side="right" className="w-[380px] sm:w-[460px] p-0 flex flex-col">
          {selectedSource && (() => {
            const title = selectedSource.title || `Document ${selectedSource.document_id}`;
            return <>
              <SheetHeader className="border-b px-4 py-3 pr-12">
                <SheetTitle className="doc-title">{title}</SheetTitle>
                <SheetDescription className="flex flex-wrap items-center gap-x-3 label-12 text-fg-subtle tabular-nums">
                  {selectedSource.doc_type && <TypeDot type={selectedSource.doc_type} className="label-12" />}
                  {selectedSource.date && <span>{formatSourceDate(selectedSource.date)}</span>}
                  <span className="sr-only">The retrieved excerpt from this source.</span>
                </SheetDescription>
              </SheetHeader>
              <div className="flex-1 overflow-y-auto p-4 space-y-4">
                <div>
                  <h3 className="mb-1.5 label-12 font-medium text-fg-muted">Retrieved excerpt</h3>
                  <p className="ocr whitespace-pre-wrap">{selectedSource.excerpt || "No excerpt was returned for this source."}</p>
                </div>
                <SourceLinks source={selectedSource} paperlessBaseUrl={paperlessBaseUrl} />
              </div>
            </>;
          })()}
        </SheetContent>
      </Sheet>

      {/* Chat area */}
      <div className="flex-1 flex flex-col min-w-0">
        <div className="flex flex-none items-center justify-between border-b bg-surface px-3 py-3 md:px-6">
          <div className="flex items-center gap-2">
            {/* Mobile: show history button */}
            <Button variant="ghost" size="icon" className="md:hidden" aria-label="Open conversations" onClick={() => setShowHistory(true)}>
              <History className="h-4 w-4" />
            </Button>
            <h1 className="page-title">Ask</h1>
          </div>
          {/* Desktop: toggle history */}
          <Tooltip>
            <TooltipTrigger asChild>
              <Button variant="ghost" size="icon" className="h-8 w-8 hidden md:inline-flex" aria-label={showHistoryDesktop ? "Hide conversations" : "Show conversations"} onClick={() => setShowHistoryDesktop(!showHistoryDesktop)}>
                <History className="h-4 w-4" />
              </Button>
            </TooltipTrigger>
            <TooltipContent>Toggle history</TooltipContent>
          </Tooltip>
        </div>

        {/* Positioned, so absolute descendants (sr-only text) overflow this column and not the app frame, which scrollIntoView would then shift. */}
        <div ref={messagesRef} className="relative flex-1 overflow-y-auto app-scroll">
          <div className="@container max-w-3xl min-[1180px]:max-w-[1028px] mx-auto px-3 md:px-4 py-4 md:py-6 space-y-4">
            <QueryModes value={queryMode} onChange={setQueryMode} />
            {missing && (
              <Alert variant="destructive">
                <AlertDescription className="gap-3">
                  <p>This conversation was deleted or is no longer available.</p>
                  <Button size="sm" onClick={handleNewConversation}>Start a new conversation</Button>
                </AlertDescription>
              </Alert>
            )}
            {messages.length === 0 && !loading && !missing && (
              <div className="mx-auto max-w-[520px] py-2 md:py-5">
                <ArchiveIllustration className="mx-auto mb-4 w-52 md:w-72 [@media(max-height:700px)]:hidden" />
                <p className="page-title text-center">Ask a question about your documents.</p>
                <div className="mt-5 divide-y divide-border border-y">
                  {/* Suggestions fill the draft. Only the composer submits it. */}
                  {([
                    ["What are my current insurance policies?", ShieldCheck, "var(--cat-agree)"],
                    ["What tax documents do I have for this year?", Receipt, "var(--cat-money)"],
                    ["Show home-related documents by date.", House, "var(--cat-place)"],
                  ] as const).map(([question, Icon, color]) =>
                    <button key={question} type="button" className="group flex min-h-14 w-full items-center gap-3 px-2 py-2 text-left copy-14 hover:bg-raised"
                      onClick={() => { setInput(question); writeDraft(activeConversation.current ?? "", question); textareaRef.current?.focus(); }}>
                      <Icon aria-hidden className="size-[18px] shrink-0" style={{ color }} />
                      {question}
                      <ArrowUpRight aria-hidden className="ml-auto size-4 shrink-0 text-fg-subtle group-hover:text-ink" />
                    </button>)}
                </div>
              </div>
            )}

            {/* Memoized: a key press or a timer tick must not match every claim to its quotes again. */}
            {useMemo(() => messages.map((msg, i) => {
              if (msg.role === "user") return <h2 key={i} className={`question ${i === 0 ? "pt-0" : "pt-6"}`}>{msg.content}</h2>;
              const view = answerView(msg);
              const question = messages[i - 1]?.role === "user" ? messages[i - 1].content : "";
              const seconds = msg.queryTime ?? msg.query_time_ms;
              const verdict = <VerdictLine state={view.state} reason={view.reason} level={view.level}
                seconds={seconds != null ? seconds / 1000 : undefined} />;
              const sourceCount = msg.sources?.length ?? 0;
              // Only audited states have claim results to show; Fast and withheld ledgers are not shown.
              const audited = ["verified", "documented", "partial"].includes(view.state);
              const claims: TableClaim[] = audited ? msg.claim_ledger?.claims ?? [] : [];
              const omitted = audited ? msg.verification?.partial?.omitted_units ?? [] : [];
              const select = (n: number) => setActiveClaims(current => ({ ...current, [i]: n }));
              // Audited sources carry no type; the evidence pack has it for the same document.
              const sources = (msg.sources ?? []).map(s => s.doc_type ? s
                : { ...s, doc_type: msg.evidence_pack?.items?.find(item => item.document_id === s.document_id && item.doc_type)?.doc_type });
              return (
              <article key={i} aria-label="Answer" className="space-y-4 @min-[58rem]:pr-[356px]">
                {view.state === "failed" || view.state === "interrupted" ? (
                  <Alert variant={view.state === "failed" ? "destructive" : "warning"} className="[&_[data-testid=verdict]]:border-0 [&_[data-testid=verdict]]:p-0">
                    <AlertDescription className="gap-3">
                      {verdict}
                      {msg.attempt && <p className="label-12 [overflow-wrap:anywhere]">
                        Asked in {modeName(msg.attempt.mode)} mode with {models.find(m => m.id === msg.attempt?.model)?.name ?? msg.attempt.model}
                      </p>}
                      {/* A tracked attempt can be retried only while it is the latest: a later answer or tracked outcome means a newer attempt. */}
                      {question && (!msg.attempt || !messages.slice(i + 1).some(m => m.role === "assistant" && (!m.failed || m.attempt)))
                        && <Button size="sm" onClick={() => msg.attempt
                        ? latestSubmit.current(question, msg.attempt.mode as QueryMode, msg.attempt) : latestSubmit.current(question)} disabled={loading}>Retry</Button>}
                    </AlertDescription>
                  </Alert>
                ) : verdict}
                {view.prose !== null && (
                  <ClaimProse id={`answer-${i}`} text={view.prose} state={view.state}
                    claims={msg.claim_ledger?.candidate_text ? msg.claim_ledger.claims : undefined} sourceDates={msg.source_dates}
                    active={activeClaims[i] ?? null} onSelect={select} />
                )}
                {view.state === "withheld" && (
                  <div className="flex flex-wrap gap-2">
                    {question && <Button onClick={() => { setQueryMode("deep"); latestSubmit.current(question, "deep"); }} disabled={loading}>Ask again in Deep mode</Button>}
                    {sourceCount > 0 && (
                      <Button variant="outline" onClick={() => document.getElementById(`sources-${i}`)?.focus()}>
                        Review the {sourceCount} {sourceCount === 1 ? "document" : "documents"}
                      </Button>
                    )}
                  </div>
                )}
                {view.prose !== null && (
                  <div className="flex flex-wrap items-center gap-2">
                    {msg.cached && <Badge variant="outline">cached</Badge>}
                    <CopyButton text={view.prose} />
                  </div>
                )}

                  <QuestionCoverage receipt={msg.finalization?.question_coverage} />

                  {(claims.length > 0 || omitted.length > 0) && (
                    <ClaimTable id={`claims-${i}`} claims={claims} omitted={omitted} sourceDates={msg.source_dates}
                      active={activeClaims[i] ?? null} onSelect={n => {
                        select(n);
                        // After the render that shows the note on a phone, as a claim number does.
                        requestAnimationFrame(() => document.getElementById(`note-answer-${i}-${n}`)?.scrollIntoView({ block: "nearest" }));
                      }} />
                  )}

                  <TimelineDates events={msg.timeline_events}
                    receipt={msg.finalization?.timeline} answerId={`answer-${i}`} onSource={source => openSource(source, msg.source_dates)} />

                  {sources.length > 0 && (
                    <SourceList id={`sources-${i}`} sources={sources} claims={claims} sourceDates={msg.source_dates}
                      active={activeClaims[i]} paperlessBaseUrl={paperlessBaseUrl} onOpen={source => openSource(source, msg.source_dates)} />
                  )}

                  <HowChecked msg={msg} showClaims={view.prose !== null} />
              </article>
              );
            }), [messages, activeClaims, loading, models, paperlessBaseUrl, openSource])}

            {loading && !failureShown && <StreamStatus step={statusMessage || "Starting"} seconds={elapsed}
              detail={submitted ? `${modeName(submitted.mode)} · ${models.find(m => m.id === submitted.model)?.name ?? submitted.model}` : undefined} />}

            {/* Follow-up suggestions */}
            {followUpSuggestions.length > 0 && !loading && (
              <div className="space-y-2 pt-2">
                <p className="label-12 font-medium text-fg-muted">Suggested follow-ups</p>
                <div className="flex flex-col items-start gap-2">
                  {followUpSuggestions.map((suggestion, i) => (
                    <Button key={i} variant="outline" className="h-auto min-h-11 whitespace-normal text-left justify-start" onClick={() => handleSubmit(suggestion)}>{suggestion}</Button>
                  ))}
                </div>
              </div>
            )}

          </div>
        </div>

        {/* Input */}
        <div ref={composerRef} className="flex-none border-t bg-surface p-3 md:px-6 md:py-4">
          <div className="max-w-3xl min-[1180px]:max-w-[996px] mx-auto space-y-2">
            <div className="flex items-center justify-between gap-2">
              <label htmlFor="question" className="label-14 shrink-0">Ask a question</label>
              <QueryModel models={models} unavailable={modelsError} onRetry={loadModels} value={selectedModel || defaultModel} defaultModel={defaultModel} onChange={setSelectedModel} />
            </div>
            <form onSubmit={(e) => { e.preventDefault(); handleSubmit(); }} className="flex gap-2 items-end">
              <Textarea
                ref={textareaRef}
                id="question"
                value={input}
                onChange={(e) => updateInput(e.target.value)}
                onKeyDown={handleKeyDown}
                placeholder="Ask a question..."
                disabled={loading}
                className="flex-1 min-h-[44px] max-h-[160px] text-base md:text-sm resize-none"
                rows={1}
              />
              <Button type="submit" aria-label="Send question" disabled={loading || !input.trim()} size="icon" className="h-[44px] w-[44px] shrink-0">
                {loading ? <Loader2 className="h-4 w-4 animate-spin" /> : <Send className="h-4 w-4" />}
              </Button>
            </form>
          </div>
        </div>
      </div>
    </div>
  );
}

export default function QueryPage() {
  return (
    <>
      <PageTitle name="Ask" />
      <Suspense fallback={
        <div className="flex h-full flex-col items-center justify-center gap-4">
          <h1 className="page-title">Ask</h1>
          <Loader2 className="h-8 w-8 animate-spin text-primary/40" />
        </div>
      }>
        <QueryContent />
      </Suspense>
    </>
  );
}
