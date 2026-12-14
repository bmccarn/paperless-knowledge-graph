"use client";

import { useEffect, useLayoutEffect, useState, useCallback, useRef, type ReactNode } from "react";
import Link from "next/link";
import { useRouter } from "next/navigation";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Progress } from "@/components/ui/progress";
import { Skeleton } from "@/components/ui/skeleton";
import { Alert, AlertDescription, AlertTitle } from "@/components/ui/alert";
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from "@/components/ui/collapsible";
import { Toaster, type ToastMessage } from "@/components/ui/toast";
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
} from "@/components/ui/alert-dialog";
import { StatusLabel } from "@/components/status-label";
import { ArchiveIllustration } from "@/components/archive-illustration";
import { documentType } from "@/lib/categories";
import { TypeDot } from "@/components/kind-shape";
import { errMsg } from "@/lib/utils";
import { answerState, type AnswerMessage, type AnswerState } from "@/lib/answer-state";
import {
  ApiError, getStatus, pollWhileVisible, refreshFreshness, postSync, postReindex, postRepairDrift, getTask, cancelTask, graphSearch,
  listConversations, getConversation, getEntityReviewCandidates, getDocuments,
} from "@/lib/api";
import type { FreshnessDocumentRef, FreshnessStatus, HealthyStatusResponse } from "@/lib/types";
import { ArrowRight, ChevronDown, CircleAlert, CircleCheck, CircleX, Clock3, FileStack, Map, MessageSquareText, RefreshCw, Search, SkipForward, TriangleAlert, Users } from "lucide-react";
import { PageTitle } from "@/components/page-title";
import { taskFailureMessage } from "@/lib/task-failure";

interface TaskProgress {
  status: string;
  started: string;
  total_docs: number;
  processed: number;
  skipped: number;
  errors: number;
  current_doc: string;
  elapsed_seconds: number;
  docs_per_minute: number;
  estimated_remaining_seconds: number;
  recent_results: Array<{
    doc_id: number;
    title: string;
    status: string;
    entities?: number;
    relationships?: number;
    error?: string;
  }>;
  result?: { errors?: number } | null;
  error?: string;
}

interface RecentAnswer { id: string; question: string; state: AnswerState }
/** Each column is undefined while loading and null when its request failed. */
interface Overview { answers?: RecentAnswer[] | null; duplicates?: number | null; types?: [string, number][] | null }

const DUPLICATE_LIMIT = 50;

function formatTime(seconds: number): string {
  if (!seconds || seconds <= 0) return "0:00";
  const m = Math.floor(seconds / 60);
  const s = Math.floor(seconds % 60);
  return `${m}:${s.toString().padStart(2, "0")}`;
}

function formatRefs(refs: (FreshnessDocumentRef | number)[] = []): string {
  // Bare IDs are short, so show more of them than titled document refs.
  const limit = typeof refs[0] === "number" ? 8 : 5;
  const shown = refs.slice(0, limit).map((ref) =>
    typeof ref === "number" ? `#${ref}` : `#${ref.id}${ref.title ? ` ${ref.title}` : ""}`);
  const more = refs.length > limit ? ` +${refs.length - limit} more` : "";
  return `${shown.join(", ")}${more}`;
}

const DRIFT_ROWS: [string, keyof FreshnessStatus, Exclude<keyof NonNullable<FreshnessStatus["drift"]>, "sample_limit">][] = [
  ["Missing from the graph", "missing_documents", "missing_from_graph"],
  ["Extra in the graph", "extra_documents", "extra_in_graph"],
  ["Missing embeddings", "missing_embedding_documents", "missing_embeddings"],
  ["Extra embeddings", "extra_embedding_documents", "extra_embeddings"],
  ["Missing hashes", "missing_hash_documents", "missing_hashes"],
  ["Extra hashes", "extra_hash_documents", "extra_hashes"],
  ["Modified after sync", "modified_after_last_sync_documents", "modified_after_last_sync"],
  ["Changed since indexing", "changed_since_index_documents", "changed_since_index"],
  ["Waiting to retry after repeated failures", "deferred_failure_documents", "deferred_failures"],
];

const TASK_LABELS: Record<string, string> = {
  reindex: "Full reindex",
  sync: "Sync",
  "scheduled-sync": "Scheduled sync",
  "repair-drift": "Repair drift",
  "reindex-document": "Document reindex",
  entity_steward: "Entity steward",
};

function taskLabel(taskType: string): string {
  const words = taskType.replace(/[-_]/g, " ");
  return TASK_LABELS[taskType] || words.charAt(0).toUpperCase() + words.slice(1);
}

const TASK_STATES: Record<string, string> = {
  running: "Running", cancelling: "Cancelling", completed: "Completed", failed: "Failed", cancelled: "Cancelled",
};

/** "The index was updated at 12:00." Adds the date when the update was not today. */
function indexAge(lastSync: string | null): string {
  if (!lastSync) return "The index has not been updated yet.";
  const at = new Date(lastSync);
  const time = at.toLocaleTimeString("en-GB", { hour: "2-digit", minute: "2-digit" });
  if (at.toDateString() === new Date().toDateString()) return `The index was updated at ${time}.`;
  return `The index was updated on ${at.toLocaleDateString("en-GB", { day: "numeric", month: "short", year: "numeric" })} at ${time}.`;
}

/** The comparison made last, so a status read that began before Check again cannot bring back an older one. */
function newerComparison(shown: FreshnessStatus | undefined, read: FreshnessStatus | undefined) {
  return shown?.checked_at && read?.checked_at && Date.parse(shown.checked_at) > Date.parse(read.checked_at) ? shown : read;
}

/** "3 minutes ago", or hours from two hours on. */
function checkedAgo(seconds: number): string {
  const minutes = Math.max(1, Math.round(seconds / 60));
  if (minutes >= 120) return `${Math.round(minutes / 60)} hours ago`;
  return `${minutes} ${minutes === 1 ? "minute" : "minutes"} ago`;
}

type StoredMessage = AnswerMessage & { role: string };

/** The question and stored state of the last answer in each of the five newest conversations. */
async function recentAnswers(): Promise<RecentAnswer[]> {
  const list: { id: string }[] = (await listConversations(5)).slice(0, 5);
  const conversations = await Promise.all(list.map((row) => getConversation(row.id)));
  return conversations.flatMap((conversation): RecentAnswer[] => {
    const messages: StoredMessage[] = conversation.messages ?? [];
    const index = messages.findLastIndex((message) => message.role === "assistant");
    if (index < 0) return [];
    const question = messages.slice(0, index).findLast((message) => message.role === "user")?.content ?? conversation.title;
    return [{ id: conversation.id, question, state: answerState(messages[index]).state }];
  });
}

function Column({ title, icon: Icon, value, error, onRetry, children }: {
  title: string; icon: typeof Search; value: unknown; error: string; onRetry: () => void; children: ReactNode;
}) {
  const id = `${title.toLowerCase().replace(/\s+/g, "-")}-title`;
  return (
    <section aria-labelledby={id} aria-busy={value === undefined} className="min-w-0 space-y-3 border-t border-border pt-3">
      <h2 id={id} className="flex items-center gap-2 heading-16"><Icon aria-hidden className="size-[18px] text-ink" />{title}</h2>
      {value === undefined ? (
        <div className="space-y-2">{[0, 1, 2].map((row) => <Skeleton key={row} className="h-5" />)}</div>
      ) : value === null ? (
        <div role="alert" className="flex flex-wrap items-center gap-3 copy-14 text-error">
          {error}
          <Button size="sm" variant="outline" onClick={onRetry}>Retry</Button>
        </div>
      ) : children}
    </section>
  );
}

export default function DashboardPage() {
  const router = useRouter();
  const [status, setStatus] = useState<HealthyStatusResponse | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [activeTaskId, setActiveTaskId] = useState<string | null>(null);
  const [activeTaskType, setActiveTaskType] = useState<string>("");
  const [taskProgress, setTaskProgress] = useState<TaskProgress | null>(null);
  const [searchQuery, setSearchQuery] = useState("");
  const [searching, setSearching] = useState(false);
  const [searchFailed, setSearchFailed] = useState(false);
  const requests = useRef({ search: 0, overview: 0 });
  const [confirm, setConfirm] = useState<"reindex" | "repair" | null>(null);
  const [toast, setToast] = useState<ToastMessage | null>(null);
  const [checking, setChecking] = useState(false);
  const [overview, setOverview] = useState<Overview>({});
  const logRef = useRef<HTMLDivElement>(null);
  const followLog = useRef(true);
  const opener = useRef<HTMLButtonElement | null>(null);

  const showToast = (text: string) => setToast({ id: Date.now(), text });

  const fetchStatus = useCallback(() => {
    getStatus()
      .then((s) => {
        if (s.status === "degraded") {
          setError(s.error || "Backend degraded");
          return;
        }
        setStatus((previous) => ({ ...s, freshness: newerComparison(previous?.freshness, s.freshness) }));
        setError(null);
      })
      .catch((e) => setError(e.message));
  }, []);

  const checkAgain = () => {
    setChecking(true);
    // Apply the new comparison directly: a status read now could join a poll that started before it.
    refreshFreshness()
      .then((freshness) => setStatus((s) => s && { ...s, freshness }))
      .catch((e) => showToast(errMsg(e, "The check could not run.")))
      .finally(() => setChecking(false));
  };

  const loadOverview = useCallback(() => {
    const version = ++requests.current.overview;
    Promise.allSettled([
      recentAnswers(),
      getEntityReviewCandidates(DUPLICATE_LIMIT),
      getDocuments("", "", 0, 1),
    ]).then(([answers, duplicates, documents]) => version === requests.current.overview && setOverview({
      answers: answers.status === "fulfilled" ? answers.value : null,
      duplicates: duplicates.status === "fulfilled" ? duplicates.value.candidates.length : null,
      types: documents.status === "fulfilled"
        ? (Object.entries(documents.value.doc_types ?? {}) as [string, number][]).sort((a, b) => b[1] - a[1])
        : null,
    }));
  }, []);

  useEffect(() => {
    fetchStatus();
    loadOverview();
    const stop = pollWhileVisible(fetchStatus, 10000);
    const pending = requests.current;
    return () => { stop(); pending.search++; pending.overview++; };
  }, [fetchStatus, loadOverview]);

  // Select the running task before rendering its controls.
  if (!activeTaskId && status) {
    const runningTasks = Object.entries(status.active_tasks).filter(
      ([, info]) => {
        const s = typeof info === "object" && info !== null ? (info as Record<string, string>).status : info;
        return s === "running" || s === "cancelling";
      }
    );
    if (runningTasks.length > 0) {
      const [taskId, info] = runningTasks[0];
      setActiveTaskId(taskId);
      const taskType = typeof info === "object" && info !== null ? (info as Record<string, string>).type || "task" : "task";
      setActiveTaskType(taskLabel(taskType));
    }
  }

  // The initial read and visibility refreshes can finish out of order. Only
  // the newest read of this task may update progress or stop polling.
  useEffect(() => {
    if (!activeTaskId) return;
    let latest = 0;
    const readProgress = async () => {
      const mine = ++latest;
      try {
        const t = await getTask(activeTaskId);
        if (mine !== latest) return;
        setTaskProgress(t as TaskProgress);
        if (t.status === "completed" || t.status === "failed" || t.status === "cancelled") {
          stop();
          fetchStatus();
          setOverview({});
          loadOverview();
        }
      } catch (error) {
        // Keep progress through a temporary outage. A missing task can no longer be polled.
        if (mine !== latest || !(error instanceof ApiError && error.status === 404)) return;
        stop();
        setStatus(previous => {
          if (!previous) return previous;
          const tasks = { ...previous.active_tasks };
          delete tasks[activeTaskId];
          return { ...previous, active_tasks: tasks };
        });
        setActiveTaskId(null);
        setTaskProgress(null);
        showToast("The task is no longer available. Check the index status.");
        fetchStatus();
      }
    };
    const stop = pollWhileVisible(readProgress, 2000);
    void readProgress();
    return () => { latest++; stop(); };
  }, [activeTaskId, fetchStatus, loadOverview]);

  // Follow new log lines only while the log is scrolled to the bottom. Scroll the log itself, never the page.
  useLayoutEffect(() => {
    const log = logRef.current;
    if (log && followLog.current) log.scrollTop = log.scrollHeight;
  }, [taskProgress?.recent_results]);

  const startTask = async (start: () => Promise<{ task_id?: string; status?: string }>, label: string, startedMsg: string, failMsg: string) => {
    try {
      const res = await start();
      if (res.status === "noop" || !res.task_id) {
        showToast("No drift to repair.");
        fetchStatus();
        return;
      }
      followLog.current = true;
      setActiveTaskId(res.task_id);
      setActiveTaskType(label);
      setTaskProgress(null);
      showToast(startedMsg);
    } catch (e: unknown) {
      const msg = errMsg(e, failMsg);
      showToast(msg.includes("409") ? "A task is already running." : msg);
    }
  };

  const handleSync = () => startTask(postSync, "Sync", "Sync started.", "Failed to start sync");

  const handleDismiss = () => {
    setActiveTaskId(null);
    setTaskProgress(null);
  };

  const handleCancel = async () => {
    if (!activeTaskId) return;
    try {
      const result = await cancelTask(activeTaskId);
      setTaskProgress((prev) => prev ? { ...prev, status: result.status } : null);
    } catch (e) {
      showToast(errMsg(e, "Failed to cancel task"));
    }
  };

  const handleSearch = async () => {
    const query = searchQuery.trim();
    if (!query || searching) return;
    const version = ++requests.current.search;
    setSearching(true);
    setSearchFailed(false);
    try {
      const data = await graphSearch(query, undefined, 1);
      if (version !== requests.current.search) return;
      if (!Array.isArray(data.results)) {
        setSearchFailed(true);
        return;
      }
      const route = data.results.length ? "/graph" : "/query";
      router.push(`${route}?q=${encodeURIComponent(query)}`);
    } catch {
      // Only an actual empty result may pass the query to Ask for submission.
      if (version === requests.current.search) setSearchFailed(true);
    } finally {
      if (version === requests.current.search) setSearching(false);
    }
  };

  const frame = (children: ReactNode) => (
    <div className="h-full overflow-y-auto">
      <div className="mx-auto max-w-[1280px] space-y-6 p-4 md:px-12 md:py-10"><PageTitle name="Status" />{children}</div>
      <Toaster toast={toast} onDismiss={() => setToast(null)} />
    </div>
  );

  if (error && !status)
    return frame(<>
      <h1 className="page-title">Status</h1>
      <Alert variant="destructive">
        <CircleX aria-hidden strokeWidth={1.75} />
        <AlertTitle>The status could not be loaded.</AlertTitle>
        <AlertDescription>
          <p>{error}</p>
          <Button onClick={fetchStatus} size="sm" variant="outline" className="mt-1">Retry</Button>
        </AlertDescription>
      </Alert>
    </>);

  if (!status)
    return frame(<>
      <h1 className="page-title">Status</h1>
      <div role="status" aria-busy="true" aria-label="Loading status" className="space-y-6">
        <Skeleton className="h-6 max-w-xl" />
        <div className="flex gap-2"><Skeleton className="h-9 w-44" /><Skeleton className="h-9 w-28" /><Skeleton className="h-9 w-28" /></div>
        <div className="grid gap-6 md:grid-cols-3">{[0, 1, 2].map((column) => <Skeleton key={column} className="h-32" />)}</div>
      </div>
    </>);

  const tp = taskProgress;
  const isCancelling = tp?.status === "cancelling";
  const isRunning = !!activeTaskId && (!tp || tp.status === "running" || isCancelling);
  const isDone = tp?.status === "completed" || tp?.status === "failed" || tp?.status === "cancelled";
  const totalDone = (tp?.processed || 0) + (tp?.skipped || 0) + (tp?.errors || 0);
  const freshness = status.freshness;
  const lastFailedExtraction = freshness?.last_failed_extraction;
  const freshnessDriftDetails = freshness
    ? DRIFT_ROWS.map(([label, countKey, refsKey]) => ({
        label,
        count: Number(freshness[countKey]) || 0,
        detail: formatRefs(freshness.drift?.[refsKey]),
      })).filter((item) => item.count > 0)
    : [];
  const behind = !!freshness && (freshness.stale || freshnessDriftDetails.length > 0);
  const { answers, duplicates, types } = overview;

  return frame(<>
    <header className="flex flex-col gap-4 md:flex-row md:items-end md:justify-between">
      <h1 className="page-title">Status</h1>
      <form
        role="search"
        onSubmit={(e) => { e.preventDefault(); handleSearch(); }}
        className="flex w-full gap-2 md:max-w-sm"
      >
        <div className="relative flex-1">
          <Search aria-hidden className="absolute left-3 top-1/2 size-4 -translate-y-1/2 text-fg-muted" strokeWidth={1.75} />
          <Input
            value={searchQuery}
            onChange={(e) => {
              requests.current.search++;
              setSearching(false);
              setSearchFailed(false);
              setSearchQuery(e.target.value);
            }}
            placeholder="Search the knowledge graph..."
            aria-label="Search the knowledge graph"
            className="pl-9"
          />
        </div>
        <Button type="submit" variant="outline" size="icon" aria-label="Search" loading={searching} disabled={!searchQuery.trim()}>
          <Search strokeWidth={1.75} />
        </Button>
      </form>
    </header>

    {searchFailed && <Alert variant="destructive">
      <CircleX aria-hidden />
      <AlertTitle>The graph search failed.</AlertTitle>
      <AlertDescription className="flex items-center gap-3">
        Your search was not sent to Ask.
        <Button size="sm" variant="outline" onClick={handleSearch}>Retry</Button>
      </AlertDescription>
    </Alert>}

    <section aria-label="Archive summary" className="relative isolate flex items-center justify-between gap-4 overflow-hidden rounded-lg border border-border bg-surface px-4 py-5 md:px-8 md:py-7">
      <div className="min-w-0">
        <p className="max-w-[30ch] text-balance font-(family-name:--font-geist-serif-regular) text-[24px] leading-tight tracking-[-0.02em] tabular-nums md:text-[32px] xl:text-[36px]">
          The archive holds <span className="text-ink">{status.graph.documents.toLocaleString()}</span> documents and <span className="text-ink">{status.graph.entities.toLocaleString()}</span> entities.
        </p>
        <p className="mt-3 flex items-center gap-2 label-13 text-fg-muted">
          <Clock3 aria-hidden className="size-4 shrink-0" />{indexAge(status.last_sync)}
        </p>
        <div className="mt-4 flex flex-wrap items-center gap-x-4 gap-y-2">
          <Button asChild><Link href="/graph"><Map />Explore graph</Link></Button>
          <Link href="/documents" className="inline-flex min-h-11 items-center gap-1.5 label-13 font-medium text-ink hover:underline">
            Documents<ArrowRight aria-hidden className="size-4" />
          </Link>
        </div>
      </div>
      <ArchiveIllustration className="hidden w-[42%] max-w-[448px] shrink-0 md:block" />
    </section>

    {freshness?.refresh_due && (
      <p className="label-13 flex flex-wrap items-center gap-x-3 gap-y-1 text-fg-muted">
        Paperless was last compared with the index {checkedAgo(freshness.age_seconds ?? 0)}.
        <Button size="sm" variant="outline" onClick={checkAgain} loading={checking}>Check again</Button>
      </p>
    )}

    {error && (
      <Alert variant="destructive">
        <CircleX aria-hidden strokeWidth={1.75} />
        <AlertTitle>{error}</AlertTitle>
        <AlertDescription>Showing the last successful status. Counts may be out of date.</AlertDescription>
      </Alert>
    )}

    {behind && (
      <Alert variant="warning">
        <TriangleAlert aria-hidden strokeWidth={1.75} />
        <AlertTitle className="line-clamp-none">The index is behind Paperless.</AlertTitle>
        <AlertDescription className="text-fg">
          <p>
            Paperless has {freshness.paperless_documents.toLocaleString()} documents and the index has {freshness.indexed_documents.toLocaleString()}.
            {freshness.missing_documents > 0 && ` ${freshness.missing_documents.toLocaleString()} ${freshness.missing_documents === 1 ? "is" : "are"} missing from the index.`}
          </p>
          <div className="flex flex-wrap items-center gap-x-4 gap-y-2">
            <Button size="sm" onClick={handleSync} disabled={isRunning}>Sync now</Button>
            {(freshnessDriftDetails.length > 0 || freshness.latest_paperless_title) && (
              <Collapsible>
                <CollapsibleTrigger className="group inline-flex min-h-8 items-center gap-1 label-13 text-fg underline underline-offset-4">
                  Details<ChevronDown aria-hidden className="size-4 transition-transform duration-(--dur-3) group-data-[state=open]:rotate-180" strokeWidth={1.75} />
                </CollapsibleTrigger>
                <CollapsibleContent className="space-y-1 pt-2 label-13 text-fg-muted">
                  {freshnessDriftDetails.map((item) => (
                    <p key={item.label}>
                      <span className="font-medium text-fg">{item.label}:</span>{" "}
                      <span className="tabular-nums">{item.count.toLocaleString()}</span>
                      {item.detail && <span> ({item.detail})</span>}
                    </p>
                  ))}
                  {freshness.latest_paperless_title && (
                    <p>
                      Latest Paperless change: {freshness.latest_paperless_title}
                      {freshness.latest_paperless_modified && ` (${new Date(freshness.latest_paperless_modified).toLocaleString()})`}
                    </p>
                  )}
                </CollapsibleContent>
              </Collapsible>
            )}
          </div>
        </AlertDescription>
      </Alert>
    )}

    <div className="grid gap-2 sm:flex sm:flex-wrap">
      <Button onClick={handleSync} disabled={isRunning} loading={isRunning && activeTaskType === "Sync"} variant="outline"><RefreshCw />Sync new documents</Button>
      <Button variant="outline" onClick={(e) => { opener.current = e.currentTarget; setConfirm("repair"); }} disabled={isRunning} loading={isRunning && activeTaskType === "Repair drift"}>Repair drift</Button>
      <Button variant="outline" onClick={(e) => { opener.current = e.currentTarget; setConfirm("reindex"); }} disabled={isRunning} loading={isRunning && activeTaskType === "Full reindex"}>Full reindex</Button>
    </div>

    {tp && (
      <section aria-labelledby="task-title" className="space-y-3 rounded-[10px] border border-border bg-surface p-4">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <h2 id="task-title" className="heading-16">
            {activeTaskType} <span className="label-13 font-normal text-fg-muted">{TASK_STATES[tp.status] ?? tp.status}</span>
          </h2>
          {tp.status === "running" && <Button variant="destructive" size="sm" onClick={handleCancel}>Cancel</Button>}
          {isDone && <Button variant="ghost" size="sm" onClick={handleDismiss}>Dismiss</Button>}
        </div>
        <Progress value={totalDone} max={tp.total_docs || 1} aria-label={`${activeTaskType} progress`} />
        {isCancelling && (
          <p role="status" className="label-13 text-fg-muted">
            Cancelling. Finishing documents already in progress before another task can start.
          </p>
        )}
        {tp.status === "failed" && (
          <p role="alert" className="label-13 text-error">{taskFailureMessage(tp)}</p>
        )}
        <p className="label-13 text-fg-muted tabular-nums">
          {totalDone} of {tp.total_docs || "?"} documents
          {tp.skipped > 0 && `, ${tp.skipped} skipped`}
          {tp.errors > 0 && `, ${tp.errors} error${tp.errors !== 1 ? "s" : ""}`}.
          {tp.docs_per_minute > 0 && ` ${tp.docs_per_minute} per minute.`}
          {isRunning && tp.estimated_remaining_seconds > 0 && ` About ${formatTime(tp.estimated_remaining_seconds)} left.`}
          {isDone && ` ${TASK_STATES[tp.status]} in ${formatTime(tp.elapsed_seconds)}.`}
        </p>
        {isRunning && tp.current_doc && <p className="truncate label-13 text-fg-muted">Now: {tp.current_doc}</p>}
        {tp.recent_results?.length > 0 && (
          <div
            ref={logRef}
            role="log"
            aria-label={`${activeTaskType} log`}
            tabIndex={0}
            onScroll={(e) => {
              const log = e.currentTarget;
              followLog.current = log.scrollHeight - log.scrollTop - log.clientHeight < 8;
            }}
            className="max-h-40 overflow-y-auto rounded-md bg-sunken p-2"
          >
            <ol className="space-y-1">
              {tp.recent_results.map((r, i) => (
                <li key={`${r.doc_id}-${i}`} className="flex items-start gap-1.5 label-12 text-fg-muted">
                  {r.status === "processed" ? (
                    <CircleCheck aria-label="Processed" className="mt-0.5 size-3.5 shrink-0 text-verified" strokeWidth={1.75} />
                  ) : r.status === "skipped" ? (
                    <SkipForward aria-label="Skipped" className="mt-0.5 size-3.5 shrink-0" strokeWidth={1.75} />
                  ) : (
                    <CircleAlert aria-label="Error" className="mt-0.5 size-3.5 shrink-0 text-error" strokeWidth={1.75} />
                  )}
                  <span className="min-w-0 truncate">{r.title || `Document #${r.doc_id}`}</span>
                  {r.status === "processed" && r.entities !== undefined && (
                    <span className="ml-auto shrink-0 tabular-nums">{r.entities} {r.entities === 1 ? "entity" : "entities"}</span>
                  )}
                  {r.status === "error" && r.error && (
                    <span className="ml-auto max-w-[160px] shrink-0 truncate text-error">{r.error}</span>
                  )}
                </li>
              ))}
            </ol>
          </div>
        )}
      </section>
    )}

    {lastFailedExtraction && (
      <Alert variant="destructive">
        <CircleX aria-hidden strokeWidth={1.75} />
        <AlertTitle className="line-clamp-none">
          The last extraction failed: {lastFailedExtraction.title || `Document #${lastFailedExtraction.doc_id}`}
        </AlertTitle>
        {lastFailedExtraction.error && <AlertDescription><p className="line-clamp-2">{lastFailedExtraction.error}</p></AlertDescription>}
      </Alert>
    )}

    <div className="grid gap-6 md:grid-cols-3">
      <Column title="Recent answers" icon={MessageSquareText} value={answers} error="Could not load recent answers." onRetry={() => { setOverview({}); loadOverview(); }}>
        {answers?.length ? (
          <ul className="space-y-2">
            {answers.map((answer) => (
              <li key={answer.id}>
                <Link href={`/query?conversation=${encodeURIComponent(answer.id)}`} className="flex min-h-11 items-start gap-3 rounded-md py-1.5 hover:bg-raised">
                  <StatusLabel status={answer.state} size="sm" className="mt-0.5 w-24 shrink-0" />
                  <span className="min-w-0 line-clamp-2 label-13 text-fg">{answer.question}</span>
                </Link>
              </li>
            ))}
          </ul>
        ) : (
          <p className="copy-14 text-fg-muted">
            No answers yet. <Link href="/query" className="text-fg underline underline-offset-4">Ask a question</Link>
          </p>
        )}
      </Column>
      <Column title="Possible duplicates" icon={Users} value={duplicates} error="Could not load possible duplicates." onRetry={() => { setOverview({}); loadOverview(); }}>
        {duplicates ? (
          <p className="copy-14 text-fg-muted">
            <span className="text-lg font-semibold text-fg tabular-nums">{duplicates === DUPLICATE_LIMIT ? `${DUPLICATE_LIMIT}+` : duplicates}</span>{" "}
            {duplicates === 1 ? "pair" : "pairs"} to review.{" "}
            <Link href="/entities/review" className="mt-1 flex min-h-11 items-center gap-2 font-medium text-ink hover:underline">
              Review on Entities<ArrowRight className="size-4" aria-hidden />
            </Link>
          </p>
        ) : (
          <p className="copy-14 text-fg-muted">No possible duplicates right now.</p>
        )}
      </Column>
      <Column title="Archive by type" icon={FileStack} value={types} error="Could not load document types." onRetry={() => { setOverview({}); loadOverview(); }}>
        {types?.length ? (
          <ul className="space-y-3">
            {types.map(([type, count]) => (
              <li key={type} className="grid grid-cols-[1fr_auto] items-center gap-x-3 gap-y-1">
                <TypeDot type={type} />
                <span className="label-13 text-fg tabular-nums">{count.toLocaleString()}</span>
                <span aria-hidden className="col-span-2 h-1.5 overflow-hidden rounded-full bg-raised">
                  <span className="block h-full rounded-full" style={{ background: documentType(type).color, width: `${100 * count / Math.max(1, types[0][1])}%` }} />
                </span>
              </li>
            ))}
          </ul>
        ) : (
          <p className="copy-14 text-fg-muted">No documents indexed yet.</p>
        )}
      </Column>
    </div>

    <AlertDialog open={confirm !== null} onOpenChange={(open) => { if (!open) setConfirm(null); }}>
      {/* Without a Trigger, Radix has nowhere to return focus; send it back to the button that opened the dialog. */}
      <AlertDialogContent onCloseAutoFocus={(e) => { e.preventDefault(); opener.current?.focus(); }}>
        <AlertDialogHeader>
          <AlertDialogTitle>{confirm === "reindex" ? "Reindex every document?" : "Repair drift?"}</AlertDialogTitle>
          <AlertDialogDescription>
            {confirm === "reindex"
              ? "This prepares and replaces the index for every document. Existing document data stays available while each replacement is prepared. It can take a long time; vector indexes and entity resolution run afterwards."
              : "This reindexes only the drifted documents that the freshness check reported, and removes graph, vector and hash data for documents no longer in Paperless."}
          </AlertDialogDescription>
        </AlertDialogHeader>
        <AlertDialogFooter>
          <AlertDialogCancel>Cancel</AlertDialogCancel>
          <AlertDialogAction onClick={() => confirm === "reindex"
            ? startTask(postReindex, "Full reindex", "Full reindex started.", "Failed to start reindex")
            : startTask(postRepairDrift, "Repair drift", "Drift repair started.", "Failed to start drift repair")}>
            {confirm === "reindex" ? "Full reindex" : "Repair drift"}
          </AlertDialogAction>
        </AlertDialogFooter>
      </AlertDialogContent>
    </AlertDialog>
  </>);
}
