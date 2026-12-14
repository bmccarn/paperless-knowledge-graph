"use client";

import { useEffect, useRef, useState } from "react";
import Link from "next/link";
import { ArrowLeft, ArrowUpRight, BadgeCheck, CheckCircle2, GitMerge, History, ScanSearch, Undo2, UserRoundPen } from "lucide-react";
import { Button } from "@/components/ui/button";
import { Dialog, DialogClose, DialogContent, DialogDescription, DialogTitle, DialogTrigger } from "@/components/ui/dialog";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { KindShape } from "@/components/kind-shape";
import { ApiError, unmergeEntity } from "@/lib/api";
import { commitMerge, editAlias, getIdentity, previewMerge, type AliasAction, type Identity, type Match, type MergePreview, type Review } from "@/lib/identity-review";
import { plural } from "@/lib/graph-inspector";
import { errMsg } from "@/lib/utils";
import { AliasHistory, AliasList } from "./aliases";
import { MergeDetails } from "./merge-details";
import { RecordPicker } from "./record-picker";

interface Props {
  initial?: Identity;
  duplicate?: Match;
  disabled?: boolean;
  onChanged: (keptId: string, removed: string[]) => void;
}

const body = "min-h-0 min-w-0 flex-1 overflow-y-auto overscroll-contain px-4 py-4 md:px-6 md:py-5 [@media(max-height:480px)]:py-2";
const footer = "flex shrink-0 flex-wrap items-center justify-between gap-2 border-t bg-surface px-4 py-3 md:px-6 [@media(max-height:480px)]:py-1.5";
const field = "min-h-0 min-w-0 flex flex-1 flex-col";

function Heading({ title, description }: { title: string; description: string }) {
  return (
    <div className="shrink-0 px-4 pt-4 pr-14 md:px-6 md:pt-5 md:pr-14 [@media(max-height:480px)]:flex [@media(max-height:480px)]:items-center [@media(max-height:480px)]:gap-4 [@media(max-height:480px)]:pt-2">
      <DialogTitle tabIndex={-1} className="page-title! max-h-[18dvh] overflow-y-auto [overflow-wrap:anywhere] focus-visible:outline-none!">{title}</DialogTitle>
      <DialogDescription className="mt-1 label-13 text-fg-muted [overflow-wrap:anywhere]">{description}</DialogDescription>
    </div>
  );
}

function Problem({ message, reload }: { message: string; reload?: () => void }) {
  return (
    <div role="alert" className="flex flex-wrap items-center justify-between gap-2 border-y border-error-line bg-error-bg px-4 py-3 copy-14 text-error md:px-6">
      <span className="min-w-0 flex-1 break-words">{message}</span>
      {reload && <Button size="sm" variant="outline" onClick={reload}>Reload</Button>}
    </div>
  );
}

interface Actions {
  busy: boolean;
  run: (action: () => Promise<void>) => void;
  changed: (id: string, removed: string[]) => void;
}

function Preview({ records, primary, onBack, onChoose, onMerged, busy, run }: {
  records: { uuid: string }[]; primary: string; onBack: () => void; onChoose: (id: string) => void;
  onMerged: (plan: MergePreview, mergeId: string) => void;
} & Pick<Actions, "busy" | "run">) {
  const [plan, setPlan] = useState<MergePreview>();
  const [error, setError] = useState("");
  const [submitted, setSubmitted] = useState(false);
  useEffect(() => {
    const controller = new AbortController();
    previewMerge(primary, records, controller.signal).then(result => {
      if (controller.signal.aborted) return;
      const byId = new Map(result.records.map(row => [row.uuid, row]));
      setPlan({ ...result, records: records.map(row => byId.get(row.uuid)!) });
    }).catch(error => {
      if (!controller.signal.aborted) setError(error instanceof ApiError ? error.detail : "Could not preview the merge.");
    });
    return () => controller.abort();
  }, [primary, records]);
  return (
    <>
      <Heading title="Preview merge" description="Check the evidence and choose which record to keep." />
      <div className={body}>
        {error ? <Problem message={error} /> : plan ? <MergeDetails plan={plan} selected={primary} busy={busy || submitted} choose={onChoose} />
          : <p role="status" className="copy-14 text-fg-muted">Comparing documents and relationships…</p>}
      </div>
      <div className={footer}>
        <Button size="sm" variant="ghost" disabled={busy} onClick={onBack}><ArrowLeft />Back</Button>
        <Button disabled={plan?.primary_uuid !== primary || submitted || !!error} loading={busy} onClick={() => plan && run(async () => {
          setSubmitted(true);
          const result = await commitMerge(plan);
          onMerged(plan, result.merge_id);
        })}><GitMerge />Merge {records.length} records</Button>
      </div>
    </>
  );
}

function Workspace({ initial, duplicate, busy, run, changed, onSearch, clearError }: {
  initial: Identity; duplicate?: Match; onSearch?: () => void; clearError: () => void;
} & Actions) {
  const [review, setReview] = useState<Review>();
  const [error, setError] = useState("");
  const [retry, setRetry] = useState(0);
  const [tab, setTab] = useState("matches");
  const [selected, setSelected] = useState<Match[]>(duplicate ? [duplicate] : []);
  const [preview, setPreview] = useState<{ primary: string; records: { uuid: string }[] }>();
  const [alias, setAlias] = useState<AliasAction>();
  const [notice, setNotice] = useState("");
  const [merged, setMerged] = useState<{ plan: MergePreview; id: string }>();
  const [undone, setUndone] = useState(false);
  const reload = () => { setReview(undefined); setError(""); setRetry(n => n + 1); };
  useEffect(() => {
    const controller = new AbortController();
    getIdentity(initial.uuid, controller.signal).then(result => {
      if (!controller.signal.aborted) setReview(result);
    }).catch(error => {
      if (!controller.signal.aborted) setError(errMsg(error, "Could not load this record."));
    });
    return () => controller.abort();
  }, [initial.uuid, retry]);
  const stage = merged ? "result" : alias ? "alias" : preview ? "preview" : "review";
  const container = useRef<HTMLDivElement>(null);
  useEffect(() => { container.current?.querySelector<HTMLElement>('[data-slot="dialog-title"]')?.focus(); }, [stage]);
  const onReview = (action: AliasAction) => { setAlias(action); setNotice(""); clearError(); };
  const showPreview = () => {
    clearError();
    setPreview({ primary: initial.uuid, records: [{ uuid: initial.uuid }, ...selected] });
  };
  let content;
  if (merged) {
    const { plan, id } = merged;
    const name = plan.records.find(row => row.uuid === plan.primary_uuid)!.name;
    content = (
      <>
        <Heading title={undone ? "Merge undone" : "Records merged"} description={undone
          ? "The graph restored the original records and their links."
          : `The graph combined ${plan.records.length} records under ${name}.`} />
        <div className={body}>
          <div className="flex items-center gap-3 rounded-lg bg-accent-bg p-4 text-ink" role="status">
            <CheckCircle2 aria-hidden className="size-6 shrink-0" />
            <p className="copy-14">{undone ? "You can review these records again and choose a different group." : `${plural(Object.keys(plan.documents).length, "document")} and ${plural(plan.links.length, "relationship")} now belong to this record.`}</p>
          </div>
          {!undone && <p className="mt-4 copy-14 text-fg-muted">You can also undo this group in <DialogClose asChild><Link className="text-ink underline" href="/entities/review#recent-merges">Recent merges</Link></DialogClose>. Undo later edits and linked merges first.</p>}
        </div>
        <div className={footer}>
          {!undone && <Button variant="outline" loading={busy} onClick={() => run(async () => {
            await unmergeEntity(id, "Undone from Manage identity");
            setUndone(true);
            changed(initial.uuid, []);
          })}><Undo2 />Undo merge</Button>}
          <DialogClose asChild><Button disabled={busy} className="ml-auto">Done</Button></DialogClose>
        </div>
      </>
    );
  } else if (preview) {
    content = <Preview {...preview} busy={busy} run={run}
      onChoose={primary => { clearError(); setPreview({ ...preview, primary }); }}
      onBack={() => { clearError(); setPreview(undefined); }}
      onMerged={(plan, id) => {
        setMerged({ plan, id });
        changed(plan.primary_uuid, plan.records.map(row => row.uuid).filter(uid => uid !== plan.primary_uuid));
      }} />;
  } else if (alias && review) {
    const remove = alias.action === "remove";
    const undo = alias.action === "undo";
    const forms = review.aliases.find(row => row.name === alias.alias)?.forms ?? [];
    content = (
      <>
        <Heading title={undo ? "Undo alias change?" : remove ? "Remove alias?" : "Confirm alias?"}
          description={undo ? "The graph will restore the previous aliases." : remove
            ? "Future documents will no longer match through this alias. Existing links stay together."
            : "Only confirm this name if it refers to the same entity. Future documents can use this match."} />
        <div className={body}>
          <div className="grid gap-2 rounded-lg bg-sunken p-4 [overflow-wrap:anywhere]">
            <span className="flex items-center gap-2 label-14 font-semibold"><KindShape label={review.label} bare />{review.name}</span>
            <span className="copy-14 text-fg-muted">{[alias.alias, ...forms].join(" · ")}</span>
          </div>
        </div>
        <div className={footer}>
          <Button disabled={busy} variant="ghost" onClick={() => { setAlias(undefined); clearError(); }}>Cancel</Button>
          <Button variant={remove ? "destructive" : "default"} loading={busy} onClick={() => run(async () => {
            await editAlias(review, alias);
            changed(review.uuid, []);
            setNotice(undo ? "Alias change undone." : remove ? "Alias removed. You can undo this in History." : "Alias confirmed.");
            setAlias(undefined);
            reload();
          })}>{undo ? "Undo change" : remove ? "Remove alias" : "Confirm alias"}</Button>
        </div>
      </>
    );
  } else {
    content = (
      <>
        <Heading title={review?.name || initial.name} description="Manage identity" />
        {error ? <div className={body}><Problem message={error} reload={reload} /></div> : !review
          ? <p role="status" className={body}>Loading names and documents…</p> : (
            <Tabs value={tab} onValueChange={tab => { setTab(tab); setNotice(""); clearError(); }} className={field}>
              <TabsList aria-label="Manage identity" className="mt-2 flex-nowrap px-3 md:px-5 [&_button]:px-2 [&_button]:label-13 md:[&_button]:px-3 [&_svg]:max-sm:hidden">
                <TabsTrigger value="matches"><ScanSearch />Find duplicates</TabsTrigger>
                <TabsTrigger value="aliases"><BadgeCheck />Aliases</TabsTrigger>
                <TabsTrigger value="history"><History />History</TabsTrigger>
              </TabsList>
              {notice && <p role="status" className="bg-accent-bg px-4 py-2 label-13 text-ink md:px-6">{notice}</p>}
              <TabsContent value="matches" className={`${body} mt-0`}>
                <p className="mb-3 flex flex-wrap items-center gap-x-3 gap-y-1 label-13 text-fg-muted [@media(max-height:480px)]:hidden">
                  <KindShape label={review.label} icon /><span>Check the source documents before merging.</span>
                </p>
                <RecordPicker review={review} selected={selected} onSelect={setSelected} />
              </TabsContent>
              <TabsContent value="aliases" className={`${body} mt-0`}><AliasList review={review} onReview={onReview} /></TabsContent>
              <TabsContent value="history" className={`${body} mt-0`}>
                <AliasHistory review={review} onReview={onReview} />
                <DialogClose asChild><Link className="mt-5 inline-flex min-h-11 items-center gap-2 label-14 text-ink hover:underline" href="/entities/review#recent-merges">
                  <History className="size-4" aria-hidden />Recent merges<ArrowUpRight className="size-4" aria-hidden />
                </Link></DialogClose>
              </TabsContent>
            </Tabs>
          )}
        <div className={footer}>
          {onSearch ? <Button variant="ghost" size="sm" onClick={onSearch}><ArrowLeft />Search</Button>
            : <DialogClose asChild><Button size="sm" variant="ghost">Close</Button></DialogClose>}
          {tab === "matches" && <Button disabled={!selected.length || !review} onClick={showPreview}>
            <GitMerge />Preview merge{selected.length ? ` (${selected.length + 1})` : ""}
          </Button>}
        </div>
      </>
    );
  }
  return <div ref={container} className={field}>{content}</div>;
}

export function IdentityManager({ initial, duplicate, disabled, onChanged }: Props) {
  const [open, setOpen] = useState(false);
  const [record, setRecord] = useState(initial);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const result = useRef<{ kept: string; removed: string[] } | null>(null);
  const pending = useRef(false);
  const run = async (action: () => Promise<void>) => {
    if (pending.current) return;
    pending.current = true;
    setBusy(true);
    setError("");
    try { await action(); }
    catch (error) {
      setError(error instanceof ApiError && error.status < 500 ? error.detail
        : "The server didn’t confirm the change. Check History and Recent merges before trying again.");
    }
    finally { pending.current = false; setBusy(false); }
  };
  const setDialog = (value: boolean) => {
    if (pending.current) return;
    if (!value && result.current) onChanged(result.current.kept, result.current.removed);
    result.current = null;
    setError("");
    setRecord(initial);
    setOpen(value);
  };
  return (
    <Dialog open={open} onOpenChange={setDialog}>
      <DialogTrigger asChild>
        <Button type="button" disabled={disabled} variant={duplicate ? "ghost" : "outline"} size={initial ? "sm" : "default"}>
          {duplicate ? <><ScanSearch />Review together</> : <><UserRoundPen />Manage identity</>}
        </Button>
      </DialogTrigger>
      {open && (
        <DialogContent showCloseButton={!busy} className="flex max-h-[90dvh] min-h-0 flex-col gap-0 overflow-hidden border-0 p-0 text-fg max-sm:inset-0 max-sm:h-dvh max-sm:max-h-dvh max-sm:max-w-none max-sm:translate-none max-sm:rounded-none sm:max-w-[min(42rem,94vw)] md:max-w-2xl md:p-0 [@media(max-height:480px)]:max-h-dvh">
          {error && <div className="mt-10 max-h-[25dvh] shrink-0 overflow-y-auto"><Problem message={error} /></div>}
          {record ? (
            <Workspace initial={record} duplicate={duplicate} run={run} busy={busy} clearError={() => setError("")}
              onSearch={initial ? undefined : () => { setRecord(undefined); setError(""); }}
              changed={(kept, removed) => { result.current = { kept, removed }; }} />
          ) : (
            <>
              <Heading title="Manage identity" description="Find a record to review its names and connections." />
              <div className={body}><RecordPicker onChoose={setRecord} /></div>
            </>
          )}
        </DialogContent>
      )}
    </Dialog>
  );
}
