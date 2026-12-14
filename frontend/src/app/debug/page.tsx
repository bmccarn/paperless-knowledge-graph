"use client";

import { memo, useEffect, useRef, useState } from "react";
import { AlertCircle, ArrowDownToLine, CheckCircle2, Eraser, Pause, Play, Search } from "lucide-react";
import { Alert, AlertDescription, AlertTitle } from "@/components/ui/alert";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { API_URL } from "@/lib/api";
import { cn } from "@/lib/utils";
import { PageTitle } from "@/components/page-title";

interface LogLine {
  id: number;
  timestamp: string;
  level: string;
  logger: string;
  message: string;
}

const LEVEL_COLORS: Record<string, string> = {
  DEBUG: "text-fg-muted",
  INFO: "text-fg",
  WARNING: "text-partial",
  ERROR: "text-error",
  CRITICAL: "text-error font-bold",
};
const LEVEL_ORDER = Object.keys(LEVEL_COLORS);
const time = new Intl.DateTimeFormat("en-US", { hourCycle: "h23", hour: "2-digit", minute: "2-digit", second: "2-digit" });

function isLine(value: unknown): value is Omit<LogLine, "id"> {
  if (!value || typeof value !== "object") return false;
  const { level, timestamp, logger, message } = value as Partial<LogLine>;
  return typeof timestamp === "string" && Number.isFinite(Date.parse(timestamp)) && typeof level === "string"
    && typeof logger === "string" && typeof message === "string";
}

// Apply the display limit to pending frames too. A background tab can receive
// events for hours before its next animation frame.
function recent(lines: LogLine[]) {
  return lines.length > 2000 ? lines.slice(-1500) : lines;
}

function joinHistory(history: LogLine[], streamed: LogLine[]) {
  // Only the end of the history can overlap the start of the live stream.
  // Repeated events within either source must survive.
  for (let n = Math.min(history.length, streamed.length); n > 0; n--) {
    if (history[history.length - n].timestamp !== streamed[0].timestamp) continue;
    if (history.slice(-n).every((a, i) => {
      const b = streamed[i];
      return a.timestamp === b.timestamp && a.level === b.level && a.logger === b.logger && a.message === b.message;
    })) return [...history, ...streamed.slice(n)];
  }
  return [...history, ...streamed];
}

const LogRow = memo(function LogRow({ line }: { line: LogLine }) {
  return (
    <div className="grid grid-cols-[8ch_9ch_1fr] items-baseline gap-x-3 border-b border-border/50 px-3 py-2 hover:bg-raised md:grid-cols-[8ch_9ch_minmax(10ch,18ch)_1fr] md:gap-x-4">
      <time dateTime={line.timestamp} title={line.timestamp} className="text-fg-muted">{time.format(Date.parse(line.timestamp))}</time>
      <span className={cn("font-medium", line.level === "INFO" ? "text-ink" : LEVEL_COLORS[line.level])}>{line.level}</span>
      <span className="truncate text-fg-muted" title={line.logger}>{line.logger}</span>
      <span className={cn("col-span-full whitespace-pre-wrap [overflow-wrap:anywhere] md:col-auto", LEVEL_COLORS[line.level])}>{line.message}</span>
    </div>
  );
});

export default function DebugPage() {
  const [lines, setLines] = useState<LogLine[]>([]);
  const nextId = useRef(0);
  const [filter, setFilter] = useState("");
  const [level, setLevel] = useState("INFO");
  const [paused, setPaused] = useState(false);
  const [follow, setFollow] = useState(true);
  const [connected, setConnected] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [connection, setConnection] = useState(0);
  const outputRef = useRef<HTMLDivElement>(null);
  const pausedRef = useRef(false);
  const clearRef = useRef(() => {});

  const needle = filter.trim().toLowerCase();
  const minLevel = LEVEL_ORDER.indexOf(level);
  const filtered = lines.filter(line => LEVEL_ORDER.indexOf(line.level) >= minLevel
    && (!needle || line.message.toLowerCase().includes(needle) || line.logger.toLowerCase().includes(needle)));

  useEffect(() => {
    if (follow && !paused && outputRef.current) {
      outputRef.current.scrollTop = outputRef.current.scrollHeight;
    }
  }, [lines, follow, paused, level, needle]);

  useEffect(() => {
    const controller = new AbortController();
    let frame: number | null = null;
    let pending: LogLine[] = [];
    let streamed: LogLine[] = [];
    let replace = false;
    let historyLoaded = false;
    let cleared = false;
    let es: EventSource;
    let retryTimer: ReturnType<typeof setTimeout>;

    function schedule() {
      if (frame !== null) return;
      frame = requestAnimationFrame(() => {
        frame = null;
        const batch = pending;
        const snapshot = replace;
        pending = [];
        replace = false;
        setLines(previous => snapshot ? batch : recent([...previous, ...batch]));
      });
    }

    clearRef.current = () => {
      cleared = true;
      streamed = [];
      pending = [];
      replace = false;
      if (frame !== null) cancelAnimationFrame(frame);
      frame = null;
      setLines([]);
    };

    fetch(`${API_URL}/logs?limit=200`, { signal: controller.signal })
      .then(response => {
        if (!response.ok) throw new Error(`Could not load log history (HTTP ${response.status}).`);
        return response.json();
      })
      .then(data => {
        if (controller.signal.aborted) return;
        historyLoaded = true;
        if (!cleared) {
          if (!Array.isArray(data.lines)) throw new Error("Could not read log history.");
          const history = data.lines.filter(isLine).map((line: Omit<LogLine, "id">) => ({ ...line, id: nextId.current++ }));
          pending = recent(joinHistory(history, streamed));
          replace = true;
          schedule();
        }
        streamed = [];
      })
      .catch(reason => {
        if (!controller.signal.aborted) {
          historyLoaded = true;
          streamed = [];
          setError(reason instanceof Error ? reason.message : "Could not load log history.");
        }
      });

    function connect() {
      es = new EventSource(`${API_URL}/logs/stream`);
      es.onopen = () => {
        setConnected(true);
        setError(current => current === "Live connection lost. Reconnecting automatically." ? null : current);
      };
      es.onmessage = event => {
        if (pausedRef.current || controller.signal.aborted) return;
        try {
          const data: unknown = JSON.parse(event.data);
          if (!isLine(data)) return;
          const line = { ...data, id: nextId.current++ };
          pending.push(line);
          pending = recent(pending);
          if (!historyLoaded && !cleared) {
            streamed.push(line);
            streamed = recent(streamed);
          }
          schedule();
        } catch {}
      };
      es.onerror = () => {
        setConnected(false);
        setError(current => current || "Live connection lost. Reconnecting automatically.");
        es.close();
        retryTimer = setTimeout(connect, 3000);
      };
    }
    connect();
    return () => {
      controller.abort();
      es.close();
      clearTimeout(retryTimer);
      if (frame !== null) cancelAnimationFrame(frame);
    };
  }, [connection]);

  const reconnect = () => {
    setError(null);
    setConnected(false);
    setConnection(value => value + 1);
  };

  return (
    <div className="flex h-full min-h-0 flex-col gap-4 p-4 md:px-12 md:py-10">
      <header className="flex flex-wrap items-center justify-between gap-3">
        <PageTitle name="Logs" />
        <h1 className="page-title">Logs</h1>
        <span role="status" className="inline-flex items-center gap-2 label-13 text-fg-muted">
          {connected ? <CheckCircle2 className="size-4 text-ink" aria-hidden="true" /> : <AlertCircle className="size-4" aria-hidden="true" />}
          {connected ? "Connected" : "Disconnected"}
        </span>
      </header>
      {error && <Alert variant="destructive">
        <AlertCircle aria-hidden="true" />
        <AlertTitle>Logs unavailable</AlertTitle>
        <AlertDescription><p>{error}</p><Button variant="outline" onClick={reconnect}>Reconnect</Button></AlertDescription>
      </Alert>}
      <div className="flex shrink-0 flex-wrap items-center gap-2">
        <label className="relative min-w-40 flex-1 max-md:basis-full">
          <Search aria-hidden className="absolute top-1/2 left-3 size-4 -translate-y-1/2 text-fg-muted" />
          <Input type="search" aria-label="Filter log messages and loggers" placeholder="Filter messages or loggers…" value={filter} onChange={event => setFilter(event.target.value)} className="pl-9" />
        </label>
        <select aria-label="Minimum log level" value={level} onChange={event => setLevel(event.target.value)} className="min-h-11 rounded-md border border-border-strong bg-surface px-3 text-base md:min-h-9 md:text-sm">
          {LEVEL_ORDER.map(value => <option key={value} value={value}>{value.charAt(0) + value.slice(1).toLowerCase()}</option>)}
        </select>
        <Button variant={follow ? "secondary" : "outline"} aria-pressed={follow} onClick={() => setFollow(value => !value)} className="max-md:px-2 aria-pressed:bg-accent-bg aria-pressed:text-ink"><ArrowDownToLine aria-hidden className="max-lg:hidden" />Follow</Button>
        <Button variant={paused ? "secondary" : "outline"} aria-pressed={paused} onClick={() => { pausedRef.current = !paused; setPaused(!paused); }} className="max-md:px-2 aria-pressed:bg-partial-bg aria-pressed:text-partial">
          {paused ? <Play aria-hidden className="max-lg:hidden" /> : <Pause aria-hidden className="max-lg:hidden" />}Pause
        </Button>
        <Button variant="ghost" className="max-md:px-2" onClick={() => clearRef.current()}><Eraser aria-hidden className="max-lg:hidden" />Clear</Button>
      </div>
      <div className="flex min-h-0 flex-1 flex-col overflow-hidden rounded-lg border bg-sunken">
        <div className="flex items-center justify-between gap-2 border-b bg-surface px-3 py-2 label-12 tabular-nums text-fg-muted">
          <span>{paused ? "Paused · New lines skipped" : "Log output"}</span>
          <span>{filtered.length} {filtered.length === 1 ? "line" : "lines"}</span>
        </div>
        <div ref={outputRef} role="region" aria-label="Log output" tabIndex={0} className="min-h-0 flex-1 overflow-auto font-mono text-xs leading-[18px] tabular-nums focus-visible:-outline-offset-2">
          {filtered.length ? filtered.map(line => <LogRow key={line.id} line={line} />)
            : <p className="p-4 text-fg-muted">{lines.length ? "No lines match your filters." : "No log lines yet."}</p>}
        </div>
      </div>
    </div>
  );
}
