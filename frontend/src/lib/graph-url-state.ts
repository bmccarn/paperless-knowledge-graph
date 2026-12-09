/** Graph identity in URLs uses entity ids and summary link keys, never database element ids. */
export type GraphView = "focus" | "explore" | "timeline" | "table" | "path" | "overview";

export interface GraphViewInfo {
  id: GraphView;
  label: string;
  question: string;
  /** Letter key kept from the first graph release. */
  alias?: string;
  needsFocus: boolean;
  /** In the switcher and on its keys. A view's ticket turns this on; Overview waits for its acceptance (#204). */
  listed: boolean;
}

/** Switcher order; keys 1 to 6 follow it. */
export const GRAPH_VIEWS: readonly GraphViewInfo[] = [
  { id: "focus", label: "Focus", question: "What is this entity linked to, and how do those things link to each other?", alias: "n", needsFocus: true, listed: true },
  { id: "explore", label: "Explore", question: "What lies two or three steps away, and where do the links loop back?", needsFocus: true, listed: true },
  { id: "timeline", label: "Timeline", question: "When was each link documented, and what arrived when?", needsFocus: true, listed: true },
  { id: "table", label: "Table", question: "Every link of this entity, sorted and filtered.", alias: "t", needsFocus: true, listed: true },
  { id: "path", label: "Paths", question: "How are these two entities connected?", alias: "p", needsFocus: false, listed: true },
  { id: "overview", label: "Overview", question: "What is in the archive, and which parts hang together?", needsFocus: false, listed: false },
];

export const listedViews = (views: readonly GraphViewInfo[] = GRAPH_VIEWS) => views.filter(view => view.listed);

/** The view the page draws: an unlisted view in the URL draws as Focus. */
export const shownView = (view: GraphView, views: readonly GraphViewInfo[] = GRAPH_VIEWS): GraphView =>
  views.find(entry => entry.id === view)?.listed ? view : "focus";

/** The view the page draws: as shownView, except that Overview draws by URL before the switcher lists it (#204). */
export const drawnView = (view: GraphView, views: readonly GraphViewInfo[] = GRAPH_VIEWS): GraphView =>
  view === "overview" ? view : shownView(view, views);

/** The view a key press opens, or null. Number keys keep their place even while earlier views are unlisted. */
export function viewForKey(key: string, views: readonly GraphViewInfo[] = GRAPH_VIEWS): GraphView | null {
  const view = /^[1-6]$/.test(key) ? views[Number(key) - 1] : views.find(view => view.alias === key);
  return view?.listed ? view.id : null;
}

export interface ViewKeyEvent { key: string; ctrlKey: boolean; metaKey: boolean; altKey: boolean; defaultPrevented: boolean }

/** The view a key press on the graph page switches to, or null when the key does nothing. */
export function keyedView(event: ViewKeyEvent, inTextField: boolean, state: GraphUrlState, views: readonly GraphViewInfo[] = GRAPH_VIEWS): GraphView | null {
  if (inTextField || event.defaultPrevented || event.ctrlKey || event.metaKey || event.altKey) return null;
  const view = views.find(entry => entry.id === viewForKey(event.key, views));
  if (!view || (view.needsFocus && !state.focus) || view.id === drawnView(state.view, views)) return null;
  return view.id;
}

/** The toolbar button that Left, Right, Home or End moves to, or null for any other key. */
export function rovingIndex(index: number, key: string, count: number): number | null {
  if (key === "ArrowRight") return (index + 1) % count;
  if (key === "ArrowLeft") return (index - 1 + count) % count;
  if (key === "Home") return 0;
  if (key === "End") return count - 1;
  return null;
}
/** The phone entity page's tabs (`tab=`). Desktop ignores the value and keeps it in the address. */
export type GraphTab = "links" | "evidence" | "graph";
const TABS: readonly GraphTab[] = ["links", "evidence", "graph"];

export interface GraphUrlState {
  focus: string | null;
  view: GraphView;
  tab: GraphTab | null;
  selection: string | null;
  /** Focus draws the links between neighbors unless the URL says `cross=0`. */
  cross: boolean;
  /** Explore's expanded entities (`x`), in the order they were expanded; at most 20. */
  expanded: string[];
}

export const EXPANSION_LIMIT = 20;

export function linkKey(source: string, type: string, target: string): string {
  return `${source}~${type}~${target}`;
}

export function parseLinkKey(key: string): { source: string; type: string; target: string } | null {
  const parts = key.split("~");
  return parts.length === 3 && parts.every(Boolean)
    ? { source: parts[0], type: parts[1], target: parts[2] }
    : null;
}

export function parseGraphState(params: URLSearchParams): GraphUrlState {
  // `neighborhood` is Focus's name in older links.
  const view = GRAPH_VIEWS.find(view => view.id === params.get("view"))?.id ?? "focus";
  return {
    focus: params.get("focus") || null,
    view,
    tab: TABS.find(tab => tab === params.get("tab")) ?? null,
    selection: params.get("sel") || null,
    cross: params.get("cross") !== "0",
    expanded: (params.get("x") ?? "").split(",").filter(Boolean).slice(0, EXPANSION_LIMIT),
  };
}

export function graphUrl(state: GraphUrlState, current = new URLSearchParams()): string {
  const params = new URLSearchParams(current);
  for (const [key, value] of [["focus", state.focus], ["view", state.view === "focus" ? null : state.view], ["tab", state.tab], ["sel", state.selection], ["cross", state.cross ? null : "0"], ["x", state.expanded.join(",")]] as const) {
    if (value) params.set(key, value);
    else params.delete(key);
  }
  const query = params.toString();
  return `/graph${query ? `?${query}` : ""}`;
}

/** A pill exists only in Focus, a group, pair, document or mention only in Overview; any other selection is kept for the new view to resolve. */
const viewHolds = (view: GraphView, selection: string) =>
  selection.startsWith("pill:") ? view === "focus" : ["grp:", "pair:", "doc:", "men:"].some(prefix => selection.startsWith(prefix)) ? view === "overview" : true;

/** The tab the phone page shows: Table is Links, Explore and Timeline are Graph views, and Focus shows `tab` (Links when absent). */
export function phoneTab({ view, tab }: Pick<GraphUrlState, "view" | "tab">): GraphTab {
  if (view === "table") return "links";
  return view === "explore" || view === "timeline" ? "graph" : tab ?? "links";
}

/** A tab press on phone. Graph keeps Explore or Timeline; every other tab shows Focus's own list. A selection belongs to one tab. */
export function phoneTabChange({ view }: Pick<GraphUrlState, "view">, tab: GraphTab): Partial<GraphUrlState> {
  return { tab, view: tab === "graph" && (view === "explore" || view === "timeline") ? view : "focus", selection: null };
}

/** A choice in the phone View sheet or a view key: Table opens Links, Paths and Overview leave the tabs, and the rest open the Graph tab. A selection belongs to one tab. */
export function phoneViewChange(view: GraphView): Partial<GraphUrlState> {
  if (view === "table") return { view: "focus", tab: "links", selection: null };
  return view === "path" || view === "overview" ? { view, selection: null } : { view, tab: "graph", selection: null };
}

/** Focus, view and Explore's expansions are history steps; selection and tab edit the current step. A new focus clears `x`. */
export function graphNavigation(current: URLSearchParams, change: Partial<GraphUrlState>) {
  const previous = parseGraphState(current);
  const next = { ...previous, ...change };
  if (next.focus !== previous.focus && change.selection === undefined) next.selection = null;
  if (next.focus !== previous.focus && change.expanded === undefined) next.expanded = [];
  if (next.view !== previous.view && next.selection && change.selection === undefined && !viewHolds(next.view, next.selection)) next.selection = null;
  const params = new URLSearchParams(current);
  // A switch to Paths starts the search from the focus when A is empty.
  if (next.view === "path" && previous.view !== "path" && next.focus && !params.get("a")) params.set("a", next.focus);
  return {
    href: graphUrl(next, params),
    method: next.focus !== previous.focus || next.view !== previous.view || next.expanded.join() !== previous.expanded.join() ? "push" as const : "replace" as const,
  };
}
