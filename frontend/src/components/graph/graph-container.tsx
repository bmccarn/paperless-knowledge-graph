"use client";

import { Suspense, useEffect, useState } from "react";
import { useSearchParams } from "next/navigation";
import { drawnView, GRAPH_VIEWS, parseGraphState } from "@/lib/graph-url-state";
import { GraphOpener } from "./graph-landing";
import { NeighborhoodView } from "./neighborhood-view";
import { OverviewPage } from "./overview-view";
import { PathPage } from "./path-view";
import { useViewKeys } from "./view-switcher";
import { PageTitle } from "@/components/page-title";

function GraphRoute({ onTitle }: { onTitle: (name: string) => void }) {
  const params = useSearchParams();
  const focus = params.get("focus");
  const query = params.get("q") ?? "";
  useViewKeys();
  const view = drawnView(parseGraphState(params).view);
  // The opener draws no view, so its tab says only Graph.
  const opener = !focus && view !== "overview" && view !== "path";
  const title = opener ? "Graph" : `${GRAPH_VIEWS.find(entry => entry.id === view)?.label} · Graph`;
  useEffect(() => onTitle(title), [onTitle, title]);
  // Overview shows the whole archive, whatever the focus.
  if (view === "overview") return <OverviewPage />;
  if (focus) return <NeighborhoodView key={focus} focusId={focus} />;
  // Paths has its own pickers, so it opens without a focus entity.
  return view === "path" ? <PathPage /> : <GraphOpener query={query} />;
}

export function GraphContainer() {
  // One title outside Suspense, so the server HTML names the tab before the view is known.
  const [title, setTitle] = useState("Graph");
  return (
    <>
      <PageTitle name={title} />
      <Suspense
        fallback={
          <div className="flex h-full flex-col items-center justify-center gap-4">
            <h1 className="page-title">Graph</h1>
            Loading graph…
          </div>
        }
      >
        <GraphRoute onTitle={setTitle} />
      </Suspense>
    </>
  );
}
