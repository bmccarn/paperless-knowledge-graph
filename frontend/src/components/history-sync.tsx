"use client";

import { useEffect, useRef } from "react";
import { usePathname, useRouter, useSearchParams } from "next/navigation";

/** How long a Back or Forward step may take before the page counts as stale. */
const SETTLE_MS = 1000;

/**
 * Next 16.4.6 can leave the previous page on screen after Back or Forward in a document that the
 * browser re-created for an older history entry: the address changes, the page does not.
 * When the rendered route still differs from the address after SETTLE_MS, this navigates the app
 * to the address. It never reloads the page, and it keeps the page while a field typed into on it
 * still holds text, so unsaved text stays on screen.
 */
export function HistorySync() {
  const router = useRouter();
  const rendered = `${usePathname()}?${useSearchParams()}`;
  const renderedRef = useRef(rendered);
  // Fields typed into on the page shown; a new page starts empty.
  const edited = useRef(new Set<HTMLInputElement | HTMLTextAreaElement>());
  useEffect(() => {
    renderedRef.current = rendered;
    edited.current.clear();
  }, [rendered]);

  useEffect(() => {
    let timer: ReturnType<typeof setTimeout> | undefined;
    // Only text fields hold drafts; a select or checkbox always has a value.
    const onInput = (event: Event) => {
      const field = event.target;
      if (field instanceof HTMLTextAreaElement || (field instanceof HTMLInputElement && (field.type === "text" || field.type === "search"))) edited.current.add(field);
    };
    const unsaved = () => [...edited.current].some(field => field.isConnected && field.value);
    const onPopState = () => {
      clearTimeout(timer);
      timer = setTimeout(() => {
        const address = `${location.pathname}?${new URLSearchParams(location.search)}`;
        if (address !== renderedRef.current && !unsaved()) router.replace(location.pathname + location.search + location.hash, { scroll: false });
      }, SETTLE_MS);
    };
    addEventListener("popstate", onPopState);
    addEventListener("input", onInput, true);
    return () => {
      clearTimeout(timer);
      removeEventListener("popstate", onPopState);
      removeEventListener("input", onInput, true);
    };
  }, [router]);
  return null;
}
