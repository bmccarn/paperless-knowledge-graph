"use client";

import { useEffect, useRef } from "react";
import { usePathname, useRouter, useSearchParams } from "next/navigation";

/** How long a Back or Forward step may take before the page counts as stale. */
const SETTLE_MS = 1000;

/**
 * Next 16.4.6 can leave the previous page on screen after Back or Forward in a document that the
 * browser re-created for an older history entry: the address changes, the page does not.
 * When the rendered route still differs from the address after SETTLE_MS, this navigates the app
 * to the address. It never reloads the page, and it gives up if the reader typed since the step.
 */
export function HistorySync() {
  const router = useRouter();
  const rendered = `${usePathname()}?${useSearchParams()}`;
  const renderedRef = useRef(rendered);
  useEffect(() => { renderedRef.current = rendered; }, [rendered]);

  useEffect(() => {
    let timer: ReturnType<typeof setTimeout> | undefined;
    let typed = false;
    const onType = () => { typed = true; };
    const onPopState = () => {
      clearTimeout(timer);
      typed = false;
      timer = setTimeout(() => {
        const address = `${location.pathname}?${new URLSearchParams(location.search)}`;
        if (!typed && address !== renderedRef.current) router.replace(location.pathname + location.search + location.hash, { scroll: false });
      }, SETTLE_MS);
    };
    addEventListener("popstate", onPopState);
    addEventListener("input", onType, true);
    return () => {
      clearTimeout(timer);
      removeEventListener("popstate", onPopState);
      removeEventListener("input", onType, true);
    };
  }, [router]);
  return null;
}
