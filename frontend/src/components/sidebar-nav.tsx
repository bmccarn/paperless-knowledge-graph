"use client";

import Link from "next/link";
import { usePathname } from "next/navigation";
import { cn } from "@/lib/utils";
import { LayoutDashboard, MessageSquare, Share2, FileText, Moon, Sun, CircleCheck, CircleX, CircleHelp, Users, Terminal, FolderKanban, Ellipsis } from "lucide-react";
import { useTheme } from "next-themes";
import { Button } from "@/components/ui/button";
import { Sheet, SheetTrigger, SheetContent, SheetTitle, SheetHeader, SheetClose } from "@/components/ui/sheet";
import { useEffect, useRef, useState } from "react";
import { CommandPalette, PaletteSearchButton } from "@/components/command-palette";
import { getStatus, onStatusHealth, pollWhileVisible } from "@/lib/api";

const primaryItems = [
  { href: "/query", label: "Ask", icon: MessageSquare },
  { href: "/documents", label: "Documents", icon: FileText },
  { href: "/graph", label: "Graph", icon: Share2 },
  { href: "/entities/review", label: "Entities", icon: Users },
];
const secondaryItems = [
  { href: "/", label: "Status", icon: LayoutDashboard },
  { href: "/hubs", label: "Hubs", icon: FolderKanban },
  { href: "/debug", label: "Logs", icon: Terminal },
];

function isCurrent(pathname: string, href: string) {
  return pathname === href || (href !== "/" && pathname.startsWith(`${href}/`));
}

/** Folded pages meet at the same point as the three connected entities. */
export function ArchiveMark({ className }: { className?: string }) {
  return (
    <svg aria-hidden viewBox="0 0 40 40" className={cn("shrink-0 text-ink", className)}
      fill="none" stroke="currentColor" strokeWidth="1.7" strokeLinejoin="round">
      <path d="M4 10 20 4l16 6v20l-16 6-16-6Z" fill="var(--accent-bg)" />
      <path d="m4 10 16 7 16-7M20 17v19M4 21l16 8 16-8" />
      <path d="m10 23 10-6 10 6" stroke="var(--fg)" />
      <g fill="var(--surface)" stroke="var(--fg)">
        <circle cx="10" cy="23" r="2.75" /><circle cx="30" cy="23" r="2.75" />
        <circle cx="20" cy="17" r="3.5" fill="currentColor" />
      </g>
    </svg>
  );
}

function BackendHealth({ healthy }: { healthy: boolean | null }) {
  const Icon = healthy === true ? CircleCheck : healthy === false ? CircleX : CircleHelp;
  return <p role="status" className="label-12 flex items-center gap-2 px-2 py-1 text-fg-muted">
    <Icon aria-hidden="true" className={cn("size-3.5", healthy === true ? "text-verified" : healthy === false ? "text-error" : "text-fg-muted")} strokeWidth={1.75} />
    {healthy === true ? "Backend up" : healthy === false ? "Backend down" : "Checking backend"}
  </p>;
}

function ThemeToggle() {
  const { resolvedTheme, setTheme } = useTheme();
  return <Button variant="ghost" className="w-full justify-start gap-2 px-2 text-fg-muted" aria-label="Toggle theme"
    onClick={() => setTheme(resolvedTheme === "dark" ? "light" : "dark")}>
    <Sun className="size-4 dark:hidden" strokeWidth={1.75} aria-hidden="true" />
    <Moon className="hidden size-4 dark:block" strokeWidth={1.75} aria-hidden="true" />
    Toggle theme
  </Button>;
}

export function TabBar({ pathname, healthy, className }: { pathname: string; healthy: boolean | null; className?: string }) {
  const [open, setOpen] = useState(false);
  const tabClass = "flex min-w-0 flex-col items-center justify-center gap-1 rounded-md text-fg-muted transition-colors hover:bg-raised hover:text-foreground data-[active=true]:bg-accent-bg data-[active=true]:text-ink";
  return <Sheet open={open} onOpenChange={setOpen}>
    <div data-phone-tabs className={cn("fixed inset-x-0 bottom-0 z-40 border-t bg-surface pb-[env(safe-area-inset-bottom)] md:hidden", className)}>
      <nav aria-label="Phone" className="grid h-(--tabbar) grid-cols-[1fr_minmax(76px,1fr)_repeat(3,1fr)] px-1">
        {primaryItems.map(item => <Link key={item.href} href={item.href}
          aria-current={isCurrent(pathname, item.href) ? "page" : undefined}
          data-active={isCurrent(pathname, item.href)} className={tabClass}>
          <item.icon className="size-[18px] shrink-0" strokeWidth={1.75} aria-hidden="true" />
          <span className="label-12">{item.label}</span>
        </Link>)}
        <SheetTrigger className={tabClass} data-active={secondaryItems.some(item => isCurrent(pathname, item.href))}>
          <Ellipsis className="size-[18px] shrink-0" strokeWidth={1.75} aria-hidden="true" />
          <span className="label-12">More</span>
        </SheetTrigger>
      </nav>
    </div>
    <SheetContent side="bottom" aria-describedby={undefined} className="max-h-[85dvh] overflow-y-auto rounded-t-xl gap-0 pb-[env(safe-area-inset-bottom)]">
      <SheetHeader><SheetTitle>More</SheetTitle></SheetHeader>
      <nav aria-label="More" className="px-4 pb-3">
        {secondaryItems.map(item => <SheetClose asChild key={item.href}>
          <Link href={item.href} aria-current={isCurrent(pathname, item.href) ? "page" : undefined}
            className={cn("label-14 flex min-h-11 items-center gap-2 rounded-md px-2 hover:bg-raised", isCurrent(pathname, item.href) && "bg-raised")}>
            <item.icon className="size-4" strokeWidth={1.75} aria-hidden="true" />{item.label}
          </Link>
        </SheetClose>)}
      </nav>
      <div className="space-y-2 border-t px-4 py-3">
        <ThemeToggle />
        <BackendHealth healthy={healthy} />
      </div>
    </SheetContent>
  </Sheet>;
}

export function SidebarNav() {
  const pathname = usePathname();
  const [paletteOpen, setPaletteOpen] = useState(false);
  const previousFocus = useRef<HTMLElement | null>(null);
  const openPalette = () => {
    previousFocus.current = document.activeElement as HTMLElement;
    setPaletteOpen(true);
  };
  useEffect(() => {
    const onKeyDown = (event: KeyboardEvent) => {
      if (location.pathname === "/gallery") return;
      if ((event.ctrlKey || event.metaKey) && event.key.toLowerCase() === "k") {
        event.preventDefault();
        if (document.querySelector('[role="dialog"][data-palette]')) return;
        previousFocus.current = document.activeElement as HTMLElement;
        setPaletteOpen(true);
      }
    };
    document.addEventListener("keydown", onKeyDown);
    return () => document.removeEventListener("keydown", onKeyDown);
  }, []);
  const [healthy, setHealthy] = useState<boolean | null>(null);

  useEffect(() => {
    const unsubscribe = onStatusHealth(setHealthy);
    const check = () => getStatus().catch(() => {});
    check();
    const stopPolling = pollWhileVisible(check, 30000);
    return () => { unsubscribe(); stopPolling(); };
  }, []);

  if (pathname === "/gallery") return null;

  return <>
    <aside data-app-rail aria-label="App navigation" className="hidden w-[94px] shrink-0 flex-col overflow-y-auto border-r bg-surface px-2 py-4 md:flex xl:w-[200px] xl:px-3 xl:py-5">
      <p className="mb-5 flex items-center gap-2.5 px-1 max-xl:justify-center font-(family-name:--font-geist-serif-regular) text-[21px] leading-[21px] tracking-tight">
        <ArchiveMark className="size-10" /><span className="max-xl:sr-only">Knowledge Graph</span>
      </p>
      <PaletteSearchButton onClick={openPalette} className="mb-5 w-full justify-start gap-2.5 bg-background px-2.5 text-fg-muted max-xl:h-14 max-xl:flex-col max-xl:justify-center max-xl:gap-1 max-xl:text-xs max-xl:[&_kbd]:hidden" />
      <nav aria-label="Main" className="space-y-1.5">
        {[...primaryItems, ...secondaryItems].map((item, index) => <div key={item.href}>
          {index === 4 && <p className="label-12 mt-6 mb-2 border-t px-3 pt-4 font-medium text-fg-subtle max-xl:mt-3 max-xl:pt-2 max-xl:text-center">More</p>}
          <Link href={item.href} aria-current={isCurrent(pathname, item.href) ? "page" : undefined}
            className={cn("flex h-14 flex-col items-center justify-center gap-1 rounded-md text-xs transition-colors xl:h-8 xl:flex-row xl:justify-start xl:gap-3 xl:px-3 xl:text-sm", isCurrent(pathname, item.href) ? "bg-accent-bg font-semibold text-ink" : "text-muted-foreground hover:bg-raised hover:text-foreground")}>
            <item.icon className="size-[17px]" strokeWidth={1.75} aria-hidden="true" />{item.label}
            {isCurrent(pathname, item.href) && <span aria-hidden className="ml-auto size-1.5 rounded-full bg-current max-xl:hidden" />}
          </Link>
        </div>)}
      </nav>
      <div className="mt-auto space-y-1 border-t px-1 pt-3 max-xl:text-center max-xl:[&>*]:h-auto max-xl:[&>*]:flex-col max-xl:[&>*]:gap-1 max-xl:[&>*]:whitespace-normal max-xl:[&>*]:px-0 max-xl:[&>*]:text-xs">
        <ThemeToggle />
        <BackendHealth healthy={healthy} />
      </div>
    </aside>
    <header data-phone-header className="fixed inset-x-0 top-0 z-40 flex h-14 items-center justify-between border-b bg-surface px-4 md:hidden">
      <span className="flex items-center gap-2 font-(family-name:--font-geist-serif-regular) text-lg tracking-tight"><ArchiveMark className="size-8" />Knowledge Graph</span>
      <PaletteSearchButton onClick={openPalette} className="gap-2" />
    </header>
    <TabBar pathname={pathname} healthy={healthy} />
    {paletteOpen && <CommandPalette open={paletteOpen} onOpenChange={setPaletteOpen} returnFocus={() => previousFocus.current?.focus()} />}
  </>;
}
