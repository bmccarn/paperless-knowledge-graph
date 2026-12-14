import Link from "next/link";
import { Button } from "@/components/ui/button";
import { ArchiveIllustration } from "@/components/archive-illustration";
import { PageTitle } from "@/components/page-title";

export default function NotFound() {
  return (
    <div className="flex h-full flex-col items-center overflow-y-auto p-4 text-center md:px-12 md:py-10">
      <PageTitle name="Page not found" />
      <ArchiveIllustration className="mt-auto mb-5 w-80 max-w-full shrink-0" />
      <h1 className="page-title">Page not found</h1>
      <p className="copy-14 mt-3 text-fg-muted">This page does not exist or has moved.</p>
      <div className="mt-6 mb-auto flex flex-wrap justify-center gap-3">
        <Button asChild variant="outline"><Link href="/graph">Graph</Link></Button>
        <Button asChild><Link href="/query">Ask</Link></Button>
        <Button asChild variant="outline"><Link href="/documents">Documents</Link></Button>
      </div>
    </div>
  );
}
