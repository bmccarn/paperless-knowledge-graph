const isExternalUrl = (url?: string): url is string => /^(https?:)?\/\/[^/\s]/i.test(url ?? "");

/** The external Paperless link for a document, or null while no absolute destination is known (a relative one would open this app). */
export function getPaperlessDocUrl(docId: number, paperlessUrl: string, sourceUrl?: string): string | null {
  if (isExternalUrl(sourceUrl)) return sourceUrl;
  return isExternalUrl(paperlessUrl) ? `${paperlessUrl.replace(/\/$/, "")}/documents/${docId}/` : null;
}
