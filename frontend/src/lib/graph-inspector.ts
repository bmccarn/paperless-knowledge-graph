/** Pure inspector, evidence shelf and legend data, from the node summary and the drawn layout. */
import { NODE_LABELS, nodeKind } from "./categories";
import { displayName } from "./graph-encoding";
import { markTerms } from "./graph-landing";
import { drawableLinks, FAMILIES, type NeighborhoodLayout, type NodeSummary, type SummaryLink } from "./graph-layout";

const MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];

/** "2026-01-31" becomes "31 Jan 2026"; the stored date has no time zone to shift. */
export function shortDate(value: string | null | undefined): string {
  const match = /^(\d{4})-(\d{2})-(\d{2})/.exec(value || "");
  return match ? `${Number(match[3])} ${MONTHS[Number(match[2]) - 1]} ${match[1]}` : "";
}

/** "PREMIUM_PAID_TO" becomes "Premium paid to". */
export const typeWords = (type: string) => {
  const words = type.replace(/_/g, " ").toLowerCase();
  return words.charAt(0).toUpperCase() + words.slice(1);
};

/** Relative to the entity whose inspector or facts are open. */
export const directedType = (link: SummaryLink) =>
  link.direction === "in" ? `Incoming · ${typeWords(link.type)}` : typeWords(link.type);

/** "Supported", "Inferred", or "Stated in X, inferred in Y" for a mixed link. */
export function supportText(link: Pick<SummaryLink, "support_state" | "stated_count" | "inferred_count">): string {
  if (link.support_state === "mixed") return `Stated in ${link.stated_count}, inferred in ${link.inferred_count}`;
  return link.support_state === "inferred" ? "Inferred" : "Supported";
}

export const plural = (count: number, one: string, many = `${one}s`) => `${count} ${count === 1 ? one : many}`;

export const hiddenLinksText = (total: number) =>
  total === 1 ? "Your filters hide the only link." : `Your filters hide all ${total} links.`;

/** A quote split for marking the link's end names; a name under 3 characters would mark letters all over the quote. */
export const quoteParts = (quote: string, names: string[]) => markTerms(quote, names.filter(name => name.trim().length >= 3));

/** "0.94" with a prefix, or "No score". */
export const scoreText = (prefix: string, confidence: number | null) => confidence === null ? "No score" : `${prefix} ${confidence.toFixed(2)}`;

/** The lowest record confidence; null ("No score") when the link has no records or any record lacks a score. */
export function lowestConfidence(link: Pick<SummaryLink, "records">): number | null {
  return !link.records.length || link.records.some(record => record.confidence === null)
    ? null : Math.min(...link.records.map(record => record.confidence!));
}

export interface SummaryDocument { id: number; title: string; date: string | null; doc_type: string | null }

/** The summary's documents, newest first; undated last; then title and id, so equal dates keep one order. */
export function documentsByDate(summary: Pick<NodeSummary, "documents">, records?: SummaryLink["records"]): SummaryDocument[] {
  const entries = records
    ? [...new Set(records.map(record => record.doc_id))].filter(id => summary.documents[id]).map(id => [id, summary.documents[id]] as const)
    : Object.entries(summary.documents);
  return entries
    .map(([id, doc]) => ({ id: Number(id), title: doc.title || "Untitled document", date: doc.date, doc_type: doc.doc_type }))
    .sort((a, b) => (b.date || "").localeCompare(a.date || "") || a.title.localeCompare(b.title) || a.id - b.id);
}

/** "Seen in N documents from <first> to <last>. K links are inferred." */
export function supportSummary(summary: NodeSummary): string {
  const documents = documentsByDate(summary);
  const dates = documents.map(doc => doc.date).filter((date): date is string => Boolean(shortDate(date))).sort();
  const first = shortDate(dates[0]), last = shortDate(dates[dates.length - 1]);
  const seen = `Seen in ${plural(documents.length, "document")}`;
  const span = !first ? "." : first === last ? (dates.length === documents.length ? `, all dated ${first}.` : `, dated ${first} or undated.`) : ` from ${first} to ${last}.`;
  const inferred = drawableLinks(summary).filter(link => link.support_state === "inferred").length;
  return `${seen}${span}${inferred ? ` ${plural(inferred, "link")} ${inferred === 1 ? "is" : "are"} inferred.` : ""}`;
}

/** Rank links like the canvas: supporting documents, then latest document date, then name and key. */
export function rankLinks(summary: NodeSummary, links: SummaryLink[]): SummaryLink[] {
  // Compute each date once. Sorting a hub otherwise walks the same records on every comparison.
  return links.map(link => {
    let latest = "";
    for (const record of link.records) {
      const date = summary.documents[record.doc_id]?.date;
      if (date && date > latest) latest = date;
    }
    return { link, latest };
  }).sort((a, b) => b.link.records.length - a.link.records.length || b.latest.localeCompare(a.latest)
    || a.link.neighbor.name.localeCompare(b.link.neighbor.name) || a.link.key.localeCompare(b.link.key))
    .map(item => item.link);
}

export interface FamilyGroup { family: string; name: string; links: SummaryLink[]; inferred: number }

/** Entity-to-entity links by family in sector order, ranked; unknown families count as Other, as on the canvas. */
export function linksByFamily(summary: NodeSummary): FamilyGroup[] {
  const order: string[] = FAMILIES.map(([key]) => key);
  const groups = new Map<string, SummaryLink[]>();
  for (const link of drawableLinks(summary)) {
    const family = order.includes(link.family) ? link.family : "other";
    const links = groups.get(family) ?? [];
    links.push(link);
    groups.set(family, links);
  }
  return FAMILIES.filter(([key]) => groups.has(key)).map(([family, name]) => {
    const links = rankLinks(summary, groups.get(family)!);
    return { family, name, links, inferred: links.filter(link => link.support_state === "inferred").length };
  });
}

const SUPPORT_ORDER = ["supported", "mixed", "inferred"];

/**
 * Up to 4 key facts from parties, money, coverage and time: supported before mixed before inferred, then more
 * evidence documents, then the inspector's order. One per relationship type; never a link to a DocumentRef.
 */
export function keyFacts(summary: NodeSummary): SummaryLink[] {
  return linksByFamily(summary)
    .filter(group => ["parties", "money", "coverage", "time"].includes(group.family))
    .flatMap(group => group.links)
    .filter(link => link.neighbor.label !== "DocumentRef")
    .sort((a, b) => SUPPORT_ORDER.indexOf(a.support_state) - SUPPORT_ORDER.indexOf(b.support_state)
      || b.records.length - a.records.length)
    .filter((link, index, links) => links.findIndex(other => other.type === link.type) === index)
    .slice(0, 4);
}

/** Keys of the links whose records cite a document. */
export function linksOfDocument(summary: NodeSummary, docId: number): Set<string> {
  return new Set(summary.links.filter(link => link.records.some(record => record.doc_id === docId)).map(link => link.key));
}

/** A neighbor or the focus by id, for the inspector, with its display name. */
export function entityName(entity: { id: string; name: string; label: string }): string {
  return displayName(entity.name, entity.id, entity.label);
}

/** The canvas's accessible name: "Neighborhood of <name>: N links in K families, J inferred", then "; C links between neighbors" when that count is known. */
export function canvasName(summary: NodeSummary, layout: NeighborhoodLayout, cross: number | null = null): string {
  const links = drawableLinks(summary);
  const inferred = links.filter(link => link.support_state === "inferred").length;
  return `Neighborhood of ${entityName(summary.focus)}: ${plural(links.length, "link")} in `
    + `${plural(layout.sectors.length, "family", "families")}, ${inferred} inferred`
    + (cross === null ? "" : `; ${plural(cross, "link")} between neighbors`);
}

/** The question "Ask about this" puts in the composer. */
export const askAbout = (name: string) => `What do my documents say about ${name}?`;

export type LinkStyle = "supported" | "inferred" | "aggregate";
export interface LegendItems { labels: string[]; styles: LinkStyle[] }

/**
 * Only what is drawn: each node label once in category order (labels outside the kinds collapse to one
 * "Other" entry), then the link styles in view.
 */
export function legendItems(layout: Pick<NeighborhoodLayout, "nodes"> & { links: { link: Pick<SummaryLink, "support_state"> | null }[] }): LegendItems {
  const seen = new Set(layout.nodes.filter(node => node.kind !== "pill").map(node => node.label));
  const known = NODE_LABELS.filter(label => seen.has(label));
  const other = [...seen].some(label => nodeKind(label).kind === "unknown");
  const styles: LinkStyle[] = [];
  if (layout.links.some(link => link.link && link.link.support_state !== "inferred")) styles.push("supported");
  if (layout.links.some(link => link.link?.support_state === "inferred")) styles.push("inferred");
  if (layout.links.some(link => !link.link)) styles.push("aggregate");
  return { labels: other ? [...known, "Other"] : known, styles };
}
