/** Overview: groups by label propagation and a fixed map layout, from `GET /graph/overview`. Pure; runs in a Web Worker. */
import { forceCenter, forceCollide, forceLink, forceManyBody, forceSimulation } from "d3-force-3d";
import { nodeLabel, nodeRadius } from "./graph-encoding";
import { ownerHidden, type GraphFilters } from "./graph-filters";

export interface OverviewResponse {
  version: string;
  columns: string[];
  /** [id, label, name, evidence_doc_count, link_count], sorted by id. */
  nodes: unknown[][];
  link_columns: string[];
  /** [source, target, weight, support, families]: one row per pair, by node index. */
  links: number[][];
  owner: number | null;
  unlinked: number;
  truncated: boolean;
}

export interface OverviewNode { id: string; label: string; name: string; documents: number; links: number }
/** A pair of entities with all their links merged: support 0 supported, 1 mixed, 2 inferred. */
export interface OverviewLink { source: number; target: number; weight: number; support: 0 | 1 | 2; families: number }

/** The bit order of `families`: the fixed family order without `evidence`. */
export const OVERVIEW_FAMILIES = ["parties", "money", "coverage", "health", "service", "places", "time", "doclinks", "loose", "other"];
/** A label shared by at least this many entities is a group; smaller sets go to "Small groups". */
export const GROUP_MIN = 4;
const ROUNDS = 20;
const COLLIDE_TICKS = 40;
/** Graph units between two group circles, before the map's scale is known. */
const GROUP_GAP = 36;
/**
 * The map is arranged for the area the canvas fits it into at 1440 x 900, in screen pixels. Gaps, the room for group
 * names and the small groups band are sized in pixels at that fit, so they keep their size on screen at any archive size.
 */
const FIT_AREA = { width: 1152, height: 676 };
/** The largest groups get room for their name above their circle. */
const NAMED = 16;
const PX = { gap: 14, name: 24, cell: 13, row: 9, caption: 26, bandGap: 32, dot: 3.4 };
/** Group names: Geist Serif 15 px and the count in Geist 12 px, estimated, so the layout never depends on loaded fonts. */
const nameWidth = (name: string, count: number) => name.length * 7.6 + String(count).length * 7.2 + 14;
/** At map zoom, lines between groups are drawn for this many pairs of groups. */
export const BRIDGES = 16;

export function readOverview(response: OverviewResponse): { nodes: OverviewNode[]; links: OverviewLink[] } {
  const at = (name: string) => response.columns.indexOf(name);
  const [id, label, name, documents, links] = ["id", "label", "name", "evidence_doc_count", "link_count"].map(at);
  const linkAt = ["source", "target", "weight", "support", "families"].map(column => response.link_columns.indexOf(column));
  return {
    nodes: response.nodes.map(row => ({ id: String(row[id]), label: String(row[label]), name: String(row[name] ?? ""),
      documents: Number(row[documents]) || 0, links: Number(row[links]) || 0 })),
    links: response.links.map(row => {
      const [source, target, weight, support, families] = linkAt.map(index => row[index]);
      if (!(source >= 0 && source < response.nodes.length && target >= 0 && target < response.nodes.length))
        throw new Error(`A link names node ${source} or ${target}, outside the ${response.nodes.length} nodes.`);
      return { source, target, weight: weight || 0, support: (support === 1 || support === 2 ? support : 0) as 0 | 1 | 2, families: families || 0 };
    }),
  };
}

export type OverviewFilters = Pick<GraphFilters, "families" | "support" | "minDocs" | "owner">;
/** The owner's index when the filters hide it, else null. */
const hiddenOwner = (owner: number | null, filters: OverviewFilters) => ownerHidden(filters as GraphFilters, "overview") ? owner : null;

/**
 * The pairs the map draws: the owner's unless the filters hide the owner; the family filter hides a pair only when
 * none of its families is shown, and each pair keeps only its shown families. Dates, document types and confidence do
 * not apply to merged pairs.
 */
export function overviewLinks(links: OverviewLink[], owner: number | null, filters: OverviewFilters): OverviewLink[] {
  const shown = OVERVIEW_FAMILIES.reduce((mask, family, bit) => filters.families.includes(family) ? mask | (1 << bit) : mask, 0);
  const hidden = hiddenOwner(owner, filters);
  return links.filter(link => (hidden === null || (link.source !== hidden && link.target !== hidden)) && (link.families & shown) !== 0
    && (filters.support === "all" || (filters.support === "supported" ? link.support !== 2 : link.support === 2))
    // A pair without document records stays at the default of 1 document.
    && (filters.minDocs <= 1 || link.weight >= filters.minDocs)).map(link => ({ ...link, families: link.families & shown }));
}

/** The query of `GET /graph/relationships` for the filters the map uses; defaults are left out. */
export function relationshipParams(filters: OverviewFilters): Record<string, string> {
  const params: Record<string, string> = { owner: hiddenOwner(0, filters) === null ? "show" : "hide" };
  if (!OVERVIEW_FAMILIES.every(family => filters.families.includes(family))) params.families = filters.families.join(",");
  if (filters.support !== "all") params.support = filters.support;
  if (filters.minDocs > 1) params.min_docs = String(filters.minDocs);
  return params;
}

/**
 * Label propagation: nodes are visited in index (id) order and updated in place; a node takes the label most common
 * among its neighbors, ties to the smaller label. Stops after 20 rounds or when nothing changes. Deterministic.
 * `start` gives each node its first label (by default its index).
 */
export function propagateLabels(count: number, links: Pick<OverviewLink, "source" | "target">[], start?: Int32Array, rounds = ROUNDS): Int32Array {
  const neighbors: number[][] = Array.from({ length: count }, () => []);
  for (const { source, target } of links) {
    neighbors[source].push(target);
    neighbors[target].push(source);
  }
  const labels = start ? Int32Array.from(start) : Int32Array.from({ length: count }, (_, index) => index);
  const tally = new Map<number, number>();
  for (let round = 0; round < rounds; round++) {
    let changed = false;
    for (let node = 0; node < count; node++) {
      if (!neighbors[node].length) continue;
      tally.clear();
      for (const other of neighbors[node]) tally.set(labels[other], (tally.get(labels[other]) ?? 0) + 1);
      let best = -1, most = 0;
      for (const [label, votes] of tally) if (votes > most || (votes === most && label < best)) [best, most] = [label, votes];
      if (best !== labels[node]) {
        labels[node] = best;
        changed = true;
      }
    }
    if (!changed) break;
  }
  return labels;
}

export interface KindCount { label: string; count: number }
export interface OverviewGroup {
  /** The lead entity's id: the group's key in the URL. */
  id: string;
  lead: number;
  /** Node indexes, lead first, then by evidence documents, links and id. */
  members: number[];
  links: number;
  kinds: KindCount[];
  x: number;
  y: number;
  r: number;
}
export interface OverviewMap {
  /** The scale the map was arranged for: the fit zoom on a 1440 x 900 screen. */
  scale: number;
  nodes: OverviewNode[];
  links: OverviewLink[];
  /** x, y per node index; NaN for an entity that is not drawn. */
  positions: Float64Array;
  groups: OverviewGroup[];
  /** Sets of 2 or 3 entities (1 only if propagation stopped early), largest first, then name. */
  small: number[][];
  /** Entities, not drawn, whose only entity links lead to the hidden owner. */
  ownerOnly: number;
  /** Entities, not drawn, whose links the filters hide. */
  hidden: number;
  /** The small groups' dots; their caption sits above `y0`, inside `bounds`. */
  band: { x0: number; y0: number; x1: number; y1: number } | null;
  bounds: { x0: number; y0: number; x1: number; y1: number };
  /** Group index per node; -1 in the small groups band or not drawn. */
  groupOf: Int32Array;
  timings: { groups: number; layout: number };
  /** The Document mentions layer, when it is on. */
  layer?: MentionLayer;
}

/** Node indexes from `start` are the layer's: its documents and the entities only a mention places. */
export interface MentionLayer {
  start: number;
  /** Document index, then entity index, per mention. */
  mentions: Int32Array;
}

/** A document's node id on the map, and the selection of one mention. */
export const documentNode = (docId: number) => `doc:${docId}`;
export const mentionSelection = (docId: number, entity: string) => `men:${docId}~${entity}`;
export function parseMention(selection: string | null): { doc: string; entity: string } | null {
  const [doc, entity] = selection?.startsWith("men:") ? selection.slice(4).split("~") : [];
  return doc && entity ? { doc: documentNode(Number(doc)), entity } : null;
}

const GOLDEN = Math.PI * (3 - Math.sqrt(5));

/**
 * The map with the Document mentions layer added, without moving anything already placed. Each document joins the map
 * once, beside the middle of the placed entities it mentions; a document that mentions none goes in rows below the map.
 * An entity the map does not place (one linked only to documents, or one whose links the filters hide) goes beside the
 * first document that mentions it. Offsets turn by the golden angle, so no document sits on another or on its entity.
 */
export function addMentions(map: OverviewMap, mentions: { doc_id: number; entity: string }[], names: Record<string, { label: string; name: string }>): OverviewMap {
  if (!mentions.length) return map;
  const nodes = [...map.nodes];
  const at = new Map(nodes.map((node, index) => [node.id, index]));
  const positions = Array.from(map.positions), groupOf = Array.from(map.groupOf);
  const add = (node: OverviewNode) => {
    at.set(node.id, nodes.length);
    positions.push(NaN, NaN);
    groupOf.push(-1);
    return nodes.push(node) - 1;
  };
  const pairs = new Int32Array(mentions.length * 2);
  const documents: number[] = [], entities = new Map<number, number[]>();
  mentions.forEach(({ doc_id, entity }, index) => {
    let document = at.get(documentNode(doc_id));
    if (document === undefined) {
      document = add({ id: documentNode(doc_id), label: "Document", name: `Document ${doc_id}`, documents: 1, links: 0 });
      documents.push(document);
    }
    const node = at.get(entity) ?? add({ id: entity, label: names[entity]?.label ?? "", name: names[entity]?.name ?? "", documents: 0, links: 0 });
    // Layer nodes count their mentions; the map's own nodes keep their counts.
    nodes[document].links++;
    if (node >= map.nodes.length) nodes[node].documents++;
    pairs[index * 2] = document;
    pairs[index * 2 + 1] = node;
    const members = entities.get(document);
    if (members) members.push(node);
    else entities.set(document, [node]);
  });
  const unit = 1 / map.scale;
  const placed = (node: number) => !Number.isNaN(positions[node * 2]);
  const unplaced: number[] = [];
  documents.forEach((document, serial) => {
    const anchors = entities.get(document)!.filter(placed);
    if (!anchors.length) return unplaced.push(document);
    const x = anchors.reduce((sum, node) => sum + positions[node * 2], 0) / anchors.length;
    const y = anchors.reduce((sum, node) => sum + positions[node * 2 + 1], 0) / anchors.length;
    positions[document * 2] = x + 14 * unit * Math.cos(serial * GOLDEN);
    positions[document * 2 + 1] = y + 14 * unit * Math.sin(serial * GOLDEN);
  });
  let { x0, y0, x1, y1 } = map.bounds;
  if (unplaced.length) {
    const cell = 28 * unit, perRow = Math.max(24, Math.floor((x1 - x0) / cell)), top = y1 + 48 * unit;
    unplaced.forEach((document, index) => {
      positions[document * 2] = x0 + (index % perRow) * cell + cell / 2;
      positions[document * 2 + 1] = top + Math.floor(index / perRow) * cell + cell / 2;
    });
  }
  for (const document of documents) {
    entities.get(document)!.filter(node => !placed(node)).forEach((node, serial) => {
      positions[node * 2] = positions[document * 2] + 10 * unit * Math.cos((serial + 1) * GOLDEN);
      positions[node * 2 + 1] = positions[document * 2 + 1] + 10 * unit * Math.sin((serial + 1) * GOLDEN);
    });
  }
  for (let node = map.nodes.length; node < nodes.length; node++) {
    x0 = Math.min(x0, positions[node * 2]); x1 = Math.max(x1, positions[node * 2]);
    y0 = Math.min(y0, positions[node * 2 + 1]); y1 = Math.max(y1, positions[node * 2 + 1]);
  }
  return { ...map, nodes, positions: Float64Array.from(positions), groupOf: Int32Array.from(groupOf), bounds: { x0, y0, x1, y1 },
    layer: { start: map.nodes.length, mentions: pairs } };
}

/** The lead order: more evidence documents, then more links, then the smaller id (index). */
export const leadOrder = (nodes: OverviewNode[]) => (a: number, b: number) =>
  nodes[b].documents - nodes[a].documents || nodes[b].links - nodes[a].links || a - b;

const nameKey = (node: OverviewNode) => node.name.toLowerCase();

/**
 * A group laid out on its own by the d3-force-3d simulation, from its phyllotaxis start in id order; centered on 0, 0.
 * Afterwards the collide force moves each entity's shape, at its detail zoom size, clear of the others.
 */
export function layoutGroup(members: number[], links: OverviewLink[], entities: OverviewNode[]): { x: number[]; y: number[]; r: number } {
  const order = [...members].sort((a, b) => a - b);
  const local = new Map(order.map((node, index) => [node, index]));
  const nodes: { index?: number; x?: number; y?: number }[] = order.map(() => ({}));
  const edges = links.filter(link => local.has(link.source) && local.has(link.target))
    .map(link => ({ source: local.get(link.source)!, target: local.get(link.target)! }));
  const simulation = forceSimulation(nodes, 2)
    .force("link", forceLink(edges))
    .force("charge", forceManyBody())
    .force("center", forceCenter())
    .stop();
  simulation.tick(Math.min(300, 60 + members.length));
  // Then the collide force alone, which is costly, spreads shapes that overlap; the links keep their shape.
  simulation.force("charge", null).force("center", null)
    .force("collide", forceCollide((node: { index: number }) => nodeRadius(entities[order[node.index]].documents) + 8))
    .tick(COLLIDE_TICKS);
  const cx = nodes.reduce((sum, node) => sum + node.x!, 0) / nodes.length;
  const cy = nodes.reduce((sum, node) => sum + node.y!, 0) / nodes.length;
  const x: number[] = [], y: number[] = [];
  let r = 0;
  for (const node of members) {
    const at = nodes[local.get(node)!];
    x.push(at.x! - cx);
    y.push(at.y! - cy);
    r = Math.max(r, Math.hypot(at.x! - cx, at.y! - cy));
  }
  return { x, y, r: r + 12 };
}

type Rect = { x0: number; y0: number; x1: number; y1: number };
/** The distance from a point to a rectangle; 0 inside it. */
const reach = (x: number, y: number, box: Rect) => Math.hypot(Math.max(box.x0 - x, 0, x - box.x1), Math.max(box.y0 - y, 0, y - box.y1));
/** A circle's name box: centered above it, `w` by `h`. */
export const nameBox = (x: number, y: number, r: number, { w, h }: { w: number; h: number }): Rect => ({ x0: x - w / 2, y0: y - r - h, x1: x + w / 2, y1: y - r });

/**
 * Circles placed largest first along a spiral from the center, each at the first spot where it touches no other.
 * A circle with a `names` entry brings its name box, which touches no other circle or name box either. `aspect`
 * stretches the spiral across, so the map fills a wide screen.
 * A step inside another circle skips ahead by the overlap, which never passes a free spot; other steps are half the
 * room a circle needs.
 */
export function packCircles(radii: number[], gap = GROUP_GAP, names: ({ w: number; h: number } | null)[] = [], aspect = 1): { x: number; y: number }[] {
  const placed: { x: number; y: number; r: number }[] = [];
  const boxes: Rect[] = [];
  const pitch = 2 * gap;
  const a = pitch / (2 * Math.PI);
  // A grid of placed circles: circles go out largest first, so a later circle can touch circle i only within
  // 2 r_i + gap of its center. Groups come in entity order, which is not always radius order.
  const CELL = Math.max(64, gap);
  const grid = new Map<number, number[]>();
  const key = (gx: number, gy: number) => gx * 1e6 + gy;
  const order = radii.map((_, index) => index).sort((p, q) => radii[q] - radii[p] || p - q);
  const centers: { x: number; y: number }[] = new Array(radii.length);
  for (const at of order) {
    const r = radii[at];
    let theta = 0;
    for (;;) {
      const rho = a * theta;
      const x = aspect * rho * Math.cos(theta), y = rho * Math.sin(theta);
      let overlap = 0;
      for (const index of grid.get(key(Math.floor(x / CELL), Math.floor(y / CELL))) ?? []) {
        const other = placed[index];
        overlap = Math.max(overlap, r + other.r + gap - Math.hypot(x - other.x, y - other.y));
      }
      // Name boxes are few (the largest groups), so they are checked one by one.
      const box = names[at] ? nameBox(x, y, r, names[at]!) : null;
      if (overlap <= 0 && (boxes.some(other => reach(x, y, other) < r + gap)
        || (box && (boxes.some(other => box.x0 < other.x1 + gap && box.x1 > other.x0 - gap && box.y0 < other.y1 + gap && box.y1 > other.y0 - gap)
          || placed.some(other => reach(other.x, other.y, box) < other.r + gap))))) overlap = Number.MIN_VALUE;
      if (overlap <= 0) {
        if (box) boxes.push(box);
        const reach = 2 * r + gap;
        for (let gx = Math.floor((x - reach) / CELL); gx <= Math.floor((x + reach) / CELL); gx++)
          for (let gy = Math.floor((y - reach) / CELL); gy <= Math.floor((y + reach) / CELL); gy++) {
            const cell = grid.get(key(gx, gy));
            if (cell) cell.push(placed.length);
            else grid.set(key(gx, gy), [placed.length]);
          }
        placed.push({ x, y, r });
        centers[at] = { x, y };
        break;
      }
      // Steps of half the radius sample the spiral finer than any circle; arc length to angle: ds = sqrt(rho^2 + a^2) dtheta.
      theta += Math.max(overlap, (r + gap) / 2) / (aspect * Math.hypot(rho, a));
    }
  }
  return centers;
}

/** Groups, the per-group layout and the small groups band, for one response and filter. */
export function arrangeOverview(response: OverviewResponse, filters: OverviewFilters, now = () => performance.now()): OverviewMap {
  const start = now();
  const { nodes, links: all } = readOverview(response);
  const owner = response.owner !== null && response.owner >= 0 && response.owner < nodes.length ? response.owner : null;
  const links = overviewLinks(all, owner, filters);
  const lead = leadOrder(nodes);
  // Each entity starts with its rank in the lead order, so a tie goes to the side of the better documented entity:
  // two neighbors of a hub that also link to each other stay in the hub's group.
  const rank = new Int32Array(nodes.length);
  nodes.map((_, index) => index).sort(lead).forEach((node, at) => { rank[node] = at; });
  const labels = propagateLabels(nodes.length, links, rank);
  // Only entities with a shown link are drawn; the rest are counted.
  const shown = new Uint8Array(nodes.length);
  for (const link of links) shown[link.source] = shown[link.target] = 1;
  const sets = new Map<number, number[]>();
  nodes.forEach((_, index) => {
    if (!shown[index]) return;
    const set = sets.get(labels[index]);
    if (set) set.push(index);
    else sets.set(labels[index], [index]);
  });
  const ranked = [...sets.values()].map(members => members.sort(lead));
  const groupOf = new Int32Array(nodes.length).fill(-1);
  const big = ranked.filter(members => members.length >= GROUP_MIN)
    .sort((a, b) => b.length - a.length || lead(a[0], b[0]));
  big.forEach((members, group) => { for (const node of members) groupOf[node] = group; });
  // Bucket in route order so every simulation receives exactly its own edges, in a stable order.
  const inner = big.map(() => [] as OverviewLink[]);
  for (const link of links) {
    const group = groupOf[link.source];
    if (group >= 0 && group === groupOf[link.target]) inner[group].push(link);
  }
  const small = ranked.filter(members => members.length < GROUP_MIN)
    .sort((a, b) => b.length - a.length || (nameKey(nodes[a[0]]) < nameKey(nodes[b[0]]) ? -1 : nameKey(nodes[a[0]]) > nameKey(nodes[b[0]]) ? 1 : a[0] - b[0]));
  const linked = new Uint8Array(nodes.length);
  const hidden = hiddenOwner(owner, filters);
  for (const link of all) if (link.source !== hidden && link.target !== hidden) linked[link.source] = linked[link.target] = 1;
  const ownerOnly = hidden === null ? 0 : nodes.filter((_, index) => index !== hidden && !linked[index]).length;
  const filtered = nodes.filter((_, index) => linked[index] && !shown[index]).length;
  const grouped = now();

  const positions = new Float64Array(nodes.length * 2).fill(NaN);
  const shapes = big.map((members, group) => layoutGroup(members, inner[group], nodes));
  // Packed for a scale, then measured at the scale that fits it; a few rounds settle the room for names and the band.
  const radii = shapes.map(shape => shape.r);
  const widths = big.slice(0, NAMED).map(members => nameWidth(nodeLabel(nodes[members[0]].name, nodes[members[0]].id, nodes[members[0]].label), members.length));
  const place = (scale: number) => {
    const centers = packCircles(radii, PX.gap / scale, widths.map(w => ({ w: w / scale, h: PX.name / scale })), FIT_AREA.width / FIT_AREA.height);
    const map = centers.length
      ? centers.reduce((box, { x, y }, index) => {
          const r = radii[index], name = index < NAMED ? nameBox(x, y, r, { w: widths[index] / scale, h: PX.name / scale }) : null;
          return { x0: Math.min(box.x0, x - r, name?.x0 ?? x), y0: Math.min(box.y0, y - r, name?.y0 ?? y), x1: Math.max(box.x1, x + r, name?.x1 ?? x), y1: Math.max(box.y1, y + r) };
        }, { x0: Infinity, y0: Infinity, x1: -Infinity, y1: -Infinity })
      : { x0: -240, y0: 0, x1: 240, y1: 0 };
    let band = null;
    if (small.length) {
      // A band above the map, as wide as the map (at least 24 cells), in rows of cells, with its caption above it.
      const cell = PX.cell / scale, row = PX.row / scale;
      const perRow = Math.max(24, Math.floor((map.x1 - map.x0) / cell));
      const rows = Math.ceil(small.length / perRow);
      const y1 = centers.length ? map.y0 - PX.bandGap / scale : rows * row;
      const x0 = centers.length ? map.x0 : -perRow * cell / 2;
      band = { x0, y0: y1 - rows * row, x1: x0 + Math.min(perRow, small.length) * cell, y1, perRow, cell, row };
    }
    const bounds = band && centers.length
      ? { x0: Math.min(map.x0, band.x0), y0: band.y0 - PX.caption / scale, x1: Math.max(map.x1, band.x1), y1: map.y1 }
      : band ? { x0: band.x0, y0: band.y0 - PX.caption / scale, x1: band.x1, y1: band.y1 } : map;
    const fit = Math.min(2, FIT_AREA.width / Math.max(1, bounds.x1 - bounds.x0), FIT_AREA.height / Math.max(1, bounds.y1 - bounds.y0));
    return { centers, band, bounds, fit, scale };
  };
  // The first guess: the circles' squares fill half the area.
  let layout = place(Math.min(2, Math.sqrt(FIT_AREA.width * FIT_AREA.height / 2 / Math.max(1, radii.reduce((sum, r) => sum + 4 * r * r, 0)))));
  // Pixel room makes the map's area about C + G / scale^2, so 1 / fit^2 is close to linear in 1 / scale^2: each round
  // aims at the fixed point fit = scale of the line through the last two rounds.
  for (let round = 0, last = layout; round < 6 && Math.abs(layout.fit - layout.scale) > 0.02 * layout.scale; round++) {
    const [x0, y0, x1, y1] = [last.scale ** -2, last.fit ** -2, layout.scale ** -2, layout.fit ** -2];
    const slope = x1 === x0 ? 0 : (y1 - y0) / (x1 - x0);
    const x = slope < 1 && round > 0 ? (y1 - slope * x1) / (1 - slope) : y1;
    [last, layout] = [layout, place(x > 0 ? x ** -0.5 : layout.fit)];
  }
  const { centers, band: cells, bounds, scale } = layout;
  const groups: OverviewGroup[] = big.map((members, index) => {
    const { x, y, r } = shapes[index];
    const center = centers[index];
    members.forEach((node, k) => {
      positions[node * 2] = center.x + x[k];
      positions[node * 2 + 1] = center.y + y[k];
    });
    const kinds = new Map<string, number>();
    for (const node of members) kinds.set(nodes[node].label, (kinds.get(nodes[node].label) ?? 0) + 1);
    return { id: nodes[members[0]].id, lead: members[0], members, links: inner[index].length, x: center.x, y: center.y, r,
      kinds: [...kinds].map(([label, count]) => ({ label, count })).sort((p, q) => q.count - p.count || (p.label < q.label ? -1 : 1)) };
  });
  let band = null;
  if (cells) {
    const { x0, y0, x1, y1, perRow, cell, row } = cells;
    small.forEach((members, index) => {
      const cx = x0 + (index % perRow) * cell + cell / 2, cy = y0 + Math.floor(index / perRow) * row + row / 2;
      // One dot, or two or three touching in a row.
      members.forEach((node, k) => {
        positions[node * 2] = cx + (k - (members.length - 1) / 2) * PX.dot / scale;
        positions[node * 2 + 1] = cy;
      });
    });
    band = { x0, y0, x1, y1 };
  }
  return { scale, nodes, links, positions, groups, small, ownerOnly, hidden: filtered, band, bounds, groupOf,
    timings: { groups: grouped - start, layout: now() - grouped } };
}

/**
 * The links between groups that map zoom draws, as indexes into `links`. One line for each of the `limit` pairs of
 * groups with the most supporting documents between them (then the most links, then the smaller group indexes): the
 * pair's link with the most documents (then the first). Links into the small groups band are left out. A selected
 * group adds every link from it to another group or to the band.
 */
export function bridgeLinks(links: OverviewLink[], groupOf: Int32Array, selected: number | null = null, limit = BRIDGES): number[] {
  const pairs = new Map<string, { a: number; b: number; weight: number; count: number; best: number }>();
  const shown = new Set<number>();
  links.forEach((link, index) => {
    const a = groupOf[link.source], b = groupOf[link.target];
    if (selected !== null && (a === selected) !== (b === selected)) shown.add(index);
    if (a < 0 || b < 0 || a === b) return;
    const key = a < b ? `${a}:${b}` : `${b}:${a}`;
    const pair = pairs.get(key);
    if (!pair) pairs.set(key, { a: Math.min(a, b), b: Math.max(a, b), weight: link.weight, count: 1, best: index });
    else {
      pair.weight += link.weight;
      pair.count++;
      if (link.weight > links[pair.best].weight) pair.best = index;
    }
  });
  [...pairs.values()].sort((p, q) => q.weight - p.weight || q.count - p.count || p.a - q.a || p.b - q.b)
    .slice(0, limit).forEach(pair => shown.add(pair.best));
  return [...shown].sort((p, q) => p - q);
}

/** How many lines between groups the map draws, at every zoom: the strongest pairs of groups, or every line. */
export type Density = "low" | "medium" | "high" | "full";
export const DENSITIES: readonly { id: Density; label: string; pairs: number }[] = [
  { id: "low", label: "Low", pairs: BRIDGES }, { id: "medium", label: "Medium", pairs: 100 },
  { id: "high", label: "High", pairs: 1000 }, { id: "full", label: "Full", pairs: Infinity },
];
export const parseDensity = (value: string | null): Density => DENSITIES.find(density => density.id === value)?.id ?? "low";

/**
 * The links between groups (or between a group and the small groups band) that a density draws, as indexes into
 * `links`. Lines inside one group are always drawn and are not listed. Full draws every line.
 */
export function densityLinks(links: OverviewLink[], groupOf: Int32Array, density: Density, selected: number | null = null): Set<number> {
  if (density !== "full") return new Set(bridgeLinks(links, groupOf, selected, DENSITIES.find(level => level.id === density)!.pairs));
  const all = new Set<number>();
  links.forEach((link, index) => { if (groupOf[link.source] !== groupOf[link.target]) all.add(index); });
  return all;
}

/**
 * Matching relationships against the map at a density, with no selection. A relationship is represented when the map
 * draws a line between its two entities; a line represents every relationship of its pair, in both directions.
 * `members` counts the represented relationships per line, by index into `map.links`; it is exact once every match is loaded.
 */
export function accountMatches<T extends { key: string; source: string; target: string }>(
  map: Pick<OverviewMap, "nodes" | "links" | "groupOf">, drawn: Set<number>, relationships: T[],
): { represented: number; omitted: T[]; members: Map<number, number> } {
  const at = new Map(map.nodes.map((node, index) => [node.id, index]));
  const lines = new Map<number, number>();
  map.links.forEach((link, index) => {
    if (map.groupOf[link.source] === map.groupOf[link.target] || drawn.has(index))
      lines.set(Math.min(link.source, link.target) * map.nodes.length + Math.max(link.source, link.target), index);
  });
  const omitted: T[] = [], members = new Map<number, number>();
  for (const item of relationships) {
    const a = at.get(item.source), b = at.get(item.target);
    const line = a === undefined || b === undefined ? undefined : lines.get(Math.min(a, b) * map.nodes.length + Math.max(a, b));
    if (line === undefined) omitted.push(item);
    else members.set(line, (members.get(line) ?? 0) + 1);
  }
  return { represented: relationships.length - omitted.length, omitted, members };
}

/** A selection on the map: a group, an entity, or the pair of entities of a selected link. */
export type OverviewSelection = { group: number } | { node: number } | { pair: [number, number] };

/** The links a selection relates to, as indexes into `links`; the map fades every other line. Null without a selection. */
export function relatedLinks(links: OverviewLink[], groupOf: Int32Array, selection: OverviewSelection | null): Set<number> | null {
  if (!selection) return null;
  const related = new Set<number>();
  links.forEach(({ source, target }, index) => {
    if ("group" in selection ? groupOf[source] === selection.group || groupOf[target] === selection.group
      : "node" in selection ? source === selection.node || target === selection.node
        : (source === selection.pair[0] && target === selection.pair[1]) || (source === selection.pair[1] && target === selection.pair[0])) related.add(index);
  });
  return related;
}

/** Two drawn entities as a selected pair, only when the map draws a line between them; otherwise nothing fades. */
export function drawnPair(links: OverviewLink[], a: number, b: number): [number, number] | null {
  return a >= 0 && b >= 0 && links.some(({ source, target }) => (source === a && target === b) || (source === b && target === a)) ? [a, b] : null;
}

/** A merged pair's label on the map: its first family's name, and "+N" for its other families. */
export function familyLabel(families: number, names: readonly (readonly [string, string])[]): string {
  const shown = OVERVIEW_FAMILIES.filter((_, bit) => families & (1 << bit));
  if (!shown.length) return "";
  const name = names.find(([key]) => key === shown[0])?.[1] ?? shown[0];
  return shown.length > 1 ? `${name} +${shown.length - 1}` : name;
}

/**
 * An entity's relationships that the map draws: each one whose neighbor shares a drawn pair with the entity and whose
 * family the pair shows. The map filters merged pairs, so its pairs decide, not the relationship's own records.
 */
export function drawnRelationships<T extends { family: string; neighbor: { id: string } }>(rows: T[], node: number, map: Pick<OverviewMap, "nodes" | "links">): T[] {
  const shown = new Map<string, number>();
  for (const { source, target, families } of map.links)
    if (source === node || target === node) shown.set(map.nodes[source === node ? target : source].id, families);
  return rows.filter(row => {
    const bit = OVERVIEW_FAMILIES.indexOf(row.family);
    return ((shown.get(row.neighbor.id) ?? 0) & (1 << (bit < 0 ? OVERVIEW_FAMILIES.length - 1 : bit))) !== 0;
  });
}

/** "Person, organization, financial item": the three most common kinds of a group, in words. */
export const mainKinds = (kinds: KindCount[], words: (label: string) => string) => kinds.slice(0, 3).map(kind => words(kind.label)).join(", ");

/** The distance from a graph point to the segment between two nodes; NaN when either is not placed. */
function segmentDistance(positions: Float64Array, source: number, target: number, x: number, y: number) {
  const sx = positions[source * 2], sy = positions[source * 2 + 1];
  const tx = positions[target * 2], ty = positions[target * 2 + 1];
  const length = (tx - sx) ** 2 + (ty - sy) ** 2;
  const t = length ? Math.max(0, Math.min(1, ((x - sx) * (tx - sx) + (y - sy) * (ty - sy)) / length)) : 0;
  return Math.hypot(x - sx - t * (tx - sx), y - sy - t * (ty - sy));
}

/**
 * The drawn line within 5 screen pixels of a graph point, nearest first; null if none. At every zoom the map draws
 * lines inside a group and, between groups, only `bridges`.
 */
export function lineNear(map: Pick<OverviewMap, "links" | "positions" | "groupOf">, bridges: Set<number>, x: number, y: number, k: number): OverviewLink | null {
  let best = -1, nearest = 5 / k;
  map.links.forEach((link, index) => {
    if (map.groupOf[link.source] !== map.groupOf[link.target] && !bridges.has(index)) return;
    const distance = segmentDistance(map.positions, link.source, link.target, x, y);
    if (distance < nearest) [best, nearest] = [index, distance];
  });
  return best < 0 ? null : map.links[best];
}

/** The mention line within 5 screen pixels of a graph point, as its index in the layer; null if none. */
export function mentionNear(map: Pick<OverviewMap, "positions" | "layer">, x: number, y: number, k: number): number | null {
  let best = -1, nearest = 5 / k;
  const pairs = map.layer?.mentions ?? new Int32Array();
  for (let index = 0; index < pairs.length / 2; index++) {
    const distance = segmentDistance(map.positions, pairs[index * 2], pairs[index * 2 + 1], x, y);
    if (distance < nearest) [best, nearest] = [index, distance];
  }
  return best < 0 ? null : best;
}
