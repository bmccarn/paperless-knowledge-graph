"use client";

import { useCallback, useEffect, useMemo, useRef, useState, type ComponentType, type RefAttributes } from "react";
import type { ForceGraphMethods, ForceGraphProps, NodeObject } from "react-force-graph-2d";
import { Loader2 } from "lucide-react";
import { nodeKind, nodeLabelText, type Kind } from "@/lib/categories";
import { escapeGraphLabel } from "@/lib/graph-data";
import { displayName, labelCandidates, linkWidth, nodeLabel, nodeRadius, placeLabels, shapeExtent, shapePath, type Box, type LabelRule } from "@/lib/graph-encoding";
import { densityLinks, familyLabel, lineNear, mentionNear, relatedLinks, type Density, type OverviewMap, type OverviewSelection } from "@/lib/graph-overview";
import { FAMILIES } from "@/lib/graph-layout";
import { mapBackground, paintShape, readColors, type Colors } from "./canvas-paint";
import type { Camera } from "./force-graph-client";

/** `at` is the entity's index in the response; the simulation overwrites `index` with the array position. */
type Dot = { id: string; at: number; x: number; y: number; fx: number; fy: number };
type Handle = ForceGraphMethods<Dot, never>;
type GraphComponent = ComponentType<ForceGraphProps<Dot, never> & RefAttributes<Handle>>;

/** Below this scale the map draws dots; at it and above, the shared encoding. */
export const DETAIL_ZOOM = 1;
const LABEL_FONT = 12;
const GROUP_FONT = 15;
/** At most this many entity labels are tried per frame at detail zoom, in evidence order. */
const LABEL_LIMIT = 300;

const kindToken = (kind: Kind) => (kind === "unknown" ? "fg-subtle" : `cat-${kind}`);
/**
 * A 1 px line, just under one device pixel wide: Chromium then draws it as a hairline, which stays fast while the zoom
 * changes. At exactly 1 / k, rounding can make it a stroke that is tessellated again on every zoom frame.
 */
const HAIRLINE = 0.999;
/** Lines a selection does not relate to are drawn at this opacity. */
const FADED = 0.2;
/** A fixed-size backing image for dense document lines during a drag or wheel gesture.
 * It covers the whole layer and keeps the same world coordinates. Picking always
 * uses the original segments, and the settled frame strokes them at native scale. */
function mentionImage(map: OverviewMap, color: string) {
  const { x0, y0, x1, y1 } = map.bounds;
  const scale = 2044 / Math.max(1, x1 - x0, y1 - y0);
  const image = document.createElement("canvas");
  image.width = Math.ceil((x1 - x0) * scale) + 4;
  image.height = Math.ceil((y1 - y0) * scale) + 4;
  const draw = image.getContext("2d")!;
  const path = new Path2D();
  const { positions, layer } = map;
  for (let i = 0; layer && i < layer.mentions.length; i += 2) {
    const a = layer.mentions[i] * 2, b = layer.mentions[i + 1] * 2;
    path.moveTo((positions[a] - x0) * scale + 2, (positions[a + 1] - y0) * scale + 2);
    path.lineTo((positions[b] - x0) * scale + 2, (positions[b + 1] - y0) * scale + 2);
  }
  draw.strokeStyle = color;
  draw.lineWidth = HAIRLINE;
  draw.stroke(path);
  return { image, map, color, x: x0 - 2 / scale, y: y0 - 2 / scale, width: image.width / scale, height: image.height / scale };
}

/** The camera of the last map, for Back: the graph point at the canvas's top-left corner and the zoom. */
const CAMERA_KEY = "overview-camera";
export type SavedCamera = { key: string; left: number; top: number; k: number };
/** A history step back or forward since the last map: only then does a new map take the saved camera instead of the fit. */
let popped = false;
if (typeof window !== "undefined") window.addEventListener("popstate", () => { popped = true; });

/** Dots 3 to 7 px across, by evidence documents. */
const dotRadius = (documents: number) => 1.5 + 2 * Math.min(1, Math.log2(1 + documents) / 6);

interface Props {
  map: OverviewMap;
  selectedGroup: number | null;
  selectedNode: number | null;
  /** The two entities of a selected link. */
  selectedPair: [number, number] | null;
  onSelectGroup: (group: number | null) => void;
  onSelectNode: (node: number) => void;
  /** A drawn line, by its two node indexes. */
  onSelectPair: (source: number, target: number) => void;
  /** A selected mention line, by its index in `map.layer`. */
  selectedMention: number | null;
  onSelectMention: (mention: number) => void;
  onReady: (camera: OverviewCamera | null) => void;
  /** True at detail zoom; the legend follows it. */
  detail: boolean;
  onDetail: (detail: boolean) => void;
  /** The canvas's accessible name. */
  name: string;
  /** Which lines between groups are drawn, at every zoom. */
  density: Density;
  /** Relationships per line index, once every match is loaded; a line label shows a count above 1. */
  members: Map<number, number> | null;
  /** Names the saved camera: the query string and the response version. */
  cameraKey: string;
  /** The page's camera from the last time this canvas left it, under `heldKey`; a canvas with the same `heldKey` starts there. */
  held: { current: SavedCamera | null };
  /** Names the held camera: the map's query without its selection, in a fixed order, and the response version. */
  heldKey: string;
}

/** The zoom buttons, plus a move to one group or entity for the inspector and the list. */
export interface OverviewCamera extends Camera { showGroup: (group: number) => void; showNode: (node: number) => void; revealNode: (node: number) => void }

/** Overview on the force-graph canvas with fixed positions: no simulation runs and no node can be dragged. */
export function OverviewCanvas({ map, selectedGroup, selectedNode, selectedPair, selectedMention, onSelectGroup, onSelectNode, onSelectPair, onSelectMention, onReady, name, detail, onDetail, cameraKey, held, heldKey, density, members }: Props) {
  const container = useRef<HTMLDivElement>(null);
  const handle = useRef<Handle | null>(null);
  const [size, setSize] = useState({ width: 0, height: 0 });
  const [paint, setPaint] = useState<{ colors: Colors; sans: string; serif: string } | null>(null);
  const [Component, setComponent] = useState<GraphComponent | null>(null);
  const [hovered, setHovered] = useState<number | null>(null);
  const [moving, setMoving] = useState(false);
  const denseLayer = (map.layer?.mentions.length ?? 0) >= 4000; // two indices per mention
  const backdrop = useRef<ReturnType<typeof mentionImage> | null>(null);
  useEffect(() => {
    if (!denseLayer) backdrop.current = null;
  }, [denseLayer]);
  /** The visible canvas in graph units, from the frame being drawn; nodes outside it are skipped. */
  const view = useRef({ x0: 0, y0: 0, x1: 0, y1: 0 });
  /** This frame's graph-to-device transform, for drawing entity bitmaps on whole device pixels. */
  const device = useRef({ a: 1, e: 0, f: 0 });
  /** Group name boxes in screen pixels from the last frame, for clicks on a name. */
  const nameBoxes = useRef<{ group: number; box: Box }[]>([]);
  const fitted = useRef(false);
  /** The canvas size in CSS pixels at the last frame, and the camera at the last zoom event. */
  const drawn = useRef({ width: 0, height: 0 });
  const camera = useRef<SavedCamera | null>(null);
  const key = useRef(cameraKey), heldAs = useRef(heldKey);
  useEffect(() => {
    key.current = cameraKey;
    if (camera.current) camera.current.key = cameraKey;
  }, [cameraKey]);
  useEffect(() => { heldAs.current = heldKey; }, [heldKey]);
  // The camera outlives the map for Back and for an empty state that hides the map; it is written when the map goes,
  // since a pan never changes the URL.
  useEffect(() => () => {
    held.current = camera.current && { ...camera.current, key: heldAs.current };
    try { if (camera.current) sessionStorage.setItem(CAMERA_KEY, JSON.stringify(camera.current)); } catch { /* the fit view is the fallback */ }
  }, [held]);

  useEffect(() => {
    let active = true;
    void import("react-force-graph-2d").then(module => { if (active) setComponent(() => module.default as unknown as GraphComponent); });
    return () => { active = false; };
  }, []);
  useEffect(() => {
    const element = container.current;
    if (!element) return;
    const observer = new ResizeObserver(([entry]) => setSize({ width: Math.round(entry.contentRect.width), height: Math.round(entry.contentRect.height) }));
    observer.observe(element);
    return () => observer.disconnect();
  }, []);
  // Colors at each theme change; the first paint waits for both label faces, so names and the fit never shift.
  useEffect(() => {
    const element = container.current;
    if (!element) return;
    let active = true;
    const style = getComputedStyle(element);
    const sans = style.fontFamily, serif = style.getPropertyValue("--font-geist-serif-regular").trim() || "serif";
    const read = () => { if (active) setPaint({ colors: readColors(element), sans, serif }); };
    void Promise.all([`400 ${GROUP_FONT}px ${serif}`, `400 ${LABEL_FONT}px ${sans}`, `500 ${LABEL_FONT}px ${sans}`].map(font => document.fonts.load(font))).then(read, read);
    const observer = new MutationObserver(read);
    observer.observe(document.documentElement, { attributes: true, attributeFilter: ["class", "style"] });
    return () => { active = false; observer.disconnect(); };
  }, []);

  /** The layer's documents, drawn by the frame itself: as graph nodes, thousands of them slowed every zoom frame below 30. */
  const documents = useMemo(() => map.layer ? map.nodes.flatMap((node, index) => index >= map.layer!.start && node.label === "Document" ? [index] : []) : [], [map]);
  const data = useMemo(() => ({
    nodes: map.nodes.flatMap((node, index) => {
      const x = map.positions[index * 2], y = map.positions[index * 2 + 1];
      return Number.isNaN(x) || (map.layer && index >= map.layer.start && node.label === "Document") ? [] : [{ id: node.id, at: index, x, y, fx: x, fy: y }];
    }),
    links: [] as never[],
  }), [map]);

  // Colors and radii depend on the records, never on the camera. Preserve the fast single-circle fills.
  const dots = useMemo(() => {
    const byColor = new Map<string, { x: number; y: number; r: number }[]>();
    for (const { at, x, y } of data.nodes) {
      const token = kindToken(nodeKind(map.nodes[at].label).kind);
      const small = map.groupOf[at] < 0 && at < (map.layer?.start ?? Infinity);
      const group = byColor.get(token) ?? [];
      group.push({ x, y, r: small ? 1.4 : dotRadius(map.nodes[at].documents) });
      byColor.set(token, group);
    }
    return byColor;
  }, [data, map]);
  // The perimeter gives a breakdown by kind. Two labels with the same symbol share a segment.
  const groups = useMemo(() => map.groups.map(group => {
    const counts = new Map<string, number>();
    for (const { label, count } of group.kinds) {
      const token = kindToken(nodeKind(label).kind);
      counts.set(token, (counts.get(token) ?? 0) + count);
    }
    let angle = -Math.PI / 2;
    const arcs = [...counts].sort((a, b) => b[1] - a[1]).map(([token, count]) => {
      const start = angle;
      angle += 2 * Math.PI * count / group.members.length;
      return { token, start, end: angle };
    });
    const lead = map.nodes[group.lead];
    return { ...group, arcs, name: nodeLabel(lead.name, lead.id, lead.label), count: group.members.length.toLocaleString("en-US") };
  }), [map]);
  /** The links between groups that the density draws; with a group selected, all of its links too. */
  const bridges = useMemo(() => densityLinks(map.links, map.groupOf, density, selectedGroup), [map, density, selectedGroup]);
  const related = useMemo(() => {
    const selection: OverviewSelection | null = selectedGroup !== null ? { group: selectedGroup } : selectedNode !== null ? { node: selectedNode }
      : selectedPair ? { pair: selectedPair } : null;
    return relatedLinks(map.links, map.groupOf, selection);
  }, [map, selectedGroup, selectedNode, selectedPair]);
  /** The mentions a selection relates to; null without a selection, as for `related`. */
  const relatedMentions = useMemo(() => {
    const pairs = map.layer?.mentions;
    if (!pairs || (selectedGroup === null && selectedNode === null && !selectedPair && selectedMention === null)) return null;
    const set = new Set<number>();
    for (let index = 0; index < pairs.length / 2; index++) {
      const [document, entity] = [pairs[index * 2], pairs[index * 2 + 1]];
      if (index === selectedMention || (selectedNode !== null && (document === selectedNode || entity === selectedNode))
        || (selectedGroup !== null && map.groupOf[entity] === selectedGroup)) set.add(index);
    }
    return set;
  }, [map, selectedGroup, selectedNode, selectedPair, selectedMention]);

  const fitView = useCallback((ms: number) => {
    const graph = handle.current;
    if (!graph || !size.width || !size.height) return;
    const { x0, y0, x1, y1 } = map.bounds;
    // Room for the toolbar (top), the zoom buttons (right) and the collapsed legend (bottom); FIT_AREA at 1440 x 900.
    const k = Math.min(2, Math.max(1, size.width - 88) / Math.max(1, x1 - x0),
      Math.max(1, size.height - 120) / Math.max(1, y1 - y0));
    graph.centerAt((x0 + x1) / 2 + 20 / k, (y0 + y1) / 2 - 12 / k, ms);
    graph.zoom(k, ms);
  }, [map, size]);

  useEffect(() => {
    if (fitted.current || !Component || !paint || !size.width) return;
    const frame = requestAnimationFrame(() => {
      const graph = handle.current;
      if (!graph) return;
      fitted.current = true;
      let saved: SavedCamera | null = null;
      try {
        saved = popped ? JSON.parse(sessionStorage.getItem(CAMERA_KEY) ?? "null")
          : held.current?.key === heldAs.current ? { ...held.current, key: key.current } : null;
      } catch { saved = null; }
      popped = false;
      if (saved?.key !== key.current) return fitView(0);
      graph.zoom(saved.k, 0);
      graph.centerAt(saved.left + size.width / 2 / saved.k, saved.top + size.height / 2 / saved.k, 0);
    });
    return () => cancelAnimationFrame(frame);
  }, [Component, paint, size, fitView, held]);

  useEffect(() => {
    const duration = () => (matchMedia("(prefers-reduced-motion: reduce)").matches ? 0 : 300);
    const take = () => { fitted.current = true; };
    onReady({
      zoomBy: factor => { take(); const graph = handle.current; if (graph) graph.zoom(graph.zoom() * factor, duration()); },
      fit: () => { take(); fitView(duration()); },
      showGroup: group => {
        take();
        const graph = handle.current, target = map.groups[group];
        if (!graph || !target) return;
        graph.centerAt(target.x, target.y, duration());
        graph.zoom(Math.min(DETAIL_ZOOM * 1.5, Math.max(1, Math.min(size.width, size.height) - 120) / (2 * target.r)), duration());
      },
      showNode: node => {
        take();
        const graph = handle.current;
        if (!graph || Number.isNaN(map.positions[node * 2])) return;
        graph.centerAt(map.positions[node * 2], map.positions[node * 2 + 1], duration());
        graph.zoom(Math.max(graph.zoom(), DETAIL_ZOOM * 1.5), duration());
      },
      // A followed entity: the camera moves only when the entity is off screen, so the map around it stays put.
      revealNode: node => {
        const graph = handle.current;
        if (!graph || Number.isNaN(map.positions[node * 2])) return;
        const { x, y } = graph.graph2ScreenCoords(map.positions[node * 2], map.positions[node * 2 + 1]);
        if (x < 40 || y < 40 || x > size.width - 40 || y > size.height - 40) {
          take();
          graph.centerAt(map.positions[node * 2], map.positions[node * 2 + 1], duration());
        }
      },
    });
    return () => onReady(null);
  }, [onReady, fitView, map, size]);

  const groupAt = useCallback((x: number, y: number) => {
    const found = map.groups.findIndex(group => Math.hypot(x - group.x, y - group.y) <= group.r);
    return found < 0 ? null : found;
  }, [map]);

  const before = useCallback((ctx: CanvasRenderingContext2D, k: number) => {
    if (!paint) return;
    const { colors } = paint;
    // force-graph keeps the center when the canvas resizes; the map keeps its top-left corner instead, so an inspector
    // that opens or closes beside it moves no group. The zoom event resets this frame's transform before anything draws.
    const width = ctx.canvas.width / devicePixelRatio, height = ctx.canvas.height / devicePixelRatio;
    const last = drawn.current;
    drawn.current = { width, height };
    const graph = handle.current;
    if (graph && last.width && (last.width !== width || last.height !== height)) {
      const center = graph.centerAt();
      graph.centerAt(center.x + (width - last.width) / 2 / k, center.y + (height - last.height) / 2 / k);
    }
    const { a, d, e, f } = ctx.getTransform();
    view.current = { x0: -e / a, y0: -f / d, x1: (ctx.canvas.width - e) / a, y1: (ctx.canvas.height - f) / d };
    device.current = { a, e, f };
    const { x0, y0, x1, y1 } = view.current;
    const inView = (x: number, y: number, margin: number) => x > x0 - margin && x < x1 + margin && y > y0 - margin && y < y1 + margin;
    const at = (node: number) => [map.positions[node * 2], map.positions[node * 2 + 1]];
    const zoomed = k >= DETAIL_ZOOM;
    if (!zoomed) {
      // The glow and the arc share the actual group center. At low zoom keep the dots distinct.
      for (const [index, { x, y, r, arcs }] of groups.entries()) {
        const radius = r * k;
        if (radius < 10 || !inView(x, y, r + 20 / k)) continue;
        const active = index === selectedGroup;
        const strength = active ? 1.6 : selectedGroup === null ? 1 : 0.5;
        const extent = r + 18 / k;
        const glow = ctx.createRadialGradient(x, y, 0, x, y, extent);
        glow.addColorStop(0, colors[arcs[0].token]);
        glow.addColorStop(1, "transparent");
        ctx.fillStyle = glow;
        ctx.globalAlpha = 0.17 * strength;
        ctx.fillRect(x - extent, y - extent, 2 * extent, 2 * extent);
        if (radius < 16 && !active) continue;
        ctx.lineWidth = (radius > 32 ? 1.7 : 1.1) / k;
        ctx.globalAlpha = 0.56 * strength;
        for (const { token, start, end } of arcs) {
          const path = new Path2D();
          const gap = Math.min(1 / radius, (end - start) * 0.2);
          path.arc(x, y, r + 1 / k, start + gap, end - gap);
          ctx.strokeStyle = colors[token];
          ctx.stroke(path);
        }
      }
      ctx.globalAlpha = 1;
    }
    if (selectedGroup !== null && map.groups[selectedGroup]) {
      const { x, y, r } = map.groups[selectedGroup];
      ctx.beginPath();
      ctx.arc(x, y, r + 6 / k, 0, Math.PI * 2);
      ctx.strokeStyle = colors.mark;
      ctx.lineWidth = 10 / k;
      ctx.stroke();
      ctx.strokeStyle = colors.fg;
      ctx.lineWidth = 1.5 / k;
      ctx.stroke();
    }
    // Links in one path per style. At map zoom, links between groups are dotted; detail zoom uses the shared encoding.
    const styles = new Map<string, { path: Path2D; width: number; dash: number[]; color: string; alpha: number }>();
    map.links.forEach((link, index) => {
      const [sx, sy] = at(link.source), [tx, ty] = at(link.target);
      if (Number.isNaN(sx) || Number.isNaN(tx)) return;
      // A line can cross the viewport even with both ends outside it.
      if (Math.max(sx, tx) < x0 || Math.min(sx, tx) > x1 || Math.max(sy, ty) < y0 || Math.min(sy, ty) > y1) return;
      const a = map.groupOf[link.source], b = map.groupOf[link.target];
      // Every zoom draws only the links between groups that the density keeps; a selected group's stand out.
      if (a !== b && !bridges.has(index) && !related?.has(index)) return;
      const between = !zoomed && a !== b;
      const selected = between && selectedGroup !== null && (a === selectedGroup || b === selectedGroup);
      const width = zoomed ? linkWidth(link.weight) : selected ? 1.25 : 1;
      // Full density draws lines between groups solid: a dotted line costs Chromium several times a solid one.
      const dash = between && density !== "full" ? [2, 3] : zoomed && link.support === 2 ? [6, 4] : [];
      const color = selected ? colors["fg-muted"] : between && density !== "full" ? colors["border-strong"] : zoomed ? colors["graph-edge"] : colors.border;
      const alpha = related && !related.has(index) ? FADED : 1;
      const style = `${width}|${dash}|${color}|${alpha}`;
      if (!styles.has(style)) styles.set(style, { path: new Path2D(), width, dash, color, alpha });
      const { path } = styles.get(style)!;
      path.moveTo(sx, sy);
      path.lineTo(tx, ty);
    });
    // Let symbols and selected branches show through even where thousands of lines meet.
    const pairs = map.layer?.mentions ?? [], { positions } = map;
    // Hairlines overdraw at crossings. Limit both their opacity and the color
    // they can build up to. An isolated, selected line stays at full strength.
    const strengthFor = (count: number) => Math.min(1, Math.sqrt(480 * Math.max(1, k / map.scale) / Math.max(1, count)));
    const strength = strengthFor(pairs.length / 2);
    const emphasis = relatedMentions ? strengthFor(relatedMentions.size) : strength;
    const cached = moving && denseLayer && k < map.scale * 6;
    if (cached) {
      const color = colors["cat-docs"];
      if (backdrop.current?.map !== map || backdrop.current.color !== color) backdrop.current = mentionImage(map, color);
      const layer = backdrop.current;
      ctx.globalAlpha = relatedMentions ? strength * FADED : strength;
      ctx.drawImage(layer.image, layer.x, layer.y, layer.width, layer.height);
      ctx.globalAlpha = 1;
    }
    const mentionStyle = (key: string, width: number, alpha: number, intensity: number) => {
      if (!styles.has(key)) {
        const ink = colors["cat-docs"];
        const color = intensity === 1 ? ink : `color-mix(in srgb, ${ink} ${intensity * 100}%, ${colors.bg})`;
        styles.set(key, { path: new Path2D(), width, dash: [], color, alpha });
      }
      return styles.get(key)!.path;
    };
    for (let index = 0; index < pairs.length / 2; index++) {
      // Only the selected branch needs another stroke over the cached background.
      if (cached && !relatedMentions?.has(index)) continue;
      const sx = positions[pairs[index * 2] * 2], sy = positions[pairs[index * 2] * 2 + 1];
      const tx = positions[pairs[index * 2 + 1] * 2], ty = positions[pairs[index * 2 + 1] * 2 + 1];
      // A segment whose box misses the view draws nothing.
      if (Math.max(sx, tx) < x0 || Math.min(sx, tx) > x1 || Math.max(sy, ty) < y0 || Math.min(sy, ty) > y1) continue;
      const path = index === selectedMention ? mentionStyle("mention|selected", 2, 1, 1)
        : relatedMentions && !relatedMentions.has(index) ? mentionStyle("mention|faded", 1, FADED * strength, strength) : mentionStyle("mention", 1, emphasis, emphasis);
      path.moveTo(sx, sy);
      path.lineTo(tx, ty);
    }
    for (const { path, width, dash, color, alpha } of styles.values()) {
      ctx.setLineDash(dash.map(value => value / k));
      ctx.strokeStyle = color;
      ctx.lineWidth = (width === 1 ? HAIRLINE : width) / k;
      ctx.globalAlpha = alpha;
      ctx.stroke(path);
    }
    ctx.globalAlpha = 1;
    ctx.setLineDash([]);
    if (map.band && map.groups.length) {
      // A hairline between the small groups band and the map.
      const y = map.band.y1 + 16 / map.scale;
      ctx.beginPath();
      ctx.moveTo(Math.min(map.band.x0, map.bounds.x0), y);
      ctx.lineTo(Math.max(map.band.x1, map.bounds.x1), y);
      ctx.strokeStyle = colors.border;
      ctx.lineWidth = 1 / k;
      ctx.stroke();
    }
    const ring = (node: number) => {
      const [x, y] = at(node);
      ctx.beginPath();
      ctx.arc(x, y, (zoomed ? nodeRadius(1) + 6 : 7) / k, 0, Math.PI * 2);
      ctx.strokeStyle = colors.mark;
      ctx.lineWidth = 6 / k;
      ctx.stroke();
      ctx.strokeStyle = colors.fg;
      ctx.lineWidth = 1.5 / k;
      ctx.stroke();
    };
    if (documents.length) {
      // Each document is its own fill, as each dot is below: a square at map zoom, the shared document shape at detail zoom.
      const shape = zoomed ? new Path2D(shapePath("Document", nodeRadius(1) / k)) : null, half = 1.7 / k;
      ctx.fillStyle = colors["cat-docs"];
      for (const node of documents) {
        const x = map.positions[node * 2], y = map.positions[node * 2 + 1];
        if (!inView(x, y, 16 / k)) continue;
        if (!shape) ctx.fillRect(x - half, y - half, 2 * half, 2 * half);
        else {
          ctx.translate(x, y);
          ctx.fill(shape);
          ctx.translate(-x, -y);
        }
      }
      if (zoomed && selectedNode !== null && documents.includes(selectedNode)) ring(selectedNode);
    }
    if (zoomed) return;
    // Map zoom: one dot per entity in its kind color, by color. Each dot is its own fill: Chromium draws a lone circle on
    // a fast path, while one path of thousands of circles cost about 35 ms a frame at 7,500 entities.
    for (const [token, list] of dots) {
      ctx.fillStyle = colors[token];
      for (const { x, y, r } of list) {
        if (!inView(x, y, 8 / k)) continue;
        ctx.beginPath();
        ctx.arc(x, y, r / k, 0, Math.PI * 2);
        ctx.fill();
      }
    }
    if (selectedNode !== null && !Number.isNaN(map.positions[selectedNode * 2])) ring(selectedNode);
  }, [paint, map, moving, denseLayer, dots, groups, documents, bridges, related, relatedMentions, density, selectedGroup, selectedNode, selectedMention]);

  // Detail zoom draws each entity at a fixed screen size, so a plain entity is one bitmap per look, made once per theme:
  // thousands of vector shapes with their rims held zoom below 30 redraws a second with the mentions layer on.
  const sprites = useRef<{ colors: Colors | null; looks: Map<string, HTMLCanvasElement> }>({ colors: null, looks: new Map() });
  const paintNode = useCallback((node: NodeObject<Dot>, ctx: CanvasRenderingContext2D, k: number) => {
    const { x0, y0, x1, y1 } = view.current;
    if (!paint || node.x === undefined || node.y === undefined || node.x < x0 - 30 / k || node.x > x1 + 30 / k || node.y < y0 - 30 / k || node.y > y1 + 30 / k) return;
    const entity = map.nodes[node.at];
    if (node.at !== selectedNode && node.at !== hovered) {
      const { a, e, f } = device.current, ratio = devicePixelRatio, r = nodeRadius(entity.documents), ringed = entity.links > 100;
      const key = `${entity.label}|${r}|${ringed}|${ratio}`;
      if (sprites.current.colors !== paint.colors) sprites.current = { colors: paint.colors, looks: new Map() };
      let sprite = sprites.current.looks.get(key);
      if (!sprite) {
        const half = Math.ceil(shapeExtent(entity.label, r) + 6);
        sprite = document.createElement("canvas");
        sprite.width = sprite.height = Math.ceil(2 * half * ratio);
        const draw = sprite.getContext("2d")!;
        draw.scale(ratio, ratio);
        draw.translate(half, half);
        paintShape(draw, entity.label, r, paint.colors, { selected: false, faded: false, hovered: false, keyboard: false, ringed });
        sprites.current.looks.set(key, sprite);
      }
      if (sprite) {
        // Whole device pixels keep the bitmap sharp; the shape moves by under half a pixel.
        const size = sprite.width;
        ctx.drawImage(sprite, (Math.round(a * node.x + e - size / 2) - e) / a, (Math.round(a * node.y + f - size / 2) - f) / a, size / a, size / a);
        return;
      }
    }
    ctx.save();
    ctx.translate(node.x, node.y);
    ctx.scale(1 / k, 1 / k);
    paintShape(ctx, entity.label, nodeRadius(entity.documents), paint.colors, { selected: node.at === selectedNode, faded: false,
      hovered: node.at === hovered, keyboard: false, ringed: entity.links > 100 });
    ctx.restore();
  }, [paint, map, selectedNode, hovered]);

  const after = useCallback((ctx: CanvasRenderingContext2D, k: number) => {
    if (!paint) return;
    const { colors, sans, serif } = paint;
    const { a, e, f } = ctx.getTransform();
    const ratio = a / k;
    const left = -e / ratio, top = -f / ratio;
    const bounds = { x0: left, y0: top, x1: left + size.width, y1: top + size.height };
    const text = (value: string, x: number, y: number, font: string, color: string) => {
      ctx.font = font;
      ctx.lineWidth = 4;
      ctx.strokeStyle = colors.bg;
      ctx.strokeText(value, x, y);
      ctx.fillStyle = color;
      ctx.fillText(value, x, y);
    };
    ctx.save();
    ctx.scale(1 / k, 1 / k);
    ctx.textBaseline = "middle";
    ctx.lineJoin = "round";
    // The band and its caption, which sits on its own line above the dots; no group name covers either.
    const band = map.band && { x0: map.band.x0 * k, y0: map.band.y0 * k - 24, x1: map.band.x1 * k, y1: map.band.y1 * k + 4 };
    if (map.band) {
      const x = map.band.x0 * k, y = map.band.y0 * k - 13;
      ctx.textAlign = "left";
      text("Small groups", x, y, `400 13px ${serif}`, colors.fg);
      ctx.font = `400 13px ${serif}`;
      const width = ctx.measureText("Small groups").width;
      const sizes = new Set(map.small.map(set => set.length));
      const low = Math.min(...sizes), high = Math.max(...sizes);
      const words = low === high ? `of ${low} ${low === 1 ? "entity" : "entities"}` : `of ${low} ${high - low === 1 ? "or" : "to"} ${high} entities`;
      text(`${map.small.length.toLocaleString("en-US")} ${map.small.length === 1 ? "group" : "groups"} ${words}`, x + width + 8, y, `400 ${LABEL_FONT}px ${sans}`, colors["fg-muted"]);
    }
    const boxes: { group: number; box: Box }[] = [];
    if (k < DETAIL_ZOOM) {
      // Group names above their circles, largest first; the selected group's name always shows.
      const order = map.groups.map((_, index) => index).sort((p, q) => Number(q === selectedGroup) - Number(p === selectedGroup) || p - q);
      ctx.textAlign = "left";
      for (const index of order) {
        const group = groups[index];
        if (index !== selectedGroup && group.r * k < 10) continue;
        const { name: label, count } = group;
        ctx.font = `400 ${GROUP_FONT}px ${serif}`;
        const nameWidth = ctx.measureText(label).width;
        ctx.font = `400 ${LABEL_FONT}px ${sans}`;
        const width = nameWidth + 6 + ctx.measureText(count).width;
        // Above the circle, else below it; a name never covers another name or another group.
        const spots = [(group.y - group.r) * k - 12, (group.y + group.r) * k + 12].map(cy => ({ cy, box: { x0: group.x * k - width / 2 - 2, y0: cy - 10, x1: group.x * k + width / 2 + 2, y1: cy + 10 } }));
        const clear = ({ box }: { box: Box }) => !(band && box.x0 < band.x1 && box.x1 > band.x0 && box.y0 < band.y1 && box.y1 > band.y0);
        const free = ({ box }: { box: Box }) => clear({ box }) && box.x0 > bounds.x0 && box.x1 < bounds.x1 && box.y0 > bounds.y0 && box.y1 < bounds.y1
          && !boxes.some(({ box: other }) => box.x0 < other.x1 && box.x1 > other.x0 && box.y0 < other.y1 && box.y1 > other.y0)
          && !map.groups.some((other, at) => at !== index && Math.hypot(Math.max(box.x0 - other.x * k, 0, other.x * k - box.x1), Math.max(box.y0 - other.y * k, 0, other.y * k - box.y1)) < other.r * k);
        // The selected group's name shows even where it covers other groups, but never over the band.
        const spot = spots.find(free) ?? (index === selectedGroup ? spots.find(clear) : undefined);
        if (!spot) continue;
        const { cy, box } = spot;
        boxes.push({ group: index, box });
        text(label, box.x0 + 2, cy, `400 ${GROUP_FONT}px ${serif}`, colors.fg);
        text(count, box.x0 + 2 + nameWidth + 6, cy + 1, `400 ${LABEL_FONT}px ${sans}`, colors["fg-muted"]);
      }
    } else {
      // Detail zoom: entity labels in evidence order; a label that would overlap an earlier one or a shape is skipped.
      const shown = data.nodes.filter(({ x, y }) => x * k > bounds.x0 - 40 && x * k < bounds.x1 + 40 && y * k > bounds.y0 - 40 && y * k < bounds.y1 + 40);
      const important = (index: number) => index === selectedNode || index === hovered;
      const ranked = shown.sort((p, q) => Number(important(q.at)) - Number(important(p.at)) || map.nodes[q.at].documents - map.nodes[p.at].documents || p.at - q.at).slice(0, LABEL_LIMIT);
      const obstacles = shown.map(({ x, y, at: index }) => {
        const extent = shapeExtent(map.nodes[index].label, nodeRadius(map.nodes[index].documents)) + 3;
        return { x0: x * k - extent, y0: y * k - extent, x1: x * k + extent, y1: y * k + extent };
      });
      ctx.font = `400 ${LABEL_FONT}px ${sans}`;
      const labels = ranked.map(({ x, y, at: index }) => {
        const entity = map.nodes[index];
        const value = nodeLabel(entity.name, entity.id, entity.label);
        const rule: LabelRule = important(index) ? "force" : "optional";
        return { value, candidates: labelCandidates(x * k, y * k, shapeExtent(entity.label, nodeRadius(entity.documents)), ctx.measureText(value).width, null), rule };
      });
      // Then each line's family, at its middle, where the line is long enough on screen to carry it; with a selection,
      // only on the lines it relates to.
      const ends = new Map(shown.map(({ at, x, y }) => [at, [x * k, y * k]]));
      const lines: { value: string; candidates: ReturnType<typeof labelCandidates>; rule: LabelRule; muted: boolean }[] = [];
      // Stops at the label limit, so a dense view measures no more text than a sparse one.
      for (let index = 0; index < map.links.length && lines.length < LABEL_LIMIT; index++) {
        const link = map.links[index];
        const p = ends.get(link.source), q = ends.get(link.target);
        if (!p || !q || (related && !related.has(index)) || (map.groupOf[link.source] !== map.groupOf[link.target] && !bridges.has(index) && !related?.has(index))) continue;
        // A grouped line names how many relationships it stands for.
        const family = familyLabel(link.families, FAMILIES);
        const value = `${family}${(members?.get(index) ?? 0) > 1 ? ` · ${members!.get(index)} relationships` : ""}`;
        const width = ctx.measureText(value).width;
        if (!family || Math.hypot(q[0] - p[0], q[1] - p[1]) < width + 48) continue;
        lines.push({ value, candidates: labelCandidates((p[0] + q[0]) / 2, (p[1] + q[1]) / 2, 0, width, null), rule: "optional", muted: true });
      }
      const all = [...labels.map(label => ({ ...label, muted: false })), ...lines];
      const placed = placeLabels(all, obstacles, bounds);
      ctx.textAlign = "left";
      all.forEach((label, index) => {
        const box = placed[index];
        if (box) text(label.value, box.x0, (box.y0 + box.y1) / 2, `400 ${LABEL_FONT}px ${sans}`, label.muted ? colors["fg-muted"] : colors.fg);
      });
    }
    nameBoxes.current = boxes.map(({ group, box }) => ({ group, box: { x0: box.x0 - left, y0: box.y0 - top, x1: box.x1 - left, y1: box.y1 - top } }));
    ctx.restore();
  }, [paint, map, groups, data, size, related, bridges, members, selectedGroup, selectedNode, hovered]);

  return (
    <div ref={container} className="relative h-full w-full overflow-hidden bg-background">
      {!Component || !paint || !size.width ? (
        <div role="status" className="absolute inset-0 flex items-center justify-center gap-2 copy-14 text-fg-muted">
          <Loader2 className="size-5 animate-spin" />Loading graph renderer…
        </div>
      ) : (
        <div role="img" aria-label={name}>
          <Component
            ref={graph => { handle.current = graph; }}
            graphData={data}
            width={size.width}
            height={size.height}
            backgroundColor={mapBackground}
            nodeVisibility={() => detail}
            nodeCanvasObjectMode={() => "replace"}
            nodeCanvasObject={paintNode}
            nodePointerAreaPaint={(node, color, ctx, k) => {
              if (node.x === undefined || node.y === undefined) return;
              const entity = map.nodes[node.at];
              ctx.fillStyle = color;
              ctx.beginPath();
              ctx.arc(node.x, node.y, (shapeExtent(entity.label, nodeRadius(entity.documents)) + 2) / k, 0, Math.PI * 2);
              ctx.fill();
            }}
            nodeLabel={node => `${escapeGraphLabel(displayName(map.nodes[node.at].name, node.id, map.nodes[node.at].label))} · ${escapeGraphLabel(nodeLabelText(map.nodes[node.at].label))}`}
            onNodeHover={node => setHovered(node ? node.at : null)}
            onNodeClick={node => onSelectNode(node.at)}
            onBackgroundClick={event => {
              const graph = handle.current;
              if (!graph) return;
              const hit = nameBoxes.current.find(({ box }) => event.offsetX >= box.x0 && event.offsetX <= box.x1 && event.offsetY >= box.y0 && event.offsetY <= box.y1);
              const { x, y } = graph.screen2GraphCoords(event.offsetX, event.offsetY);
              // Between groups, the map draws the density's lines and the selection's related lines.
              const line = hit ? null : lineNear(map, new Set([...bridges, ...(related ?? [])]), x, y, graph.zoom());
              const k = graph.zoom(), reach = (k >= DETAIL_ZOOM ? nodeRadius(1) + 2 : 5) / k;
              // Preserve the first document on a tie without sorting every index in reach.
              let document: number | undefined;
              let nearest = reach ** 2;
              if (!hit) for (const node of documents) {
                const distance = (map.positions[node * 2] - x) ** 2 + (map.positions[node * 2 + 1] - y) ** 2;
                if (distance < nearest || (distance === nearest && document === undefined)) {
                  document = node;
                  nearest = distance;
                }
              }
              const mention = hit || line || document !== undefined ? null : mentionNear(map, x, y, k);
              if (document !== undefined) onSelectNode(document);
              else if (line) onSelectPair(line.source, line.target);
              else if (mention !== null) onSelectMention(mention);
              else onSelectGroup(hit ? hit.group : groupAt(x, y));
            }}
            onZoomEnd={() => setMoving(false)}
            onZoom={({ k, x, y }) => {
              if (denseLayer) setMoving(true);
              onDetail(k >= DETAIL_ZOOM);
              const { width, height } = drawn.current;
              if (width) camera.current = { key: key.current, left: x - width / 2 / k, top: y - height / 2 / k, k };
            }}
            onRenderFramePre={before}
            onRenderFramePost={after}
            cooldownTicks={0}
            warmupTicks={0}
            enableNodeDrag={false}
            minZoom={0.02}
            maxZoom={8}
          />
        </div>
      )}
    </div>
  );
}
