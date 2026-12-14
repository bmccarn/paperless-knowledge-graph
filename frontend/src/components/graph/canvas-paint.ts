/** Canvas colors from the CSS tokens, and the entity shape of the shared encoding, for every graph canvas. */
import { familyInk, RING_RADIUS, type LayoutSector } from "@/lib/graph-layout";
import { nodeKind } from "@/lib/categories";
import { shapeExtent, shapePath } from "@/lib/graph-encoding";
import { iconPath } from "./canvas-icons";

const KINDS = ["people", "org", "place", "money", "agree", "thing", "health", "time", "docs"];
const TOKENS = ["bg", "surface", "fg", "fg-muted", "fg-subtle", "border", "border-strong", "ring", "mark",
  "graph-edge", "graph-faded", "accent", "accent-solid", "on-accent", "raised", "accent-bg", ...KINDS.flatMap(kind => [`cat-${kind}`, `on-cat-${kind}`])];
export type Colors = Record<string, string>;

/** Every canvas color from the CSS tokens, resolved to sRGB through a 1 x 1 canvas. */
export function readColors(element: Element): Colors {
  const style = getComputedStyle(element);
  const context = Object.assign(document.createElement("canvas"), { width: 1, height: 1 })
    .getContext("2d", { willReadFrequently: true })!;
  return Object.fromEntries(TOKENS.map(name => {
    context.clearRect(0, 0, 1, 1);
    context.fillStyle = style.getPropertyValue(`--${name}`).trim() || "transparent";
    context.fillRect(0, 0, 1, 1);
    const [r, g, b] = context.getImageData(0, 0, 1, 1).data;
    return [name, `rgb(${r}, ${g}, ${b})`];
  }));
}

export interface ShapeState { selected: boolean; faded: boolean; hovered: boolean; keyboard: boolean; ringed: boolean }

/** Shape paths by label and radius: a map frame paints thousands, and building each from its SVG string is costly. */
const shapes = new Map<string, Path2D>();

/** One entity's shape, icon and rings around (0, 0), in screen pixels. */
export function paintShape(ctx: CanvasRenderingContext2D, label: string, r: number, colors: Colors, { selected, faded, hovered, keyboard, ringed }: ShapeState) {
  const { kind, outlined } = nodeKind(label);
  const extent = shapeExtent(label, r);
  const color = faded ? colors["graph-faded"] : kind === "unknown" ? colors["fg-subtle"] : colors[`cat-${kind}`];
  const shape = (radius: number) => {
    const key = `${label}|${radius}`;
    if (!shapes.has(key)) shapes.set(key, new Path2D(shapePath(label, radius)));
    return shapes.get(key)!;
  };
  const ring = (path: Path2D, stroke: string, width: number, dash: number[] = []) => {
    ctx.setLineDash(dash);
    ctx.strokeStyle = stroke;
    ctx.lineWidth = width;
    ctx.stroke(path);
    ctx.setLineDash([]);
  };
  ctx.lineJoin = "round";
  if (selected) ring(shape(r + 3), colors.mark, 20);
  if (ringed) {
    const hub = new Path2D();
    hub.arc(0, 0, extent + 3, 0, Math.PI * 2);
    ring(hub, colors["fg-muted"], 2);
  }
  const body = shape(r);
  if (outlined || kind === "unknown") {
    // A 3 px --bg rim, then a 2 px outline over a --bg fill.
    ring(body, colors.bg, 6);
    ctx.fillStyle = colors.bg;
    ctx.fill(body);
    ring(body, color, 2, kind === "unknown" ? [3.2, 2.4] : []);
  } else {
    ring(body, colors.bg, 4);
    ctx.fillStyle = color;
    ctx.fill(body);
  }
  if (selected) ring(shape(r + 1.5), colors.fg, 3);
  if (hovered && !selected) ring(shape(r + 3), colors.fg, 2);
  if (keyboard) ring(shape(r + 4), colors.ring, 2, [4, 3]);
  const icon = r >= 10 ? iconPath(label) : null;
  if (icon) {
    ctx.save();
    const size = r >= 20 ? 22 : r >= 14 ? 16 : 12;
    ctx.translate(-size / 2, -size / 2 + (kind === "thing" ? r * 0.16 : 0));
    ctx.scale(size / 24, size / 24);
    ctx.lineCap = "round"; // lucide draws its dots as zero-length round-capped segments
    ring(icon, outlined || kind === "unknown" ? color : faded ? colors.bg : colors[`on-cat-${kind}`], size < 16 ? 2 : 1.9);
    ctx.restore();
  }
}

export const nodeInk = (label: string) => {
  const { kind } = nodeKind(label);
  return kind === "unknown" ? "fg-subtle" : `cat-${kind}`;
};

export const mapBackground = "radial-gradient(circle, var(--map-dot) 0.8px, transparent 1px) center / 22px 22px, radial-gradient(ellipse at 50% 46%, color-mix(in srgb, var(--cat-org) 4%, var(--bg)), transparent 75%) var(--bg)";

/** Draw family sectors behind the ring. The solid part of each arc is the fraction of links on the canvas. */
export function paintSectors(ctx: CanvasRenderingContext2D, scale: number, colors: Colors, sectors: readonly LayoutSector[],
  active?: string) {
  if (!sectors.length || scale < 0.35) return;
  ctx.save();
  const radians = (degrees: number) => (degrees - 90) * Math.PI / 180;
  const radius = RING_RADIUS - 25;
  ctx.lineCap = "round";
  for (const { family, start, end, total, drawn } of sectors) {
    const from = radians(start + 1.5), to = radians(end - 1.5);
    const ink = colors[familyInk(family)];
    const emphasis = !active ? 1 : family === active ? 1.8 : 0.48;
    const band = new Path2D();
    band.arc(0, 0, radius, from, to);
    band.arc(0, 0, 48, to, from, true);
    band.closePath();
    const tint = ctx.createRadialGradient(0, 0, 48, 0, 0, radius);
    tint.addColorStop(0, colors.bg);
    tint.addColorStop(1, ink);
    ctx.globalAlpha = 0.075 * emphasis;
    ctx.fillStyle = tint;
    ctx.fill(band);
    const arc = (fraction: number, alpha: number, width: number) => {
      const line = new Path2D();
      line.arc(0, 0, radius, from, from + (to - from) * fraction);
      ctx.strokeStyle = ink;
      ctx.globalAlpha = Math.min(1, alpha * emphasis);
      ctx.lineWidth = width / scale;
      ctx.stroke(line);
    };
    arc(1, 0.32, 1);
    if (drawn) arc(drawn / total, 0.85, 2.5);
  }
  ctx.restore();
}

/** A fine, broken outline keeps the starting point recognizable even among other large hubs. */
export function paintOrigin(ctx: CanvasRenderingContext2D, extent: number, ink: string, colors: Colors) {
  const disc = new Path2D();
  disc.arc(0, 0, extent + 9, 0, Math.PI * 2);
  ctx.fillStyle = colors.bg;
  ctx.fill(disc);
  ctx.save();
  ctx.fillStyle = ink;
  ctx.globalAlpha = 0.15;
  ctx.fill(disc);
  ctx.strokeStyle = ink;
  ctx.globalAlpha = 0.75;
  ctx.lineWidth = 1;
  ctx.setLineDash([2, 3]);
  ctx.stroke(disc);
  ctx.restore();
}
