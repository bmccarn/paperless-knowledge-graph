import { kindColor, nodeKind } from "@/lib/categories";
import { shapePath } from "@/lib/graph-encoding";

// A folded sheet of graph paper. The symbols use the same outlines as the graph.
// Decorative only, so the illustration never supplies names, counts or evidence.
const points = [
  ["Organization", 125, 66, 11], ["Person", 216, 96, 14], ["FinancialItem", 310, 48, 10],
  ["InsurancePolicy", 339, 125, 11], ["Address", 153, 145, 10], ["Event", 247, 166, 9],
] as const;

export function ArchiveIllustration({ className }: { className?: string }) {
  return (
    <svg viewBox="0 0 448 224" aria-hidden="true" fill="none" strokeLinejoin="round" strokeLinecap="round" className={className}>
      <defs>
        <linearGradient id="atlas-paper" x1="0" x2="1" y1="0.1" y2="0.8">
          <stop stopColor="var(--accent-bg)" /><stop offset=".52" stopColor="var(--raised)" />
          <stop offset="1" stopColor="var(--surface)" />
        </linearGradient>
        <pattern id="atlas-grid" width="18" height="9" patternUnits="userSpaceOnUse">
          <path d="m0 0 18 9M18 0 0 9" stroke="var(--graph-edge)" strokeWidth=".65" opacity=".28" />
        </pattern>
        <radialGradient id="atlas-aura">
          <stop stopColor="var(--accent)" stopOpacity=".3" /><stop offset="1" stopColor="var(--accent)" stopOpacity="0" />
        </radialGradient>
        <path id="atlas-fold" d="m55 114 106-79 119 35 111-33-40 111-114 46-107-39Z" />
      </defs>
      <ellipse cx="220" cy="127" rx="213" ry="96" fill="url(#atlas-aura)" />
      <g stroke="var(--graph-edge)" strokeWidth="1" opacity=".7">
        <path d="M9 131 147 22l144 30L428 9M23 98l77 46 131 64 192-72" strokeDasharray="2 6" />
        <path d="m14 157 76-27m254-49 78 9M180 18l51 33m39 133 53 22" />
        <path d="M48 76h12m-6-6v12m329 77h12m-6-6v12m-127-144h8m-4-4v8" stroke="var(--accent)" />
      </g>
      <g stroke="var(--graph-edge)" fill="var(--surface)">
        <use href="#atlas-fold" y="16" opacity=".45" /><use href="#atlas-fold" y="8" opacity=".8" />
        <use href="#atlas-fold" fill="url(#atlas-paper)" stroke="var(--accent)" />
        <use href="#atlas-fold" fill="url(#atlas-grid)" stroke="none" />
      </g>
      <path d="m161 35-31 120 107 39 43-124Z" fill="var(--bg)" opacity=".46" />
      <path d="m161 35-31 120m150-85-43 124" stroke="var(--graph-edge)" strokeDasharray="3 4" />
      <g stroke="var(--accent)" strokeWidth="1.5">
        <path d="M125 66Q185 26 216 96q61-80 94-48M153 145q17-50 63-49 82-34 123 29" />
        <path d="M216 96q8 75 31 70t92-41" strokeDasharray="3 5" />
      </g>
      <g stroke="var(--fg-muted)" strokeWidth=".9" opacity=".9">
        <path d="M55 114 125 66l28 79 94 21M310 48l29 77 68-18M97 186l56-41m-28-79L74 45" />
        <g fill="var(--surface)">
          <circle cx="74" cy="45" r="3" /><circle cx="407" cy="107" r="3" />
          <circle cx="97" cy="186" r="3" /><circle cx="194" cy="155" r="2.5" />
          <circle cx="288" cy="163" r="3" /><circle cx="166" cy="55" r="2.5" />
        </g>
      </g>
      {points.map(([label, x, y, radius]) => {
        const { kind, outlined } = nodeKind(label);
        const color = kindColor(kind);
        return <g key={label} transform={`translate(${x} ${y})`}>
          <circle r={radius + 7} fill={color} opacity=".14" />
          <circle r={radius + 6} stroke={color} strokeOpacity=".52" strokeWidth=".8" />
          <path d={shapePath(label, radius)} fill={outlined ? "var(--surface)" : color}
            stroke={outlined ? color : "var(--bg)"} strokeWidth={2} />
          <circle r={radius / 4} fill={outlined ? color : "var(--bg)"} />
        </g>;
      })}
    </svg>
  );
}
